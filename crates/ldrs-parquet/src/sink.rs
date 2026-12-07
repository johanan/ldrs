use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use ldrs_storage::{base_or_relative_path, build_store};
use object_store::buffered::BufWriter;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::AsyncArrowWriter;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::properties::WriterProperties;
use std::sync::Arc;
use tracing::warn;

use crate::default_writer_props;

/// Produces the filename for the file at `index`. Boxed so every sink carries the
/// same nameable type; `Send + 'static` so a sink can be moved into a spawned task.
pub type FileNamer = Box<dyn Fn(usize) -> Result<String, anyhow::Error> + Send + 'static>;

pub struct ParquetSink {
    store: Arc<dyn ObjectStore>,
    base_path: object_store::path::Path,
    props: WriterProperties,
    schema: SchemaRef,
    max_rows: Option<usize>,
    max_bytes: Option<usize>,
    namer: FileNamer,
    // running state the split-writer loop locals
    writer: Option<AsyncArrowWriter<BufWriter>>,
    results: Vec<(String, ParquetMetaData, u64)>,
    file_index: usize,
    current_rows: usize,
    current_filename: String,
}

impl ParquetSink {
    pub fn new(
        dir_path: &str,
        schema: SchemaRef,
        max_rows: Option<usize>,
        max_bytes: Option<usize>,
        namer: FileNamer,
        writer_props: Option<WriterProperties>,
    ) -> Result<Self, anyhow::Error> {
        let url = base_or_relative_path(dir_path)?;
        let (store, base_path, _) = build_store(&url)?;
        Self::with_store(
            store,
            base_path,
            schema,
            max_rows,
            max_bytes,
            namer,
            writer_props,
        )
    }

    /// Writes through a store the caller already holds.
    #[allow(clippy::too_many_arguments)]
    pub fn with_store(
        store: Arc<dyn ObjectStore>,
        base_path: object_store::path::Path,
        schema: SchemaRef,
        max_rows: Option<usize>,
        max_bytes: Option<usize>,
        namer: FileNamer,
        writer_props: Option<WriterProperties>,
    ) -> Result<Self, anyhow::Error> {
        // namer(0) validates the template before any data moves. When rotation is
        // possible, consecutive names must differ or every rotation silently
        // overwrites the same file.
        let first = namer(0)?;
        if max_rows.is_some() || max_bytes.is_some() {
            let second = namer(1)?;
            anyhow::ensure!(
                first != second,
                "file name template produces the same name for consecutive files ({}); \
                 rotation would overwrite it. Add {{{{ index }}}} to the template",
                first
            );
        }

        Ok(ParquetSink {
            store,
            base_path,
            props: writer_props.unwrap_or_else(default_writer_props),
            schema,
            max_rows,
            max_bytes,
            namer,
            writer: None,
            results: Vec::new(),
            file_index: 0,
            current_rows: 0,
            current_filename: String::new(),
        })
    }

    /// The object store this sink writes through. Cloning the `Arc` shares the
    /// same underlying client; a sink that embeds this one (e.g. `DeltaOverwriteSink`)
    /// reuses it for its own artifacts rather than building a second client.
    pub fn store(&self) -> Arc<dyn ObjectStore> {
        self.store.clone()
    }

    /// Base path the sink's files are written under, for callers that need to
    /// address those files afterward (e.g. Delta stats).
    pub fn base_path(&self) -> &object_store::path::Path {
        &self.base_path
    }

    /// Write a batch and rotate. Zero-row batches are skipped (no rows → no files).
    pub async fn write_batch(&mut self, batch: &RecordBatch) -> Result<(), anyhow::Error> {
        if batch.num_rows() == 0 {
            return Ok(());
        }

        if self.writer.is_none() {
            self.current_filename = (self.namer)(self.file_index)?;
            let file_path = join_relative(&self.base_path, &self.current_filename);
            let parq_writer = BufWriter::new(self.store.clone(), file_path);
            self.writer = Some(AsyncArrowWriter::try_new(
                parq_writer,
                self.schema.clone(),
                Some(self.props.clone()),
            )?);
        }
        let w = self.writer.as_mut().unwrap();

        w.write(batch).await?;
        self.current_rows += batch.num_rows();

        let should_rotate = self
            .max_rows
            .is_some_and(|limit| self.current_rows >= limit)
            || self
                .max_bytes
                .is_some_and(|limit| w.bytes_written() + w.in_progress_size() >= limit);

        if should_rotate {
            // On error the writer is gone; `abort` still deletes the completed files.
            let mut w = self.writer.take().unwrap();
            // A failed flush has not started shutdown, so the upload can still be aborted
            if let Err(e) = w.flush().await {
                if let Err(abort_err) = w.into_inner().abort().await {
                    warn!(
                        "could not abort upload of {}: {}",
                        self.current_filename, abort_err
                    );
                }
                return Err(e.into());
            }
            // `finish` (not `close`) finalizes without consuming, so `bytes_written` can be read
            let metadata = w.finish().await?;
            let size = w.bytes_written() as u64;
            self.results
                .push((std::mem::take(&mut self.current_filename), metadata, size));
            self.file_index += 1;
            self.current_rows = 0;
        }
        Ok(())
    }

    /// Trailing flush. A zero-row stream opened no writer, so this returns an
    /// empty vec and writes nothing. If the final close fails, the files already
    /// completed are deleted before returning the error.
    pub async fn finish(mut self) -> Result<Vec<(String, ParquetMetaData, u64)>, anyhow::Error> {
        if let Some(mut w) = self.writer.take() {
            // A failed flush has not started shutdown, so the upload can still be aborted
            if let Err(e) = w.flush().await {
                if let Err(abort_err) = w.into_inner().abort().await {
                    warn!(
                        "could not abort upload of {}: {}",
                        self.current_filename, abort_err
                    );
                }
                Self::delete_completed(&self.store, &self.base_path, &self.results).await;
                return Err(e.into());
            }
            match w.finish().await {
                Ok(metadata) => {
                    let size = w.bytes_written() as u64;
                    self.results.push((self.current_filename, metadata, size));
                }
                Err(e) => {
                    Self::delete_completed(&self.store, &self.base_path, &self.results).await;
                    return Err(e.into());
                }
            }
        }
        Ok(self.results)
    }

    /// Marker capability for zero-row streams: writes one schema-only, zero-row
    /// file named `namer(0)`. The orchestrator calls this instead of `finish`
    /// when no rows arrived and the destination asked for a marker file.
    pub async fn finish_empty(self) -> Result<Vec<(String, ParquetMetaData, u64)>, anyhow::Error> {
        anyhow::ensure!(
            self.writer.is_none() && self.results.is_empty(),
            "finish_empty called on a sink that has written rows"
        );
        let filename = (self.namer)(0)?;
        let file_path = join_relative(&self.base_path, &filename);
        let parq_writer = BufWriter::new(self.store, file_path);
        let mut writer = AsyncArrowWriter::try_new(parq_writer, self.schema, Some(self.props))?;
        let metadata = writer.finish().await?;
        let size = writer.bytes_written() as u64;
        Ok(vec![(filename, metadata, size)])
    }

    async fn delete_completed(
        store: &Arc<dyn ObjectStore>,
        base_path: &Path,
        results: &[(String, ParquetMetaData, u64)],
    ) {
        for (filename, _, _) in results {
            let path = join_relative(base_path, filename);
            if let Err(e) = store.delete(&path).await {
                warn!("could not delete {}: {}", filename, e);
            }
        }
    }

    /// Failure path: abort the in-flight upload (S3 and GCS keep uploaded parts
    /// otherwise), then delete the completed files.
    pub async fn abort(mut self) {
        if let Some(w) = self.writer.take()
            && let Err(e) = w.into_inner().abort().await
        {
            warn!("could not abort upload of {}: {}", self.current_filename, e);
        }
        Self::delete_completed(&self.store, &self.base_path, &self.results).await;
    }
}

/// Append a slash-separated relative path onto `base`. `Path::from` splits the
/// relative part on `/` (so it may name subdirectories) and drops empty segments,
/// so a stray leading/trailing/double slash is ignored; its parts are chained onto
/// `base`'s, since object_store's `Path` has no path-to-path join (only segment).
fn join_relative(base: &Path, relative: &str) -> Path {
    base.parts().chain(Path::from(relative).parts()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parquet_sink_is_send() {
        // Spawnability (`tokio::spawn` needs Send + 'static) is load-bearing for
        // the future parallel-COPY path; a new non-Send field must fail here.
        fn assert_send<T: Send + 'static>() {}
        assert_send::<ParquetSink>();
    }
}
