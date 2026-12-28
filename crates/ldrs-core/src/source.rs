//! Source opening: turn a resolved [`SourceSpec`] into a running batch stream plus the schema the
//! sinks are built against, or settle it when it produced no schema. [`StreamType`] is the union of source streams the executor
//! drives.

use std::pin::pin;

use arrow::ffi_stream::RecordBatchStreamReader;
use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::SchemaRef;
use futures::Stream;
use ldrs_parquet::{SpawnedStoreReader, builder_from_url};
use parquet::arrow::async_reader::ParquetRecordBatchStream;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;
use url::Url;

use crate::plan::SourceSpec;
use crate::spawn::{resolve_schema, spawn_arrow_source};

/// The source stream shapes the executor drives: a parquet file stream, a channel receiver
/// (spawned process), or an Arrow C stream reader.
pub enum StreamType {
    Parquet(ParquetRecordBatchStream<SpawnedStoreReader>),
    Receiver(ReceiverStream<Result<RecordBatch, anyhow::Error>>),
    Reader(RecordBatchStreamReader),
}

impl Stream for StreamType {
    type Item = Result<RecordBatch, anyhow::Error>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        match self.get_mut() {
            StreamType::Parquet(stream) => pin!(stream)
                .poll_next(cx)
                .map(|opt| opt.map(|res| res.map_err(Into::into))),
            StreamType::Receiver(stream) => pin!(stream).poll_next(cx),
            StreamType::Reader(reader) => std::task::Poll::Ready(
                tokio::task::block_in_place(|| reader.next()).map(|res| res.map_err(Into::into)),
            ),
        }
    }
}

/// An opened source with a known schema: the batch stream and the cleanup handle carrying the
/// settlement verdict.
pub struct SrcStream {
    pub schema: SchemaRef,
    pub stream_type: StreamType,
    pub cleanup_handle: Option<JoinHandle<Result<(), anyhow::Error>>>,
}

impl SrcStream {
    /// Drop the batch stream, then reap the source and report how it exited.
    pub async fn settle(self) -> Result<(), anyhow::Error> {
        drop(self.stream_type);
        reap_source(self.cleanup_handle).await
    }
}

/// Open a resolved source: build the object store / spawn the process and read its batches. `None`
/// when the source produced no schema; that source is already settled.
pub async fn open_source(
    spec: SourceSpec,
    cloud_io_rt: &tokio::runtime::Handle,
) -> Result<Option<SrcStream>, anyhow::Error> {
    let (schema, stream_type, cleanup_handle) = match spec {
        SourceSpec::File { url } => {
            let src_url = Url::parse(&url)?;
            let builder = builder_from_url(src_url, cloud_io_rt.clone()).await?;
            let schema = builder.schema().clone();
            // matches DuckDB STANDARD_VECTOR_SIZE
            let stream = builder.with_batch_size(2048).build()?;
            (Some(schema), StreamType::Parquet(stream), None)
        }
        SourceSpec::Spawned(spawned) => {
            let arrow_stream = spawn_arrow_source(spawned);
            let schema = resolve_schema(arrow_stream.schema_rx).await;
            (
                schema,
                StreamType::Receiver(arrow_stream.batch_stream),
                Some(arrow_stream.command_handle),
            )
        }
        SourceSpec::ArrowStream(reader) => {
            (Some(reader.schema()), StreamType::Reader(reader), None)
        }
    };
    match schema {
        Some(schema) => Ok(Some(SrcStream {
            schema,
            stream_type,
            cleanup_handle,
        })),
        None => {
            // Drop the stream first so a child blocked on a full channel can exit.
            drop(stream_type);
            reap_source(cleanup_handle).await?;
            Ok(None)
        }
    }
}

/// Await a spawned source's cleanup task, if any, and report whether it settled cleanly. A
/// truncated stream reads without error, so a non-zero child exit surfaces only here. `None` (e.g.
/// the file source) settles clean. Also reaps the child on every path.
pub(crate) async fn reap_source(
    handle: Option<JoinHandle<Result<(), anyhow::Error>>>,
) -> Result<(), anyhow::Error> {
    match handle {
        Some(h) => match h.await {
            Ok(inner) => inner,
            Err(e) => Err(anyhow::anyhow!("ldrs-sf task panicked: {}", e)),
        },
        None => Ok(()),
    }
}
