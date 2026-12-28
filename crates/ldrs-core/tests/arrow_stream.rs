//! An Arrow C stream source loaded into local Delta tables through `run_task`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow::ffi_stream::{FFI_ArrowArrayStream, RecordBatchStreamReader};
use arrow_array::{Int64Array, RecordBatch, RecordBatchIterator};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use ldrs_core::execute::{Task, run_task};
use ldrs_core::phase::{Committed, DeltaCommit};
use ldrs_core::plan::{DeltaDest, DeltaMode, DestSpec, SourceSpec};
use ldrs_core::source::open_source;
use ldrs_delta::{MergeConfig, TxnConfig};

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]))
}

/// 100 rows with ids `start..start + 100`.
fn batch(start: i64) -> RecordBatch {
    let ids: Vec<i64> = (start..start + 100).collect();
    let vs: Vec<i64> = ids.iter().map(|id| id * 2).collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(vs)),
        ],
    )
    .unwrap()
}

fn reader(
    batches: impl Iterator<Item = Result<RecordBatch, ArrowError>> + Send + 'static,
) -> RecordBatchStreamReader {
    let source = RecordBatchIterator::new(batches, schema());
    RecordBatchStreamReader::try_new(FFI_ArrowArrayStream::new(Box::new(source))).unwrap()
}

fn table_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(name);
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

async fn task(dir: &Path, reader: RecordBatchStreamReader, mode: DeltaMode) -> Task {
    let source = open_source(
        SourceSpec::ArrowStream(reader),
        &tokio::runtime::Handle::current(),
    )
    .await
    .unwrap()
    .expect("an Arrow stream always has a schema");
    let dests = vec![DestSpec::Delta(DeltaDest {
        table_path: format!("file://{}/", dir.display()),
        mode,
        columns: vec![],
        truncate_timestamps: false,
        engine_info: "ldrs-test".to_string(),
    })];
    Task::resolve(source, dests).await.unwrap()
}

fn overwrite() -> DeltaMode {
    DeltaMode::Overwrite {
        max_rows: None,
        max_bytes: None,
    }
}

async fn run(
    task: Task,
    cancel: &AtomicBool,
) -> Result<(u64, Vec<Result<Committed, anyhow::Error>>), anyhow::Error> {
    run_task(
        &tokio::runtime::Handle::current(),
        &HashMap::new(),
        task,
        cancel,
    )
    .await
}

fn commit(results: &[Result<Committed, anyhow::Error>]) -> &DeltaCommit {
    match results {
        [Ok(Committed::Delta(commit))] => commit,
        _ => panic!("expected one committed Delta destination"),
    }
}

/// Names of the files directly in `dir` with `extension`, sorted.
fn files(dir: &Path, extension: &str) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.ends_with(extension))
        .collect();
    names.sort();
    names
}

#[test_log::test(tokio::test(flavor = "multi_thread"))]
async fn arrow_stream_overwrites_a_delta_table() {
    let dir = table_dir("ldrs_ffi_overwrite");
    let batches = (0..4).map(|i| Ok(batch(i * 100)));

    let (rows, destinations) = run(
        task(&dir, reader(batches), overwrite()).await,
        &AtomicBool::new(false),
    )
    .await
    .unwrap();

    assert_eq!(rows, 400);
    assert!(matches!(commit(&destinations), DeltaCommit::Overwrite));
    let _ = std::fs::remove_dir_all(dir);
}

#[test_log::test(tokio::test(flavor = "multi_thread"))]
async fn arrow_stream_merges_into_a_delta_table() {
    let dir = table_dir("ldrs_ffi_merge");
    let cancel = AtomicBool::new(false);
    let seed = (0..2).map(|i| Ok(batch(i * 100)));
    run(task(&dir, reader(seed), overwrite()).await, &cancel)
        .await
        .unwrap();

    let updates = (1..3).map(|i| Ok(batch(i * 100)));
    let merge = DeltaMode::Merge(MergeConfig {
        merge_keys: vec!["id".to_string()],
        allow_null_keys: false,
        max_rows: None,
        max_bytes: None,
        txn_config: TxnConfig::None,
        inline_deletion_vectors: false,
    });
    let (_, destinations) = run(task(&dir, reader(updates), merge).await, &cancel)
        .await
        .unwrap();

    match commit(&destinations) {
        DeltaCommit::Merge {
            matched_rows,
            inserted_rows,
            ..
        } => assert_eq!((*matched_rows, *inserted_rows), (100, 100)),
        DeltaCommit::Overwrite => panic!("expected a merge commit"),
    }
    let _ = std::fs::remove_dir_all(dir);
}

/// The flag is set while the stream is mid-load, after rotated files were written.
#[test_log::test(tokio::test(flavor = "multi_thread"))]
async fn a_cancelled_arrow_stream_leaves_the_table_unchanged() {
    let dir = table_dir("ldrs_ffi_cancel");
    let seed = (0..2).map(|i| Ok(batch(i * 100)));
    run(
        task(&dir, reader(seed), overwrite()).await,
        &AtomicBool::new(false),
    )
    .await
    .unwrap();
    let data_files = files(&dir, ".parquet");
    let commits = files(&dir.join("_delta_log"), ".json");
    assert!(!data_files.is_empty());

    let cancel = Arc::new(AtomicBool::new(false));
    let flag = cancel.clone();
    let batches = (0..8).map(move |i| {
        if i == 1 {
            flag.store(true, Ordering::Relaxed);
        }
        Ok(batch(1000 + i * 100))
    });
    let rotating = DeltaMode::Overwrite {
        max_rows: Some(100),
        max_bytes: None,
    };
    let err = run(task(&dir, reader(batches), rotating).await, &cancel)
        .await
        .expect_err("a cancelled load must fail");

    assert!(
        format!("{err:#}").contains("load cancelled"),
        "got: {err:#}"
    );
    assert_eq!(files(&dir, ".parquet"), data_files);
    assert_eq!(files(&dir.join("_delta_log"), ".json"), commits);
    let _ = std::fs::remove_dir_all(dir);
}

#[test_log::test(tokio::test(flavor = "multi_thread"))]
async fn metadata_only_column_override_lands_in_parquet_schema() {
    use arrow_array::StringArray;
    use arrow_schema::extension::{ExtensionType, Json};
    use ldrs_core::plan::PqDest;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    let dir = table_dir("ldrs_ffi_pq_json_ext");
    let src_schema = Arc::new(Schema::new(vec![Field::new(
        "payload",
        DataType::Utf8,
        true,
    )]));
    let batch = RecordBatch::try_new(
        src_schema.clone(),
        vec![Arc::new(StringArray::from(vec![Some(r#"{"a":1}"#)]))],
    )
    .unwrap();
    let iter = RecordBatchIterator::new(vec![Ok(batch)], src_schema);
    let reader =
        RecordBatchStreamReader::try_new(FFI_ArrowArrayStream::new(Box::new(iter))).unwrap();

    let source = open_source(
        SourceSpec::ArrowStream(reader),
        &tokio::runtime::Handle::current(),
    )
    .await
    .unwrap()
    .unwrap();
    let dests = vec![DestSpec::Pq(PqDest {
        url: format!("file://{}/", dir.display()),
        namer: Box::new(|_| Ok("part-0.parquet".to_string())),
        bloom_filters: vec![],
        max_rows: None,
        max_bytes: None,
        columns: vec![
            Field::new("payload", DataType::Utf8, true).with_extension_type(Json::default()),
        ],
    })];
    let task = Task::resolve(source, dests).await.unwrap();
    run(task, &AtomicBool::new(false)).await.unwrap();

    let file = std::fs::File::open(dir.join("part-0.parquet")).unwrap();
    let read_schema = ParquetRecordBatchReaderBuilder::try_new(file)
        .unwrap()
        .schema()
        .clone();
    assert_eq!(read_schema.field(0).extension_type_name(), Some(Json::NAME));
    let _ = std::fs::remove_dir_all(dir);
}
