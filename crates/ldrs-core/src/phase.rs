//! What each sink produced when the executor finished it.

use schemars::JsonSchema;
use serde::Serialize;

/// What a committed Delta write did. `Overwrite` carries nothing; `Merge` carries the merge stats
#[derive(Debug, Serialize, JsonSchema)]
#[serde(tag = "op", rename_all = "lowercase")]
pub enum DeltaCommit {
    Overwrite,
    Merge {
        skipped: bool,
        skipped_version: Option<i64>,
        source_rows: u64,
        matched_rows: u64,
        inserted_rows: u64,
        files_scanned: u64,
        files_written: u64,
    },
}

/// One parquet file written by the run. `full_url` is the file's fully-qualified URL; `path` is the
/// writer's path relative to the destination base (the namer output), portable across environments.
#[derive(Debug, Serialize, JsonSchema)]
pub struct FileWritten {
    pub full_url: String,
    pub path: String,
    pub rows: u64,
    pub size_bytes: u64,
}

/// What a sink committed on finish.
#[derive(Debug, Serialize, JsonSchema)]
#[serde(untagged)]
pub enum Committed {
    Pg,
    Parquet(Vec<FileWritten>),
    Delta(DeltaCommit),
    Arrow,
}
