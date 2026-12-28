//! The results file: one JSONL record per outcome, written as soon as that outcome is known.

use std::io::Write;

use anyhow::Context;
use arrow_schema::Field;
use ldrs_core::phase::Committed;
use ldrs_postgres::{ColumnType, column_type};
use schemars::JsonSchema;
use serde::Serialize;

use crate::column_spec::ColumnSpec;

/// One line of the results file. `kind` names the record and its fields sit beside it.
#[derive(Serialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ResultLine<'a> {
    /// One per task: its load, written before any post-load phase runs.
    Load(&'a PhaseOutput),
    /// One per registration that ran: `created`, `refreshed`, `altered`, or `unchanged`, or why it failed.
    Register {
        name: &'a str,
        target: &'a str,
        catalog_table: &'a str,
        result: Result<&'a str, &'a str>,
    },
}

/// What a completed load phase produced. `rows` is the total streamed; `success` is true when
/// every destination committed.
#[derive(Debug, Serialize, JsonSchema)]
pub struct PhaseOutput {
    pub name: String,
    pub success: bool,
    pub rows: u64,
    pub destinations: Vec<DestinationOutcome>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct DestinationOutcome {
    #[serde(flatten)]
    pub label: DestLabel,
    pub columns: Vec<ResultColumn>,
    pub result: Result<Committed, String>,
}

/// What names and identifies a destination in the results.
#[derive(Debug, Serialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum DestLabel {
    Pg { target: String },
    Delta { target: String, url: String },
    Parquet { target: String, url: String },
    Arrow,
}

pub fn outcome(
    label: DestLabel,
    columns: Vec<ResultColumn>,
    result: Result<Committed, anyhow::Error>,
) -> DestinationOutcome {
    let result = result
        .with_context(|| match &label {
            DestLabel::Pg { target } => format!("postgres load to {target} failed"),
            DestLabel::Delta { url, .. } => format!("delta write at {url} failed"),
            DestLabel::Parquet { url, .. } => format!("parquet write to {url} failed"),
            DestLabel::Arrow => "arrow write failed".to_string(),
        })
        .map_err(|e| format!("{e:#}"));
    DestinationOutcome {
        label,
        columns,
        result,
    }
}

/// A target column in the results file: the column vocabulary when the type has one, else the
/// Arrow type.
#[derive(Debug, Serialize, JsonSchema, PartialEq)]
#[serde(untagged)]
pub enum ResultColumn {
    Spec(ColumnSpec),
    Arrow(ArrowColumn),
}

#[derive(Debug, Serialize, JsonSchema, PartialEq)]
pub struct ArrowColumn {
    #[serde(rename = "type")]
    kind: &'static str,
    name: String,
    data_type: String,
}

pub fn result_column(field: &Field) -> ResultColumn {
    match column_type(field) {
        Ok(column_type) => ResultColumn::Spec(column_spec(field.name(), &column_type)),
        Err(_) => ResultColumn::Arrow(ArrowColumn {
            kind: "arrow",
            name: field.name().clone(),
            data_type: field.data_type().to_string(),
        }),
    }
}

fn column_spec(name: &str, column_type: &ColumnType) -> ColumnSpec {
    let name = name.to_string();
    match column_type {
        ColumnType::Varchar(length) => ColumnSpec::Varchar {
            name,
            length: *length,
        },
        ColumnType::Text => ColumnSpec::Text { name },
        ColumnType::TimestampTz(time_unit) => ColumnSpec::TimestampTz {
            name,
            time_unit: (*time_unit).into(),
        },
        ColumnType::Timestamp(time_unit) => ColumnSpec::Timestamp {
            name,
            time_unit: (*time_unit).into(),
        },
        ColumnType::Uuid => ColumnSpec::Uuid { name },
        ColumnType::Jsonb => ColumnSpec::Jsonb { name },
        ColumnType::Numeric(precision, scale) => ColumnSpec::Numeric {
            name,
            precision: *precision,
            scale: *scale,
        },
        ColumnType::Real => ColumnSpec::Real { name },
        ColumnType::Double => ColumnSpec::Double { name },
        ColumnType::SmallInt => ColumnSpec::SmallInt { name },
        ColumnType::Integer => ColumnSpec::Integer { name },
        ColumnType::BigInt => ColumnSpec::BigInt { name },
        ColumnType::Boolean => ColumnSpec::Boolean { name },
        ColumnType::Date => ColumnSpec::Date { name },
        ColumnType::FixedSizeBinary(size) => ColumnSpec::FixedSizeBinary { name, size: *size },
        ColumnType::Bytea => ColumnSpec::Bytea { name },
    }
}

/// The open results file, or nothing when `--results` was not given.
#[derive(Default)]
pub struct Results(Option<std::fs::File>);

impl Results {
    /// Create the file, truncating a prior run's.
    pub fn create(path: Option<&str>) -> Result<Self, anyhow::Error> {
        let file = path
            .map(std::fs::File::create)
            .transpose()
            .with_context(|| {
                format!(
                    "could not create results file '{}'",
                    path.unwrap_or_default()
                )
            })?;
        Ok(Self(file))
    }

    /// Append one record, built whole and written in one call.
    pub fn write(&self, line: ResultLine) -> Result<(), anyhow::Error> {
        let Some(mut file) = self.0.as_ref() else {
            return Ok(());
        };
        let mut bytes =
            serde_json::to_vec(&line).with_context(|| "could not serialize results line")?;
        bytes.push(b'\n');
        file.write_all(&bytes)
            .and_then(|_| file.flush())
            .with_context(|| "could not write results line")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::DataType;
    use ldrs_arrow::Varchar;

    #[test]
    fn a_storage_type_is_a_column_spec() {
        let column = result_column(&Field::new("id", DataType::Int64, false));
        assert_eq!(
            column,
            ResultColumn::Spec(ColumnSpec::BigInt {
                name: "id".to_string()
            })
        );
    }

    #[test]
    fn an_extension_is_a_column_spec() {
        let field =
            Field::new("code", DataType::Utf8, true).with_extension_type(Varchar { length: 8 });
        assert_eq!(
            result_column(&field),
            ResultColumn::Spec(ColumnSpec::Varchar {
                name: "code".to_string(),
                length: 8
            })
        );
    }

    #[test]
    fn a_type_without_a_column_spec_is_named_by_its_arrow_type() {
        let column = result_column(&Field::new("big", DataType::LargeUtf8, true));
        assert_eq!(
            serde_json::to_string(&column).unwrap(),
            r#"{"type":"arrow","name":"big","data_type":"LargeUtf8"}"#
        );
    }
}
