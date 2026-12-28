//! The column vocabulary of the config: per-column type overrides and the results file's columns.

use arrow_schema::{DataType, Field};
use ldrs_arrow::{Varchar, decimal_datatype};
use ldrs_postgres::ColumnType;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// A timestamp unit as spelled in config. Accepts Arrow's names and the short forms.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub enum TimeUnit {
    Second,
    #[serde(alias = "Millis")]
    Millisecond,
    #[serde(alias = "Micros")]
    Microsecond,
    #[serde(alias = "Nanos")]
    Nanosecond,
}

impl From<TimeUnit> for arrow_schema::TimeUnit {
    fn from(unit: TimeUnit) -> Self {
        match unit {
            TimeUnit::Second => arrow_schema::TimeUnit::Second,
            TimeUnit::Millisecond => arrow_schema::TimeUnit::Millisecond,
            TimeUnit::Microsecond => arrow_schema::TimeUnit::Microsecond,
            TimeUnit::Nanosecond => arrow_schema::TimeUnit::Nanosecond,
        }
    }
}

impl From<arrow_schema::TimeUnit> for TimeUnit {
    fn from(unit: arrow_schema::TimeUnit) -> Self {
        match unit {
            arrow_schema::TimeUnit::Second => TimeUnit::Second,
            arrow_schema::TimeUnit::Millisecond => TimeUnit::Millisecond,
            arrow_schema::TimeUnit::Microsecond => TimeUnit::Microsecond,
            arrow_schema::TimeUnit::Nanosecond => TimeUnit::Nanosecond,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
#[serde(tag = "type", deny_unknown_fields)]
pub enum ColumnSpec {
    #[serde(rename = "varchar", alias = "VARCHAR")]
    Varchar { name: String, length: i32 },
    #[serde(rename = "text", alias = "TEXT")]
    Text { name: String },
    #[serde(rename = "timestamptz", alias = "TIMESTAMPTZ")]
    TimestampTz { name: String, time_unit: TimeUnit },
    #[serde(rename = "timestamp", alias = "TIMESTAMP")]
    Timestamp { name: String, time_unit: TimeUnit },
    #[serde(rename = "uuid", alias = "UUID")]
    Uuid { name: String },
    #[serde(rename = "jsonb", alias = "JSONB")]
    Jsonb { name: String },
    #[serde(rename = "numeric", alias = "NUMERIC")]
    Numeric {
        name: String,
        precision: i32,
        scale: i32,
    },
    #[serde(rename = "real", alias = "REAL")]
    Real { name: String },
    #[serde(
        rename = "double",
        alias = "DOUBLE",
        alias = "float8",
        alias = "FLOAT8"
    )]
    Double { name: String },
    #[serde(rename = "smallint", alias = "SMALLINT")]
    SmallInt { name: String },
    #[serde(
        rename = "integer",
        alias = "INTEGER",
        alias = "int4",
        alias = "INT4",
        alias = "int",
        alias = "INT"
    )]
    Integer { name: String },
    #[serde(rename = "bigint", alias = "BIGINT", alias = "int8", alias = "INT8")]
    BigInt { name: String },
    #[serde(rename = "boolean", alias = "BOOLEAN")]
    Boolean { name: String },
    #[serde(rename = "date", alias = "DATE")]
    Date { name: String },
    #[serde(rename = "fixedsizebinary", alias = "FIXEDSIZEBINARY")]
    FixedSizeBinary { name: String, size: i32 },
    #[serde(rename = "bytea", alias = "BYTEA")]
    Bytea { name: String },
}

impl ColumnSpec {
    pub fn name(&self) -> &str {
        match self {
            ColumnSpec::BigInt { name } => name,
            ColumnSpec::Boolean { name } => name,
            ColumnSpec::Bytea { name } => name,
            ColumnSpec::Date { name } => name,
            ColumnSpec::Double { name } => name,
            ColumnSpec::FixedSizeBinary { name, .. } => name,
            ColumnSpec::Integer { name } => name,
            ColumnSpec::Jsonb { name } => name,
            ColumnSpec::Numeric { name, .. } => name,
            ColumnSpec::Real { name } => name,
            ColumnSpec::SmallInt { name } => name,
            ColumnSpec::Text { name } => name,
            ColumnSpec::Timestamp { name, .. } => name,
            ColumnSpec::TimestampTz { name, .. } => name,
            ColumnSpec::Uuid { name } => name,
            ColumnSpec::Varchar { name, .. } => name,
        }
    }

    /// The Arrow field this column declares, with the varchar, uuid, or json extension.
    pub fn to_arrow_field(&self) -> Field {
        let data_type = match self {
            ColumnSpec::Boolean { .. } => DataType::Boolean,
            ColumnSpec::SmallInt { .. } => DataType::Int16,
            ColumnSpec::Integer { .. } => DataType::Int32,
            ColumnSpec::BigInt { .. } => DataType::Int64,
            ColumnSpec::Real { .. } => DataType::Float32,
            ColumnSpec::Double { .. } => DataType::Float64,
            ColumnSpec::Numeric {
                precision, scale, ..
            } => decimal_datatype(*precision as u8, *scale as i8),
            ColumnSpec::Text { .. } | ColumnSpec::Varchar { .. } | ColumnSpec::Jsonb { .. } => {
                DataType::Utf8
            }
            ColumnSpec::Uuid { .. } => DataType::FixedSizeBinary(16),
            ColumnSpec::Timestamp { time_unit, .. } => {
                DataType::Timestamp((*time_unit).into(), None)
            }
            ColumnSpec::TimestampTz { time_unit, .. } => {
                DataType::Timestamp((*time_unit).into(), Some("UTC".into()))
            }
            ColumnSpec::Date { .. } => DataType::Date32,
            ColumnSpec::Bytea { .. } => DataType::Binary,
            ColumnSpec::FixedSizeBinary { size, .. } => DataType::FixedSizeBinary(*size),
        };
        let field = Field::new(self.name(), data_type, true);
        match self {
            ColumnSpec::Varchar { length, .. } => {
                field.with_extension_type(Varchar { length: *length })
            }
            ColumnSpec::Uuid { .. } => field.with_extension_type(arrow_schema::extension::Uuid),
            ColumnSpec::Jsonb { .. } => {
                field.with_extension_type(arrow_schema::extension::Json::default())
            }
            _ => field,
        }
    }
}

impl From<&ColumnSpec> for ColumnType {
    fn from(col: &ColumnSpec) -> Self {
        match col {
            ColumnSpec::Varchar { length, .. } => ColumnType::Varchar(*length),
            ColumnSpec::Text { .. } => ColumnType::Text,
            ColumnSpec::TimestampTz { time_unit, .. } => {
                ColumnType::TimestampTz((*time_unit).into())
            }
            ColumnSpec::Timestamp { time_unit, .. } => ColumnType::Timestamp((*time_unit).into()),
            ColumnSpec::Uuid { .. } => ColumnType::Uuid,
            ColumnSpec::Jsonb { .. } => ColumnType::Jsonb,
            ColumnSpec::Numeric {
                precision, scale, ..
            } => ColumnType::Numeric(*precision, *scale),
            ColumnSpec::Real { .. } => ColumnType::Real,
            ColumnSpec::Double { .. } => ColumnType::Double,
            ColumnSpec::SmallInt { .. } => ColumnType::SmallInt,
            ColumnSpec::Integer { .. } => ColumnType::Integer,
            ColumnSpec::BigInt { .. } => ColumnType::BigInt,
            ColumnSpec::Boolean { .. } => ColumnType::Boolean,
            ColumnSpec::Date { .. } => ColumnType::Date,
            ColumnSpec::FixedSizeBinary { size, .. } => ColumnType::FixedSizeBinary(*size),
            ColumnSpec::Bytea { .. } => ColumnType::Bytea,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn to_arrow_field_puts_varchar_on_the_field() {
        let field = ColumnSpec::Varchar {
            name: "name".into(),
            length: 50,
        }
        .to_arrow_field();
        assert_eq!(field.data_type(), &DataType::Utf8);
        assert_eq!(
            field.try_extension_type::<Varchar>().unwrap(),
            Varchar { length: 50 }
        );
    }

    #[test]
    fn a_time_unit_reads_either_spelling() {
        let units: Vec<TimeUnit> =
            serde_json::from_str(r#"["Millis", "Millisecond", "Micros", "Microsecond"]"#).unwrap();
        assert_eq!(
            units,
            vec![
                TimeUnit::Millisecond,
                TimeUnit::Millisecond,
                TimeUnit::Microsecond,
                TimeUnit::Microsecond
            ]
        );
    }
}
