use arrow_schema::TimeUnit;
use ldrs_postgres::ColumnType;
use tokio_postgres::{Client, Row};

use crate::column_spec::ColumnSpec;

/// A Postgres column's name and SQL type, as read from the catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnSchema<'a> {
    Varchar(&'a str, i32),
    Text(&'a str),
    TimestampTz(&'a str, TimeUnit),
    Timestamp(&'a str, TimeUnit),
    Uuid(&'a str),
    Jsonb(&'a str),
    Numeric(&'a str, i32, i32),
    Real(&'a str),
    Double(&'a str),
    SmallInt(&'a str),
    Integer(&'a str),
    BigInt(&'a str),
    Boolean(&'a str),
    Date(&'a str),
    FixedSizeBinary(&'a str, i32),
    Bytea(&'a str),
}

impl<'a> ColumnSchema<'a> {
    pub fn name(&self) -> &'a str {
        match self {
            ColumnSchema::Varchar(name, _) => name,
            ColumnSchema::Text(name) => name,
            ColumnSchema::TimestampTz(name, _) => name,
            ColumnSchema::Timestamp(name, _) => name,
            ColumnSchema::Uuid(name) => name,
            ColumnSchema::Jsonb(name) => name,
            ColumnSchema::Numeric(name, _, _) => name,
            ColumnSchema::Real(name) => name,
            ColumnSchema::Double(name) => name,
            ColumnSchema::SmallInt(name) => name,
            ColumnSchema::Integer(name) => name,
            ColumnSchema::BigInt(name) => name,
            ColumnSchema::Boolean(name) => name,
            ColumnSchema::Date(name) => name,
            ColumnSchema::FixedSizeBinary(name, _) => name,
            ColumnSchema::Bytea(name) => name,
        }
    }
}

impl From<&ColumnSchema<'_>> for ColumnType {
    fn from(col: &ColumnSchema) -> Self {
        match col {
            ColumnSchema::Varchar(_, i) => ColumnType::Varchar(*i),
            ColumnSchema::Text(_) => ColumnType::Text,
            ColumnSchema::TimestampTz(_, tu) => ColumnType::TimestampTz(*tu),
            ColumnSchema::Timestamp(_, tu) => ColumnType::Timestamp(*tu),
            ColumnSchema::Uuid(_) => ColumnType::Uuid,
            ColumnSchema::Jsonb(_) => ColumnType::Jsonb,
            ColumnSchema::Numeric(_, p, s) => ColumnType::Numeric(*p, *s),
            ColumnSchema::Real(_) => ColumnType::Real,
            ColumnSchema::Double(_) => ColumnType::Double,
            ColumnSchema::SmallInt(_) => ColumnType::SmallInt,
            ColumnSchema::Integer(_) => ColumnType::Integer,
            ColumnSchema::BigInt(_) => ColumnType::BigInt,
            ColumnSchema::Boolean(_) => ColumnType::Boolean,
            ColumnSchema::Date(_) => ColumnType::Date,
            ColumnSchema::FixedSizeBinary(_, size) => ColumnType::FixedSizeBinary(*size),
            ColumnSchema::Bytea(_) => ColumnType::Bytea,
        }
    }
}

impl<'a> From<&'a ColumnSpec> for ColumnSchema<'a> {
    fn from(spec: &'a ColumnSpec) -> Self {
        match spec {
            ColumnSpec::Varchar { name, length } => ColumnSchema::Varchar(name, *length),
            ColumnSpec::Text { name } => ColumnSchema::Text(name),
            ColumnSpec::Numeric {
                name,
                precision,
                scale,
            } => ColumnSchema::Numeric(name, *precision, *scale),
            ColumnSpec::Uuid { name } => ColumnSchema::Uuid(name),
            ColumnSpec::Timestamp { name, time_unit } => {
                ColumnSchema::Timestamp(name, (*time_unit).into())
            }
            ColumnSpec::TimestampTz { name, time_unit } => {
                ColumnSchema::TimestampTz(name, (*time_unit).into())
            }
            ColumnSpec::Boolean { name } => ColumnSchema::Boolean(name),
            ColumnSpec::Integer { name } => ColumnSchema::Integer(name),
            ColumnSpec::BigInt { name } => ColumnSchema::BigInt(name),
            ColumnSpec::SmallInt { name } => ColumnSchema::SmallInt(name),
            ColumnSpec::Real { name } => ColumnSchema::Real(name),
            ColumnSpec::Double { name } => ColumnSchema::Double(name),
            ColumnSpec::Date { name } => ColumnSchema::Date(name),
            ColumnSpec::Jsonb { name } => ColumnSchema::Jsonb(name),
            ColumnSpec::FixedSizeBinary { name, size } => {
                ColumnSchema::FixedSizeBinary(name, *size)
            }
            ColumnSpec::Bytea { name } => ColumnSchema::Bytea(name),
        }
    }
}

/// Represents a column in a PostgreSQL table.
/// uses types defined here https://www.postgresql.org/docs/current/catalog-pg-attribute.html
/// not_null is ignored because, quoting the docs it is possibley invalid
#[derive(Debug)]
pub struct PostgresColumnRaw {
    column_name: String,
    pg_type: String,
    type_modifier: i32,
}

fn to_time_unit(value: i32) -> Result<TimeUnit, anyhow::Error> {
    // https://www.postgresql.org/docs/17/datatype-datetime.html
    match value {
        6 => Ok(TimeUnit::Microsecond),
        3 => Ok(TimeUnit::Millisecond),
        // -1 is the default so microseconds
        -1 => Ok(TimeUnit::Microsecond),
        _ => Err(anyhow::anyhow!("Unsupported time unit size: {}", value)),
    }
}

impl TryFrom<&Row> for PostgresColumnRaw {
    type Error = anyhow::Error;

    fn try_from(row: &Row) -> Result<Self, Self::Error> {
        let column_name: &str = row.get(0);
        let pg_type: &str = row.get(1);
        let type_modifier: i32 = row.get(2);

        Ok(PostgresColumnRaw {
            column_name: column_name.to_string(),
            pg_type: pg_type.to_string(),
            type_modifier,
        })
    }
}

impl<'a> TryFrom<&'a PostgresColumnRaw> for ColumnSchema<'a> {
    type Error = anyhow::Error;

    fn try_from(raw: &'a PostgresColumnRaw) -> Result<Self, Self::Error> {
        let col_name = raw.column_name.as_str();
        let col = match raw.pg_type.as_str() {
            "bool" => Ok(ColumnSchema::Boolean(col_name)),
            "int2" => Ok(ColumnSchema::SmallInt(col_name)),
            "int4" => Ok(ColumnSchema::Integer(col_name)),
            "int8" => Ok(ColumnSchema::BigInt(col_name)),
            "float4" => Ok(ColumnSchema::Real(col_name)),
            "float8" => Ok(ColumnSchema::Double(col_name)),
            "numeric" => {
                let precision = ((raw.type_modifier - 4) >> 16) & 65535;
                let scale = (raw.type_modifier - 4) & 65535;
                Ok(ColumnSchema::Numeric(col_name, precision, scale))
            }
            "bpchar" => {
                let length = raw.type_modifier - 4;
                // TBD determine if we need a char type
                Ok(ColumnSchema::Varchar(col_name, length))
            }
            "text" => Ok(ColumnSchema::Text(col_name)),
            "varchar" => {
                let length = raw.type_modifier - 4;
                Ok(ColumnSchema::Varchar(col_name, length))
            }
            "json" | "jsonb" | "_text" => Ok(ColumnSchema::Jsonb(col_name)),
            "timestamp" => {
                let time_unit = to_time_unit(raw.type_modifier)?;
                Ok(ColumnSchema::Timestamp(col_name, time_unit))
            }
            "timestamptz" => {
                let time_unit = to_time_unit(raw.type_modifier)?;
                Ok(ColumnSchema::TimestampTz(col_name, time_unit))
            }
            "uuid" => Ok(ColumnSchema::Uuid(col_name)),
            _ => Err(anyhow::anyhow!("Unsupported type: {}", raw.pg_type)),
        };
        col
    }
}

pub async fn query_column(
    conn: &Client,
    table_name: String,
) -> Result<Vec<PostgresColumnRaw>, anyhow::Error> {
    let query = r#"
        SELECT
            a.attname AS column_name,
            t.typname AS pg_type,  -- Raw PG type name like 'varchar', 'timestamptz'
            a.atttypmod AS type_modifier,  -- Type modifier (length info)
            a.attnum AS att_num
           FROM pg_attribute a
        JOIN pg_type t ON a.atttypid = t.oid
        WHERE a.attrelid = $1::text::regclass
          AND a.attnum > 0
          AND NOT a.attisdropped
        ORDER BY a.attnum;
    "#;

    let column_result = conn.query(query, &[&table_name]).await?;
    column_result
        .into_iter()
        .map(|row| PostgresColumnRaw::try_from(&row))
        .collect::<Result<Vec<PostgresColumnRaw>, anyhow::Error>>()
}

pub async fn query_column_safe(conn: &Client, table_name: String) -> Vec<PostgresColumnRaw> {
    let cols = query_column(conn, table_name).await;
    match cols {
        Ok(cols) => cols,
        Err(_) => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use ldrs_postgres::create_connection;

    use super::*;

    #[tokio::test]
    async fn test_query_column() {
        let pg_url = "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable";
        let conn = create_connection(pg_url).await.unwrap();
        let table_name = "test_schema.strings";
        let columns = query_column(&conn, table_name.to_string()).await.unwrap();
        let col_schema = columns
            .iter()
            .map(|col| ColumnSchema::try_from(col))
            .collect::<Result<Vec<ColumnSchema>, anyhow::Error>>()
            .unwrap();
        assert!(col_schema.len() == 6);
        assert!(col_schema[0] == ColumnSchema::Varchar("char_value", 10));
        assert!(col_schema[1] == ColumnSchema::Varchar("varchar_value", 10));
        assert!(col_schema[2] == ColumnSchema::Text("text_value"));
        assert!(col_schema[3] == ColumnSchema::Jsonb("json_value"));
        assert!(col_schema[4] == ColumnSchema::Jsonb("jsonb_value"));
        assert!(col_schema[5] == ColumnSchema::Jsonb("array_value"));

        // query for numbers table
        let table_name = "test_schema.numbers";
        let columns = query_column(&conn, table_name.to_string()).await.unwrap();
        let col_schema = columns
            .iter()
            .map(|col| ColumnSchema::try_from(col))
            .collect::<Result<Vec<ColumnSchema>, anyhow::Error>>()
            .unwrap();
        assert!(col_schema.len() == 6);
        assert!(col_schema[0] == ColumnSchema::SmallInt("smallint_value"));
        assert!(col_schema[1] == ColumnSchema::Integer("integer_value"));
        assert!(col_schema[2] == ColumnSchema::BigInt("bigint_value"));
        assert!(col_schema[3] == ColumnSchema::Numeric("decimal_value", 38, 15));
        assert!(col_schema[4] == ColumnSchema::Double("double_value"));
        assert!(col_schema[5] == ColumnSchema::Real("float_value"));

        // query for the users table
        let table_name = "test_schema.users";
        let columns = query_column(&conn, table_name.to_string()).await.unwrap();
        let col_schema = columns
            .iter()
            .map(|col| ColumnSchema::try_from(col))
            .collect::<Result<Vec<ColumnSchema>, anyhow::Error>>()
            .unwrap();
        assert!(col_schema.len() == 6);
        assert!(col_schema[0] == ColumnSchema::Varchar("name", 100));
        assert!(col_schema[1] == ColumnSchema::Timestamp("created", TimeUnit::Microsecond));
        assert!(col_schema[2] == ColumnSchema::TimestampTz("createdz", TimeUnit::Microsecond));
        assert!(col_schema[3] == ColumnSchema::Uuid("unique_id"));
        assert!(col_schema[4] == ColumnSchema::Uuid("nullable_id"));
        assert!(col_schema[5] == ColumnSchema::Boolean("active"));
    }
}
