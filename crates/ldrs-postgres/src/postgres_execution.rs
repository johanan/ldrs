use crate::columns::ColumnType;
use anyhow::Context;
use bytes::{BufMut, BytesMut};
use postgres_types::{Format, IsNull, ToSql, Type, to_sql_checked};
use tokio_postgres::Client;

pub fn column_ddl(name: &str, column_type: &ColumnType) -> String {
    match column_type {
        ColumnType::SmallInt => format!("{} smallint", name),
        ColumnType::BigInt => format!("{} bigint", name),
        ColumnType::Boolean => format!("{} boolean", name),
        ColumnType::Double => format!("{} double precision", name),
        ColumnType::Integer => format!("{} integer", name),
        ColumnType::Jsonb => format!("{} jsonb", name),
        ColumnType::Numeric(precision, scale) => {
            format!("{} numeric({}, {})", name, precision, scale)
        }
        ColumnType::Timestamp(_) => format!("{} timestamp", name),
        ColumnType::TimestampTz(_) => format!("{} timestamptz", name),
        ColumnType::Date => format!("{} date", name),
        ColumnType::Real => format!("{} real", name),
        ColumnType::Text => format!("{} text", name),
        ColumnType::Uuid => format!("{} uuid", name),
        ColumnType::Varchar(length) => format!("{} varchar({})", name, length),
        ColumnType::Bytea | ColumnType::FixedSizeBinary(_) => format!("{} bytea", name),
    }
}

pub async fn execute_sql(client: &Client, sql: &str) -> Result<(), anyhow::Error> {
    client.batch_execute(sql).await?;
    Ok(())
}

pub async fn execute_prepared_stmt(
    client: &Client,
    sql: &str,
    params: &[(String, String)],
    cols: &[(String, ColumnType)],
) -> Result<(), anyhow::Error> {
    // Type each bind from the target columns by name. The table's columns are the resolved
    // schema, so a bound key is present by definition. A type with no typed arm, or an unmatched
    // name, goes to the server as text and is parsed as the column's type there.
    let param_types = params
        .iter()
        .map(|(name, value)| {
            let ty = cols
                .iter()
                .find(|(col, _)| col.eq_ignore_ascii_case(name))
                .map(|(_, ty)| ty);
            (value, ty)
        })
        .collect::<Vec<_>>();

    let param_values = param_types
        .iter()
        .map(param_tosql)
        .collect::<Result<Vec<_>, anyhow::Error>>()?;
    let param_refs = param_values
        .iter()
        .map(|v| v.as_ref() as &(dyn ToSql + Sync))
        .collect::<Vec<_>>();
    client
        .execute(sql, &param_refs)
        .await
        .with_context(|| "Failed to execute PostgreSQL prepared statement")?;
    Ok(())
}

pub async fn execute_create_table(
    client: &Client,
    table: &str,
    columns: &[(String, ColumnType)],
) -> Result<(), anyhow::Error> {
    let col_ddl = columns
        .iter()
        .map(|(name, column_type)| column_ddl(name, column_type))
        .collect::<Vec<String>>();
    let mut ddl = format!("CREATE TABLE if not exists {} (", table);
    let fields_ddl = col_ddl.join(", ");
    ddl.push_str(&fields_ddl);
    ddl.push_str(");");
    client.batch_execute(&ddl).await?;
    Ok(())
}

pub async fn execute_create_unlogged_table(
    client: &Client,
    table: &str,
    columns: &[(String, ColumnType)],
) -> Result<(), anyhow::Error> {
    let col_ddl = columns
        .iter()
        .map(|(name, column_type)| column_ddl(name, column_type))
        .collect::<Vec<String>>();
    let mut ddl = format!("CREATE UNLOGGED TABLE {} (", table);
    let fields_ddl = col_ddl.join(", ");
    ddl.push_str(&fields_ddl);
    ddl.push_str(");");
    client.batch_execute(&ddl).await?;
    Ok(())
}

pub async fn execute_insert_select(
    client: &Client,
    source: &str,
    target: &str,
    columns: &[(String, ColumnType)],
) -> Result<(), anyhow::Error> {
    let cols = columns
        .iter()
        .map(|(name, _)| name.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    let insert = format!(
        "INSERT INTO {} ({}) SELECT {} FROM {}",
        target, cols, cols, source
    );
    client.batch_execute(&insert).await?;
    Ok(())
}

pub async fn execute_merge(
    client: &Client,
    source: &str,
    target: &str,
    keys: &[String],
    columns: &[(String, ColumnType)],
) -> Result<(), anyhow::Error> {
    let on = keys
        .iter()
        .map(|key| format!("target.{} = source.{}", key, key))
        .collect::<Vec<_>>()
        .join(" and ");
    let update = columns
        .iter()
        .map(|(name, _)| format!("{} = source.{}", name, name))
        .collect::<Vec<_>>()
        .join(", ");
    let insert = columns
        .iter()
        .map(|(name, _)| name.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    let insert_values = columns
        .iter()
        .map(|(name, _)| format!("source.{}", name))
        .collect::<Vec<_>>()
        .join(", ");
    let merge_sql = format!(
        r#"
        MERGE INTO {} target
        USING {} as source
        ON {}
        WHEN MATCHED THEN UPDATE SET {}
        WHEN NOT MATCHED THEN INSERT ({}) VALUES ({});
    "#,
        target, source, on, update, insert, insert_values
    );
    client.batch_execute(&merge_sql).await?;
    Ok(())
}

fn param_tosql<'a>(
    param: &'a (&'a String, Option<&ColumnType>),
) -> Result<Box<dyn ToSql + Sync + Send + 'a>, anyhow::Error> {
    match param {
        (value, Some(ct)) => match ct {
            ColumnType::SmallInt => value
                .parse::<i16>()
                .map(|v| Box::new(v) as Box<dyn ToSql + Sync + Send>)
                .map_err(|e| anyhow::anyhow!("Failed to parse SmallInt: {}", e)),
            ColumnType::BigInt => value
                .parse::<i64>()
                .map(|v| Box::new(v) as Box<dyn ToSql + Sync + Send>)
                .map_err(|e| anyhow::anyhow!("Failed to parse BigInt: {}", e)),
            ColumnType::Integer => value
                .parse::<i32>()
                .map(|v| Box::new(v) as Box<dyn ToSql + Sync + Send>)
                .map_err(|e| anyhow::anyhow!("Failed to parse Int: {}", e)),
            ColumnType::Double => value
                .parse::<f64>()
                .map(|v| Box::new(v) as Box<dyn ToSql + Sync + Send>)
                .map_err(|e| anyhow::anyhow!("Failed to parse Float: {}", e)),
            ColumnType::Boolean => value
                .parse::<bool>()
                .map(|v| Box::new(v) as Box<dyn ToSql + Sync + Send>)
                .map_err(|e| anyhow::anyhow!("Failed to parse Boolean: {}", e)),
            ColumnType::TimestampTz(_) => value
                .parse::<chrono::DateTime<chrono::Utc>>()
                .map(|v| Box::new(v) as Box<dyn ToSql + Sync + Send>)
                .map_err(|e| anyhow::anyhow!("Failed to parse TimestampTz: {}", e)),
            ColumnType::Timestamp(_) => value
                .parse::<chrono::NaiveDateTime>()
                .map(|v| Box::new(v) as Box<dyn ToSql + Sync + Send>)
                .map_err(|e| anyhow::anyhow!("Failed to parse Timestamp: {}", e)),
            ColumnType::Uuid => value
                .parse::<uuid::Uuid>()
                .map(|v| Box::new(v) as Box<dyn ToSql + Sync + Send>)
                .map_err(|e| anyhow::anyhow!("Failed to parse Uuid: {}", e)),
            _ => Ok(Box::new(PgText(value))),
        },
        (value, None) => Ok(Box::new(PgText(value))),
    }
}

/// A bind sent in Postgres text format, so the server parses it with the column type's own input
/// function instead of requiring that type's binary encoding.
#[derive(Debug)]
struct PgText<'a>(&'a str);

impl ToSql for PgText<'_> {
    fn to_sql(
        &self,
        _ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        out.put_slice(self.0.as_bytes());
        Ok(IsNull::No)
    }

    fn accepts(_ty: &Type) -> bool {
        true
    }

    fn encode_format(&self, _ty: &Type) -> Format {
        Format::Text
    }

    to_sql_checked!();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn column_types_render_their_ddl() {
        let cases = [
            (ColumnType::SmallInt, "smallint"),
            (ColumnType::BigInt, "bigint"),
            (ColumnType::Boolean, "boolean"),
            (ColumnType::Double, "double precision"),
            (ColumnType::Integer, "integer"),
            (ColumnType::Jsonb, "jsonb"),
            (ColumnType::Numeric(10, 2), "numeric(10, 2)"),
            (
                ColumnType::Timestamp(arrow_schema::TimeUnit::Millisecond),
                "timestamp",
            ),
            (
                ColumnType::TimestampTz(arrow_schema::TimeUnit::Microsecond),
                "timestamptz",
            ),
            (ColumnType::Date, "date"),
            (ColumnType::Real, "real"),
            (ColumnType::Text, "text"),
            (ColumnType::Uuid, "uuid"),
            (ColumnType::Varchar(100), "varchar(100)"),
            (ColumnType::Bytea, "bytea"),
            (ColumnType::FixedSizeBinary(16), "bytea"),
        ];
        for (column_type, ddl) in cases {
            assert_eq!(column_ddl("c", &column_type), format!("c {ddl}"));
        }
    }
}
