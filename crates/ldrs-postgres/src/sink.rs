use std::pin::Pin;

use anyhow::Context;
use arrow_array::RecordBatch;
use arrow_schema::Field;
use deadpool_postgres::Object;
use futures::future::{join_all, try_join_all};
use ldrs_arrow::TypedColumnAccessor;
use tokio_postgres::Client;
use tokio_postgres::binary_copy::BinaryCopyInWriter;

use crate::columns::{ColumnType, column_type, pg_type};
use crate::execute_insert_select;
use crate::extracted_values::{ColumnConverter, ExtractedValue};
use crate::postgres_execution::{
    execute_create_table, execute_create_unlogged_table, execute_merge, execute_prepared_stmt,
    execute_sql,
};

/// Binary `COPY IN` stream.
pub struct PgCopySink {
    writer: Pin<Box<BinaryCopyInWriter>>,
    final_cols: Vec<ColumnType>,
}

impl PgCopySink {
    pub async fn open(
        conn: &Client,
        load_table: &str,
        final_cols: Vec<ColumnType>,
    ) -> Result<Self, anyhow::Error> {
        let pg_types = final_cols.iter().map(pg_type).collect::<Vec<_>>();
        let binary_ddl = format!("COPY {} FROM STDIN WITH (FORMAT BINARY)", load_table);
        let sink = conn
            .copy_in(&binary_ddl)
            .await
            .with_context(|| "Could not create binary copy")?;
        let writer = Box::pin(BinaryCopyInWriter::new(sink, &pg_types));

        Ok(PgCopySink { writer, final_cols })
    }

    pub async fn write_batch(&mut self, batch: &RecordBatch) -> Result<(), anyhow::Error> {
        if batch.num_rows() == 0 {
            return Ok(());
        }

        let accessors: Vec<TypedColumnAccessor> = batch
            .columns()
            .iter()
            .map(TypedColumnAccessor::new)
            .collect();
        let converters = accessors
            .iter()
            .zip(self.final_cols.iter())
            .map(|(accessor, col)| ColumnConverter::new(accessor, col))
            .collect::<Result<Vec<_>, _>>()?;

        let mut row_buffer = Vec::<ExtractedValue>::with_capacity(batch.num_columns());
        for row_idx in 0..batch.num_rows() {
            row_buffer.clear();
            for converter in converters.iter() {
                row_buffer.push(converter.extract_value(row_idx));
            }
            self.writer
                .as_mut()
                .write_raw(&row_buffer)
                .await
                .with_context(|| "Failed to write row to PostgreSQL")?;
        }
        Ok(())
    }

    pub async fn finish(self) -> Result<(), anyhow::Error> {
        let PgCopySink { mut writer, .. } = self;
        writer
            .as_mut()
            .finish()
            .await
            .with_context(|| "Could not finish copy")?;
        Ok(())
    }
}

/// Resolved command: rendered SQL and bound params.
#[derive(Debug, Clone)]
pub enum Command {
    Sql(String),
    Prepared {
        stmt: String,
        /// `(column, value)` per bind, in `$n` order.
        params: Vec<(String, String)>,
    },
    CreateTable(String),
    CreateUnloggedTable(String),
    Merge {
        target: String,
        source: String,
        keys: Vec<String>,
    },
    InsertSelect {
        target: String,
        source: String,
    },
}

/// Resolved Postgres load.
#[derive(Debug, Clone)]
pub struct PgLoad {
    pub role: Option<String>,
    pub prepare: Vec<Command>,
    pub load_table: String,
    pub publish: Vec<Command>,
    pub columns: Vec<Field>,
}

/// `BEGIN` and set the role.
async fn start_txn(conn: &Client, role: Option<&str>) -> Result<(), anyhow::Error> {
    conn.batch_execute("BEGIN").await?;
    if let Some(role) = role {
        anyhow::ensure!(
            !role.contains('"'),
            "Role name cannot contain double quotes: {}",
            role
        );
        conn.execute(&format!(r#"SET LOCAL ROLE "{}""#, role), &[])
            .await?;
    }
    Ok(())
}

/// Run commands in order, stopping at the first error.
async fn run_commands(
    conn: &Client,
    commands: &[Command],
    cols: &[(String, ColumnType)],
) -> Result<(), anyhow::Error> {
    for cmd in commands {
        match cmd {
            Command::Sql(sql) => execute_sql(conn, sql).await?,
            Command::Prepared { stmt, params } => {
                execute_prepared_stmt(conn, stmt, params, cols).await?
            }
            Command::CreateTable(table) => execute_create_table(conn, table, cols).await?,
            Command::CreateUnloggedTable(table) => {
                execute_create_unlogged_table(conn, table, cols).await?
            }
            Command::Merge {
                target,
                source,
                keys,
            } => execute_merge(conn, source, target, keys, cols).await?,
            Command::InsertSelect { target, source } => {
                execute_insert_select(conn, source, target, cols).await?
            }
        }
    }
    Ok(())
}

/// Run commands in their own transaction.
async fn in_txn(
    conn: &Client,
    role: Option<&str>,
    commands: &[Command],
    cols: &[(String, ColumnType)],
) -> Result<(), anyhow::Error> {
    let ran = async {
        start_txn(conn, role).await?;
        run_commands(conn, commands, cols).await
    }
    .await;
    match ran {
        Ok(()) => {
            conn.batch_execute("COMMIT").await?;
            Ok(())
        }
        Err(e) => {
            let _ = conn.batch_execute("ROLLBACK").await;
            Err(e)
        }
    }
}

/// Drop the staging table; failures are logged.
async fn drop_staging(conn: &Client, role: Option<&str>, load_table: &str) {
    let drop = [Command::Sql(format!("DROP TABLE IF EXISTS {load_table}"))];
    if let Err(e) = in_txn(conn, role, &drop, &[]).await {
        tracing::warn!("could not drop staging table '{load_table}': {e:#}");
    }
}

/// Postgres sink: prepare, load over N streams, publish, drop staging.
pub struct PgSink {
    conns: Vec<Object>,
    copies: Vec<PgCopySink>,
    role: Option<String>,
    load_table: String,
    publish: Vec<Command>,
    cols: Vec<(String, ColumnType)>,
}

impl PgSink {
    /// Run prepare, then open one COPY into staging per connection.
    pub async fn open(conns: Vec<Object>, load: PgLoad) -> Result<Self, anyhow::Error> {
        let PgLoad {
            role,
            prepare,
            load_table,
            publish,
            columns,
        } = load;
        anyhow::ensure!(!conns.is_empty(), "a Postgres load needs a connection");
        let cols = columns
            .iter()
            .map(|field| Ok((field.name().clone(), column_type(field)?)))
            .collect::<Result<Vec<_>, anyhow::Error>>()?;
        in_txn(&conns[0], role.as_deref(), &prepare, &cols).await?;

        let mut copies = Vec::with_capacity(conns.len());
        for conn in &conns {
            let opened = async {
                start_txn(conn, role.as_deref()).await?;
                let types = cols.iter().map(|(_, ty)| ty.clone()).collect();
                PgCopySink::open(conn, &load_table, types).await
            }
            .await;
            match opened {
                Ok(copy) => copies.push(copy),
                Err(e) => {
                    drop(copies);
                    for conn in &conns {
                        let _ = conn.batch_execute("ROLLBACK").await;
                    }
                    drop_staging(&conns[0], role.as_deref(), &load_table).await;
                    return Err(e);
                }
            }
        }
        Ok(PgSink {
            conns,
            copies,
            role,
            load_table,
            publish,
            cols,
        })
    }

    /// Split the batch into one contiguous slice per stream.
    pub async fn write_batch(&mut self, batch: &RecordBatch) -> Result<(), anyhow::Error> {
        let rows = batch.num_rows();
        let per = rows.div_ceil(self.copies.len());
        let writes = self.copies.iter_mut().enumerate().map(|(i, copy)| {
            let offset = (i * per).min(rows);
            let slice = batch.slice(offset, per.min(rows - offset));
            async move { copy.write_batch(&slice).await }
        });
        try_join_all(writes).await?;
        Ok(())
    }

    /// Finish every stream, publish if all committed, drop staging.
    pub async fn commit(self) -> Result<(), anyhow::Error> {
        let PgSink {
            conns,
            copies,
            role,
            load_table,
            publish,
            cols,
            ..
        } = self;
        let finished = join_all(conns.iter().zip(copies).map(|(conn, copy)| async move {
            let loaded = async {
                copy.finish().await?;
                conn.batch_execute("COMMIT").await?;
                Ok::<(), anyhow::Error>(())
            }
            .await;
            if loaded.is_err() {
                let _ = conn.batch_execute("ROLLBACK").await;
            }
            loaded
        }))
        .await;
        let published = match finished.into_iter().collect::<Result<(), _>>() {
            Ok(()) => in_txn(&conns[0], role.as_deref(), &publish, &cols).await,
            Err(e) => Err(e),
        };
        drop_staging(&conns[0], role.as_deref(), &load_table).await;
        published
    }

    /// Cancel every stream and drop staging.
    pub async fn rollback(self) {
        let PgSink {
            conns,
            copies,
            role,
            load_table,
            ..
        } = self;
        // CopyFail before ROLLBACK
        drop(copies);
        for conn in &conns {
            let _ = conn.batch_execute("ROLLBACK").await;
        }
        drop_staging(&conns[0], role.as_deref(), &load_table).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pg_copy_sink_is_send() {
        // Spawnable for parallel COPY
        fn assert_send<T: Send + 'static>() {}
        assert_send::<PgCopySink>();
    }
}
