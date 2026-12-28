//! The execution side of a task: build sinks from resolved destination specs (computing the
//! schema-derived target columns and cast), and the shared pg pool map they draw connections from.

use std::collections::HashMap;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;

use crate::phase::Committed;
use crate::plan::{DeltaMode, DestSpec};
use crate::sink::{
    ArrowStdoutSink, BatchTransform, Sink, Transforms, abort_all, drive, finish_all,
};
use crate::source::{SrcStream, reap_source};
use arrow_schema::{
    DECIMAL128_MAX_PRECISION, DataType, Field, Schema, SchemaRef, TimeUnit as ArrowTimeUnit,
};
use deadpool_postgres::Pool;
use futures::{StreamExt, stream};
use ldrs_arrow::{build_arrow_transform_strategy, default_target};
use ldrs_delta::{DeltaMergeSink, DeltaOverwriteSink, OperationConfig, ensure_table};
use ldrs_parquet::{ParquetSink, default_writer_props, with_bloom_filters};
use ldrs_postgres::{PgLoad, PgSink, build_pg_pool, pg_target};

/// An opened source and its destinations resolved against the source schema.
pub struct Task {
    source: SrcStream,
    dests: Vec<ResolvedDest>,
    transforms: Transforms,
}

impl Task {
    /// Resolve the destinations against the source schema. Settles the source on failure.
    pub async fn resolve(source: SrcStream, dests: Vec<DestSpec>) -> Result<Task, anyhow::Error> {
        match resolve_dests(dests, &source.schema) {
            Ok((dests, per_dest)) => {
                let transforms = match dests.len() == 1 || transform_is_shared(&dests) {
                    true => Transforms::Shared(per_dest.into_iter().next().flatten()),
                    false => Transforms::PerDest(per_dest),
                };
                Ok(Task {
                    source,
                    dests,
                    transforms,
                })
            }
            Err(e) => {
                source.settle().await.ok();
                Err(e)
            }
        }
    }
}

/// Run one task: build the sinks, drive the stream into them, settle the source, and finish.
/// Returns the rows streamed and each destination's sink result, in destination order. Errors on a
/// stream, settlement, or sink-build failure, or when `cancel` is set before the stream ends.
pub async fn run_task(
    cloud_io_rt: &tokio::runtime::Handle,
    pg_pools: &HashMap<String, Pool>,
    task: Task,
    cancel: &AtomicBool,
) -> Result<(u64, Vec<Result<Committed, anyhow::Error>>), anyhow::Error> {
    let Task {
        source,
        dests,
        transforms,
    } = task;
    let mut sinks = match build_sinks(dests, pg_pools, cloud_io_rt).await {
        Ok(sinks) => sinks,
        Err(e) => {
            source.settle().await.ok();
            return Err(e);
        }
    };
    let SrcStream {
        stream_type,
        cleanup_handle,
        ..
    } = source;
    let mut inner = stream_type;
    let stream = stream::poll_fn(move |cx| match cancel.load(Ordering::Relaxed) {
        true => Poll::Ready(Some(Err(anyhow::anyhow!("load cancelled")))),
        false => inner.poll_next_unpin(cx),
    });
    match drive(stream, &mut sinks, &transforms).await {
        Ok(rows) => {
            // Settle the source before committing. A spawned source that dies mid-stream leaves a
            // truncated but error-free batch stream, so its exit status is the only integrity
            // signal; check it before finish_all so partial data is never committed.
            if let Err(src_err) = reap_source(cleanup_handle).await {
                abort_all(sinks).await;
                return Err(src_err);
            }
            Ok((rows, finish_all(sinks, rows).await))
        }
        Err(e) => {
            abort_all(sinks).await;
            // A source failure is usually the cause.
            match reap_source(cleanup_handle).await {
                Ok(()) => Err(e),
                Err(source_err) => Err(e.context(format!("source failed: {source_err:#}"))),
            }
        }
    }
}

/// What a destination resolved to against the source schema
struct ResolvedDest {
    spec: DestSpec,
    targets: Vec<Field>,
    out_schema: SchemaRef,
}

/// Resolve every destination against the source schema
fn resolve_dests(
    dests: Vec<DestSpec>,
    schema: &SchemaRef,
) -> Result<(Vec<ResolvedDest>, Vec<Option<BatchTransform>>), anyhow::Error> {
    dests
        .into_iter()
        .map(|dest| resolve_dest(dest, schema))
        .collect::<Result<Vec<_>, _>>()
        .map(|pairs| pairs.into_iter().unzip())
}

/// The fields a destination writes, given the source schema.
pub fn target_fields(dest: &DestSpec, schema: &Schema) -> Result<Vec<Field>, anyhow::Error> {
    let targets =
        schema
            .fields()
            .iter()
            .map(|source| match declared_column(dest.columns(), source) {
                Some(declared) => declared.clone().with_name(source.name()),
                None => default_target(source),
            });
    match dest {
        DestSpec::Pg(_) => targets.map(pg_target).collect(),
        DestSpec::Pq(_) => Ok(targets.map(seconds_as_millis).collect()),
        DestSpec::Delta(delta) => {
            let targets = targets.collect::<Vec<_>>();
            if !delta.truncate_timestamps {
                refuse_nanos(&targets)?;
            }
            targets
                .into_iter()
                .map(timestamp_as_micros)
                .map(delta_decimal)
                .collect()
        }
        DestSpec::Arrow(_) => Ok(targets.collect()),
    }
}

fn resolve_dest(
    dest: DestSpec,
    schema: &SchemaRef,
) -> Result<(ResolvedDest, Option<BatchTransform>), anyhow::Error> {
    let targets = target_fields(&dest, schema)?;
    let (out_schema, transform) = resolve_transform(&targets, schema)?;
    Ok((
        ResolvedDest {
            spec: dest,
            targets,
            out_schema,
        },
        transform,
    ))
}

/// Whether every destination resolved to the same output schema
fn transform_is_shared(resolved: &[ResolvedDest]) -> bool {
    resolved.len() > 1
        && resolved
            .windows(2)
            .all(|w| w[0].out_schema == w[1].out_schema)
}

/// Construct one sink per resolved destination
async fn build_sinks(
    resolved: Vec<ResolvedDest>,
    pg_pools: &HashMap<String, Pool>,
    cloud_io: &tokio::runtime::Handle,
) -> Result<Vec<Sink>, anyhow::Error> {
    let mut built = Vec::with_capacity(resolved.len());
    for dest in resolved {
        match build_sink(dest, pg_pools, cloud_io).await {
            Ok(sink) => built.push(sink),
            Err(e) => {
                abort_all(built).await;
                return Err(e);
            }
        }
    }
    Ok(built)
}

/// Open the stores, create the table, and construct the writer.
async fn build_sink(
    resolved: ResolvedDest,
    pg_pools: &HashMap<String, Pool>,
    cloud_io: &tokio::runtime::Handle,
) -> Result<Sink, anyhow::Error> {
    let ResolvedDest {
        spec,
        targets,
        out_schema,
    } = resolved;
    match spec {
        DestSpec::Pg(pg) => {
            // PG keeps the target fields for COPY encoding; the cast runs in the executor.
            let load = PgLoad {
                role: pg.role,
                prepare: pg.prepare,
                load_table: pg.load_table,
                publish: pg.publish,
                columns: targets,
            };
            let pool = pool_for(pg_pools, &pg.conn_url, pg.connections.get().into())?;
            let mut conns = Vec::with_capacity(pg.connections.get().into());
            for _ in 0..pg.connections.get() {
                conns.push(pool.get().await?);
            }
            let sink = PgSink::open(conns, load).await?;
            Ok(Sink::Pg(sink))
        }
        DestSpec::Pq(pq) => {
            let props = with_bloom_filters(default_writer_props(), pq.bloom_filters);
            let sink = ParquetSink::new(
                &pq.url,
                out_schema,
                pq.max_rows,
                pq.max_bytes,
                pq.namer,
                Some(props),
            )?;
            Ok(Sink::Pq(sink, pq.url))
        }
        DestSpec::Delta(delta) => {
            let table_config = OperationConfig::new(&delta.engine_info);
            // each sink is constructed first so it rejects its config before the table is created
            let sink = match delta.mode {
                DeltaMode::Overwrite {
                    max_rows,
                    max_bytes,
                } => {
                    let sink = DeltaOverwriteSink::new(
                        &delta.table_path,
                        out_schema.clone(),
                        max_rows,
                        max_bytes,
                        &table_config,
                        cloud_io,
                    )?;
                    ensure_table(&delta.table_path, &out_schema, &table_config).await?;
                    Sink::DeltaOverwrite(sink)
                }
                DeltaMode::Merge(merge_config) => {
                    let sink = DeltaMergeSink::new(
                        &delta.table_path,
                        out_schema.clone(),
                        merge_config,
                        &table_config,
                        cloud_io,
                    )?;
                    ensure_table(&delta.table_path, &out_schema, &table_config).await?;
                    Sink::DeltaMerge(sink)
                }
            };
            Ok(sink)
        }
        DestSpec::Arrow(arrow) => {
            let _ = arrow;
            let sink = ArrowStdoutSink::new(io::stdout(), out_schema)?;
            Ok(Sink::Arrow(sink))
        }
    }
}

/// The config entry declared for `source`, matched by name ignoring case.
fn declared_column<'a>(columns: &'a [Field], source: &Field) -> Option<&'a Field> {
    columns
        .iter()
        .find(|column| column.name().eq_ignore_ascii_case(source.name()))
}

/// Parquet has no second unit, so a second-precision timestamp writes as a bare `INT64`.
fn seconds_as_millis(target: Field) -> Field {
    let data_type = match target.data_type() {
        DataType::Timestamp(ArrowTimeUnit::Second, tz) => {
            DataType::Timestamp(ArrowTimeUnit::Millisecond, tz.clone())
        }
        _ => return target,
    };
    target.with_data_type(data_type)
}

/// Delta stores microseconds; truncating nanoseconds is opt-in.
fn refuse_nanos(targets: &[Field]) -> Result<(), anyhow::Error> {
    match targets.iter().find(|target| {
        matches!(
            target.data_type(),
            DataType::Timestamp(ArrowTimeUnit::Nanosecond, _)
        )
    }) {
        Some(target) => anyhow::bail!(
            "column '{}' is a nanosecond timestamp and delta stores microseconds; set 'truncate_timestamps: true' on the destination to truncate",
            target.name()
        ),
        None => Ok(()),
    }
}

/// Delta stores timestamps at microsecond precision.
fn timestamp_as_micros(target: Field) -> Field {
    let data_type = match target.data_type() {
        DataType::Timestamp(_, tz) => DataType::Timestamp(ArrowTimeUnit::Microsecond, tz.clone()),
        _ => return target,
    };
    target.with_data_type(data_type)
}

/// Delta decimals are Decimal128; a Decimal256 that fits narrows, wider is refused.
fn delta_decimal(target: Field) -> Result<Field, anyhow::Error> {
    match target.data_type() {
        DataType::Decimal256(precision, scale) if *precision <= DECIMAL128_MAX_PRECISION => {
            let data_type = DataType::Decimal128(*precision, *scale);
            Ok(target.with_data_type(data_type))
        }
        DataType::Decimal256(..) => anyhow::bail!(
            "column '{}' is '{}' and delta supports decimals up to precision {DECIMAL128_MAX_PRECISION}",
            target.name(),
            target.data_type()
        ),
        _ => Ok(target),
    }
}

/// The output schema and the transform the executor will run from the source schema to
/// `targets` (`None` when no column is cast).
fn resolve_transform(
    targets: &[Field],
    schema: &SchemaRef,
) -> Result<(SchemaRef, Option<BatchTransform>), anyhow::Error> {
    let strategies = schema
        .fields()
        .iter()
        .zip(targets)
        .map(|(source, target)| build_arrow_transform_strategy(source, target))
        .collect::<Result<Vec<_>, _>>()?;
    let out_schema = Arc::new(Schema::new_with_metadata(
        targets.to_vec(),
        schema.metadata().clone(),
    ));
    let transform = strategies
        .iter()
        .any(Option::is_some)
        .then(|| (strategies, out_schema.clone()));
    Ok((out_schema, transform))
}

/// Build one lazy pool per distinct connection URL. `build_pg_pool` opens no connections, so a URL
/// no task ends up using costs only a few structs; connections materialize at first checkout and
/// stay warm across tasks. Duplicate URLs collapse to one pool.
pub fn build_pools(
    urls: &[String],
    max_size: usize,
) -> Result<HashMap<String, Pool>, anyhow::Error> {
    let mut pools = HashMap::new();
    for url in urls {
        if !pools.contains_key(url) {
            pools.insert(url.clone(), build_pg_pool(url, max_size)?);
        }
    }
    Ok(pools)
}

/// Return the pool for `url`. A hit clones the shared, warm pool; a miss builds a task-local pool
fn pool_for(
    pools: &HashMap<String, Pool>,
    url: &str,
    max_size: usize,
) -> Result<Pool, anyhow::Error> {
    match pools.get(url) {
        Some(pool) => Ok(pool.clone()),
        None => build_pg_pool(url, max_size),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use arrow_schema::Field;

    /// Compile-time check that the `run_task` future is `Send`.
    #[allow(dead_code)]
    fn run_task_is_send(
        rt: &tokio::runtime::Handle,
        pools: &HashMap<String, Pool>,
        task: Task,
        cancel: &AtomicBool,
    ) {
        fn assert_send<T: Send>(_: T) {}
        assert_send(run_task(rt, pools, task, cancel));
    }

    fn schema_of(unit: ArrowTimeUnit, tz: Option<&str>) -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, true),
            Field::new("ts", DataType::Timestamp(unit, tz.map(Into::into)), true),
        ]))
    }

    fn ts(unit: ArrowTimeUnit, tz: Option<&str>) -> Field {
        Field::new("ts", DataType::Timestamp(unit, tz.map(Into::into)), true)
    }

    fn timestamp(unit: ArrowTimeUnit, tz: Option<&str>) -> DataType {
        DataType::Timestamp(unit, tz.map(Into::into))
    }

    #[test]
    fn millis_widen_to_micros() {
        let target = timestamp_as_micros(ts(ArrowTimeUnit::Millisecond, None));
        assert_eq!(
            target.data_type(),
            &timestamp(ArrowTimeUnit::Microsecond, None)
        );
    }

    #[test]
    fn seconds_widen_to_micros() {
        let target = timestamp_as_micros(ts(ArrowTimeUnit::Second, None));
        assert_eq!(
            target.data_type(),
            &timestamp(ArrowTimeUnit::Microsecond, None)
        );
    }

    /// A tz-carrying column has to stay tz-carrying, or the delta type flips to timestamp_ntz.
    #[test]
    fn a_zoned_timestamp_stays_zoned() {
        let target = timestamp_as_micros(ts(ArrowTimeUnit::Millisecond, Some("UTC")));
        assert_eq!(
            target.data_type(),
            &timestamp(ArrowTimeUnit::Microsecond, Some("UTC"))
        );
    }

    #[test]
    fn nanos_are_refused() {
        let err = refuse_nanos(&[ts(ArrowTimeUnit::Nanosecond, None)])
            .unwrap_err()
            .to_string();
        assert!(err.contains("'ts'"), "{err}");
        assert!(err.contains("truncate_timestamps"), "{err}");
    }

    #[test]
    fn nanos_truncate_to_micros() {
        let target = timestamp_as_micros(ts(ArrowTimeUnit::Nanosecond, None));
        assert_eq!(
            target.data_type(),
            &timestamp(ArrowTimeUnit::Microsecond, None)
        );
    }

    #[test]
    fn delta_narrows_a_decimal256_that_fits() {
        let target = delta_decimal(Field::new("d", DataType::Decimal256(38, 2), true)).unwrap();
        assert_eq!(target.data_type(), &DataType::Decimal128(38, 2));
    }

    #[test]
    fn delta_refuses_a_wider_decimal256() {
        let err = delta_decimal(Field::new("d", DataType::Decimal256(50, 2), true))
            .unwrap_err()
            .to_string();
        assert!(err.contains("'d'"), "{err}");
    }

    #[test]
    fn a_declared_unit_is_still_widened_for_delta() {
        let declared = vec![Field::new(
            "ts",
            timestamp(ArrowTimeUnit::Millisecond, None),
            true,
        )];
        let schema = schema_of(ArrowTimeUnit::Millisecond, None);
        let (resolved, _) = resolve_dests(vec![delta_dest(declared)], &schema).unwrap();
        assert_eq!(
            resolved[0].out_schema.field(1).data_type(),
            &timestamp(ArrowTimeUnit::Microsecond, None)
        );
    }

    #[test]
    fn micros_needs_no_cast() {
        let schema = schema_of(ArrowTimeUnit::Microsecond, None);
        let targets = schema
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect::<Vec<_>>();
        let (_, transform) = resolve_transform(&targets, &schema).unwrap();
        assert!(transform.is_none());
    }

    #[test]
    fn parquet_widens_seconds_to_millis() {
        let target = seconds_as_millis(ts(ArrowTimeUnit::Second, Some("UTC")));
        assert_eq!(
            target.data_type(),
            &timestamp(ArrowTimeUnit::Millisecond, Some("UTC"))
        );
    }

    #[test]
    fn a_scaled_int_source_targets_its_decimal() {
        let source =
            Field::new("n", DataType::Int16, true).with_extension_type(ldrs_arrow::ScaledInt {
                precision: 5,
                scale: 0,
            });
        let schema = Arc::new(Schema::new(vec![source]));
        let (resolved, per_dest) = resolve_dests(vec![pq_dest(vec![])], &schema).unwrap();
        assert!(per_dest[0].is_some());
        assert_eq!(
            resolved[0].out_schema.field(0).data_type(),
            &DataType::Decimal32(5, 0)
        );
    }

    #[test]
    fn a_declared_column_wins_and_keeps_the_source_name() {
        let declared = vec![Field::new("ID", DataType::Decimal32(5, 0), true)];
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, true)]));
        let (resolved, _) = resolve_dests(vec![pq_dest(declared)], &schema).unwrap();
        let field = resolved[0].out_schema.field(0);
        assert_eq!(field.name(), "id");
        assert_eq!(field.data_type(), &DataType::Decimal32(5, 0));
    }

    #[test]
    fn a_uuid_source_keeps_its_extension() {
        let source = Field::new("u", DataType::FixedSizeBinary(16), true)
            .with_extension_type(arrow_schema::extension::Uuid);
        let schema = Arc::new(Schema::new(vec![source.clone()]));
        let (resolved, _) = resolve_dests(vec![pq_dest(vec![])], &schema).unwrap();
        assert_eq!(resolved[0].targets, vec![source]);
    }

    #[test]
    fn a_metadata_only_override_sets_out_schema_without_a_transform() {
        use arrow_schema::extension::{ExtensionType, Json, Uuid};

        let schema = Arc::new(Schema::new(vec![
            Field::new("payload", DataType::Utf8, true),
            Field::new("id", DataType::FixedSizeBinary(16), true),
        ]));
        let declared = vec![
            Field::new("payload", DataType::Utf8, true).with_extension_type(Json::default()),
            Field::new("id", DataType::FixedSizeBinary(16), true).with_extension_type(Uuid),
        ];

        let (resolved, per_dest) = resolve_dests(vec![pq_dest(declared)], &schema).unwrap();

        assert!(per_dest[0].is_none(), "physical types match so no cast runs");
        assert_eq!(
            resolved[0].out_schema.field(0).extension_type_name(),
            Some(Json::NAME),
        );
        assert_eq!(
            resolved[0].out_schema.field(1).extension_type_name(),
            Some(Uuid::NAME),
        );
    }

    use crate::plan::{DeltaDest, PqDest};

    fn delta_dest(columns: Vec<Field>) -> DestSpec {
        DestSpec::Delta(DeltaDest {
            table_path: "file:///tmp/t".to_string(),
            mode: DeltaMode::Overwrite {
                max_rows: None,
                max_bytes: None,
            },
            columns,
            truncate_timestamps: false,
            engine_info: "ldrs-test".to_string(),
        })
    }

    fn pq_dest(columns: Vec<Field>) -> DestSpec {
        DestSpec::Pq(PqDest {
            url: "file:///tmp/t".to_string(),
            namer: Box::new(|_| Ok("part-0.parquet".to_string())),
            bloom_filters: vec![],
            max_rows: None,
            max_bytes: None,
            columns,
        })
    }

    /// Delta coerces timestamps to micros and parquet does not
    #[test]
    fn a_delta_and_pq_fanout_over_millis_does_not_share_a_transform() {
        let schema = schema_of(ArrowTimeUnit::Millisecond, None);
        let (resolved, per_dest) =
            resolve_dests(vec![pq_dest(vec![]), delta_dest(vec![])], &schema).unwrap();

        assert!(!transform_is_shared(&resolved));
        assert!(per_dest[0].is_none(), "parquet keeps the source unit");
        assert!(per_dest[1].is_some(), "delta must cast millis to micros");
    }

    #[test]
    fn a_fanout_over_micros_still_shares() {
        let schema = schema_of(ArrowTimeUnit::Microsecond, None);
        let (resolved, _) =
            resolve_dests(vec![pq_dest(vec![]), delta_dest(vec![])], &schema).unwrap();
        assert!(transform_is_shared(&resolved));
    }

    // build_pg_pool is lazy (no connection), so these exercise the map offline.

    #[test]
    fn build_pools_dedups_by_url() {
        let pools = build_pools(
            &[
                "postgresql://localhost/db1".to_string(),
                "postgresql://localhost/db1".to_string(),
                "postgresql://localhost/db2".to_string(),
            ],
            1,
        )
        .unwrap();
        assert_eq!(pools.len(), 2, "duplicate URLs collapse to one pool");
    }

    #[test]
    fn pool_for_falls_back_on_miss_without_mutating() {
        let pools = build_pools(&["postgresql://localhost/db1".to_string()], 1).unwrap();
        // hit: served from the shared map
        pool_for(&pools, "postgresql://localhost/db1", 1).unwrap();
        // miss: a task-local pool is built; the shared map is untouched
        pool_for(&pools, "postgresql://localhost/db2", 1).unwrap();
        assert_eq!(pools.len(), 1, "a miss does not mutate the shared map");
    }
}
