pub mod config;
pub mod field_validation;

use std::collections::{HashMap, HashSet};
use std::io::{self, IsTerminal};
use std::sync::atomic::AtomicBool;

use crate::column_spec::ColumnSpec;
use arrow_schema::SchemaRef;
use deadpool_postgres::Pool;
use ldrs_core::execute::{Task, build_pools, run_task, target_fields};
use ldrs_core::phase::{Committed, DeltaCommit};
use ldrs_core::plan::{ArrowDest, DeltaDest, DeltaMode, DestSpec, PgDest, PqDest, SourceSpec};
use ldrs_core::source::{SrcStream, open_source};
use ldrs_delta::{MergeConfig, TxnConfig};
use ldrs_parquet::FileNamer;
use ldrs_storage::join_into_url;
use tracing::{debug, error, info, warn};
use url::Url;

use crate::error::{RunError, Shutdown};
use crate::ldrs_env::{ambient_env, starts_with_ignore_ascii_case};
use crate::register::{register_sf, resolve_registers, run_register};
use crate::results::{
    DestLabel, DestinationOutcome, PhaseOutput, ResultColumn, ResultLine, Results, outcome,
    result_column,
};
use crate::{
    delta::{DeltaDestination, DeltaMerge, MergeTxnConfig, TxnMode, delta_target_name},
    ldrs_config::{
        config::{
            ColumnDialect, LdrsConfig, LdrsDestination, LdrsParsedConfig, LdrsSource, parse_table,
            validate_configs,
        },
        field_validation::UnknownKey,
    },
    ldrs_duckdb::{duckdb_spawned, resolve_binary, resolve_db},
    ldrs_env::{
        LdrsExecutionContext, collect_params, collect_vars_by_prefix, explain_render_error,
        setup_handlebars, shouty,
    },
    ldrs_snowflake::{
        SnowflakeConnection, columns, resolve_conn_creds, resolve_inherited_sf_env, sf_spawned,
        snowflake_source::SFSource,
    },
    postgres::{
        postgres_destination::{PgPlan, split_pg_plan},
        resolve::{resolve_command, role_from_url},
    },
};

struct ExecutionEnv<'a> {
    ldrs_env: &'a [(String, String)],
    handlebars: handlebars::Handlebars<'a>,
    handlebars_vars: Vec<(String, String)>,
    params: Vec<(String, String)>,
}

impl<'a> ExecutionEnv<'a> {
    fn create(ldrs_env: &'a [(String, String)]) -> Self {
        let env_params = collect_params(ldrs_env);
        debug!("Environment Params: {:?}", env_params);
        let mut handlebars = handlebars::Handlebars::new();
        setup_handlebars(&mut handlebars);
        let handlebars_vars = collect_vars_by_prefix(ldrs_env, "TEMPL");
        debug!("Handlebars Vars: {:?}", handlebars_vars);
        ExecutionEnv {
            ldrs_env,
            handlebars,
            handlebars_vars,
            params: env_params,
        }
    }
}

pub fn get_env_value<'a, V>(vars: &'a [(String, V)], keys: &[&str]) -> Option<&'a (String, V)> {
    keys.iter()
        .find_map(|key| vars.iter().find(|(k, _)| k.eq_ignore_ascii_case(key)))
}

/// Resolve a connection URL against the tier chain for `base` (`LDRS_SRC` or `LDRS_DEST`), most
/// specific first: the exact `base_<ident>` (the canonical key, highest precedence), then its
/// screaming-snake `base_<SHOUTY>` as the env-var-safe fallback (a name's dots and the like aren't
/// valid in a shell env name), then the kind `base_<KIND>`, then the bare `base`. Logs each
/// candidate and which one landed, so `RUST_LOG=ldrs=debug` shows exactly which key to set (and
/// the error names them all on a miss).
fn resolve_scoped_url<'a>(
    vars: &'a [(String, String)],
    base: &str,
    ident: &str,
    prefix: &str,
) -> Result<&'a (String, String), anyhow::Error> {
    let raw = format!("{base}_{ident}");
    let snake = format!("{base}_{}", shouty(ident));
    let prefix_key = format!("{base}_{prefix}");
    let candidates = [raw.as_str(), snake.as_str(), prefix_key.as_str(), base];
    let resolved = get_env_value(vars, &candidates);
    debug!(
        "{base} for '{ident}': tried {candidates:?} resolved {}",
        resolved
            .map(|(k, _)| k.as_str())
            .unwrap_or("(none matched)")
    );
    resolved.ok_or_else(|| anyhow::anyhow!("No env var found; set one of {candidates:?}"))
}

pub fn get_src_url<'a>(
    vars: &'a [(String, String)],
    ident: &str,
    prefix: &str,
) -> Result<&'a (String, String), anyhow::Error> {
    resolve_scoped_url(vars, "LDRS_SRC", ident, prefix)
}

pub fn get_dest_url<'a>(
    vars: &'a [(String, String)],
    ident: &str,
    prefix: &str,
) -> Result<&'a (String, String), anyhow::Error> {
    resolve_scoped_url(vars, "LDRS_DEST", ident, prefix)
}

fn is_object_store_url(url: &Url) -> bool {
    // Delegate to object_store's own scheme parser so this never drifts from the backends
    object_store::ObjectStoreScheme::parse(url).is_ok()
}

pub fn infer_env_type(env_type: &str, vars: &[(String, String)]) -> Option<String> {
    vars.iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(env_type))
        .and_then(|(_, value)| match value {
            v if starts_with_ignore_ascii_case(v, "snowflake") => Some("sf".to_string()),
            v if starts_with_ignore_ascii_case(v, "delta+") => Some("delta".to_string()),
            v if starts_with_ignore_ascii_case(v, "postgres://")
                || starts_with_ignore_ascii_case(v, "postgresql://") =>
            {
                Some("pg".to_string())
            }
            _ => Url::parse(value)
                .ok()
                .filter(is_object_store_url)
                .map(|_| "file".to_string()),
        })
}

fn resolve_txn_config(
    yaml: Option<MergeTxnConfig>,
    context: &LdrsExecutionContext,
) -> Result<TxnConfig, anyhow::Error> {
    match yaml {
        None => Ok(TxnConfig::None),
        Some(MergeTxnConfig::SourceWatermark {
            app_id,
            watermark_column,
        }) => Ok(TxnConfig::SourceWatermark {
            app_id: context.render_template(&app_id)?,
            watermark_column,
        }),
        Some(MergeTxnConfig::ProcessingTime {
            app_id,
            batch_version,
        }) => {
            let batch_version = batch_version
                .map(|s| context.render_template(&s))
                .transpose()?
                .map(|s| {
                    s.parse::<i64>()
                        .map_err(|e| anyhow::anyhow!("batch_version must parse as i64: {}", e))
                })
                .transpose()?;
            Ok(TxnConfig::ProcessingTime {
                app_id: context.render_template(&app_id)?,
                batch_version,
            })
        }
    }
}

pub fn parse_tables(
    config: &LdrsConfig,
    env_src: Option<String>,
) -> Result<Vec<LdrsParsedConfig>, anyhow::Error> {
    let src_default = config.src.clone().or(env_src);

    config
        .tables
        .iter()
        .map(|t| parse_table(t.clone(), config, &src_default))
        .collect::<Result<Vec<_>, anyhow::Error>>()
}

/// Keep only the tasks named by `--select`, matched on the source name.
fn select_tasks(
    tasks: Vec<LdrsParsedConfig>,
    select: Option<Vec<String>>,
) -> Vec<LdrsParsedConfig> {
    match select {
        Some(names) => tasks
            .into_iter()
            .filter(|t| names.iter().any(|s| s.eq_ignore_ascii_case(t.src.name())))
            .collect(),
        None => tasks,
    }
}

fn warn_unknown_keys(task_name: &str, unknown_keys: &[UnknownKey]) {
    for UnknownKey { key, suggestions } in unknown_keys {
        match suggestions.as_slice() {
            [] => warn!("table '{task_name}': '{key}' is not a known field (see 'ldrs schema')"),
            [one] => warn!(
                "table '{task_name}': '{key}' is not a known field (did you mean '{one}'? see 'ldrs schema')"
            ),
            many => {
                let joined = many
                    .iter()
                    .map(|s| format!("'{s}'"))
                    .collect::<Vec<_>>()
                    .join(", ");
                warn!(
                    "table '{task_name}': '{key}' is not a known field (did you mean one of {joined}? see 'ldrs schema')"
                )
            }
        }
    }
}

fn delta_table_path(
    resolved_target: &str,
    ldrs_env: &[(String, String)],
) -> Result<String, anyhow::Error> {
    let dest_value = get_dest_url(ldrs_env, resolved_target, "DELTA")?;
    Ok(join_into_url(crate::delta::storage_url(&dest_value.1), resolved_target)?.to_string())
}

/// A delta table a maintenance command should act on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeltaTarget {
    /// The task's name from `tables:`. Not unique: one task can write several delta tables.
    pub name: String,
    /// The rendered destination target
    pub target: String,
    /// Table root and identity
    pub table_path: String,
    /// Pack order for optimize: the first merge key, when the destination is a merge; arbitrary otherwise.
    pub order_column: Option<String>,
}

/// Resolve the delta destinations a config names into the tables to act on.
pub fn resolve_delta_targets(
    tasks: Vec<LdrsParsedConfig>,
    select: Option<Vec<String>>,
    ldrs_env: &[(String, String)],
) -> Result<Vec<DeltaTarget>, anyhow::Error> {
    let exec_env = ExecutionEnv::create(ldrs_env);
    let mut seen = HashSet::new();
    let mut targets = Vec::new();

    for task in select_tasks(tasks, select) {
        let name = task.src.name().to_string();
        warn_unknown_keys(&name, &task.unknown_keys);
        let context =
            LdrsExecutionContext::try_new(&name, &exec_env.handlebars, &exec_env.handlebars_vars)?;

        for dest in task.dests.iter().filter_map(|dest| match dest {
            LdrsDestination::Delta(delta) => Some(delta),
            _ => None,
        }) {
            let target = context.render_template(delta_target_name(dest))?;
            let table_path = delta_table_path(&target, ldrs_env)?;
            let order_column = match dest {
                DeltaDestination::Merge(merge) => merge.merge_keys.first().cloned(),
                DeltaDestination::Overwrite(_) => None,
            };
            if seen.insert(table_path.clone()) {
                targets.push(DeltaTarget {
                    name: name.clone(),
                    target,
                    table_path,
                    order_column,
                });
            }
        }
    }

    match targets.is_empty() {
        true => Err(anyhow::anyhow!("the config names no delta destinations")),
        false => Ok(targets),
    }
}

/// Ensure every register block a config declares, without loading. Returns the targets that failed.
pub async fn register_from_config(
    tasks: Vec<LdrsParsedConfig>,
    select: Option<Vec<String>>,
    ldrs_env: &[(String, String)],
    results: &Results,
    shutdown: &Shutdown,
) -> Result<Vec<String>, RunError> {
    let exec_env = ExecutionEnv::create(ldrs_env);
    let ambient = ambient_env();
    let mut declared = 0usize;
    let mut failed = Vec::new();

    for task in select_tasks(tasks, select) {
        let name = task.src.name().to_string();
        warn_unknown_keys(&name, &task.unknown_keys);
        let context =
            LdrsExecutionContext::try_new(&name, &exec_env.handlebars, &exec_env.handlebars_vars)?;
        let registers = resolve_registers(&task.dests, &context, ldrs_env)?;

        for pair in task.dests.iter().zip(registers) {
            match pair {
                (LdrsDestination::Delta(delta), Some(register)) => {
                    shutdown.check()?;
                    declared += 1;
                    let target = context.render_template(delta_target_name(delta))?;
                    let table_path = delta_table_path(&target, ldrs_env)?;
                    let outcome = register_sf(&register, &table_path, ambient.clone()).await;
                    if let Ok(action) = &outcome {
                        info!(target = %target, catalog_table = %register.table, action, "registered");
                    }
                    results.write(ResultLine::Register {
                        name: &name,
                        target: &target,
                        catalog_table: &register.table,
                        result: outcome.as_ref().copied().map_err(String::as_str),
                    })?;
                    if let Err(e) = outcome {
                        error!(target = %target, "register failed: {e}");
                        failed.push(target);
                    }
                }
                _ => {}
            }
        }
    }

    match declared {
        0 => Err(RunError::Fatal(anyhow::anyhow!(
            "the config declares no register blocks"
        ))),
        _ => Ok(failed),
    }
}

pub async fn execute_configs(
    tasks: Vec<LdrsParsedConfig>,
    select: Option<Vec<String>>,
    ldrs_env: &[(String, String)],
    cloud_io_rt: &tokio::runtime::Handle,
    results: &Results,
    shutdown: &Shutdown,
) -> Result<(), RunError> {
    let filtered_tasks = select_tasks(tasks, select);
    debug!("Tasks to be run {:?}", filtered_tasks);

    validate_configs(&filtered_tasks)?;

    let exec_env = ExecutionEnv::create(ldrs_env);
    // One connection pool per Postgres destination URL, shared read-only across every task.
    let pg_urls: Vec<String> = ldrs_env
        .iter()
        .filter(|(k, _)| k.starts_with("LDRS_DEST"))
        .filter(|(_, v)| {
            starts_with_ignore_ascii_case(v, "postgres://")
                || starts_with_ignore_ascii_case(v, "postgresql://")
        })
        .map(|(_, v)| v.to_string())
        .collect::<Vec<_>>();
    // Sized to the most connections any one task holds at once; a smaller pool blocks forever.
    let pool_size = filtered_tasks
        .iter()
        .map(|task| {
            task.dests
                .iter()
                .map(|dest| match dest {
                    LdrsDestination::Pg(pg) => usize::from(pg.get_connections().get()),
                    _ => 0,
                })
                .sum::<usize>()
        })
        .max()
        .unwrap_or(0)
        .max(1);
    let pg_pools = build_pools(&pg_urls, pool_size)?;
    let total_tasks = filtered_tasks.len();
    let mut outcomes: Vec<(String, Result<Option<u64>, RunError>)> = Vec::new();
    for (i, task) in filtered_tasks.into_iter().enumerate() {
        shutdown.check()?;
        let task_start = std::time::Instant::now();
        debug!("Task: {:?}", task);
        // owned so it can still name the task in the completion line, after `task` is moved
        let task_name = task.src.name().to_string();
        warn_unknown_keys(&task_name, &task.unknown_keys);
        info!(name = %task_name, "Running task: {}/{}", i + 1, total_tasks);
        let outcome = execute_task(
            task,
            exec_env.ldrs_env,
            &exec_env.handlebars,
            &exec_env.handlebars_vars,
            &exec_env.params,
            cloud_io_rt,
            &pg_pools,
            results,
            &shutdown.requested,
        )
        .await;
        let task_end = std::time::Instant::now();
        // u64: tracing has no u128 Value impl, so u128 would land in JSON as a string
        let elapsed_ms = (task_end - task_start).as_millis() as u64;
        match &outcome {
            Ok(rows) => info!(name = %task_name, rows, elapsed_ms, "Task completed"),
            Err(e) => error!(name = %task_name, elapsed_ms, "{e:#}"),
        }
        if outcome.is_err() {
            shutdown.check()?;
        }
        outcomes.push((task_name, outcome));
    }

    verdict(total_tasks, &outcomes)
}

/// The run's outcome from its tasks'. Exit 1 means nothing landed; exit 3 means something did.
fn verdict(
    total: usize,
    outcomes: &[(String, Result<Option<u64>, RunError>)],
) -> Result<(), RunError> {
    // `None` rows is a source that produced no schema and wrote nothing.
    let committed = outcomes.iter().any(|(_, outcome)| match outcome {
        Ok(rows) => rows.is_some(),
        Err(e) => matches!(e, RunError::Partial(_)),
    });
    let failed: Vec<&str> = outcomes
        .iter()
        .filter(|(_, outcome)| outcome.is_err())
        .map(|(name, _)| name.as_str())
        .collect();
    match (failed.as_slice(), committed) {
        ([], _) => Ok(()),
        (names, true) => Err(RunError::Partial(format!(
            "{} of {total} task(s) failed: {}",
            names.len(),
            names.join(", ")
        ))),
        (names, false) => Err(RunError::Fatal(anyhow::anyhow!(
            "{} of {total} task(s) failed: {}",
            names.len(),
            names.join(", ")
        ))),
    }
}

fn apply_column_dialects(
    schema: SchemaRef,
    dialects: &[ColumnDialect],
) -> Result<SchemaRef, anyhow::Error> {
    dialects
        .iter()
        .try_fold(schema, |schema, dialect| match dialect {
            ColumnDialect::Snowflake => columns::source_schema(&schema),
        })
}

/// Open the source and apply its column dialects. Settles the source if a dialect fails.
async fn open_task_source(
    spec: SourceSpec,
    dialects: &[ColumnDialect],
    cloud_io_rt: &tokio::runtime::Handle,
) -> Result<Option<SrcStream>, anyhow::Error> {
    let Some(source) = open_source(spec, cloud_io_rt).await? else {
        return Ok(None);
    };
    match apply_column_dialects(source.schema.clone(), dialects) {
        Ok(schema) => Ok(Some(SrcStream { schema, ..source })),
        Err(e) => {
            source.settle().await.ok();
            Err(e)
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn execute_task(
    task: LdrsParsedConfig,
    ldrs_env: &[(String, String)],
    handlebars: &handlebars::Handlebars<'_>,
    handlebars_vars: &[(String, String)],
    env_params: &[(String, String)],
    cloud_io_rt: &tokio::runtime::Handle,
    pg_pools: &HashMap<String, Pool>,
    results: &Results,
    cancel: &AtomicBool,
) -> Result<Option<u64>, RunError> {
    let name = task.src.name().to_string();
    let column_dialects = task.src.column_dialects();
    let context = LdrsExecutionContext::try_new(&name, &handlebars, &handlebars_vars)?;
    let source = resolve_source(task.src, &context, env_params, ldrs_env)?;
    // Before the load, so a bad connection fails with nothing committed.
    let registers = resolve_registers(&task.dests, &context, ldrs_env)?;
    let (dests, labels): (Vec<DestSpec>, Vec<DestLabel>) = task
        .dests
        .into_iter()
        .map(|dest| resolve_dest(dest, &context, ldrs_env))
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .unzip();
    let Some(source) = open_task_source(source, &column_dialects, cloud_io_rt).await? else {
        warn!(
            "No schema found, most likely the load failed or no Arrow Record Batches were produced."
        );
        return Ok(None);
    };
    let targets = dests
        .iter()
        .map(|dest| target_fields(dest, &source.schema))
        .collect::<Result<Vec<_>, _>>();
    let columns: Vec<Vec<ResultColumn>> = match targets {
        Ok(targets) => targets
            .iter()
            .map(|fields| fields.iter().map(result_column).collect())
            .collect(),
        Err(e) => {
            source.settle().await.ok();
            return Err(e.into());
        }
    };
    let task = Task::resolve(source, dests).await?;
    let (rows, sink_results) = run_task(cloud_io_rt, pg_pools, task, cancel).await?;
    let destinations: Vec<DestinationOutcome> = labels
        .into_iter()
        .zip(columns)
        .zip(sink_results)
        .map(|((label, columns), result)| outcome(label, columns, result))
        .collect();
    let phase = PhaseOutput {
        name,
        success: destinations.iter().all(|d| d.result.is_ok()),
        rows,
        destinations,
    };

    for outcome in &phase.destinations {
        match (&outcome.label, &outcome.result) {
            (DestLabel::Delta { target, .. }, Ok(Committed::Delta(commit))) => match commit {
                DeltaCommit::Overwrite => info!(target = %target, "delta overwrite committed"),
                DeltaCommit::Merge {
                    skipped: true,
                    skipped_version,
                    ..
                } => info!(
                    target = %target,
                    committed_version = skipped_version,
                    "delta merge skipped: source is not newer than the committed version"
                ),
                DeltaCommit::Merge {
                    matched_rows,
                    inserted_rows,
                    files_written,
                    ..
                } => info!(
                    target = %target,
                    matched = matched_rows,
                    inserted = inserted_rows,
                    files_written,
                    "delta merge committed"
                ),
            },
            (DestLabel::Parquet { target, .. }, Ok(Committed::Parquet(files))) => info!(
                target = %target,
                files = files.len(),
                size_bytes = files.iter().map(|f| f.size_bytes).sum::<u64>(),
                "parquet write committed"
            ),
            (DestLabel::Pg { target }, Ok(Committed::Pg)) => {
                info!(target = %target, "postgres load committed")
            }
            _ => {}
        }
    }
    let load_failures: Vec<String> = phase
        .destinations
        .iter()
        .filter_map(|d| d.result.as_ref().err().cloned())
        .collect();
    for f in &load_failures {
        error!(phase = "load", "{f}");
    }
    // Written before any post-load phase runs, and covers failed tasks too.
    let mut results_failures = Vec::new();
    results_failures.extend(results.write(ResultLine::Load(&phase)).err());

    let register_failures = run_register(&registers, &phase, results).await;
    for f in &register_failures {
        error!(phase = "register", "{f}");
    }

    for f in &results_failures {
        error!(phase = "results", "{f:#}");
    }
    let mut summary = Vec::new();
    if !load_failures.is_empty() {
        summary.push(format!("{} load", load_failures.len()));
    }
    if !register_failures.is_empty() {
        summary.push(format!("{} register", register_failures.len()));
    }
    if !results_failures.is_empty() {
        summary.push(format!("{} results", results_failures.len()));
    }
    // A destination that committed is data a retry would re-apply, so it decides the exit code.
    let committed = phase.destinations.iter().any(|d| d.result.is_ok());
    match (summary.is_empty(), committed) {
        (true, _) => Ok(Some(phase.rows)),
        (false, true) => Err(RunError::Partial(format!(
            "task '{}' committed, then failed (see logs): {}",
            phase.name,
            summary.join(", ")
        ))),
        (false, false) => Err(RunError::Fatal(anyhow::anyhow!(
            "task '{}' failed (see logs): {}",
            phase.name,
            summary.join(", ")
        ))),
    }
}

/// Resolve a source DTO into its plan spec: render templates and resolve `LDRS_*` env against the
/// shared context.
fn resolve_source(
    src: LdrsSource,
    context: &LdrsExecutionContext<'_>,
    env_params: &[(String, String)],
    ldrs_env: &[(String, String)],
) -> Result<SourceSpec, anyhow::Error> {
    match src {
        LdrsSource::File(file) => {
            // if the filename is not provided, use the name as the filename
            let file_name = file.filename.as_deref().unwrap_or(file.name.as_str());
            let src_value = get_src_url(ldrs_env, &file.name, "FILE")?;
            // render the filename template, then join it onto the source base
            let file_name = context.render_template(file_name)?;
            let src_url = join_into_url(src_value.1.as_str(), &file_name)?;
            Ok(SourceSpec::File {
                url: src_url.to_string(),
            })
        }
        LdrsSource::DuckDb(duck) => {
            let name = duck.get_name().to_string();
            let binary = resolve_binary(ldrs_env, &name)?;
            let db = resolve_db(ldrs_env, &name);
            // The read location is optional: a query may generate rows or read the attached db.
            let src_url = get_src_url(ldrs_env, &name, "DUCKDB")
                .ok()
                .map(|(_, url)| url.clone());
            let ctx = match &src_url {
                Some(url) => context.with_vars(&[("src_url", url)]),
                None => context.with_vars(&[]),
            };
            let block = duck.block();
            let sql = ctx.render_template(&block.sql)?;
            let pre_sql = block
                .pre_sql
                .as_deref()
                .map(|statements| ctx.render_template(statements))
                .transpose()?;
            Ok(SourceSpec::Spawned(duckdb_spawned(
                binary,
                db,
                &duck,
                &sql,
                pre_sql.as_deref(),
                src_url.as_deref(),
                ambient_env(),
                ldrs_env,
            )?))
        }
        LdrsSource::SF(sf) => {
            let sf_sql = match &sf {
                SFSource::Query(sql) => sql.sql.clone(),
                SFSource::Table(table) => format!("SELECT * FROM {}", table.name),
            };
            let name = sf.get_name();
            let sf_src = get_src_url(ldrs_env, &name, "SF")?;
            let handled_name = context.render_template("{{ shoutySnakeCase name }}")?;
            let sf_params = sf.try_get_env_params(&handled_name, env_params)?;
            debug!("Snowflake Params: {:?}", sf_params);
            let rendered_sql = context.render_template(&sf_sql)?;
            let (pem_key, pem_file) = resolve_conn_creds(ldrs_env, &sf_src.0);
            let conn = SnowflakeConnection::create_connection(
                &sf_src.1,
                pem_key,
                pem_file,
                resolve_inherited_sf_env(ldrs_env),
            )?;
            let spawned = sf_spawned(&conn, &rendered_sql, sf_params, ambient_env());
            Ok(SourceSpec::Spawned(spawned))
        }
    }
}

/// Resolve a destination DTO into its plan spec and its label: render templates, resolve `LDRS_*`
/// env, and expand the PG strategy into command sequences.
fn resolve_dest(
    dest: LdrsDestination,
    context: &LdrsExecutionContext<'_>,
    ldrs_env: &[(String, String)],
) -> Result<(DestSpec, DestLabel), anyhow::Error> {
    match dest {
        LdrsDestination::Pg(pg_dest) => {
            let resolved_target =
                context.render_template(pg_dest.get_target().unwrap_or(pg_dest.get_name()))?;
            // PG needs a schema-qualified identity for its staging/rename flow.
            let (pg_schema, pg_table) = resolved_target.split_once('.').ok_or_else(|| {
                anyhow::anyhow!(
                    "pg destination requires a schema-qualified target, got '{resolved_target}'"
                )
            })?;
            let load_table_name = format!("{}_{}", pg_table, uuid::Uuid::new_v4().simple());
            let load_table = format!("{pg_schema}.{load_table_name}");
            let pg_ctx = context.with_vars(&[
                ("target", &resolved_target),
                ("schema", pg_schema),
                ("table", pg_table),
                ("load_table", &load_table),
                ("load_table_name", &load_table_name),
            ]);
            let dest_value = get_dest_url(ldrs_env, &resolved_target, "PG")?;
            let pg_url = dest_value.1.to_string();
            let role = role_from_url(dest_value.1.as_str()).or(get_env_value(
                ldrs_env,
                &[
                    &format!("LDRS_PG_ROLE_{}", shouty(&resolved_target)),
                    "LDRS_PG_ROLE",
                ],
            )
            .map(|(_, v)| v.to_string()));
            let PgPlan {
                prepare,
                load_table: load_table_tmpl,
                publish,
            } = split_pg_plan(pg_dest.to_pg_commands())?;
            let prepare = prepare
                .iter()
                .map(|c| resolve_command(c, &pg_ctx, ldrs_env, &resolved_target))
                .collect::<Result<Vec<_>, _>>()?;
            let publish = publish
                .iter()
                .map(|c| resolve_command(c, &pg_ctx, ldrs_env, &resolved_target))
                .collect::<Result<Vec<_>, _>>()?;
            let load_table = pg_ctx.render_template(&load_table_tmpl)?;
            let spec = DestSpec::Pg(PgDest {
                conn_url: pg_url,
                role,
                prepare,
                load_table,
                publish,
                connections: pg_dest.get_connections(),
                columns: pg_dest
                    .get_columns()
                    .iter()
                    .map(ColumnSpec::to_arrow_field)
                    .collect(),
            });
            let label = DestLabel::Pg {
                target: resolved_target,
            };
            Ok((spec, label))
        }
        LdrsDestination::Pq(parq) => {
            let resolved_target =
                context.render_template(parq.target.as_deref().unwrap_or(&parq.name))?;
            let dest_ctx = context.with_vars(&[("target", &resolved_target)]);
            let dest_value = get_dest_url(ldrs_env, &resolved_target, "PQ")?;
            let mut namer_hb = handlebars::Handlebars::new();
            setup_handlebars(&mut namer_hb);
            let namer = build_index_namer(namer_hb, &dest_ctx.context, &parq.filename);
            let spec = DestSpec::Pq(PqDest {
                url: dest_value.1.clone(),
                namer,
                bloom_filters: parq.bloom_filters,
                max_rows: parq.max_rows,
                max_bytes: parq.max_bytes,
                columns: parq
                    .columns
                    .iter()
                    .map(ColumnSpec::to_arrow_field)
                    .collect(),
            });
            let label = DestLabel::Parquet {
                target: resolved_target,
                url: dest_value.1.clone(),
            };
            Ok((spec, label))
        }
        LdrsDestination::Delta(delta_dest) => {
            let resolved_target = context.render_template(delta_target_name(&delta_dest))?;
            let columns = match &delta_dest {
                DeltaDestination::Overwrite(c) => &c.columns,
                DeltaDestination::Merge(m) => &m.common.columns,
            }
            .iter()
            .map(ColumnSpec::to_arrow_field)
            .collect();
            let truncate_timestamps = match &delta_dest {
                DeltaDestination::Overwrite(c) => c.truncate_timestamps,
                DeltaDestination::Merge(m) => m.common.truncate_timestamps,
            };
            let table_path = delta_table_path(&resolved_target, ldrs_env)?;
            let mode = match delta_dest {
                DeltaDestination::Overwrite(o) => DeltaMode::Overwrite {
                    max_rows: o.max_rows,
                    max_bytes: o.max_bytes,
                },
                DeltaDestination::Merge(m) => {
                    let DeltaMerge {
                        merge_keys,
                        allow_null_keys,
                        txn_mode,
                        watermark_column,
                        batch_version,
                        app_id,
                        ..
                    } = m;
                    let txn = match txn_mode {
                        None => None,
                        Some(TxnMode::SourceWatermark) => Some(MergeTxnConfig::SourceWatermark {
                            app_id,
                            watermark_column: watermark_column
                                .expect("validate ensures watermark_column for source_watermark"),
                        }),
                        Some(TxnMode::ProcessingTime) => Some(MergeTxnConfig::ProcessingTime {
                            app_id,
                            batch_version,
                        }),
                    };
                    let dest_ctx = context.with_vars(&[("target", &resolved_target)]);
                    let txn_config = resolve_txn_config(txn, &dest_ctx)?;
                    DeltaMode::Merge(MergeConfig {
                        merge_keys,
                        allow_null_keys,
                        max_rows: m.common.max_rows,
                        max_bytes: m.common.max_bytes,
                        txn_config,
                        inline_deletion_vectors: m.inline_deletion_vectors,
                    })
                }
            };
            let label = DestLabel::Delta {
                target: resolved_target,
                url: table_path.clone(),
            };
            let spec = DestSpec::Delta(DeltaDest {
                table_path,
                mode,
                columns,
                truncate_timestamps,
                engine_info: crate::ENGINE_INFO.to_string(),
            });
            Ok((spec, label))
        }
        LdrsDestination::Arrow(arrow_dest) => {
            if io::stdout().is_terminal() {
                return Err(anyhow::anyhow!(
                    "Outputting Arrow IPC Stream to stdout is not supported in a terminal. \
                     Please redirect the output to a file or pipe it to another command."
                ));
            }
            let spec = DestSpec::Arrow(ArrowDest {
                columns: arrow_dest
                    .columns
                    .iter()
                    .map(ColumnSpec::to_arrow_field)
                    .collect(),
            });
            Ok((spec, DestLabel::Arrow))
        }
    }
}

/// Build a Parquet file namer that renders `template` for each rotation with the rotation
/// `index` bound into the context. Owns the handlebars and a copy of the context.
fn build_index_namer(
    handlebars: handlebars::Handlebars<'static>,
    context: &serde_json::Value,
    template: &str,
) -> FileNamer {
    let context = context.clone();
    let template = template.to_string();
    Box::new(move |index| {
        let mut ctx = context.clone();
        ctx["index"] = serde_json::json!(index);
        handlebars
            .render_template(&template, &ctx)
            .map_err(|e| explain_render_error(&ctx, e))
    })
}

#[cfg(test)]
mod tests {

    use std::sync::Arc;

    use arrow_schema::{DataType, Field, Schema};
    use ldrs_arrow::ScaledInt;

    use super::*;

    fn sf_fixed_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("amount", DataType::Int64, true).with_metadata(
                [
                    ("logicalType", "FIXED"),
                    ("precision", "12"),
                    ("scale", "5"),
                ]
                .into_iter()
                .collect::<arrow_schema::Metadata>(),
            ),
        ]))
    }

    #[test]
    fn no_column_dialects_leave_the_schema_unchanged() {
        let schema = sf_fixed_schema();
        assert_eq!(apply_column_dialects(schema.clone(), &[]).unwrap(), schema);
    }

    #[test]
    fn a_snowflake_dialect_annotates_the_schema() {
        let schema = apply_column_dialects(sf_fixed_schema(), &[ColumnDialect::Snowflake]).unwrap();
        assert_eq!(
            schema.field(0).try_extension_type::<ScaledInt>().unwrap(),
            ScaledInt {
                precision: 12,
                scale: 5
            }
        );
    }

    #[test]
    fn index_namer_renders_padded_distinct_names() {
        let mut hb = handlebars::Handlebars::new();
        setup_handlebars(&mut hb);
        let context = serde_json::json!({ "name": "public.users" });
        let namer = build_index_namer(hb, &context, "out/{{ name }}_{{ pad index 5 }}.parquet");
        assert_eq!(namer(0).unwrap(), "out/public.users_00000.parquet");
        assert_eq!(namer(1).unwrap(), "out/public.users_00001.parquet");
        assert_eq!(namer(42).unwrap(), "out/public.users_00042.parquet");
    }

    #[test]
    fn index_namer_render_error_is_enriched() {
        let mut hb = handlebars::Handlebars::new();
        setup_handlebars(&mut hb);
        let context = serde_json::json!({ "name": "public.users" });
        let namer = build_index_namer(hb, &context, "out/{{ missing }}.parquet");
        let err = namer(0).unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains("template render failed") && msg.contains("bound variables"),
            "render error should carry the enriched context, got: {msg}"
        );
    }

    #[test]
    fn test_get_src_url() {
        let vars = vec![
            ("LDRS_SRC".to_string(), "https://example.com".to_string()),
            (
                "LDRS_SRC_PREFIX".to_string(),
                "https://prefix.com".to_string(),
            ),
            ("LDRS_SRC_NAME".to_string(), "https://name.com".to_string()),
        ];

        assert_eq!(
            get_src_url(&vars, "NAME", "PREFIX").unwrap(),
            &("LDRS_SRC_NAME".to_string(), "https://name.com".to_string())
        );
        assert_eq!(
            get_src_url(&vars, "NO_MATCH", "PREFIX").unwrap(),
            &(
                "LDRS_SRC_PREFIX".to_string(),
                "https://prefix.com".to_string()
            )
        );
        assert_eq!(
            get_src_url(&vars, "NO_MATCH", "NO_MATCH").unwrap(),
            &("LDRS_SRC".to_string(), "https://example.com".to_string())
        );
    }

    #[test]
    fn test_get_dest_url_shouty_form() {
        // a dotted identity ("public.users") can't be set as an OS env var; the screaming-snake
        // form resolves it. raw still wins when present (e.g. a programmatically-injected key).
        let snake_only = vec![(
            "LDRS_DEST_PUBLIC_USERS".to_string(),
            "delta+az://lake".to_string(),
        )];
        assert_eq!(
            get_dest_url(&snake_only, "public.users", "delta")
                .unwrap()
                .1,
            "delta+az://lake"
        );

        let raw_present = vec![
            (
                "LDRS_DEST_public.users".to_string(),
                "raw://wins".to_string(),
            ),
            (
                "LDRS_DEST_PUBLIC_USERS".to_string(),
                "delta+az://lake".to_string(),
            ),
        ];
        assert_eq!(
            get_dest_url(&raw_present, "public.users", "delta")
                .unwrap()
                .1,
            "raw://wins"
        );
    }

    #[test]
    fn test_collect_params() {
        let simple_env = vec![
            ("LDRS_PARAM_P1".to_string(), "value1".to_string()),
            ("LDRS_PARAM_P2".to_string(), "value2".to_string()),
        ];
        let params = collect_params(&simple_env);
        assert_eq!(params.len(), 2);
        assert_eq!(params[0], ("P1".to_string(), "value1".to_string()));

        let with_type = vec![
            ("LDRS_PARAM_P1_UUID".to_string(), "value1".to_string()),
            (
                "LDRS_PARAM_P2_TIMESTAMPTZ".to_string(),
                "2023-01-01T00:00:00Z".to_string(),
            ),
        ];
        let params = collect_params(&with_type);
        assert_eq!(
            params,
            vec![
                ("P1".to_string(), "value1".to_string()),
                ("P2".to_string(), "2023-01-01T00:00:00Z".to_string()),
            ],
            "type suffixes are stripped from the key"
        );
    }
}
