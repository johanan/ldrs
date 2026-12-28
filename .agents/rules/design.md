# ldrs Design & Invariants

`ldrs` is a single-binary, zero-state EL and lakehouse-materialization engine built around Arrow `RecordBatch`.

## Crate Architecture

Three strict tiers — dependencies flow downward only:

- **Engines** (`ldrs-arrow`, `ldrs-storage`, `ldrs-parquet`, `ldrs-postgres`, `ldrs-delta`):
  Arrow-to-X primitives taking already-resolved values (rendered SQL, resolved URLs/params, `Field`/`SchemaRef`). No YAML, Handlebars, `LDRS_*` env conventions, or shell reporting types.
- **Core** (`ldrs-core`):
  Executor behind a resolved boundary (`SourceSpec`, `DestSpec`, `Task`, `run_task`). Owns source opening/settlement, `target_fields`, transform planning, fan-out `drive`, and `finish_all`/`abort_all`. Returns `(rows, Vec<Result<Committed, Error>>)` in destination order; no config deserialization or shell labels.
- **Shells** (`ldrs`, future `ldrs-python`):
  Own config/CLI/binding vocabulary (`ColumnSpec`, YAML + Handlebars, `LDRS_*` env resolution, source `column_dialect` annotation, `--results` JSONL formatting, catalog `register`).

## Arrow & Transform Discipline

- **Value-identity, not an ELT layer:** `ldrs-arrow` performs single-column, single-cell representation casts only — never row filtering, cross-column expressions, or business logic. Always use `CastOptions { safe: false }` so invalid casts error rather than silently turning into `NULL`.
- **Extension types carry logical meaning:** Cross-crate logical types travel on Arrow `Field`s via `ExtensionType` (`ldrs.scaled_int`, `ldrs.varchar`, `ldrs.utc_timestamp`, `arrow.uuid`, `arrow.json`).
- **Dialect vs. destination split:** Source encoding quirks are annotated at the shell boundary via `column_dialect` right after `open_source`. Destination `columns:` declares target types only, never source encodings.

## Engineering Invariants

- **Resolve once, dumb hot loop:** Pre-compute transform strategies, PG converters, and merge key converters before streaming batches. Keep `Sink` and `StreamType` as static-dispatch `Send` enums — avoid `dyn` on the batch path.
- **Error policy:** User data and external systems return `Err`, never panic; panics are only for broken internal invariants.
- **Credentials & child env:** Never log env values or `Debug`-format `std::process::Command` (it prints the child environment). Assemble spawned environments via `ldrs_env::child_env`.
- **Postgres identifiers:** Do not blindly double-quote column or table identifiers in `ldrs-postgres` — Snowflake emits `UPPERCASE` column names that intentionally fold to lowercase in Postgres, and table names are `schema.table`.
- **Delta safety:** Read Delta state through `delta-kernel-rs`; refuse unsupported `TableFeature`s rather than silently corrupting foreign tables.

## Releases

- Conventional Commits (`cliff.toml` sets `breaking_always_bump_major = false`, so `feat` or `!` bumps minor on `0.x`). Version/changelog bumps run through `scripts/cliff.sh`.
