# Changelog

All notable changes to this project will be documented in this file.

## [0.29.0] - 2026-12-28

### Bug Fixes

- *(core)* Schema from target fields

When no transforms were present, resolve_transform would eat the
metadata-only overrides. This ensures they always come through.


### Refactor

- *(arrow)* Logical types now Arrow extensions

Added extensions for scaled_int, varchar, and utc_timestamp. These are
types that have a logical type not expressed by the physical type. This
allows the ldrs-arrow crate to just depend on Arrow.

- *(postgres)* ColumnType in Postgres

Now that the ldrs column types are no longer in ldrs-arrow they land
where they are needed. Postgres now uses ColumnType to explicit define
the types it needs for postgres steps.

- *(core)* Target fields and results refactor

Now that the low level types have changed, we need to refactor how to
define and output columns and types.

- [**breaking**] *(shell)* ColumnSpec, results, and drop finalize

ColumnSpec needed somewhere to go and now it is fully just a result type
to express the columns.

Lua finalize is removed now.


## [0.28.0] - 2026-12-07

### Dependencies

- *(deps)* Upgrade and remove deps

parking_lot and rstest removed.


### Features

- *(cli)* SIGINT and SIGTERM

Properly handle these signals. Tries to cleanly exit the current open
stream and task. Unless a second signal is sent, then immediately exits.
Which could lead to artifacts being left over.

- *(core)* Arrow C stream source

Can now accept streams through the FFI stream reader.


## [0.27.0] - 2026-12-01

### Features

- *(postgres)* Parallel copy streams

Postgres can now break the record batch into pieces and stream each into
the destination. While no separate threads it should allow the network
to stay constantly busy.

This required removing the temp table and writing to an unlogged table
that ldrs then inserts or merges into the final table. Drop replace
stays the same.

Also removed the deprecated role param in the url. This was not
supported by Postgres. The correct way is with the options= -c role=


## [0.26.0] - 2026-11-24

### Features

- *(delta)* Add log cleanup

ldrs will now remove old log commits after a checkpoint. This happens
through normal writes (when it has been more than 10 commits since a
checkpoint) or with maintenance.


## [0.25.5] - 2026-11-23

### Bug Fixes

- *(delta)* Do not add fully deleted file

When a parquet is fully deleted (every row is in a DV), do not keep that
file in the commit. Remove it along with any DV that was attached.

Also bumps a missed arrow-60 and cleaner integration tests.

- *(delta)* Vacuum by deletion timestamp

Vacuum previously used mtime and the deletion timestamp from the commit.
This would remove files immediately, not giving a window (default 7
days).

- *(register)* Qualify table and create schema

Use either the full name in the config or parse the DB and SCHEMA from
the connection to fully qualify the table to be registered in Snowflake.

Also try to create the schema if it does not exist.


## [0.25.4] - 2026-11-18

### Bug Fixes

- *(delta)* Handle NaN and missing stats

Float values can be NaN, which throws a massive wrench in the stats.
Properly handle them for compatibility with Spark.

Also do the same with missing stats in a parquet footer.


### Build

- Move to 2024 and bump delta-kernel

Using edition 2024 and the cargo fixes for those

Bumped delta-kernel-rs which allowed the arrow/parquet/object_store
version bumpts as well


## [0.25.3] - 2026-11-13

### Bug Fixes

- *(delta)* Protocol upgrade, txn guard, inline DVs, INT96 optimize

Fix for legacy protocol upgrades, or skipping them.

txn version failure fix

Inline DVs correctly pad to multiples of 4 (Spark compat)

Optimize handles INT96 and nanosecond columns

- *(parquet)* INT96 as micros, max_bytes, abort upload

Always upgrade INT96 to micros.

max_bytes counts in memory row groups now.

Better abort on failures to not leave uploads hanging around.

- *(postgres)* Out-of-range dates error, deprecate role

Properly errors out bad dates instead of NULL.

role config option is deprecated. Use the options=-c role
instead

- *(core)* Spawned source failures

Better handling of stderr.

Better handling when a failed sink errors. Instead of dropping the
source error.

- *(config)* Results-file failure, param_keys

A results file that cannot be written no longer stops register and
finalize, and exits 3 when a destination committed.

A param_keys that is not a list is now an error instead of being
ignored.

- *(storage)* Reserved characters in paths

Properly handle #,?, and % in a path.


### Refactor

- *(parquet)* Drop unused write_parquet functions

Everything writes through the sink and this was code that just was used
in tests.


## [0.25.2] - 2026-10-13

### Bug Fixes

- *(delta)* Bump kernel to 0.29.0

Flipped physical name to kernel functions.
Vacuum scan now only pulls data it uses and fixed a small url bug.


## [0.25.1] - 2026-10-08

### Bug Fixes

- *(delta)* Columns lookup by name

Previously ldrs looked up by index which could be wrong if there was a
nested column.

Readded stats are now correct when a DV is added.

Merge keys and the watermark columns are checked before anything is
written or created.

- *(config)* Handlebars properly renders templates

Handlebars was doing HTML escaping but this is not HTML.

- *(postgres)* Many small pg fixes

Postgres now properly uses the target value.

Postgres will properly bind non-typed strings (or loosely typed param
strings).

Postgres will hand second precision timestamps.


## [0.25.0] - 2026-09-23

### Bug Fixes

- *(postgres)* Write date and smallint columns

Fixed the extracts date and smallint. These failed previously.


### Dependencies

- *(deps)* Bump delta-kernel to 0.28

delta_kernel and delta_kernel_default_engine move to 0.28.0.


### Refactor

- [**breaking**] *(config)* Configs are v2 only

The flat dest: keys are removed. Every table takes destinations.

- [**breaking**] *(config)* Remove namespaced keys

Namespaced keys only mattered when the config was v1. No way to mix keys
so these are now removed.

- [**breaking**] *(cli)* Run takes a table block

Changed this command to now just be one table execution. This changed
the args it takes.

- [**breaking**] *(cli)* Remove sf ingest

Removed this command.


## [0.24.0] - 2026-09-17

### Bug Fixes

- *(storage)* Resolve azure url

Standardize the way the different azure urls resolve into a base that
can be compared.


### Features

- *(delta)* Register a delta table in snowflake

A delta destination can now register the table in Snowflake.

Can also be ran as register only with ldrs delta register --config


### Refactor

- *(core)* Arrow dest has outcome, full_url is url

The Delta and Parquet variants of DestinationOutcome rename full_url to
url.

- *(cli)* Log fields are target and url

Structured log fields use target for a destination's resolved name, url
for its
location, and name for the task, replacing table, dest, and path.

- *(delta)* Name the caller and this library in engineInfo

commitInfo.engineInfo is now written that correctly reflects the version
of ldrs and ldrs-delta.

- *(sf)* Parse ldrs-sf exec output into result sets

Make the output from ldrs-sf parsable so it can be correctly read.

- *(cli)* --report is --results

Fixing naming.

- *(cli)* Exits 3 when data commits

Runs will now exit 1 when nothing lands (so a total failure). Or exit 3
if something fails but other steps completed with data landing
somewhere.


## [0.23.1] - 2026-09-02

### Bug Fixes

- *(delta)* Correct URL for delta-kernel

Delta kernel does not use the correct root when the url is https for
azure or s3.

See https://github.com/delta-io/delta-kernel-rs/issues/2209

- *(delta)* Delta timestamps

Delta only uses microsecond timestamps and ldrs did not respect that.
Now ldrs will widen any units below that or error on nanosecond
timestamps. This can be overriden with truncate_timestamps.

Also can use merge_keys at the source so delta destinations can be
defaulted.

- *(delta)* Deletion vectors default to file

Previously the decision to write a deletion vector file or not was based
on size. Now it takes inline_deletion_vectors. They will only be written
if this is changed to true as the default is false.

- *(delta)* Checkpoint based on table

ldrs will respect checkpointInterval from the table.


## [0.23.0] - 2026-08-31

### Bug Fixes

- *(delta)* Protocol and metaData as diffs

Changing from fixed to a diff from the actual delta table.

- fixes the remove in overwrite with deletion vectors
- properly read partitioned files
- adds in-commit timestamps

- *(duckdb)* Tests a range for duckdb

Fixes the -no-init that forced 1.5. Now there is a MIN and MAX version
that are actually tested.

The test range is no 1.2.1 to 1.5.2


### Features

- *(delta)* Optimize

Replicates, in our own way, optimize that will try and make fewer files
and remove deletion vectors. Makes reading much easier.

Not as complex as the Spark version, but it does order and optimize the
delta table.

- *(cli)* Delta optimize and maintenance commands

Adds commands to run the new features. Each can take a config or run on
a one-off table.


### Tests

- *(delta)* Spark fixture tables

Real tables from the penguin dataset that are written by Spark. Used in
the ecosystem integration tests along with Duckdb to prove ldrs is
following the delta spec.


## [0.22.4] - 2026-08-18

### Bug Fixes

- *(cli)* Added --log-format

ldrs can now output as text or json when logging.

Also have summary logs for parquet and postgres.

- *(lua)* Require Lua modules

ldrs can load lua as modules and have them loaded for lua scripts. Just
give the process a list of lua files.

This also includes all the ldrs functions, which are now loaded as:
`local ldrs = require "ldrs"`

- *(cli)* --report for JSONL run report

This parameter take a local file and it will add the phase output after
each task run. This also inspecting after a successful run and a
failure.

Always JSONL, schema is in ldrs schema finalize


### Dependencies

- *(deps)* Docs and delta

Upgraded Astro to 7.2.0

Upgraded delta-kernel to 0.27.1


## [0.22.3] - 2026-08-15

### Bug Fixes

- *(duckdb)* Fixed s3 credentials

Used object_store and mapped these over to the correct duckdb
credentials.


### Dependencies

- *(deps)* Bump delta-kernel to 0.26 and parquet to 59

Upgrading core dependencies to stay on the leading edge.


### Refactor

- *(parquet)* Replace deprecated reader and writer

Parquet 59 introduced a new type SpawnedReader. This makes the handle
usage more clear.

The writer we used also is deprecated and it was replaced with BufWriter


## [0.22.2] - 2026-08-13

### Bug Fixes

- *(delta)* Added vacuum

ldrs will now run vacuum on delta tables. You can target all the tables
in a YAML load or give an object_store URL.


## [0.22.1] - 2026-08-05

### Refactor

- *(delta)* Cloud io runtime to delta

Delta kernel engine was using its own runtime. ldrs now explicitly
passes down the runtime used for object_store io.

- *(delta)* Checkpoint writes

Delta writing will now add a checkpoint every 10 versions. This is not
on the tenth version, but rather if there are ever more than 10 or more
versions since the last checkpoint it will write one.


## [0.22.0] - 2026-08-03

### Bug Fixes

- *(spawned)* Stdin, stdout, and stderr updates

Spawned tools now have better handling for all the pipes in and out of
the process.

Better error handling with each pipe.

- *(env)* Simplified env resolution for spawned tools

Environemnts now have a clean split. ambient is all env vars that do not
start with LDRS_*.

And managed is then the subset of those that each tool wants to put back
into the spawned process.

Cleanly injected into the function to make them testable and not have
each function reliant on the environment.

- *(pg)* Read role from url

Fixes earlier url processing where the role was a non-standard param in
the PG url.

Now it uses -c role=role which is the valid way that PG will bind this.
Also removed URL parse so that PG can be keyword or have non-standard
URLs and still parse correctly.


### Chore

- *(duckdb)* Remaining code to make this work

Required code.


### Features

- *(duckdb)* DuckDB source

ldrs can spawn a duckdb binary and stream the Arrow IPC output.

Many config and credential helpers make it easy to just add SQL and let
duckdb read all the data into Arrow.


## [0.21.3] - 2026-07-24

### Bug Fixes

- *(delta)* Int/decimal fix

ldrs did not have a section to change integer columns back to decimal
when the logical type was decimal. This created issues when comparing
the columns.

- *(delta)* Fix file deletion vectors

A missing trailing slash created a bad join on the root to the deletion
vector file. Switched to the snapshot table root and it will always be
correct.

- *(finalize)* Added columns, delta output, full url, and lua helpers

Not much more to add, a lot more data flows into the finalize process.


### Performance

- *(delta,parquet)* Remove object-store requests

ldrs writes the parquets so we capture the file size after closing. Then
we use that with delta to avoid making an extra call to object-store to
get size and modified timestamp.


### Refactor

- *(config)* Stdout guard moved to cli binary

The terminal check moved to ldrs instead of core as that is the correct
abstraction.


## [0.21.2] - 2026-07-21

### Bug Fixes

- *(delta)* New delta version and dv fix

Upgraded to delta-kernel-rs to 0.25.0.

Fixed a known issue where a checkpoint would create issues with DV
descriptors. This is fixed by using the engines methods to find the
correct dv info.

- *(postgres)* Pg pools now immutable

The shared pg pool hashmap did not need to be mutable. ldrs will
construct all the connections up front and use that through all tasks.

- *(object_store)* AWS and GCP

Adding the other 2 big cloud providers. Fixed infer_env_type to properly
handle the new options.


### Refactor

- *(core)* Execution and config are split

ldrs-core holds resolved execution primitives that higher level crates
can build. The current ldrs crate now just parses YAML config and calls
ldrs-core.


## [0.21.1] - 2026-07-12

### Bug Fixes

- *(parquet)* Type resolution improvements

Bug fix for defaults leaking through. Now ldrs uses the correct decimal
datatype in arrow. And it does not default everything it does not know
to text, but will fallback to what arrow maps the column as.

- *(sf)* Better ldrs-sf handling

ldrs will now correctly bind params in the order defined in the config.

ldrs can handle multiple ldrs-sf connections in the env and execute each
ldrs-sf that owns its own env.


## [0.21.0] - 2026-07-09

### Features

- *(finalize)* Added post load Lua phase finalize

Added a phase after destinations have loaded that takes a Lua script and
can run arbitrary commands after. This is only tied to Snowflake now,
but is perfect for COPY, CREATE, etc.


## [0.20.1] - 2026-07-01

### Bug Fixes

- *(config)* Target and url lookups

URL will correct check for shouty snake_case for env vars for
destination url.

target was added so that the landing place can be different from the
source name.

Types and structs added for finalize which will allow Lua to run over
the results of what was completed.


## [0.20.0] - 2026-06-27

### Bug Fixes

- *(ldrs-storage)* Regression on file://

This started resolving to root instead. This is the fix and also
pointing towards the evenutal usage which is to only use file:// for
absolute paths and relative paths will be just strings. like rel/path or
even just .


### Features

- *(sinks)* Multi-destination pipelines

ldrs can now write the same source to multiple destinations in the same
load. This comes with a new v2 config that is roughly the same.

v1 configs will still parse and work, for now.


## [0.19.0] - 2026-06-24

### Features

- *(sinks)* Turn all destinations into sinks

## [0.18.1] - 2026-05-28

### Bug Fixes

- *(cli)* Usage cleanup and tracing filters

## [0.18.0] - 2026-05-20

### Features

- Ldrs run, arrow stdout, and ldrs schema
- Config validation

### Refactor

- *(config)* Pulling out task executor

## [0.17.4](https://github.com/johanan/ldrs/compare/v0.17.3...v0.17.4) - 2026-05-08

### Added

- engine crate split and docs start

### Other

- release v0.17.3

## [0.17.3](https://github.com/johanan/ldrs/releases/tag/v0.17.3) - 2026-04-24

### Other

- *(release-plz)* adding release-plz
- chore(move to workspace):
