# dbt-hodor design

Status: approved 2026-10-20

This page keeps the goal, the scope and the reasons behind the design. How hodor works now is on the other pages, listed in [section 4](#4-where-the-details-are). The full spec as approved is in the git history of this file.

Name: **hodor**, for "Hold Old Data, Or Rebuild". Distribution `dbt-hodor`, Python module `dbt_hodor`.

## 1. Goal

dbt-hodor is a free, self-hosted alternative to dbt Labs' dbt State. During a dbt run it decides for each selected node whether to **reuse** the existing object or **build** it. It reuses a node when the node's logic is unchanged and its upstream data has not changed since the last build, or changed within the node's `lag_tolerance`.

Requirements:

- Runs inside dbt-core 1.12.x with dbt-databricks 1.13.0 on Unity Catalog. Development and tests use dbt-core 1.12.6.
- Needs no dbt platform account and sends nothing to external services.
- Stores state in a Delta table (default on Databricks), in a Trino table, in a Postgres database such as Databricks Lakebase, or in a local DuckDB file.
- Uses the dbt State model configs (`state:` block), so projects can switch between the two.
- Works in Databricks `dbt_task` jobs. Every command in a `dbt_task` must start with `dbt` (`databricks/sdk/service/jobs.py:1562`), so a wrapper CLI is not an option. hodor must load inside the dbt process.
- Supported adapters: `databricks` for real environments, and `duckdb` (dbt-duckdb) for local development and tests. Local work runs end to end on DuckDB, with no Databricks access. `trino` (dbt-trino) is supported for the Iceberg and Delta Lake connectors (Delta Lake connector: unit tests only). `snowflake` (dbt-snowflake 1.12.4) is supported with the state in DuckDB or Postgres. hodor disables itself on any other adapter, and on any adapter other than `databricks` when the store is `delta`.

Main target: large scheduled dbt runs on Databricks that rebuild every model in scope on every run, even when most inputs have not changed.

## 2. Background

- dbt State consists of an open-source client (Apache-2.0, `github.com/dbt-labs/dbt-state`, commit `b0f3030`) and a closed gRPC service. The client collects inputs (compiled SQL, upstream last-modified times, configs) and runs the actions. The service makes every decision: SQL normalization and hashing, freshness and `lag_tolerance`, clone candidates, and explain text. hodor reuses the client's dbt integration and replaces the service with local code.
- dbt-core 1.12.5 has no dbt State logic. It does define `RunStatus.Reused` (`dbt/artifacts/schemas/results.py:68,77`): this status counts as success, does not skip children, is not retried, and is shown in the run summary.
- dbt plugins load automatically from any installed top-level module named `dbt_*` that has a `plugins` list (`dbt/plugins/manager.py:84-85,134-140`). The plugin hooks run at parse time only, so changing node execution needs monkeypatches, which is what upstream does. All upstream patch points exist unchanged in dbt-core 1.10.19 to 1.12.6.
- The module names `dbt_state` and `dbt_run_cache` are only loaded behind a flag in dbt-core 1.12 betas and 1.13, so hodor uses `dbt_hodor`.
- dbt-databricks adapter responses carry no `rows_affected` (`dbt/adapters/databricks/handle.py:92-97`). Data changes must therefore come from the Delta commit log.

## 3. Scope

### In scope

- Per-node decision for `dbt run`, `dbt build`, `dbt test`, `dbt seed` and `dbt snapshot`: reuse or build.
- Models materialized as `table`, `incremental` (append, merge, delete+insert, insert_overwrite, replace_where) and `view`. An unset incremental strategy counts as merge, the dbt-databricks default (upstream wrongly maps it to append). Custom strategies build as unsupported. These are the dbt-databricks 1.13.0 strategies (`valid_incremental_strategies`, `impl.py:987`) except `microbatch`.
- Seeds and snapshots. Both follow the table rules. A seed's code hash is the sha256 of its CSV file with line endings normalized: dbt's own checksum covers only the path for seeds above `--maximum-seed-size-mib`. `dbt seed --show` always builds, because it prints each result's loaded table.
- Data tests (generic and singular): the recorded result is replayed when nothing they test has changed.
- Model configs `lag_tolerance`, `require_fresh_data_from`, `compare_unrendered_code`, `execute_hooks_on_any_reuse`.
- `--full-refresh` always builds.
- Modes `off`, `shadow` (decide and record, but always build) and `on`.
- State stores `delta`, `trino`, `duckdb` and `postgres` (alias `lakebase`).
- `dbt-hodor explain` and `dbt-hodor prune`.

### Out of scope, always built as normal dbt

- Python models, microbatch models, materialized views, streaming tables, metric views, custom materializations and unit tests. Reasons: microbatch windows depend on the run time, so a reuse could skip a new window; Python models have no SQL to trace inputs from; dbt-databricks already turns an unchanged metric view into `select 1`; unit tests may come later.

Configs that are out of scope are accepted and ignored, with one warning per run.

Since this spec was written, three things moved from out of scope to supported:

- `defer_to_target`, `allow_clones` and `pre_clone`: state selection, defer without `--state` and clones from the base target. See [Configuration](configuration.md) and [Decision rules](how-it-works/decision-rules.md#cloning-from-the-base-target).
- `state:` selectors backed by hodor's records.
- dbt v2 (Fusion), through the local state server `dbt-hodor serve`. See [dbt v2](dbt-v2.md).

## 4. Where the details are

| Topic | Page |
| --- | --- |
| Modules and packaging | [Development](development.md#project-layout) |
| Steps of a run | [Run flow](how-it-works/run-flow.md) |
| Rules and reason codes | [Decision rules](how-it-works/decision-rules.md) |
| Code and config hashes | [Hashing](how-it-works/hashing.md) |
| Data versions | [Data versions](how-it-works/data-versions.md) and each [adapter](adapters/index.md) |
| Upstream tables of a node | [Lineage](how-it-works/lineage.md) |
| State table and its columns | [State stores](stores/index.md), [Records](stores/records.md) |
| Settings | [Configuration](configuration.md) |
| Errors, rollout, `explain` and `prune` | [Operations](operations.md) |
| Tests | [Development](development.md#tests) |

## 5. Design decisions

- **Every failure leads to a build, never to a reuse.** The exceptions, which fail instead, are under [Fail open](operations.md#fail-open).
- **The engine is a pure function.** It takes the node facts, the latest record and the upstream versions, and returns a decision with a reason code. All rules are tested without dbt or a warehouse.
- **Few modules touch dbt internals.** Node execution can only be changed with monkeypatches, so they stay in `plugin.py`, `state_config.py` and `patches.py`. Tests check that every patched symbol exists in the installed dbt-core with the expected signature, so a dbt upgrade fails in CI instead of at run time.
- **Data versions are opaque tokens, compared only for equality.** The Delta token holds the commit time next to the version, because a dropped and recreated table starts its versions again. An unknown Delta operation counts as a change: that can cost a build, never a wrong reuse.
- **The state table uses text and bigint only**, with JSON as text and times as epoch milliseconds in UTC. The same schema works on every store, and session time zones do not matter.
- **Warehouse stores use dbt's own connection.** hodor needs no other credentials or drivers there.
- **No default schema for `delta`.** hodor writes nothing to a catalog until someone names the schema (decided 2026-10-20: an existing operations schema, set with `hodor_schema`).
- **The default mode is `shadow`** (decided 2026-10-20). Installing the package never skips anything.
- **Both install paths are supported**: a wheel in a Unity Catalog volume and a package index (decided 2026-10-20).
- **hodor must cost far less than the work it saves.** With no code changes it runs no sqlglot, and its CPU time per node stays under 1 ms without metadata queries. Each table's data version is read at most once per run, and again only after hodor builds that table. sqlglot is CPU-bound Python and does not run in parallel across dbt threads, so skipping it matters more than threading.

## 6. Spike results (2026-10-20, a Unity Catalog dev workspace, scratch schema)

1. **`last_altered` does not move on data writes.** It stayed the same after INSERT (2 rows and 0 rows), MERGE (0 and 1 rows), UPDATE, DELETE and INSERT OVERWRITE. It moved on CREATE TABLE, SET TBLPROPERTIES, column and table comments, ANALYZE, CREATE OR REPLACE TABLE AS SELECT and CLUSTER BY. So it cannot tell whether a table changed, and every table gets `DESCRIBE HISTORY`.
2. **History matches the [data version rules](adapters/databricks.md#data-version).** Zero-row WRITE, MERGE, UPDATE and DELETE commits appear with all row metrics at 0 (MERGE: `numTargetRowsInserted`, `numTargetRowsUpdated`, `numTargetRowsDeleted`, `numOutputRows` all 0), so they are not data changes. A `CREATE OR REPLACE TABLE AS SELECT` or `INSERT OVERWRITE` that writes 0 rows shows `numOutputRows=0` but `numRemovedFiles` above 0, so it counts. A one-row MERGE shows `numTargetRowsUpdated=1`, `numOutputRows=1`. `COMMENT ON TABLE` is recorded as `SET TBLPROPERTIES`. A column comment is recorded as `CHANGE COLUMN`, as are a widened type, a changed nullability and a moved column, so `CHANGE COLUMN` counts as a data change. ANALYZE writes no commit. OPTIMIZE on a single-file table writes no commit. VACUUM writes `VACUUM START` and `VACUUM END`. `operationMetrics` values are strings.
3. `DESCRIBE HISTORY` takes about 2 s per call through the CLI, including CLI start-up; the statement time itself is lower. `DESCRIBE HISTORY` on a view fails with `EXPECT_TABLE_NOT_VIEW`, so the version is unknown and dependents build. Delta paths on Volumes were not tested.
4. dbt-databricks accepts `hodor_*` keys in a profile target (validation passes) but drops them from the credentials. hodor reads them from `profiles.yml` itself and renders them with dbt's `ProfileRenderer`.
5. A typical job identity has `USE SCHEMA`, `SELECT`, `MODIFY` and `EXECUTE` on its operations schema, but not `CREATE TABLE`. The Delta store therefore probes the table first and creates it only when missing; an admin creates it once with `dbt-hodor ddl`. Every identity with `MODIFY` on that schema can write the state table, so check who holds it.
6. dbt_artifacts 2.11.1 uploads `status` as text, so reused models are stored with status `reused`. Its own models filter on `status = 'success'` (for example `dim_dbt__current_models.sql:35`, `fct_dbt__model_performance.sql:37`), so reused runs drop out of performance and consumption figures, and "current models" keeps the last real build. Replayed tests keep `pass`, `warn` or `fail`, with an execution time near 0.

## 7. License and provenance

Apache-2.0. Derived code is confined to `plugin.py` and `patches.py`, each carrying the
upstream copyright header and a note of what was modified. Every other module is written new
for hodor, which has no runtime or package dependency on upstream.

Attribution and trademarks: [License](license.md) and `NOTICE`.
