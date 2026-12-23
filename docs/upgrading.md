# Upgrading

What changes for a running project from one release to the next. Each release lists breaking changes first: things that make nodes build, change the records, or need a change in your setup. The full list of commits is in the [changelog](https://github.com/alaturqua/dbt-hodor/blob/main/CHANGELOG.md).

Until 1.0, the settings and the record schema may change in a minor release.

## Not released yet

### Behavior changes

- **`duckdb` is the default store on the `duckdb` and `snowflake` adapters.** Before, the default there was `delta`, which turned hodor off. A target without `hodor_store` now runs hodor in shadow mode: every node builds as before, and hodor writes its records to `.hodor/state.duckdb` in the project. If the target sets `hodor_mode: on`, nodes are reused from the second run. Add `.hodor/` to `.gitignore`, or set `hodor_mode: off` to keep hodor off. It needs `pip install "dbt-hodor[duckdb]"`; without the package hodor warns and everything builds. A `hodor_store` you set still wins.

## 0.7.0

No breaking changes. Nothing rebuilds because of this upgrade.

### New

- **`dbt-hodor doctor`** checks the setup of a project and says what is missing. See [Operations](operations.md#check-the-setup).

### Fixes

- **`dbt-hodor explain` and `dbt-hodor prune` run without `--project-dir` and `--profiles-dir` again.** They stopped with `AttributeError: 'Flags' object has no attribute 'PROJECT_DIR'` (or `PROFILES_DIR`) unless both were given. All releases up to 0.6.0 have this code.

## 0.6.0

### Breaking changes

- **The `v2` extra is now called `serve`.** Install dbt v2 support with `dbt-hodor[serve]`. Change `dbt-hodor[v2]` wherever you install it: pip and uv only warn about an extra that does not exist, so the install succeeds without `grpcio`, and `dbt-hodor serve` then exits with a message unless something else installed them. Nothing changes if you do not use `dbt-hodor serve`.

### Fixes

- **dbt-hodor installs with pip 24.2 to 25.3 again.** These versions read the extra name `v2` as a version number and stopped with `InvalidVersion: 'duckdb'`, with or without the extra. 0.4.0, 0.4.1 and 0.5.0 are affected.

## 0.5.0

### Behavior changes

- **More volatile functions are seen.** Among them `current_time()`, `localtime`, `current_role()`, `current_warehouse()` and `seq4()` on Snowflake, `input_file_name()` and `getvariable()` on Databricks, `current_groups()` on Trino, and `nextval()` and `get_current_timestamp()` on DuckDB. [Hashing](how-it-works/hashing.md#volatile-functions) has the full list. A model that uses one of them outside a stamp column builds on its first run after the upgrade that is outside `lag_tolerance`, and from then on as its class says: a function of the `always` class makes the model build on every run outside `lag_tolerance`. `evaluate_volatile_sql: false` on a model counts no volatile function for it. No other node builds: `hash_version` stays `2`, and the first run after the upgrade parses every node's SQL once.
- **Delta: `CHANGE COLUMN` counts as a data change.** Delta records a column comment, a widened column type, a changed nullability and a moved column under this one operation, and the last three change what a `select *` reads. Until now hodor ignored all of them. A table whose newest commit that counts is now a `CHANGE COLUMN`, for example one built with `persist_docs` column comments, gets a new data version: it builds once with `target_modified`, and the nodes that read it build once too. After that, a column comment written outside a build rebuilds the nodes that read the table. This also applies to the Delta Lake connector on Trino.

### New

- **`hodor_auto_prune`.** `true` deletes the records older than `hodor_lookback_days` at the end of each dbt-core run. Off by default. See [Configuration](configuration.md).

## 0.4.1

### Behavior changes

- **dbt v2: the server waits for the store once per run.** Decisions, state selection and defer share one wait of 30 seconds. It was 2 seconds per decision, so a slow store made nodes build with `store_slow` that now wait for their records, and a hung store cost every node 2 seconds. For decisions the wait is one budget per project and target and per run, and no request waits more than 30 seconds. Nothing to set.
- **dbt v2: a store that failed to open is opened again at the next run.** Before, every decision built until the server restarted.
- **`dbt-databricks` 1.13.0 merges `tblproperties` across config levels.** A project that sets them at more than one level can see one build with `config_changed` after upgrading the adapter. See [Databricks](adapters/databricks.md#limits).
- **dbt v2: records are read again for each run.** Before, the server loaded the records once, so another process's builds were not seen until it restarted, and records that were pruned or deleted stayed in memory. Each `ValidateClientVersion` now starts a reload from an empty copy, keeping only the records this server wrote that are not yet stored. A node whose records are still loading builds rather than reusing from the earlier run's copy.
- **dbt v2: records carry the `x-dbt-invocation-id` of their request.** Without the header they carry the id of the latest `ValidateClientVersion`, as before. Tested with the header sent by the tests; not checked live against dbt.
- **Postgres store: the first open of an existing table builds an index.** hodor creates `<hodor_table>_lookup` on `(project_name, target_name, recorded_at_ms)` if it is missing, which on a large table blocks appends while it runs. The build is limited to 10 seconds (`SET LOCAL statement_timeout`); if it times out, or the role does not own the table, the index is not created, reads stay slower and the next open tries again. `dbt-hodor ddl --store postgres` prints the statement for creating it by hand. Connection attempts to Postgres now give up after 10 seconds.

## 0.4.0

### Behavior changes

- **A project that already sets `defer_to_target`, `allow_clones` or `pre_clone` changes behaviour.** Nodes can now be cloned, and `state:` selectors without `--state` use hodor's records. Set `allow_clones: false` to keep clones off. On dbt v2 `allow_clones` is not read: `dbt-hodor serve` clones only with `--allow-clones` or `HODOR_ALLOW_CLONES=true`.

- **Records have a new column, `node_hashes`.** It holds the hashes of a node and its relation name as written, as JSON text. hodor adds the column when it first opens a table that lacks it, with `ALTER TABLE ... ADD COLUMN`, so the principal that runs hodor needs ALTER on the state table once. If it has no such grant, add the column yourself (`dbt-hodor ddl` prints the current table definition); until then hodor is off for the run with a warning. `dbt-hodor explain` and `prune` without `--yes` never alter the table, and read an old table without the column. Existing records keep a `NULL` value.

### New

- **dbt v2.** `dbt-hodor serve` is a local state server that dbt 2.0.8 asks whether to run each node. Install it with the `v2` extra (`serve` from 0.6.0). See [dbt v2](dbt-v2.md).
- **State selection, defer and clone on dbt-core.** With `defer_to_target` set, hodor answers `state:` selectors and `--defer` without `--state` from the base target's records, and clones unchanged tables and incremental models from the base target. `allow_clones` and `pre_clone` are read. All three were accepted and ignored before. A `state:` selector that cannot be compared with the base target fails the run. See [Decision rules](how-it-works/decision-rules.md#state-selection).
- **New reason codes.** `cloned_from_base` and `pre_cloned_from_base` (clones), `same_second_read` and `store_slow` (dbt v2). On dbt v2 the server also answers a clone dbt asks for itself with `clone_registered`, or declines it with `clones_off`.

## 0.3.1

### Behavior changes

- **Two cases that reused a node now build.** A child of a node that hodor does not decide (a Python model, a microbatch model, or a node where hodor hit an error) was compared with the data version from before its parent ran, so it could be reused after the parent wrote new rows. hodor now reads the data version again after every build. A table written by an `on-run-start` hook kept the version read before the hook ran, so its children could be reused too. When a run has `on-run-start` hooks, hodor now reads each version when a node needs it instead of all at the start, so such runs start slower. See [Run flow](how-it-works/run-flow.md).
- **Records have a new action, `carry`.** When a node is reused and its last build is older than half of `lookback_days`, hodor writes a copy of that build record with the action `carry`. The node keeps its history and does not build with `no_history` once the first build leaves the window. A query on the state table that counts builds should filter on `action = 'build'`. See [Records](stores/records.md).

### Fewer rebuilds

- Hooks that use `{{ invocation_id }}` or `run_started_at` no longer change the config hash on every run. Hooks without those values hash as before, so the upgrade itself does not rebuild nodes.
- On Databricks, when the last 20 commits of a Delta table hold no data change, hodor reads up to 1000 commits before the data version counts as unknown. See [Databricks](adapters/databricks.md).

### New

- **`dbt-hodor explain --summary`** counts the nodes of a run per decision and reason, and lists the changed upstreams behind the builds. See [Operations](operations.md).

## 0.3.0

### Behavior changes

- **`--empty` runs are not recorded.** dbt-hodor is off for the whole run. Before, an `--empty` run wrote build records, and a later normal run could reuse the zero-row tables. If you ran `--empty` on 0.2.0, run `dbt build --full-refresh` once: it builds every node and writes new records. A node that sets `full_refresh: false` is not rebuilt by the flag.
- **The default store follows the adapter.** With no `hodor_store`, the `trino` adapter uses the `trino` store. `databricks` keeps `delta`. On `duckdb` the default stays `delta`, which turns hodor off until you set `hodor_store`. A `hodor_store` you set always wins.

### New

- **Trino adapter.** hodor runs on `dbt-trino` 1.10.6 with the Iceberg and Delta Lake connectors. Data versions come from the Iceberg snapshot history and the Delta Lake commit history; see [Data versions](adapters/trino.md#data-version). The Iceberg connector was tested live on Trino 476 in Docker; the Delta Lake connector has unit tests only.
- **Snowflake adapter.** hodor runs on `dbt-snowflake` 1.12.4. The data version of a table is the `SYSTEM$LAST_CHANGE_COMMIT_TIME` token plus the `created` and `last_ddl` times; see [Data versions](adapters/snowflake.md#data-version). The state store on Snowflake is `duckdb` or `postgres` for now. A live test on a Snowflake account passed.
- **`trino` store.** The state table lives in a Trino catalog, written through dbt's connection, in the catalog `hodor_database` (default: the target's `database`) and the schema `hodor_schema`. Without `hodor_schema`, hodor is off for the run with a warning, as for `delta`. See [State stores](stores/trino.md).

## 0.2.0

### Breaking changes

- **Every node builds once after the upgrade.** The code hash no longer depends on catalog and schema names (see [Hashing](how-it-works/hashing.md)), so `hash_version` is now `2`. Records written by 0.1.x count as `code_changed`. Plan the first run after the upgrade as a full build, or run it in `shadow` mode first.

### Behavior changes

- **New reason code `upstream_code_changed`.** A node that reads through a view builds when that view has other code than at the node's last build, also when no upstream table has new data. Changes through macros and variables count. Before, such a node was reused. Dashboards or alerts that list reason codes need the new one. See [Decision rules](how-it-works/decision-rules.md).
- **A table rebuilt with 0 rows counts as new data.** A `CREATE OR REPLACE TABLE` or `INSERT OVERWRITE` that writes no rows empties the table, and its dependents now build. Before, they were reused with the old data.
- **Rule numbers from 12 on went up by one** to make room for the new rule. The reason codes of the other rules did not change.
- **A view that reads another relation than at its last build builds** (`code_changed`), for example with and without `--defer`, also with `compare_unrendered_code`.
- **Views are covered by `target_modified`.** A view's data version is now a hash of its definition in the warehouse, so a view replaced by a run without hodor builds once.
- **Rendered hooks are part of the config hash.** A hook whose SQL changes through `var()`, `env_var()` or `target` now builds the node (`config_changed`).
- **Views without records count as unknown.** A node that reads through a view hodor has no build record of builds (`unknown_upstream`) until hodor has built that view once. A base view read through `--defer` uses its compiled SQL from the `--state` manifest instead. Before, dbt's checksum of the view's file was compared, which missed changes through macros and variables.
- **Fail-open after the decision.** When replaying a recorded test result fails, the test runs (`hodor_error`) instead of failing the run. A hook that fails while it runs on reuse fails the node, as before, so no hook runs twice.

### New

- **Slim CI.** `--defer` and `--favor-state` are supported, and each push of a pull request reuses what the last push built. A table made by `dbt clone` builds once, then is reused. See [Slim CI](slim-ci.md).
