# Development

Requires [uv](https://docs.astral.sh/uv/). Local development and tests run on DuckDB, with no Databricks access.

```sh
uv sync
uv run pytest
uv run ruff check
uv run ruff format
uv run mypy
```

`dbt-hodor` is available on [PyPI](https://pypi.org/project/dbt-hodor/).
Build a wheel from the source checkout with `uv build`.

CI builds a wheel and an sdist on every push to `main` and keeps them for 14 days, so an
installable build is always at hand without cutting a release:

```sh
gh run download -n dist            # the latest successful run on main
uv pip install dist/dbt_hodor-*-py3-none-any.whl
```

## Changelog and releases

`CHANGELOG.md` is generated from the commit history with [git-cliff](https://git-cliff.org),
so commit messages follow [Conventional Commits](https://www.conventionalcommits.org). See
[CONTRIBUTING.md](https://github.com/alaturqua/dbt-hodor/blob/main/CONTRIBUTING.md) for the
prefixes.

```sh
uv run git-cliff --unreleased --strip all   # what the next release notes would say
uv run git-cliff --output CHANGELOG.md      # rewrite the changelog
```

A release is a `v*` tag. The release workflow refuses to build when the tag and the version
in `pyproject.toml` disagree, runs the checks on the tagged commit, generates the notes for
that tag and drafts a GitHub release with the wheel and the sdist. Its PyPI publishing job
is gated by the `PUBLISH_TO_PYPI` repository variable and PyPI trusted-publisher configuration.

The benchmarks are marked `benchmark` and skipped by default. Run them with `uv run pytest -m benchmark`.

## Docs

The site is published to <https://alaturqua.github.io/dbt-hodor/> by the `Docs site`
workflow on every push to `main` that touches `docs/` or `mkdocs.yml`.

```sh
uv run --group docs mkdocs serve
uv run --group docs mkdocs build --strict
```

The docs tools live in the `docs` dependency group, not in the package dependencies.

## Project layout

```text
src/dbt_hodor/
  __init__.py    cheap import; exposes `plugins` lazily
  plugin.py      initialize(): mode check, command gate, guard, install patches
  state_config.py  make dbt merge the `state:` config key (derived from upstream)
  patches.py     patched ModelRunner.execute, test execute, result lines (model, seed,
                 snapshot, test), run-end flush
  runtime.py     one run: records and per-node decisions
  session.py     the dbt log, the profile target's hodor settings and their store
  base_target.py state selection and defer from the base target's records
  node_hashes.py what dbt-core's state:modified compares, hashed for a record
  providers.py   per-adapter metadata providers
  explain.py     dbt-hodor explain: report and text output
  cli.py         the dbt-hodor command (ddl, explain, prune, serve)
  core/          the pure modules: no dbt import and no I/O
    config.py      state: keys and hodor settings
    hashing.py     normalized SQL and config hashes (sqlglot)
    lineage.py     upstream tables per node
    metadata.py    data versions: Delta history, DuckDB fingerprint
    engine.py      decision rules
    records.py     record schema and SQL
    clone.py, defer.py, selection.py   rules for clones, defer and state selection
  store/         delta.py, duckdb.py, postgres.py, trino.py
  v2/            the dbt v2 state server (server.py) and request mapping (mapping.py)
tests/           unit tests per module
tests/e2e/       a local dbt project run with dbt-duckdb
tests/integration/  the opt-in live tests on Databricks, Trino and Snowflake
```

## How the plugin loads

dbt imports every installed top-level module named `dbt_*` that has a `plugins` attribute. `dbt_hodor` defines `plugins` through a module-level `__getattr__`, so the dbt-facing code loads only when dbt asks for it. The plugin hooks run at parse time only, so changing how nodes run needs monkeypatches. `plugin.py` and `patches.py` install them for `run`, `build`, `test`, `seed` and `snapshot`.

## Tests

- The engine has table-driven unit tests, one case per rule.
- The end-to-end test in `tests/e2e/test_duckdb.py` runs dbt-duckdb in process: first run builds, second run reuses, new upstream data rebuilds, a changed seed file rebuilds the seed and its children, a code change rebuilds, a write outside dbt rebuilds, tests replay, `--full-refresh` builds. It also covers shadow and off modes, hooks on reuse, `--vars` and model versions.
- The live test in `tests/integration/test_databricks.py` runs the same lifecycle on a Databricks SQL warehouse, including `replace_where`, a seed and a snapshot. It runs once with `use_materialization_v2` off and once with it on, and covers a contract with a primary key, a row filter and column masks (UC functions it creates in the scratch schema), date-window and stamp models, a table swapped in by `use_safer_relation_operations`, and a table with `persist_docs` column comments, including a comment written outside dbt. Column masks on tables are only asserted with v2, because dbt-databricks applies them only there. It is marked `databricks` and skipped by default. It needs these environment variables: `HODOR_DBX_HOST`, `HODOR_DBX_HTTP_PATH`, `HODOR_DBX_TOKEN`, `HODOR_DBX_CATALOG` and `HODOR_DBX_SCHEMA`. Pass a short-lived token for that one process only, for example from `databricks auth token --profile <profile>`, and never write it to a file. The test creates everything in `HODOR_DBX_SCHEMA` and drops that schema with `CASCADE` at the end, so point it at a schema that holds nothing else. On `dbt-databricks` 1.13.0, views no longer depend on `use_materialization_v2`.
- The slim CI tests in `tests/e2e/test_slim_ci.py` run a base target and a CI target on two DuckDB databases, with CI schemas through `generate_schema_name`, `--defer` with and without `--favor-state`, base views read through defer, tables made by `dbt clone`, CI records in a state table per pull request, views changed in their SQL or through a macro, and deploys with changed, added and removed models. The live slim CI test covers tables made by `dbt clone`, reuse across pushes and rebuilds after new base data; `--favor-state` and deploys are covered on DuckDB only. That test, `tests/integration/test_databricks_slim_ci.py`, also needs `HODOR_DBX_CI_CATALOG`, a second catalog in the same metastore. It builds the base target in `HODOR_DBX_CATALOG.<HODOR_DBX_SCHEMA>_slim_ci` and the CI target in `HODOR_DBX_CI_CATALOG.pr_7_<HODOR_DBX_SCHEMA>_slim_ci`, so it never shares a schema with the other live test, and drops both schemas with `CASCADE` at the end.
- The clone tests in `tests/e2e/test_state_features.py` clone by copy on DuckDB through project macros, and cover the fallbacks: `can_clone_table` false, a base table written since its build, clones off, shadow mode, a failed clone statement and one that fails after writing, and `pre_clone`. The live clone test, `tests/integration/test_databricks_clone.py`, uses the same environment variables as `test_databricks.py`. It builds the base target in `HODOR_DBX_CATALOG.<HODOR_DBX_SCHEMA>_clone` and the dev target in `<HODOR_DBX_SCHEMA>_clone_dev`, and drops both schemas with `CASCADE` at the end. It covers a shallow clone, `pre_clone`, a base table written since its build, and a changed model built over its own clone of a table with automatic liquid clustering.

    ```sh
    uv run pytest -m databricks tests/integration
    ```

    !!! warning "Not from Git Bash on Windows"

        Git Bash rewrites an environment value that looks like an absolute POSIX path when it starts a native program, so `HODOR_DBX_HTTP_PATH=/sql/1.0/warehouses/<id>` reaches Python as `C:/Program Files/Git/sql/1.0/warehouses/<id>` and the connection fails with a 404 on `OpenSession`. Use PowerShell or `cmd`, or set `MSYS_NO_PATHCONV=1`.

- The dbt v2 server tests in `tests/test_v2_server.py` and `tests/test_v2_mapping.py` call the gRPC handlers with requests built in code and with the requests recorded from dbt 2.0.8 in `tests/fixtures/v2_requests.jsonl`.

- The live test in `tests/integration/test_dbt_v2.py` runs dbt-oss 2.0.8 against a Databricks SQL warehouse, with the state server in the test process on a DuckDB store. It covers a first build and a second run that reuses, a changed seed, a failed build, `--full-refresh`, `dbt state explain`, `state:modified`, `--defer`, a clone from the base target, a stopped server, a server that never answers, an unsupported client version, `--no-manage-state`, and `dbt-hodor serve` started as a process. It sets `RUN_CACHE_FRESHNESS_TOLERANCE=0`, so a changed upstream builds, and starts the server with clones on. The default (clones off) is covered by server tests (`clones_off`, `HODOR_ALLOW_CLONES`), not live. It is marked `dbt_v2` and skipped by default. It needs the `HODOR_DBX_*` variables above and `HODOR_DBT_V2_PYTHON`, the Python of a separate virtual environment that has dbt-oss installed. It uses the schemas `<HODOR_DBX_SCHEMA>_v2` and `<HODOR_DBX_SCHEMA>_v2_dev` and drops both with `CASCADE` at the end. The test of a server that never answers waits about two minutes for dbt's timeout.

- The live test in `tests/integration/test_trino_iceberg.py` runs real dbt-trino builds on a Trino Iceberg catalog with the state in a local DuckDB file: first run builds, second run reuses, a new source row rebuilds the tables while the unchanged view stays reused, a rollback with `rollback_to_snapshot` rebuilds them, a changed view definition rebuilds the view, and `ALTER TABLE ... ADD COLUMN` on a source rebuilds a `select *` table. The test runs twice: with the state in a DuckDB file, and with `hodor_store: trino`, where it also reads the state table back from Trino and checks that run 2 reuses from those records. It was run against Trino 476 in Docker. It covers the Iceberg connector only; the Delta Lake connector has unit tests only (see [Data versions](adapters/trino.md#data-version)). It is marked `trino` and skipped by default, and skips itself when no server answers. CI runs it against the same container. `HODOR_TEST_TRINO_HOST` and `HODOR_TEST_TRINO_PORT` default to `localhost` and `8080`. The test creates one schema per run and drops it at the end.

    ```sh
    docker run -d --name hodor-trino -p 8080:8080 \
      -v "$PWD/tests/integration/trino_catalog:/etc/trino/catalog" \
      --tmpfs /data:uid=1000 trinodb/trino:476
    uv run pytest -m trino tests/integration
    ```

    The mounted directory holds the catalog file `tests/integration/trino_catalog/iceberg.properties`. Before running the test, check that the server answers: `docker exec hodor-trino trino --execute "select 1"`.

- The test in `tests/integration/test_spark_delta.py` runs hodor's Delta SQL on open-source Spark with Delta Lake in Docker: which changes move a table's data version and which do not (`OPTIMIZE`, `VACUUM`, table properties), and the `delta` state store. It runs no dbt, because dbt-databricks connects to Databricks only. It does not cover view versions and the session values, which read `information_schema.views` and `current_version()`: open-source Spark has neither. The live Databricks tests cover full runs. The client needs Python 3.11 or newer. It is marked `spark` and skipped by default:

    ```sh
    bash tests/integration/start_spark.sh   # the first start downloads Delta Lake
    uv run --with pyspark-client==4.2.1 --with "pandas<3" pytest -m spark tests/integration
    ```

- The live test in `tests/integration/test_snowflake.py` runs real dbt-snowflake builds on a Snowflake account with the state in a local DuckDB file: first run builds, second run reuses, a new source row rebuilds the tables while the unchanged view stays reused, a changed view definition rebuilds the view, `ALTER TABLE ... ADD COLUMN` on a source rebuilds a `select *` table, and a `CREATE OR REPLACE` of a source with the same columns and no rows rebuilds downstream. One source has a quoted lowercase name. A second test in the file runs no dbt: it runs insert, delete, a 0-row update, truncate, merge, `ADD COLUMN`, `COMMENT`, `CREATE OR REPLACE`, CTAS and `SWAP WITH` on one table and checks which part of the data version moves, then checks that a missing table is unknown. It uses key-pair authentication. It is marked `snowflake` and skipped by default, and it skips itself unless all of these variables are set: `HODOR_TEST_SNOWFLAKE_ACCOUNT`, `HODOR_TEST_SNOWFLAKE_USER`, `HODOR_TEST_SNOWFLAKE_PRIVATE_KEY_PATH`, `HODOR_TEST_SNOWFLAKE_ROLE`, `HODOR_TEST_SNOWFLAKE_WAREHOUSE`, `HODOR_TEST_SNOWFLAKE_DATABASE` and `HODOR_TEST_SNOWFLAKE_SCHEMA`. The test creates the schema `<HODOR_TEST_SNOWFLAKE_SCHEMA>_<short uuid>` in that database per run and drops it with `CASCADE` at the end. It runs warehouse queries, which use credits.

    ```sh
    uv run pytest -m snowflake tests/integration
    ```

    Set the variables from PowerShell, not Git Bash, which rewrites values that look like paths.

- The live test in `tests/e2e/test_postgres_state.py` runs real dbt-duckdb builds with the state in Postgres: first run records, second run reuses, new upstream data rebuilds the table while the unchanged view stays reused, a code change rebuilds. The warehouse stays DuckDB, so it tests the store and the decision path rather than a warehouse. It is marked `postgres` and skipped by default, and it works against Databricks Lakebase or any other Postgres. `HODOR_PG_SCHEMA` is dropped with `CASCADE` at the start and the end, so point it at a schema that holds nothing else.

    Lakebase, with workspace credentials for `databricks-sdk`:

    ```sh
    DATABRICKS_CONFIG_PROFILE=<profile> \
    HODOR_PG_ENDPOINT=projects/<project>/branches/<branch>/endpoints/<endpoint> \
    HODOR_PG_DATABASE=databricks_postgres HODOR_PG_SCHEMA=hodor_e2e \
    uv run pytest -m postgres tests/e2e/test_postgres_state.py
    ```

    Any other Postgres, for example one in Docker:

    ```sh
    docker run -d --name hodor-pg -e POSTGRES_PASSWORD=postgres -p 5432:5432 postgres:17
    HODOR_PG_HOST=localhost HODOR_PG_USER=postgres HODOR_PG_PASSWORD=postgres \
    HODOR_PG_DATABASE=postgres HODOR_PG_SCHEMA=hodor_e2e HODOR_PG_SSLMODE=disable \
    uv run pytest -m postgres tests/e2e/test_postgres_state.py
    ```

- The live test in `tests/integration/test_v2_postgres.py` starts `dbt-hodor serve --store postgres --port 0` as a process on a real Postgres. A gRPC client plays dbt, so it needs no dbt binary and no warehouse. It covers: `ValidateClientVersion` answering (and every decision building) while the store cannot open; a first decision with `no_history`, its confirmation, and a stop that writes the queued record; a new server process reusing the unchanged node (`no_new_data`); a record appended by another writer between two `ValidateClientVersion` calls, seen by the next decision only after the second call; and the lookup index on the state table. It also seeds 3,000 more nodes through `PostgresStore`, starts a new server and prints the time from process start to the first answered decision, asserting only that the answer is not `store_slow`. It uses the variables of the Postgres test above, passes them to the server as `HODOR_*` variables, and writes to a state table named `hodor_v2_live_<random>` that it drops at the end. It creates `HODOR_PG_SCHEMA` if it is missing and drops it only in that case, without `CASCADE`. It is marked `postgres` and skipped by default. It ran against Postgres 17 in Docker on Windows and against a Lakebase endpoint that was already awake. On Lakebase, from a Windows machine, the first decision with 3,001 nodes took about 9 s; a wake from scale to zero was not measured.

    ```sh
    docker run -d --rm --name hodor-pg -e POSTGRES_PASSWORD=postgres -p 5432:5432 postgres:17
    HODOR_PG_HOST=localhost \
    HODOR_PG_USER=postgres \
    HODOR_PG_PASSWORD=postgres \
    HODOR_PG_DATABASE=postgres \
    HODOR_PG_SCHEMA=hodor_v2_live \
    HODOR_PG_SSLMODE=disable \
    uv run --extra postgres --extra serve pytest -m postgres tests/integration/test_v2_postgres.py
    ```

    For Lakebase, set `HODOR_PG_ENDPOINT` instead of the host variables, as in the Postgres test above. The test stops the server by creating a stop file that a small launcher watches; it ends the wait of `serve` with `KeyboardInterrupt`, because Windows cannot send Ctrl-C to a child process in its own group. The shutdown that follows is the server's own.

## Line endings

Every file uses LF line endings and UTF-8 (`.editorconfig`, `.gitattributes` with `eol=lf`). On Windows, check new files with `git ls-files --eol` and aim for `w/lf`.
