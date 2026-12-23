<!-- markdownlint-disable MD033 MD041 -->
<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/hodor-logo.svg">
    <img src="docs/assets/hodor-logo-light.svg" width="420" alt="dbt-hodor: Hold Old Data, Or Rebuild">
  </picture>
</p>

<h1 align="center">dbt-hodor</h1>

<p align="center">
  <a href="https://github.com/alaturqua/dbt-hodor/actions/workflows/ci.yml"><img src="https://github.com/alaturqua/dbt-hodor/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <img src="https://img.shields.io/badge/python-3.10%2B-blue" alt="Python 3.10 or newer">
  <img src="https://img.shields.io/badge/dbt--core-1.12-orange" alt="dbt-core 1.12">
  <img src="https://img.shields.io/badge/license-Apache--2.0-green" alt="Apache-2.0">
  <a href="https://alaturqua.github.io/dbt-hodor/"><img src="https://img.shields.io/badge/docs-online-informational" alt="Documentation"></a>
</p>

**[Documentation](https://alaturqua.github.io/dbt-hodor/)** | **[Interactive guide](https://alaturqua.github.io/dbt-hodor/guide/)** with a run simulator | **[Design spec](https://alaturqua.github.io/dbt-hodor/design/)**

dbt-hodor is a free, self-hosted alternative to dbt Labs' [dbt State](https://docs.getdbt.com/docs/deploy/dbt-state-about). It runs inside dbt. For every selected node it decides whether to reuse the object that is already in the warehouse or to build it again. A node is reused when its logic has not changed and its upstream data has not changed since the last build.

It needs no dbt platform account and sends nothing to external services. State lives in a Delta table on Databricks, in a Trino table, in a Postgres database such as Databricks Lakebase, or in a local DuckDB file. It supports the `databricks`, `trino`, `snowflake` and `duckdb` adapters on dbt-core: see [Adapters](https://alaturqua.github.io/dbt-hodor/adapters/). On dbt v2 it runs as a local state server, `dbt-hodor serve`: see [dbt v2](https://alaturqua.github.io/dbt-hodor/dbt-v2/) and [dbt-core and dbt v2](https://alaturqua.github.io/dbt-hodor/dbt-core-vs-dbt-v2/).

> **Status: early development.** hodor has end-to-end tests on dbt-duckdb. Live tests ran on a Databricks SQL warehouse (dbt-core, including a clone, and dbt v2), on Trino with the Iceberg connector and on a Lakebase Postgres store. The live test for Snowflake exists, but did not run for the current version. [The test docs](https://alaturqua.github.io/dbt-hodor/development/#tests) list what they cover. It has not run in a large production project yet. Before enabling reuse in production, run in shadow mode for at least a week of scheduled runs and review its decisions. See [the rollout guidance](https://alaturqua.github.io/dbt-hodor/operations/#rollout). Changes between releases, including the breaking ones, are in [Upgrading](https://alaturqua.github.io/dbt-hodor/upgrading/).

## Why "hodor"

The name is a backronym: **H**old **O**ld **D**ata, **O**r **R**ebuild. That is the only decision hodor makes, once per node.

hodor holds the door in front of your warehouse. A node gets through to a rebuild only when its code changed or new data arrived upstream. Everything else keeps the data it already has.

## How it works

For each node in `dbt run`, `dbt build`, `dbt test`, `dbt seed` or `dbt snapshot`, hodor:

1. **Hashes the logic.** For a seed this is the CSV file. Otherwise the compiled SQL is normalized with [sqlglot](https://github.com/tobymao/sqlglot) (in the dialect of the target's adapter), so case, quoting, comments and table aliases do not count as changes. Values that differ on every run, such as `invocation_id`, are replaced first. The node config is hashed as well.
2. **Checks the upstream data.** Each upstream table has a data version. On Databricks it comes from the Delta commit history; maintenance commits such as `OPTIMIZE` or `VACUUM` do not count as data changes. On Trino it comes from the Iceberg snapshot history or the Delta Lake commit history, on Snowflake from `SYSTEM$LAST_CHANGE_COMMIT_TIME` with the `created` and `last_ddl` times, and on DuckDB it is a content fingerprint. See [Adapters](https://alaturqua.github.io/dbt-hodor/adapters/).
3. **Decides.** It compares both against the record of the node's last build and returns `reuse` or `build`, with a reason code.
4. **Records.** It appends one record per node to the state table.

A run with no code changes skips sqlglot entirely: when the compiled SQL is byte-identical to the last build, hodor reuses the stored analysis. For 10,000 compiled models, hashing then takes about 0.1 seconds instead of about 4 minutes.

### Safety: fail open

Every failure leads to a build, never to a reuse. An error while deciding, a store that cannot be read, a table whose data version is unknown, an input hodor cannot trace (for example `read_files(...)`): in each case the node builds as plain dbt would. hodor does not fail a dbt run, with three exceptions: a `state:` selector that cannot compare fails the run; an incremental node whose partial clone cannot be dropped fails that node; and on dbt-core, `--defer` without `--state` fails the run when hodor cannot supply the base target. See [Decision rules](https://alaturqua.github.io/dbt-hodor/how-it-works/decision-rules/#state-selection) and [Defer without --state](https://alaturqua.github.io/dbt-hodor/how-it-works/decision-rules/#defer-without-state).

`dbt-hodor explain -s <model>` shows the reason for one node, with the hashes and upstream data versions it compared. The rules and all reason codes are in [Decision rules](https://alaturqua.github.io/dbt-hodor/how-it-works/decision-rules/).

## Install

```sh
pip install dbt-hodor
```

Install it next to dbt and your adapter; dbt loads it by itself. [Getting started](https://alaturqua.github.io/dbt-hodor/getting-started/) lists what to install per adapter and has a local DuckDB example.

## Modes

| Mode | Behavior |
| --- | --- |
| `off` | hodor does nothing. |
| `shadow` (default) | hodor decides and records, but every node builds. Use it to check the decisions before you trust them. |
| `on` | hodor reuses nodes. |

Installing the package never skips anything until someone sets `on`.

## Configuration

hodor's settings go on the `profiles.yml` target:

```yaml
# profiles.yml
my_project:
  target: prod
  outputs:
    prod:
      type: databricks
      catalog: my_catalog
      # ... connection settings ...
      hodor_mode: shadow
      hodor_schema: ops
      # state table: my_catalog.ops.hodor_state
    local:
      type: duckdb
      path: dev.duckdb
      hodor_store: duckdb
      # state table: main.hodor_state in .hodor/state.duckdb
```

Per node, hodor reads the same `state:` block as dbt State, so a project can switch between the two:

```yaml
# dbt_project.yml
models:
  my_project:
    +state:
      lag_tolerance: 4h
      require_fresh_data_from: any
```

All settings, node configs, environment variables and defaults are in [Configuration](https://alaturqua.github.io/dbt-hodor/configuration/). [State stores](https://alaturqua.github.io/dbt-hodor/stores/) describes where the state can live.

The state table decides what gets skipped in every target that uses it. Grant `MODIFY` on it only to the job service principals.

## Scope

hodor decides for `table`, `incremental` and `view` models, seeds, snapshots and data tests, on dbt-core 1.12.x. Everything else, such as Python and microbatch models, always builds as plain dbt. The full list is under [Scope](https://alaturqua.github.io/dbt-hodor/operations/#scope), next to the [known limits](https://alaturqua.github.io/dbt-hodor/operations/#known-limits).

- [Slim CI](https://alaturqua.github.io/dbt-hodor/slim-ci/): `--defer`, `state:` selectors and clones from a base target.
- [dbt v2](https://alaturqua.github.io/dbt-hodor/dbt-v2/): `dbt-hodor serve`, the state server for dbt 2.0.8.

## Development

Requires [uv](https://docs.astral.sh/uv/). Local development and tests run on DuckDB, with no Databricks access.

```sh
uv sync
uv run pytest
uv run ruff check
uv run ruff format
```

The live Databricks test is opt-in: see [Development](https://alaturqua.github.io/dbt-hodor/development/#tests).

To build a wheel from the source checkout, run `uv build`.

## Contributing

Issues and pull requests are welcome. [CONTRIBUTING.md](https://github.com/alaturqua/dbt-hodor/blob/main/CONTRIBUTING.md) has the setup, the
checks to run, and what a decision change needs. A wrong reuse, where hodor skipped a node
it should have rebuilt, is a security-grade bug: report it privately through the Security tab.

## License

Apache-2.0. [NOTICE](https://github.com/alaturqua/dbt-hodor/blob/main/NOTICE) carries the attribution for the derived files and the trademark
notice; [LICENSE](https://github.com/alaturqua/dbt-hodor/blob/main/LICENSE) is the full licence text.
