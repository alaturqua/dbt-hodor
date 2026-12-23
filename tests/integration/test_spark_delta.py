"""hodor's Delta SQL on open-source Spark with Delta Lake. Opt in: `pytest -m spark`.

Needs a Spark Connect server with Delta Lake (see docs/development.md for the Docker command) at
HODOR_TEST_SPARK_REMOTE (sc://localhost:15002). It runs the SQL of the Databricks provider and of
the `delta` store. It runs no dbt: dbt-databricks connects to Databricks only.
"""

from __future__ import annotations

import os
import uuid
from datetime import datetime, timezone

import pytest

pytestmark = pytest.mark.spark

REMOTE = os.environ.get("HODOR_TEST_SPARK_REMOTE", "sc://localhost:15002")

pytest.importorskip("pyspark.sql.connect")

from pyspark.sql import SparkSession  # noqa: E402

from dbt_hodor import providers  # noqa: E402
from dbt_hodor.core.records import Record  # noqa: E402
from dbt_hodor.store.delta import DeltaStore  # noqa: E402

try:
    spark = SparkSession.builder.remote(REMOTE).getOrCreate()
    spark.sql("select 1").collect()
except Exception as exc:  # noqa: BLE001 - any failure means no server to test against
    pytest.skip(f"Spark not reachable at {REMOTE}: {exc}", allow_module_level=True)

CATALOG = "spark_catalog"


def query(sql: str) -> tuple[list[str], list[tuple]]:
    frame = spark.sql(sql)
    # Spark Connect returns naive local times; the Databricks driver's times carry a zone.
    rows = [
        tuple(v.astimezone(timezone.utc) if isinstance(v, datetime) else v for v in row)
        for row in frame.collect()
    ]
    return frame.columns, rows


def execute(sql: str) -> list[tuple]:
    return query(sql)[1]


@pytest.fixture(scope="module")
def schema():
    name = f"hodor_{uuid.uuid4().hex[:8]}"
    execute(f"create schema {CATALOG}.{name}")
    yield name
    execute(f"drop schema {CATALOG}.{name} cascade")


@pytest.fixture
def version(monkeypatch):
    """The data version of a relation, read without the run's cache."""
    monkeypatch.setattr(providers, "fetch", lambda adapter, sql: query(sql))
    return lambda key: providers.DeltaProvider(None)._query(key)


def test_data_version_moves_on_data_changes_only(schema, version):
    table = f"{CATALOG}.{schema}.orders"
    execute(f"create table {table} (id int, note string) using delta")
    execute(f"insert into {table} values (1, 'a'), (2, 'b'), (3, 'c')")
    seen = [version(table)]
    assert seen[0].known
    now = int(execute(providers.DeltaProvider.clock_sql)[0][0])
    assert abs(now - seen[0].changed_at_ms) < 300_000

    for change in (
        f"insert into {table} values (4, 'd')",
        f"update {table} set note = 'z' where id = 1",
        f"delete from {table} where id = 2",
        f"merge into {table} t using (select 9 as id, 'm' as note) s on t.id = s.id "
        "when not matched then insert *",
        f"alter table {table} add columns (extra string)",
        f"insert overwrite {table} select 1, 'a', 'x'",
        f"create or replace table {table} using delta as select 1 as id, 'a' as note",
        f"truncate table {table}",
    ):
        execute(change)
        seen.append(version(table))
        assert seen[-1].known, change
        assert seen[-1].token != seen[-2].token, change

    execute(f"insert into {table} values (5, 'e')")
    execute(f"insert into {table} values (6, 'f')")
    before = version(table)
    for maintenance in (
        f"optimize {table}",
        f"vacuum {table}",
        f"alter table {table} set tblproperties ('owner_note' = 'x')",
    ):
        execute(maintenance)
        assert version(table) == before, maintenance


def test_a_missing_table_has_no_version(schema, version):
    provider = providers.DeltaProvider(None)
    assert not provider.version(f"{CATALOG}.{schema}.missing").known


def record(record_id: str, recorded_at_ms: int, **changes: object) -> Record:
    values = {
        "invocation_id": "inv1",
        "project_name": "shop",
        "target_name": "prod",
        "node_key": "model.shop.orders",
        "unique_id": "model.shop.orders",
        "resource_type": "model",
        "mode": "on",
        "decision": "build",
        "reason": "no_history",
        "action": "build",
        "status": "success",
        "text_hash": "it's a \\ backslash,\na newline and ünïcode",
        "upstreams": {"c.s.raw": "7@1", "c.s.gone": None},
        "node_hashes": {"engine": "v1"},
        "built_at_ms": recorded_at_ms,
    } | changes
    return Record(record_id=record_id, recorded_at_ms=recorded_at_ms, **values)


def test_state_store_round_trip(schema):
    def store(**options):
        return DeltaStore(CATALOG, schema, "hodor_state", execute, **options)

    old, new = record("r1", 1_000), record("r2", 2_000, invocation_id="inv2")
    store().append([old, new])
    again = store()  # opens the existing table
    assert again.load("shop", "prod", 0) == {new.node_key: new}
    assert again.load("shop", "prod", 0, before_ms=2_000) == {old.node_key: old}
    assert again.load("shop", "dev", 0) == {}
    assert again.load_latest("shop", "prod", 0, any_status=True, reused=True) == {new.node_key: new}
    assert again.invocation("shop", "prod", None) == [new]
    assert again.invocation("shop", "prod", "inv1") == [old]
    assert again.prune("shop", "prod", 1_500, delete=False) == 1
    assert again.prune("shop", "prod", 1_500, delete=True) == 1
    assert store(read_only=True).invocation("shop", "prod", "inv1") == []


def test_state_table_from_an_old_version_gets_the_new_column(schema):
    DeltaStore(CATALOG, schema, "old_state", execute)
    table = f"{CATALOG}.{schema}.old_state"
    execute(f"alter table {table} set tblproperties ('delta.columnMapping.mode' = 'name')")
    execute(f"alter table {table} drop column node_hashes")
    first = record("r1", 1_000)
    store = DeltaStore(CATALOG, schema, "old_state", execute)
    store.append([first])
    assert store.load("shop", "prod", 0) == {first.node_key: first}
