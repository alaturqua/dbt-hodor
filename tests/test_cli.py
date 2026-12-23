import pytest

from dbt_hodor.cli import main


def test_ddl_delta(capsys):
    assert main(["ddl", "--database", "my_catalog", "--schema", "ops"]) == 0
    out = capsys.readouterr().out
    assert out.startswith("CREATE TABLE IF NOT EXISTS `my_catalog`.`ops`.`hodor_state` (")
    assert out.rstrip().endswith("CLUSTER BY (target_name, node_key);")
    assert "node_hashes STRING" in out


def test_ddl_duckdb_defaults_to_main(capsys):
    main(["ddl", "--store", "duckdb"])
    assert '"main"."hodor_state"' in capsys.readouterr().out


def test_ddl_rejects_bad_names_and_missing_parts():
    with pytest.raises(SystemExit):
        main(["ddl", "--database", "c", "--schema", "s`; drop table x"])
    with pytest.raises(SystemExit):
        main(["ddl", "--store", "delta", "--schema", "s"])
    with pytest.raises(SystemExit):
        main(["ddl", "--store", "postgres"])  # Postgres has no schema "main"


def test_prune_rejects_negative_days():
    # -1 would move the cutoff into the future and delete today's records
    with pytest.raises(SystemExit):
        main(["prune", "--keep-days", "-1", "--yes"])


@pytest.mark.parametrize(
    ("store", "table"),
    [
        ("delta", "`iceberg`.`ops`.`hodor_state`"),
        ("trino", '"iceberg"."ops"."hodor_state"'),
        ("duckdb", '"ops"."hodor_state"'),
    ],
)
def test_ddl_quotes_the_table_per_store(capsys, store, table):
    args = ["ddl", "--store", store, "--database", "iceberg", "--schema", "ops"]
    assert main(args) == 0
    assert f"CREATE TABLE IF NOT EXISTS {table} (" in capsys.readouterr().out


def test_ddl_trino(capsys):
    assert main(["ddl", "--store", "trino", "--database", "iceberg", "--schema", "ops"]) == 0
    assert "record_id varchar" in capsys.readouterr().out
    with pytest.raises(SystemExit):
        main(["ddl", "--store", "trino", "--schema", "ops"])


@pytest.mark.parametrize("given", [(), ("--project-dir",), ("--profiles-dir",)])
def test_explain_renders_env_var_in_a_new_process(tmp_path, given):
    # dbt renders env_var only inside an invocation context: a fresh `dbt-hodor explain`
    # process has none unless the CLI sets one. Options left out get dbt's defaults.
    import os
    import subprocess
    import sys

    pytest.importorskip("dbt.adapters.duckdb")
    from dbt_hodor.store.duckdb import DuckDBStore

    DuckDBStore(str(tmp_path / "state.duckdb")).close()
    (tmp_path / "dbt_project.yml").write_text('name: p\nversion: "1.0"\nprofile: p\n')
    (tmp_path / "profiles.yml").write_text(
        "p:\n  target: dev\n  outputs:\n    dev:\n      type: duckdb\n"
        "      path: \"{{ env_var('CLI_WH') }}\"\n      hodor_store: duckdb\n"
        "      hodor_path: \"{{ env_var('CLI_STATE') }}\"\n"
    )
    env = dict(
        os.environ,
        CLI_WH=str(tmp_path / "wh.duckdb"),
        CLI_STATE=str(tmp_path / "state.duckdb"),
    )
    code = "import sys; from dbt_hodor.cli import main; sys.exit(main(sys.argv[1:]))"
    args = ["explain", *(part for option in given for part in (option, str(tmp_path)))]
    proc = subprocess.run(
        [sys.executable, "-c", code, *args],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )
    # rendered: the store at CLI_STATE opens, and holds no records yet
    assert "no records for p/dev" in proc.stderr, proc.stderr[-1500:]


def test_ddl_postgres_prints_the_lookup_index(capsys):
    main(["ddl", "--store", "postgres", "--schema", "ops"])
    out = capsys.readouterr().out
    assert 'CREATE TABLE IF NOT EXISTS "ops"."hodor_state"' in out
    assert (
        'CREATE INDEX IF NOT EXISTS "hodor_state_lookup" ON "ops"."hodor_state" '
        "(project_name, target_name, recorded_at_ms);"
    ) in out


def test_ddl_duckdb_prints_no_index(capsys):
    main(["ddl", "--store", "duckdb"])
    assert "INDEX" not in capsys.readouterr().out


@pytest.mark.parametrize(
    ("settings", "code", "expected"),
    [
        ({}, 0, "store duckdb: the first run creates"),
        ({"hodor_store": "delta"}, 1, "set hodor_store to duckdb or postgres"),
        ({"hodor_store": "postgres"}, 1, "FAIL  store 'postgres' needs"),
        ({"hodor_store": "duckdb"}, 0, "note  mode shadow"),
        ({"hodor_store": "duckdb"}, 0, "the first run creates"),
        ({"hodor_store": "duckdb", "hodor_mode": "off"}, 0, "note  mode off"),
        ({"hodor_store": "duckdb", "hodor_path": "wh.txt"}, 1, "FAIL  store duckdb: cannot open"),
        ({"hodor_store": "duckdb", "hodor_path": "empty.duckdb"}, 0, "no readable state table"),
        ({"hodor_store": "duckdb", "hodor_path": "state.duckdb"}, 0, "no records of this project"),
        ({"hodor_store": "duckdb", "hodor_lookback_days": 0}, 0, "note  invalid"),
        ({"type": "nope"}, 1, "dbt cannot load the project or the profile"),
    ],
)
def test_doctor(tmp_path, monkeypatch, capsys, settings, code, expected):
    import json

    duckdb = pytest.importorskip("duckdb")
    pytest.importorskip("dbt.adapters.duckdb")
    from dbt_hodor.store.duckdb import DuckDBStore

    for name in ("HODOR_MODE", "HODOR_STORE", "HODOR_PATH"):
        monkeypatch.delenv(name, raising=False)
    (tmp_path / "wh.txt").write_text("not a database" * 1000)
    duckdb.connect(str(tmp_path / "empty.duckdb")).close()
    DuckDBStore(str(tmp_path / "state.duckdb")).close()
    (tmp_path / "dbt_project.yml").write_text('name: p\nversion: "1.0"\nprofile: p\n')
    target = {"type": "duckdb", "path": "wh.duckdb", **settings}
    (tmp_path / "profiles.yml").write_text(
        json.dumps({"p": {"target": "dev", "outputs": {"dev": target}}})
    )
    before = {p.name for p in tmp_path.iterdir()}
    args = ["doctor", "--project-dir", str(tmp_path), "--profiles-dir", str(tmp_path)]
    assert main(args) == code
    out = capsys.readouterr().out
    assert expected in out
    assert "hodor_schema" not in out or "postgres" in str(settings)  # no hint at a wrong setting
    assert {p.name for p in tmp_path.iterdir()} - before <= {"logs"}  # creates no state


@pytest.mark.parametrize(
    ("fails_on", "expected"),
    [
        ("select 1", ("FAIL", "cannot query the warehouse: denied")),
        ("DESCRIBE", ("note", "hodor creates the table, but not the schema")),
        (None, ("ok  ", "readable, no records")),
    ],
)
def test_doctor_checks_a_warehouse_store(monkeypatch, fails_on, expected):
    from types import SimpleNamespace

    from dbt_hodor import cli, doctor, providers, session
    from dbt_hodor.core.config import Settings

    sent = []

    def execute(sql):
        sent.append(sql)
        if fails_on == "select 1" or (fails_on and sql != "select 1"):
            raise RuntimeError("denied")
        return []

    monkeypatch.setattr(cli, "warehouse_adapter", lambda settings, config: object())
    monkeypatch.setattr(providers, "store_executor", lambda adapter: execute)
    monkeypatch.setattr(session, "store_executor", lambda adapter: execute)
    config = SimpleNamespace(project_root=".", project_name="p", target_name="dev")
    settings = Settings(mode="on", store="delta", database="c", schema="ops")
    status, text = doctor._check_store(settings, config)
    assert status == expected[0] and expected[1] in text
    assert not any(sql.lstrip().upper().startswith(("CREATE", "ALTER", "INSERT")) for sql in sent)
