"""Run by install.yml with the Python that has the built wheel. Not a pytest test: that
environment has no dev dependencies."""

import os
import subprocess
import sys
import tempfile
from importlib.metadata import version
from pathlib import Path

import dbt_hodor.v2.server  # noqa: F401 - the serve extra is complete

BIN = Path(sys.executable).parent
PROFILE = """\
smoke:
  target: dev
  outputs:
    dev: {type: duckdb, path: warehouse.duckdb, hodor_mode: "on", hodor_store: duckdb}
"""


def run(*command: str) -> str:
    done = subprocess.run(
        [str(BIN / command[0]), *command[1:]],
        text=True,
        encoding="utf-8",
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        env={**os.environ, "PYTHONUTF8": "1"},
    )
    print(done.stdout)
    if done.returncode:
        raise SystemExit(f"{command[0]} failed with exit code {done.returncode}")
    return done.stdout


for package in ("dbt-hodor", "dbt-core", "sqlglot", "dbt-duckdb", "duckdb", "grpcio"):
    print(package, version(package))
os.chdir(tempfile.mkdtemp())
Path("dbt_project.yml").write_text('name: smoke\nversion: "1.0"\nprofile: smoke\n')
Path("profiles.yml").write_text(PROFILE)
Path("models").mkdir()
Path("models/a.sql").write_text("{{ config(materialized='table') }} select 1 as id")
run("dbt", "build")
if "REUSED=1" not in run("dbt", "build"):
    raise SystemExit("the second build did not reuse the model")
run("dbt-hodor", "explain", "--project-dir", ".", "--profiles-dir", ".")
