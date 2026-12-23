"""`dbt-hodor doctor`: check the setup of one target and say what is missing."""

from __future__ import annotations

import argparse
import os
from importlib.metadata import version
from typing import Any

OK, NOTE, FAIL = "ok  ", "note", "FAIL"
_MODES = {
    "on": "mode on: hodor reuses nodes",
    "shadow": "mode shadow: hodor decides and records, but every node builds. "
    "Set hodor_mode: on to reuse nodes",
    "off": "mode off: hodor does nothing",
}


def doctor(args: argparse.Namespace) -> tuple[str, bool]:
    """The report, and whether hodor can run. Creates and changes nothing."""
    from dbt_common.exceptions import DbtBaseException

    from dbt_hodor.cli import load_config
    from dbt_hodor.runtime import store_problem

    packages = ", ".join(f"{p} {version(p)}" for p in ("dbt-hodor", "dbt-core", "sqlglot"))
    lines = [(OK, packages)]
    warnings: list[str] = []
    try:
        settings, config = load_config(args, warnings.append)
    except (DbtBaseException, SystemExit) as exc:
        lines.append((FAIL, f"dbt cannot load the project or the profile: {str(exc).strip()}"))
        return _render(lines)
    adapter_type = config.credentials.type
    lines.append(
        (OK, f"project {config.project_name}, target {config.target_name} ({adapter_type})")
    )
    problem = store_problem(adapter_type, settings.store)
    if problem:
        lines.append((FAIL, f"hodor is off: {problem}"))
        # what the wrong store misses would only point at the wrong setting
        warnings = [w for w in warnings if not w.startswith("store ")]
    turned_off = [w for w in warnings if w.endswith("off for this run")]
    lines += [(FAIL if w in turned_off else NOTE, w) for w in warnings]
    if not problem and not turned_off:
        lines.append((OK if settings.mode == "on" else NOTE, _MODES[settings.mode]))
        if settings.mode != "off":
            lines.append(_check_store(settings, config))
    return _render(lines)


def _check_store(settings: Any, config: Any) -> tuple[str, str]:
    from dbt_hodor.cli import warehouse_adapter
    from dbt_hodor.providers import store_executor
    from dbt_hodor.session import open_store
    from dbt_hodor.store import StoreError

    name = f"store {settings.store}"
    if settings.store == "duckdb":
        path = os.path.join(config.project_root, settings.path)
        if settings.path != ":memory:" and not os.path.exists(path):
            try:
                import duckdb  # noqa: F401
            except ImportError:
                return FAIL, f"{name} needs duckdb: pip install 'dbt-hodor[duckdb]'"
            return OK, f"{name}: the first run creates {path}"
    adapter = warehouse_adapter(settings, config)
    if adapter is not None:
        try:
            store_executor(adapter)("select 1")
        except Exception as exc:  # noqa: BLE001 - any adapter error means no connection
            return FAIL, f"{name}: cannot query the warehouse: {exc}"
    try:
        store = open_store(settings, config, adapter, read_only=True)
    except StoreError as exc:
        return FAIL, f"{name}: {exc}"
    try:
        records = store.invocation(config.project_name, config.target_name, None)
    except StoreError as exc:
        hint = "" if adapter is None else " hodor creates the table, but not the schema."
        return NOTE, f"{name}: no readable state table, as before the first run.{hint} {exc}"
    finally:
        store.close()
    if not records:
        return OK, f"{name}: readable, no records of this project and target yet"
    return OK, f"{name}: readable, {len(records)} records from the latest run"


def _render(lines: list[tuple[str, str]]) -> tuple[str, bool]:
    healthy = all(status != FAIL for status, _ in lines)
    end = "No problem found." if healthy else "hodor cannot run: fix the FAIL lines."
    return "\n".join([*(f"{status}  {text}" for status, text in lines), end]), healthy
