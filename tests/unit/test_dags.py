"""Unit test 2 DAG phụ: cấu trúc của cc_source_guard, cc_maintenance và hàm phát hiện nguồn đổi (không cần RustFS)."""

import importlib.util
from pathlib import Path
from types import ModuleType

import pandas as pd
import pytest

from src.elt.load import bronze
from src.elt.load.config import PROJECT_DIR

DAGS_DIR: Path = PROJECT_DIR / "dags"


def load_dag_module(name: str) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, DAGS_DIR / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def downstream_ids(dag: object, task_id: str) -> set[str]:
    return set(dag.get_task(task_id).downstream_task_ids)


def test_source_guard_short_circuits_before_trigger() -> None:
    dag = load_dag_module("cc_source_guard").cc_source_guard()

    assert dag.dag_id == "cc_source_guard"
    assert dag.max_active_runs == 1
    assert set(dag.task_ids) == {"check_source_changed", "trigger_cc_elt"}
    assert downstream_ids(dag, "check_source_changed") == {"trigger_cc_elt"}
    assert dag.get_task("check_source_changed").task_type == "_ShortCircuitDecoratedOperator"
    assert dag.get_task("trigger_cc_elt").trigger_dag_id == "cc_elt"


def test_maintenance_runs_compact_vacuum_then_logs() -> None:
    dag = load_dag_module("cc_maintenance").cc_maintenance()

    assert dag.dag_id == "cc_maintenance"
    assert dag.max_active_runs == 1
    assert downstream_ids(dag, "delta_compact") == {"delta_vacuum"}
    assert downstream_ids(dag, "delta_vacuum") == {"cleanup_logs"}
    assert dag.get_task("cleanup_logs").trigger_rule == "all_done"


def make_audit(rows: list[tuple[str, str, str, str]]) -> pd.DataFrame:
    return pd.DataFrame(rows, columns=["source_id", "status", "source_checksum", "started_at"])


@pytest.fixture
def source_files(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict[str, Path]:
    paths = {}
    for name in bronze.SOURCE_NAMES:
        paths[name] = tmp_path / f"{name}.txt"
        paths[name].write_text(name)
    monkeypatch.setattr(bronze, "source_path", lambda name: paths[name])
    return paths


def test_changed_sources_compares_with_last_successful_load(source_files: dict[str, Path], monkeypatch: pytest.MonkeyPatch) -> None:
    md5 = {}
    for name, path in source_files.items():
        md5[name] = bronze.file_md5(path)
    audit = make_audit([
        ("users", "success", md5["users"], "2026-01-01"),
        ("cards", "success", md5["cards"], "2026-01-01"),
        ("cards", "failed", "khác", "2026-01-02"),  # lần lỗi không tính
        ("transactions", "success", "cũ", "2026-01-01"),
    ])
    monkeypatch.setattr(bronze, "read_ops_table", lambda uri: audit)

    assert bronze.find_changed_sources() == ["transactions"]


def test_changed_sources_when_never_loaded(source_files: dict[str, Path], monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(bronze, "read_ops_table", lambda uri: pd.DataFrame())

    assert bronze.find_changed_sources() == bronze.SOURCE_NAMES


def test_stream_loads_in_order_and_short_circuits_before_dbt() -> None:
    dag = load_dag_module("cc_stream").cc_stream()

    assert dag.dag_id == "cc_stream"
    assert dag.max_active_runs == 1
    order = ["check_lake_idle", "ingest_events", "dbt_silver", "check_silver", "dbt_gold", "check_gold", "publish_ops", "compact_small_files"]
    for upstream, downstream in zip(order, order[1:]):
        assert downstream_ids(dag, upstream) == {downstream}
    for task_id in ("check_lake_idle", "ingest_events"):
        assert dag.get_task(task_id).task_type == "_ShortCircuitDecoratedOperator"
    for task_id in ("dbt_silver", "dbt_gold", "check_gold", "publish_ops"):
        assert dag.get_task(task_id).pool == "duckdb_warehouse"
    # silver: model + test trong một lệnh build; mọi lệnh dbt cùng biến stream (test chỉ xét dòng chưa lên gold)
    assert "build --select tag:silver" in dag.get_task("dbt_silver").bash_command
    assert "run --select tag:gold" in dag.get_task("dbt_gold").bash_command
    for task_id in ("dbt_silver", "dbt_gold"):
        assert "--vars '{stream: true}'" in dag.get_task(task_id).bash_command
    for task_id in ("check_silver", "check_gold", "publish_ops"):
        assert dag.get_task(task_id).trigger_rule == "all_done"
    assert downstream_ids(dag, "compact_small_files") == set()
