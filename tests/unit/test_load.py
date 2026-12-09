"""Unit test chạy lại an toàn (idempotent) của load: upsert Delta, nhật ký chạy, kết quả kiểm tra, MD5 nguồn (Delta trên đĩa tạm, không cần RustFS)."""

import os
import time
from pathlib import Path

import pyarrow as pa
import pytest
from deltalake import DeltaTable

from src.elt.load import quality, storage
from src.elt.load.quality import STATUS_RUNNING, DataQualityReport, IngestionAudit, read_ops_table, record_source_checksum


@pytest.fixture(autouse=True)
def local_lake(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(storage, "get_storage_options", lambda conn_id: {})
    monkeypatch.setattr(quality, "get_storage_options", lambda conn_id: {})
    monkeypatch.setattr(quality, "INGESTION_AUDIT_URI", str(tmp_path / "ingestion_audit"))
    monkeypatch.setattr(quality, "DQ_RESULTS_URI", str(tmp_path / "dq_results"))
    monkeypatch.setattr(quality, "SOURCE_CHECKSUM_URI", str(tmp_path / "source_checksum"))


def make_table(rows: list[dict]) -> pa.Table:
    return pa.Table.from_pylist(rows, schema=pa.schema([pa.field("id", pa.int64()), pa.field("value", pa.string())]))


def test_upsert_updates_existing_key_and_adds_new_key(tmp_path: Path) -> None:
    uri = str(tmp_path / "t")
    storage.upsert_table(uri, make_table([{"id": 1, "value": "a"}, {"id": 2, "value": "b"}]), ["id"])
    storage.upsert_table(uri, make_table([{"id": 2, "value": "B"}, {"id": 3, "value": "c"}]), ["id"])

    rows = DeltaTable(uri).to_pyarrow_table().sort_by("id").to_pylist()
    assert rows == [{"id": 1, "value": "a"}, {"id": 2, "value": "B"}, {"id": 3, "value": "c"}]


def test_upsert_same_data_twice_keeps_row_count(tmp_path: Path) -> None:
    uri = str(tmp_path / "t")
    data = make_table([{"id": 1, "value": "a"}, {"id": 1, "value": "last"}, {"id": 2, "value": "b"}])  # trùng khoá trong cùng lô: giữ dòng cuối
    storage.upsert_table(uri, data, ["id"])
    storage.upsert_table(uri, data, ["id"])

    rows = DeltaTable(uri).to_pyarrow_table().sort_by("id").to_pylist()
    assert rows == [{"id": 1, "value": "last"}, {"id": 2, "value": "b"}]


def test_upsert_adds_new_column_to_existing_table(tmp_path: Path) -> None:
    uri = str(tmp_path / "t")
    storage.upsert_table(uri, make_table([{"id": 1, "value": "a"}]), ["id"])
    wider = pa.Table.from_pylist([{"id": 1, "value": "a", "extra": "x"}], schema=pa.schema([
        pa.field("id", pa.int64()), pa.field("value", pa.string()), pa.field("extra", pa.string()),
    ]))
    storage.upsert_table(uri, wider, ["id"])

    assert DeltaTable(uri).to_pyarrow_table().to_pylist() == [{"id": 1, "value": "a", "extra": "x"}]


def test_audit_crash_leaves_running_row_and_rerun_replaces_it() -> None:
    crashed = IngestionAudit("users", "batch-1")
    crashed.__enter__()  # tiến trình bị kill: không bao giờ gọi __exit__
    assert list(read_ops_table(quality.INGESTION_AUDIT_URI)["status"]) == [STATUS_RUNNING]

    with IngestionAudit("users", "batch-1") as audit:
        audit.rows_read = 5
        audit.rows_written = 5

    table = read_ops_table(quality.INGESTION_AUDIT_URI)
    assert len(table) == 1
    assert table.loc[0, "status"] == "success" and table.loc[0, "rows_written"] == 5


def test_audit_failed_step_is_replaced_by_successful_retry() -> None:
    with pytest.raises(ValueError):
        with IngestionAudit("cards", "batch-1"):
            raise ValueError("lỗi giả")
    assert list(read_ops_table(quality.INGESTION_AUDIT_URI)["status"]) == ["failed"]

    with IngestionAudit("cards", "batch-1"):
        pass

    table = read_ops_table(quality.INGESTION_AUDIT_URI)
    assert list(table["status"]) == ["success"]


def test_quality_report_flush_twice_keeps_one_row_per_rule() -> None:
    for observed in ("0 lỗi", "0 lỗi"):
        report = DataQualityReport("batch-1", "users")
        report.check("U1", "error", True, observed, "đủ trường")
        report.check("U3", "error", True, observed, "đúng định dạng")
        report.flush()

    table = read_ops_table(quality.DQ_RESULTS_URI)
    assert sorted(table["rule_id"]) == ["U1", "U3"]


def test_source_checksum_retry_keeps_changed_flag(tmp_path: Path) -> None:
    source = tmp_path / "source.csv"
    source.write_text("a,b\n1,2\n")

    record_source_checksum("cards", source, "batch-1")
    record_source_checksum("cards", source, "batch-1")  # chạy lại sau sự cố
    first = read_ops_table(quality.SOURCE_CHECKSUM_URI)
    assert len(first) == 1 and bool(first.loc[0, "changed"]) is True

    record_source_checksum("cards", source, "batch-2")  # lần chạy khác, file không đổi
    second = read_ops_table(quality.SOURCE_CHECKSUM_URI).sort_values("checked_at", kind="stable")
    assert len(second) == 2
    assert bool(second[second["batch_id"] == "batch-2"].iloc[0]["changed"]) is False
    assert bool(second[second["batch_id"] == "batch-1"].iloc[0]["changed"]) is True


def test_compact_and_vacuum_keep_data(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    uri = str(tmp_path / "t")
    for row_id in range(3):
        storage.upsert_table(uri, make_table([{"id": row_id, "value": "v"}]), ["id"])  # mỗi lần upsert thêm file nhỏ
    monkeypatch.setattr(storage, "LAKE_TABLES", {uri: "rustfs_lake", str(tmp_path / "missing"): "rustfs_lake"})
    files_before = len(DeltaTable(uri).file_uris())

    assert storage.compact_tables() == 1
    assert len(DeltaTable(uri).file_uris()) < files_before
    assert storage.vacuum_tables() == 0  # file cũ chưa quá 7 ngày nên vẫn giữ
    assert sorted(DeltaTable(uri).to_pyarrow_table()["id"].to_pylist()) == [0, 1, 2]


def test_compact_small_files_only_touches_tables_with_many_small_files(tmp_path: Path) -> None:
    busy, quiet = str(tmp_path / "busy"), str(tmp_path / "quiet")
    for row_id in range(4):
        storage.insert_new_rows(busy, make_table([{"id": row_id, "value": "v"}]), ["id"])  # như cc_stream: mỗi lượt một file nhỏ
    storage.insert_new_rows(quiet, make_table([{"id": 0, "value": "v"}]), ["id"])
    tables = {busy: "rustfs_lake", quiet: "rustfs_lake", str(tmp_path / "missing"): "rustfs_lake"}

    assert storage.compact_small_files(tables, min_files=3) == {busy: 4}
    assert len(DeltaTable(busy).file_uris()) == 1
    assert len(DeltaTable(quiet).file_uris()) == 1
    assert sorted(DeltaTable(busy).to_pyarrow_table()["id"].to_pylist()) == [0, 1, 2, 3]
    assert storage.compact_small_files(tables, min_files=3) == {}  # đã gom: lượt sau không làm gì


def test_delete_old_files_keeps_recent_files(tmp_path: Path) -> None:
    old_dir = tmp_path / "dag_id=x" / "run_id=old"
    old_dir.mkdir(parents=True)
    old_file = old_dir / "attempt=1.log"
    old_file.write_text("old")
    recent_file = tmp_path / "dag_id=x" / "recent.log"
    recent_file.write_text("new")
    long_ago = time.time() - 40 * 86400
    os.utime(old_file, (long_ago, long_ago))

    assert storage.delete_old_files(tmp_path, 30) == 1
    assert not old_file.exists()
    assert recent_file.exists()
