"""Chất lượng và nhật ký: kiểm tra chất lượng dữ liệu (DQ), nhật ký từng bước chạy (audit), bảng ops trong lake (s3://lake/ops/, Delta) và đối soát theo năm."""

import logging
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from types import TracebackType

import duckdb
import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable

from src.elt.load import storage
from src.elt.load.config import (
    DQ_RESULTS_SCHEMA, DQ_RESULTS_URI, INGESTION_AUDIT_SCHEMA, INGESTION_AUDIT_URI, LAKE_CONN_ID, SOURCE_CHECKSUM_SCHEMA,
    SOURCE_CHECKSUM_URI, file_md5, get_storage_options, utc_now,
)

log = logging.getLogger("ingestion")

LEVEL_ERROR: str = "error"
LEVEL_WARN: str = "warn"
STATUS_PASS: str = "pass"
STATUS_FAIL: str = "fail"
MAX_ERROR_LENGTH: int = 1000
AMOUNT_TOLERANCE: Decimal = Decimal("0.01")
STATUS_RUNNING: str = "running"
AUDIT_KEYS: list[str] = ["batch_id", "source_id"]
DQ_KEYS: list[str] = ["batch_id", "object", "rule_id"]
CHECKSUM_KEYS: list[str] = ["batch_id", "source_id"]

YEAR_TOTALS_SQL: str = """
    SELECT "year"::INTEGER, count(*), sum(replace(amount, '$', '')::DECIMAL(18, 2)), count_if(is_fraud = 'Yes')
    FROM {relation}
    GROUP BY 1
"""


@dataclass
class AuditRecord:
    """Một dòng ops.ingestion_audit: nhật ký một bước nạp (thời gian, số dòng, trạng thái, lỗi)."""

    batch_id: str
    source_id: str
    source_checksum: str
    rows_read: int
    rows_written: int
    control_total: Decimal
    started_at: datetime
    ended_at: datetime
    status: str
    error_msg: str


@dataclass
class DQResult:
    """Một dòng ops.dq_results: kết quả một rule kiểm tra chất lượng."""

    run_id: str
    rule_id: str
    batch_id: str
    object: str
    level: str
    status: str
    observed: str
    expected: str
    checked_at: datetime


@dataclass
class SourceChecksum:
    """Một dòng ops.source_checksum: MD5 file nguồn ở một lần kiểm tra."""

    source_id: str
    checked_at: datetime
    md5_checksum: str
    size_bytes: int
    modified_time: datetime
    changed: bool
    batch_id: str


def records_to_arrow(records: list, schema: pa.Schema) -> pa.Table:
    """Chuyển danh sách dataclass sang bảng Arrow theo schema.

    Args:
        records: Các dataclass cùng loại.
        schema: Schema Arrow của bảng ops.

    Returns:
        Bảng Arrow.
    """
    rows = []
    for record in records:
        rows.append(asdict(record))
    return pa.Table.from_pylist(rows, schema=schema)


def read_ops_table(uri: str) -> pd.DataFrame:
    """Đọc một bảng ops; trả về DataFrame rỗng nếu bảng chưa có.

    Args:
        uri: URI bảng ops.

    Returns:
        DataFrame.
    """
    options = get_storage_options(LAKE_CONN_ID)
    if not DeltaTable.is_deltatable(uri, storage_options=options):  # delta-rs: chưa có _delta_log
        return pd.DataFrame()
    return DeltaTable(uri, storage_options=options).to_pyarrow_table().to_pandas()  # delta-rs: đọc cả bảng nhỏ


def record_source_checksum(source_id: str, path: Path, batch_id: str) -> str:
    """Tính MD5 file nguồn và ghi vào ops.source_checksum, kèm cờ cho biết file có đổi so với lần trước không.

    Cờ ``changed`` so với lần kiểm tra của một mã lần chạy **khác**, nên chạy lại cùng mã lần chạy (sau sự cố) ra cùng kết quả và upsert đúng một dòng.

    Args:
        source_id: Tên nguồn, ví dụ ``transactions``.
        path: File nguồn.
        batch_id: Mã lần chạy.

    Returns:
        MD5 của file.
    """
    md5 = file_md5(path)
    last_md5 = None
    checksums = read_ops_table(SOURCE_CHECKSUM_URI)
    if not checksums.empty:
        rows = checksums[(checksums["source_id"] == source_id) & (checksums["batch_id"] != batch_id)].sort_values("checked_at")
        if not rows.empty:
            last_md5 = rows.iloc[-1]["md5_checksum"]

    stat = path.stat()
    record = SourceChecksum(
        source_id=source_id,
        checked_at=utc_now(),
        md5_checksum=md5,
        size_bytes=stat.st_size,
        modified_time=datetime.fromtimestamp(int(stat.st_mtime), timezone.utc),
        changed=md5 != last_md5,
        batch_id=batch_id,
    )
    storage.upsert_table(SOURCE_CHECKSUM_URI, records_to_arrow([record], SOURCE_CHECKSUM_SCHEMA), CHECKSUM_KEYS)
    log.info("[%s] đọc %s (%s byte, md5=%s, changed=%s)", source_id, path.name, stat.st_size, md5, record.changed)
    return md5


def sum_money(values: list[str]) -> Decimal:
    """Tổng một cột tiền dạng ``$<số>`` (``$59696``, ``$-77.00``), dùng làm tổng kiểm tra (control total) trong nhật ký chạy.

    Args:
        values: Giá trị gốc của nguồn.

    Returns:
        Tổng, làm tròn 2 chữ số.

    Raises:
        ValueError: Khi có giá trị không bắt đầu bằng ``$``.
    """
    total = Decimal("0")
    for value in values:
        if not isinstance(value, str) or not value.startswith("$"):
            raise ValueError(f"Không phải định dạng tiền: {value!r}")
        total += Decimal(value[1:])
    return total.quantize(Decimal("0.01"))


class DQError(Exception):
    """Có rule kiểm tra chất lượng mức error không đạt: pipeline phải dừng."""


class DataQualityReport:
    """Gom kết quả các rule kiểm tra chất lượng của một bảng, ghi vào ops.dq_results.

    Args:
        run_id: Mã lần chạy.
        object_name: Đối tượng được kiểm tra (``users``, ``cards``, ``transactions``, ``bronze``).
    """

    def __init__(self, run_id: str, object_name: str) -> None:
        self.run_id = run_id
        self.object_name = object_name
        self.results: list[DQResult] = []

    def check(self, rule_id: str, level: str, passed: bool, observed: object, expected: object) -> bool:
        """Ghi nhận kết quả một rule và in ra log.

        Args:
            rule_id: Mã rule ghi vào dq_results.
            level: ``error`` hoặc ``warn``.
            passed: Rule đạt hay không.
            observed: Kết quả đo được trên dữ liệu.
            expected: Điều kiện cần đạt.

        Returns:
            Giá trị ``passed``.
        """
        status = STATUS_PASS if passed else STATUS_FAIL
        message = "DQ %s [%s] %s: %s | observed=%s | expected=%s"
        args = (rule_id, level, self.object_name, status.upper(), observed, expected)
        if passed:
            log.info(message, *args)
        elif level == LEVEL_ERROR:
            log.error(message, *args)
        else:
            log.warning(message, *args)

        result = DQResult(
            run_id=self.run_id,
            rule_id=rule_id,
            batch_id=self.run_id,
            object=self.object_name,
            level=level,
            status=status,
            observed=str(observed),
            expected=str(expected),
            checked_at=datetime.now(timezone.utc),
        )
        self.results.append(result)
        return passed

    def failed_errors(self) -> list[str]:
        """Mã các rule mức error chưa đạt.

        Returns:
            Danh sách rule id.
        """
        failed = []
        for result in self.results:
            if result.level == LEVEL_ERROR and result.status == STATUS_FAIL:
                failed.append(result.rule_id)
        return failed

    def flush(self) -> None:
        """Ghi kết quả vào lake/ops/dq_results rồi dừng nếu có rule mức error không đạt.

        Raises:
            DQError: Khi có rule mức error không đạt.
        """
        failed = self.failed_errors()
        if self.results:
            storage.upsert_table(DQ_RESULTS_URI, records_to_arrow(self.results, DQ_RESULTS_SCHEMA), DQ_KEYS)
        self.results = []
        if failed:
            raise DQError(f"{self.object_name}: rule mức error không đạt: {', '.join(failed)}")


class IngestionAudit:
    """Dùng với ``with``: ghi nhật ký chạy (ops.ingestion_audit) cho một bước, kể cả khi bước đó lỗi hoặc bị cắt đột ngột.

    Đầu bước ghi một dòng ``running``, cuối bước upsert lại dòng đó với kết quả (``success`` hoặc ``failed``). Nếu tiến trình bị kill giữa chừng,
    dòng ``running`` ở lại để biết bước chưa xong; chạy lại cùng mã lần chạy thì dòng đó được thay bằng kết quả mới, không sinh dòng trùng.

    Args:
        source_id: Tên bước, ví dụ ``users``, ``transactions``.
        batch_id: Mã lần chạy.
    """

    def __init__(self, source_id: str, batch_id: str) -> None:
        self.source_id = source_id
        self.batch_id = batch_id
        self.source_checksum = ""
        self.rows_read = 0
        self.rows_written = 0
        self.control_total = Decimal("0")
        self.started_at = utc_now()

    def __enter__(self) -> "IngestionAudit":
        log.info("[%s] bắt đầu batch_id=%s", self.source_id, self.batch_id)
        self._write(STATUS_RUNNING, "")
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> bool:
        status = "success"
        error_msg = ""
        if exc_value is not None:
            status = "failed"
            error_msg = f"{type(exc_value).__name__}: {exc_value}"[:MAX_ERROR_LENGTH]
        self._write(status, error_msg)
        log.info(
            "[%s] kết thúc status=%s rows_read=%s rows_written=%s",
            self.source_id, status, self.rows_read, self.rows_written,
        )
        return False

    def _write(self, status: str, error_msg: str) -> None:
        record = AuditRecord(
            batch_id=self.batch_id,
            source_id=self.source_id,
            source_checksum=self.source_checksum,
            rows_read=self.rows_read,
            rows_written=self.rows_written,
            control_total=self.control_total.quantize(Decimal("0.01")),
            started_at=self.started_at,
            ended_at=utc_now(),
            status=status,
            error_msg=error_msg,
        )
        storage.upsert_table(INGESTION_AUDIT_URI, records_to_arrow([record], INGESTION_AUDIT_SCHEMA), AUDIT_KEYS)


@dataclass
class YearTotals:
    """Số dòng, tổng tiền và số giao dịch gian lận của một năm."""

    rows: int
    amount: Decimal
    fraud: int


def fetch_year_totals(connection: duckdb.DuckDBPyConnection, sql: str) -> dict[int, YearTotals]:
    """Chạy câu SQL trả về (năm, số dòng, tổng tiền, số gian lận) và gom theo năm.

    Args:
        connection: Kết nối DuckDB.
        sql: Câu SELECT trả về đúng 4 cột theo thứ tự trên.

    Returns:
        Năm → YearTotals.
    """
    totals = {}
    for year, row_count, amount, fraud_count in connection.sql(sql).fetchall():
        totals[int(year)] = YearTotals(int(row_count), Decimal(amount), int(fraud_count))
    return totals


def query_year_totals(connection: duckdb.DuckDBPyConnection, relation: str) -> dict[int, YearTotals]:
    """Tổng theo năm của một bảng giao dịch còn ở dạng chuỗi gốc (file nguồn hoặc bronze).

    Args:
        connection: Kết nối DuckDB.
        relation: Bảng trong DuckDB (``delta_scan(...)``, hoặc câu SELECT đặt trong ngoặc).

    Returns:
        Năm → YearTotals.
    """
    return fetch_year_totals(connection, YEAR_TOTALS_SQL.format(relation=relation))


def total_of(totals: dict[int, YearTotals]) -> YearTotals:
    """Cộng tổng theo năm thành tổng cả bảng.

    Args:
        totals: Năm → YearTotals.

    Returns:
        Tổng số dòng, tổng tiền, tổng số gian lận.
    """
    total = YearTotals(0, Decimal("0"), 0)
    for value in totals.values():
        total = YearTotals(total.rows + value.rows, total.amount + value.amount, total.fraud + value.fraud)
    return total


def find_mismatched_years(source: dict[int, YearTotals], target: dict[int, YearTotals]) -> list[int]:
    """Các năm lệch số dòng, tổng tiền (quá 0.01) hoặc số giao dịch gian lận giữa hai nơi.

    Args:
        source: Tổng theo năm ở nguồn.
        target: Tổng theo năm ở nơi đã ghi.

    Returns:
        Danh sách năm lệch.
    """
    empty = YearTotals(0, Decimal("0"), 0)
    mismatched = []
    for year in sorted(set(source) | set(target)):
        a = source.get(year, empty)
        b = target.get(year, empty)
        if a.rows != b.rows or abs(a.amount - b.amount) > AMOUNT_TOLERANCE or a.fraud != b.fraud:
            mismatched.append(year)
    return mismatched


def reconcile_years(
    report: DataQualityReport, rule_id: str, names: tuple[str, str], source: dict[int, YearTotals], target: dict[int, YearTotals]
) -> YearTotals:
    """Đối soát theo năm: in bảng so sánh hai nơi, ghi rule (mức error) và trả về tổng của nơi đích.

    Args:
        report: Báo cáo kiểm tra chất lượng của lần chạy.
        rule_id: Mã rule, ví dụ ``T3``, ``SR1``, ``GR1``.
        names: Tên hai nơi, ví dụ ``("source", "bronze")``.
        source: Tổng theo năm ở nơi gốc.
        target: Tổng theo năm ở nơi đích.

    Returns:
        Tổng cả bảng ở nơi đích.
    """
    empty = YearTotals(0, Decimal("0"), 0)
    log.info("  year | %s | %s", f"{names[0]:^30}", f"{names[1]:^30}")
    for year in sorted(set(source) | set(target)):
        cells = []
        for totals in (source, target):
            value = totals.get(year, empty)
            cells.append(f"{value.rows:>9} {value.amount:>15} {value.fraud:>4}")
        log.info("  %4s | %s", year, " | ".join(cells))

    mismatched = find_mismatched_years(source, target)
    total = total_of(target)
    observed = f"{names[0]}→{names[1]}: năm lệch={mismatched}, tổng dòng {names[1]}={total.rows}"
    report.check(rule_id, LEVEL_ERROR, not mismatched, observed, "số dòng, tổng tiền, số fraud khớp theo từng năm")
    return total
