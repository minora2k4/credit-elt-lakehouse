"""Extract file giao dịch CSV: đọc bằng DuckDB (mọi cột là chuỗi gốc), kiểm tra tiêu đề và chất lượng."""

import csv
from pathlib import Path

import duckdb
import pyarrow as pa

from src.elt.load.config import TRANSACTION_COLUMN_NAMES, TRANSACTION_COLUMNS
from src.elt.load.quality import LEVEL_ERROR, DataQualityReport

REQUIRED_COLUMNS: list[str] = ["user", "card", "year", "month", "day", "time", "amount", "use_chip", "merchant_name", "mcc", "is_fraud"]
INTEGER_COLUMNS: list[str] = ["user", "card", "year", "month", "day", "merchant_name", "mcc"]
INTEGER_PATTERN: str = r"-?\d+"
AMOUNT_PATTERN: str = r"\$-?\d+\.\d{2}"
FRAUD_VALUES: tuple[str, ...] = ("Yes", "No")
USE_CHIP_VALUES: tuple[str, ...] = ("Swipe Transaction", "Chip Transaction", "Online Transaction")


def source_select_sql(path: Path) -> str:
    """SQL DuckDB đọc file nguồn: mọi cột là chuỗi gốc, đổi tên sang snake_case, ô trống thành NULL.

    Args:
        path: File CSV giao dịch.

    Returns:
        Câu SELECT.
    """
    select_parts = []
    for source_name, target_name in TRANSACTION_COLUMN_NAMES.items():
        select_parts.append(f'"{source_name}" AS "{target_name}"')
    return f"SELECT {', '.join(select_parts)} FROM read_csv('{path}', header = true, all_varchar = true)"


def row_conditions() -> dict[str, str]:
    """Điều kiện SQL của một dòng sai theo 4 nhóm của T2 (thiếu giá trị, ngày giờ sai, Use Chip lạ, sai định dạng).

    Returns:
        Tên nhóm → điều kiện SQL (đúng khi dòng sai).
    """
    null_conditions = []
    for column in REQUIRED_COLUMNS:
        null_conditions.append(f'"{column}" IS NULL')
    format_conditions = [f"NOT regexp_full_match(amount, '{AMOUNT_PATTERN}')", f"is_fraud NOT IN {FRAUD_VALUES}"]
    for column in INTEGER_COLUMNS:
        format_conditions.append(f"NOT regexp_full_match(\"{column}\", '{INTEGER_PATTERN}')")
    return {
        "thiếu giá trị bắt buộc": " OR ".join(null_conditions),
        "ngày giờ sai": """try_strptime("year" || '-' || "month" || '-' || "day" || ' ' || "time", '%Y-%m-%d %H:%M') IS NULL""",
        "Use Chip lạ": f"use_chip NOT IN {USE_CHIP_VALUES}",
        "sai định dạng số / tiền / Is Fraud": " OR ".join(format_conditions),
    }


def row_problems(connection: duckdb.DuckDBPyConnection, records: list[dict]) -> list[str | None]:
    """T1, T2 cho từng bản ghi giao dịch (dùng cho sự kiện Kafka của B3): đúng các cột của file nguồn, giá trị đúng định dạng như ``quality_sql``.

    Args:
        connection: Kết nối DuckDB.
        records: Bản ghi giao dịch (``data`` của sự kiện), tên cột như file CSV; chuỗi rỗng là ô trống.

    Returns:
        Mỗi bản ghi một phần tử: None nếu đạt, hoặc lý do không đạt.
    """
    expected_columns = set(TRANSACTION_COLUMNS)
    problems: list[str | None] = []
    columns: dict[str, list] = {name: [] for name in TRANSACTION_COLUMN_NAMES.values()}
    for record in records:
        problems.append(None if set(record) == expected_columns else f"cột khác sources.yml: {sorted(set(record) ^ expected_columns)}")
        for source_name, target_name in TRANSACTION_COLUMN_NAMES.items():
            columns[target_name].append(record.get(source_name) or None)  # ô trống thành NULL như khi đọc CSV
    columns["_row"] = list(range(len(records)))
    batch = pa.table(columns, schema=pa.schema([*(pa.field(name, pa.string()) for name in TRANSACTION_COLUMN_NAMES.values()), pa.field("_row", pa.int64())]))
    cases = " ".join(f"WHEN {condition} THEN '{reason}'" for reason, condition in row_conditions().items())
    connection.register("_stream_transactions", batch)
    try:
        for row, reason in connection.sql(f"SELECT _row, CASE {cases} END FROM _stream_transactions").fetchall():
            if problems[row] is None and reason is not None:
                problems[row] = reason
    finally:
        connection.unregister("_stream_transactions")
    return problems


def quality_sql(relation: str) -> str:
    """SQL đếm dòng lỗi theo 4 nhóm: thiếu giá trị, ngày giờ sai, Use Chip lạ, sai định dạng số / tiền / Is Fraud.

    Args:
        relation: Bảng trong DuckDB có tên cột snake_case (``delta_scan(...)``, bảng tạm...).

    Returns:
        SQL trả về 1 dòng gồm 4 số đếm theo thứ tự trên.
    """
    counts = []
    for condition in row_conditions().values():
        counts.append(f"count_if({condition})")
    return f"SELECT {', '.join(counts)} FROM {relation}"


def extract(path: Path, report: DataQualityReport) -> str:
    """Kiểm tra tiêu đề file giao dịch rồi trả về câu SELECT đọc file (DuckDB đọc theo batch, không nạp cả file vào RAM).

    Args:
        path: File CSV giao dịch.
        report: Nơi ghi kết quả kiểm tra chất lượng.

    Returns:
        Câu SELECT của ``source_select_sql``; việc ghi là của ``load``.

    Raises:
        DQError: Khi tiêu đề không khớp sources.yml.
    """
    with path.open(newline="", encoding="utf-8") as file:
        header = next(csv.reader(file))  # dòng tiêu đề của file
    header_match = header == TRANSACTION_COLUMNS
    observed = f"{len(header)} cột khớp" if header_match else header
    report.check("T1", LEVEL_ERROR, header_match, observed, "đúng tên và thứ tự cột trong sources.yml")
    report.flush()
    return source_select_sql(path)


def validate(connection: duckdb.DuckDBPyConnection, relation: str, report: DataQualityReport) -> None:
    """T2: mọi dòng của bảng đã ghi đủ giá trị bắt buộc, đúng định dạng, ngày giờ hợp lệ.

    Args:
        connection: Kết nối DuckDB.
        relation: Bảng bronze, ví dụ ``delta_scan('s3://lake/bronze/cc_transactions')``.
        report: Nơi ghi kết quả kiểm tra chất lượng.

    Raises:
        DQError: Khi có dòng sai.
    """
    missing, bad_datetime, bad_use_chip, bad_format = connection.sql(quality_sql(relation)).fetchone()
    passed = missing + bad_datetime + bad_use_chip + bad_format == 0
    observed = f"thiếu={missing}, ngày giờ sai={bad_datetime}, Use Chip lạ={bad_use_chip}, sai định dạng={bad_format}"
    expected = (
        f"{', '.join(REQUIRED_COLUMNS)} không rỗng; Year-Month-Day HH:MM hợp lệ; Use Chip thuộc {USE_CHIP_VALUES}; "
        "Amount dạng $<số>.<2 số>, Is Fraud Yes/No, cột mã và ngày là số nguyên"
    )
    report.check("T2", LEVEL_ERROR, passed, observed, expected)
    report.flush()
