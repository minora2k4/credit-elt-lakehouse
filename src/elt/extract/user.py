"""Extract users.json: đọc, kiểm tra chất lượng, tách PII trực tiếp và mã hoá (Pandas, pandera, Fernet)."""

import json
import logging
from pathlib import Path

import pandas as pd
import pandera.pandas as pandera
from cryptography.fernet import Fernet

from src.elt.load.config import SOURCES, USER_POSITION_COLUMN, USERS_COLUMN_NAMES, USERS_PII_FIELDS, USERS_PUBLIC_FIELDS
from src.elt.load.quality import LEVEL_ERROR, DataQualityReport

log = logging.getLogger("ingestion")

INTEGER_PATTERN: str = r"^\d+$"
MONEY_PATTERN: str = r"^\$\d+$"

USERS_CONTRACT: pandera.DataFrameSchema = pandera.DataFrameSchema(
    {
        USER_POSITION_COLUMN: pandera.Column(int, pandera.Check.ge(0), unique=True),
        "current_age": pandera.Column(str, pandera.Check.str_matches(INTEGER_PATTERN)),
        "retirement_age": pandera.Column(str, pandera.Check.str_matches(INTEGER_PATTERN)),
        "birth_year": pandera.Column(str, pandera.Check.str_matches(r"^\d{4}$")),
        "gender": pandera.Column(str, pandera.Check.isin(["Female", "Male"])),
        "state": pandera.Column(str, pandera.Check.str_matches(r"^[A-Z]{2}$")),
        "zipcode": pandera.Column(str, pandera.Check.str_matches(r"^\d{5}$")),
        "per_capita_income_zipcode": pandera.Column(str, pandera.Check.str_matches(MONEY_PATTERN)),
        "yearly_income_person": pandera.Column(str, pandera.Check.str_matches(MONEY_PATTERN)),
        "total_debt": pandera.Column(str, pandera.Check.str_matches(MONEY_PATTERN)),
        "fico_score": pandera.Column(str, pandera.Check.str_matches(r"^\d{3}$")),
        "num_credit_cards": pandera.Column(str, pandera.Check.str_matches(INTEGER_PATTERN)),
    },
    strict=False,
)


def build_raw_frame(records: list[dict]) -> pd.DataFrame:
    """DataFrame chuỗi gốc, đủ cột theo sources.yml, thêm ``user`` = vị trí phần tử trong mảng JSON.

    Args:
        records: Bản ghi users theo đúng thứ tự file.

    Returns:
        DataFrame có cột ``user`` và mọi trường nguồn (trường vắng là None).
    """
    raw = pd.DataFrame(records, columns=SOURCES["users"]["fields"], dtype="object")
    raw = raw.astype(object).where(raw.notna(), None)
    raw.insert(0, USER_POSITION_COLUMN, range(len(raw)))
    return raw


def select_columns(raw: pd.DataFrame, source_names: list[str]) -> pd.DataFrame:
    """Lấy cột ``user`` và các cột nguồn, đổi tên sang snake_case, giá trị giữ nguyên.

    Args:
        raw: DataFrame từ ``build_raw_frame``.
        source_names: Cột nguồn cần lấy.

    Returns:
        DataFrame có cột ``user`` và các cột đã đổi tên.
    """
    frame = pd.DataFrame({USER_POSITION_COLUMN: raw[USER_POSITION_COLUMN]})
    for source_name in source_names:
        frame[USERS_COLUMN_NAMES[source_name]] = raw[source_name]
    return frame


def build_pii_frame(raw: pd.DataFrame, fernet: Fernet) -> pd.DataFrame:
    """Các trường PII trực tiếp, mỗi giá trị mã hoá Fernet; giá trị rỗng giữ là None.

    Args:
        raw: DataFrame từ ``build_raw_frame``.
        fernet: Đối tượng Fernet với khoá ``pii_encryption_key``.

    Returns:
        DataFrame có cột ``user`` và các cột PII đã mã hoá.
    """
    pii = select_columns(raw, USERS_PII_FIELDS)
    for source_name in USERS_PII_FIELDS:
        column = USERS_COLUMN_NAMES[source_name]
        encrypted = []
        for value in pii[column]:
            if value is None:
                encrypted.append(None)
            else:
                encrypted.append(fernet.encrypt(str(value).encode()).decode())
        pii[column] = pd.Series(encrypted, dtype="object")
    return pii


def validate_users(records: list[dict], users: pd.DataFrame, report: DataQualityReport) -> None:
    """U1: đủ trường, không có trường lạ, giá trị đúng định dạng nguồn (pandera). U3: bảng users không lẫn cột PII trực tiếp.

    Args:
        records: Bản ghi users đọc từ file.
        users: DataFrame users đã bỏ PII.
        report: Nơi ghi kết quả kiểm tra chất lượng.
    """
    allowed = set(SOURCES["users"]["fields"])
    required = allowed - set(SOURCES["users"]["optional_fields"])
    missing_count = 0
    unknown_fields = set()
    for record in records:
        keys = set(record.keys())
        if not required <= keys:
            missing_count += 1
        unknown_fields |= keys - allowed

    failure_count = 0
    try:
        USERS_CONTRACT.validate(users, lazy=True)
    except pandera.errors.SchemaErrors as error:
        failure_count = len(error.failure_cases)
        log.error("pandera users:\n%s", error.failure_cases.head(20).to_string())
    passed = missing_count == 0 and not unknown_fields and failure_count == 0
    observed = f"thiếu trường={missing_count}, trường lạ={sorted(unknown_fields)}, giá trị sai={failure_count}"
    report.check("U1", LEVEL_ERROR, passed, observed, "đủ trường, không có trường lạ, đúng định dạng nguồn")

    leaked_columns = []
    for source_name in USERS_PII_FIELDS:
        if USERS_COLUMN_NAMES[source_name] in users.columns:
            leaked_columns.append(USERS_COLUMN_NAMES[source_name])
    report.check("U3", LEVEL_ERROR, not leaked_columns, leaked_columns, "users không có cột PII trực tiếp")


def row_problems(records: list[dict], users: pd.DataFrame) -> list[str | None]:
    """U1 cho từng bản ghi (dùng cho sự kiện Kafka của B3): đủ trường, không có trường lạ, giá trị đúng định dạng nguồn.

    Khác ``validate_users``: không kiểm tra ``user`` duy nhất, vì một lô sự kiện có thể sửa cùng một user nhiều lần.

    Args:
        records: Bản ghi users (``data`` của sự kiện).
        users: DataFrame users đã bỏ PII, cùng thứ tự với ``records``, index 0..n-1.

    Returns:
        Mỗi bản ghi một phần tử: None nếu đạt, hoặc lý do không đạt.
    """
    allowed = set(SOURCES["users"]["fields"])
    required = allowed - set(SOURCES["users"]["optional_fields"])
    problems: list[str | None] = []
    for record in records:
        keys = set(record.keys())
        if not required <= keys:
            problems.append(f"thiếu trường {sorted(required - keys)}")
        elif keys - allowed:
            problems.append(f"trường lạ {sorted(keys - allowed)}")
        else:
            problems.append(None)

    contract = USERS_CONTRACT.update_column(USER_POSITION_COLUMN, unique=False)
    try:
        contract.validate(users, lazy=True)
    except pandera.errors.SchemaErrors as error:
        for case in error.failure_cases.itertuples():
            reason = f"{case.column}={case.failure_case!r} không đạt {case.check}"
            rows = range(len(records)) if pd.isna(case.index) else [int(case.index)]  # lỗi cả cột (sai kiểu) tính cho mọi dòng
            for row in rows:
                if problems[row] is None:
                    problems[row] = reason
    return problems


def extract(path: Path, report: DataQualityReport, encryption_key: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Đọc users.json, kiểm tra, tách PII và mã hoá. Chưa có cột metadata; việc ghi là của ``load``.

    Args:
        path: File users.json.
        report: Nơi ghi kết quả kiểm tra chất lượng.
        encryption_key: Khoá Fernet (``pii_encryption_key``).

    Returns:
        (users không có PII, PII đã mã hoá); cả hai có cột ``user`` = vị trí trong mảng JSON.

    Raises:
        ValueError: Khi file không phải mảng JSON.
        DQError: Khi rule mức error không đạt.
    """
    with path.open(encoding="utf-8") as file:
        records = json.load(file)
    if not isinstance(records, list):
        raise ValueError("users.json phải là mảng JSON")

    raw = build_raw_frame(records)
    users = select_columns(raw, USERS_PUBLIC_FIELDS)  # bỏ PII trực tiếp
    validate_users(records, users, report)
    report.flush()
    pii = build_pii_frame(raw, Fernet(encryption_key))
    return users, pii
