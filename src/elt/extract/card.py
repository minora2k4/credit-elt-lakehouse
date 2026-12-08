"""Extract cards.csv: đọc, kiểm tra chất lượng, bỏ CVV trong bộ nhớ, token hoá PAN bằng HMAC (Pandas, hmac)."""

import hashlib
import hmac
import re
from pathlib import Path

import pandas as pd

from src.elt.load.config import CARDS_COLUMN_NAMES, CARDS_COLUMNS, CVV_COLUMN, PAN_COLUMN
from src.elt.load.quality import LEVEL_ERROR, DataQualityReport

MONTH_PATTERN: re.Pattern = re.compile(r"^(0[1-9]|1[0-2])/(\d{4})$")
AMEX_BRAND: str = "Amex"
AMEX_PAN_LENGTH: int = 15
DEFAULT_PAN_LENGTH: int = 16
FORBIDDEN_COLUMNS: set[str] = {"card_number", "cvv", "pan"}


def validate_raw_cards(raw: pd.DataFrame, report: DataQualityReport) -> None:
    """Kiểm tra dữ liệu thẻ gốc: cột, khoá, PAN và CVV (kiểm tra ở đây, trước khi che), các cột tháng, boolean, tiền.

    Args:
        raw: cards.csv đọc dạng chuỗi.
        report: Nơi ghi kết quả kiểm tra chất lượng.

    Raises:
        DQError: Khi rule mức error không đạt.
    """
    columns_match = list(raw.columns) == CARDS_COLUMNS
    observed = f"{len(CARDS_COLUMNS)} cột khớp" if columns_match else list(raw.columns)
    report.check("C1", LEVEL_ERROR, columns_match, observed, "đúng tên và thứ tự cột trong sources.yml")
    report.flush()

    duplicate_count = int(raw.duplicated(["User", "CARD INDEX"]).sum())
    report.check("C2", LEVEL_ERROR, duplicate_count == 0, f"{duplicate_count} khoá trùng", "(User, CARD INDEX) duy nhất")

    bad_pan = 0
    for pan, brand in zip(raw[PAN_COLUMN], raw["Card Brand"]):
        expected_length = AMEX_PAN_LENGTH if brand == AMEX_BRAND else DEFAULT_PAN_LENGTH
        if not pan.isdigit() or len(pan) != expected_length:
            bad_pan += 1
    bad_cvv = int((~raw[CVV_COLUMN].str.fullmatch(r"\d{3}")).sum())
    report.check("C3", LEVEL_ERROR, bad_pan == 0 and bad_cvv == 0, f"{bad_pan} PAN sai, {bad_cvv} CVV sai", "PAN toàn số, 16 số (Amex 15); CVV 3 chữ số")

    valid = (
        raw["Expires"].str.match(MONTH_PATTERN)
        & raw["Acct Open Date"].str.match(MONTH_PATTERN)
        & raw["Has Chip"].isin(["YES", "NO"])
        & raw["Card on Dark Web"].isin(["Yes", "No"])
        & raw["Credit Limit"].str.fullmatch(r"\$\d+")
    )
    bad_rows = int((~valid).sum())
    expected = "Expires, Acct Open Date dạng MM/YYYY; Has Chip YES/NO; Card on Dark Web Yes/No; Credit Limit dạng $<số>"
    report.check("C4", LEVEL_ERROR, bad_rows == 0, f"{bad_rows} dòng sai", expected)
    report.flush()


def row_problems(records: list[dict]) -> list[str | None]:
    """C1, C3, C4 cho từng bản ghi thẻ (dùng cho sự kiện Kafka của B3); khoá trùng (C2) do bước kiểm tra khoá của B3 xử lý.

    Args:
        records: Bản ghi thẻ (``data`` của sự kiện), giá trị là chuỗi như cards.csv.

    Returns:
        Mỗi bản ghi một phần tử: None nếu đạt, hoặc lý do không đạt.
    """
    expected_columns = set(CARDS_COLUMNS)
    problems: list[str | None] = []
    for record in records:
        if set(record) != expected_columns:
            problems.append(f"cột khác sources.yml: thiếu {sorted(expected_columns - set(record))}, lạ {sorted(set(record) - expected_columns)}")
            continue
        if any(record[column] is None for column in CARDS_COLUMNS):
            problems.append("có trường rỗng (null)")
            continue
        pan = record[PAN_COLUMN]
        expected_length = AMEX_PAN_LENGTH if record["Card Brand"] == AMEX_BRAND else DEFAULT_PAN_LENGTH
        checks = [
            (pan.isdigit() and len(pan) == expected_length, "PAN phải toàn số, 16 số (Amex 15)"),
            (re.fullmatch(r"\d{3}", record[CVV_COLUMN]) is not None, "CVV phải 3 chữ số"),
            (MONTH_PATTERN.match(record["Expires"]) is not None, "Expires phải dạng MM/YYYY"),
            (MONTH_PATTERN.match(record["Acct Open Date"]) is not None, "Acct Open Date phải dạng MM/YYYY"),
            (record["Has Chip"] in ("YES", "NO"), "Has Chip phải YES/NO"),
            (record["Card on Dark Web"] in ("Yes", "No"), "Card on Dark Web phải Yes/No"),
            (re.fullmatch(r"\$\d+", record["Credit Limit"]) is not None, "Credit Limit phải dạng $<số>"),
            (all(record[column].isdigit() for column in ("User", "CARD INDEX", "Cards Issued", "Year PIN last Changed")), "cột số phải là số nguyên"),
        ]
        problems.append(next((reason for passed, reason in checks if not passed), None))
    return problems


def build_cards_frame(raw: pd.DataFrame, hmac_key: str) -> pd.DataFrame:
    """Giữ nguyên cột và giá trị gốc; PAN thay bằng token HMAC-SHA256 + 6 số đầu + 4 số cuối tại đúng vị trí.

    Args:
        raw: DataFrame đã bỏ CVV.
        hmac_key: Khoá ``pan_hmac_key``.

    Returns:
        DataFrame các cột bronze.cards (chưa có cột metadata).
    """
    cards = pd.DataFrame(index=raw.index)
    for source_name in raw.columns:
        if source_name == PAN_COLUMN:
            tokens = []
            for pan in raw[PAN_COLUMN]:
                tokens.append(hmac.new(hmac_key.encode(), pan.encode(), hashlib.sha256).hexdigest())  # token hex 64 ký tự
            cards["pan_token"] = tokens
            cards["pan_bin6"] = raw[PAN_COLUMN].str[:6]
            cards["pan_last4"] = raw[PAN_COLUMN].str[-4:]
        else:
            cards[CARDS_COLUMN_NAMES[source_name]] = raw[source_name]
    return cards


def check_no_card_data(cards: pd.DataFrame, report: DataQualityReport) -> None:
    """Bảng ghi ra không có cột PAN/CVV và không có giá trị nào là chuỗi 15–16 số.

    Args:
        cards: DataFrame bronze.cards.
        report: Nơi ghi kết quả kiểm tra chất lượng.

    Raises:
        DQError: Khi còn dữ liệu thẻ gốc.
    """
    forbidden = []
    for column in cards.columns:
        if column.lower() in FORBIDDEN_COLUMNS:
            forbidden.append(column)

    pan_like_values = 0
    for column in cards.select_dtypes(include=["object", "string"]).columns:
        pan_like_values += int(cards[column].astype(str).str.fullmatch(r"\d{15,16}").sum())

    passed = not forbidden and pan_like_values == 0
    report.check("C5", LEVEL_ERROR, passed, f"cột={forbidden}, chuỗi 15–16 số={pan_like_values}", "không có PAN gốc, không có CVV")
    report.flush()


def extract(path: Path, report: DataQualityReport, hmac_key: str) -> pd.DataFrame:
    """Đọc cards.csv, kiểm tra, bỏ CVV, token hoá PAN. Chưa có cột metadata; việc ghi là của ``load``.

    Args:
        path: File cards.csv.
        report: Nơi ghi kết quả kiểm tra chất lượng.
        hmac_key: Khoá ``pan_hmac_key``.

    Returns:
        DataFrame các cột bronze.cards (không có CVV, không có PAN gốc).

    Raises:
        DQError: Khi rule mức error không đạt.
    """
    raw = pd.read_csv(path, dtype=str, keep_default_na=False)  # toàn bộ là chuỗi, giữ số 0 đầu
    validate_raw_cards(raw, report)
    raw = raw.drop(columns=[CVV_COLUMN])  # bỏ CVV khỏi bộ nhớ, không ghi ở đâu
    cards = build_cards_frame(raw, hmac_key)
    check_no_card_data(cards, report)
    return cards
