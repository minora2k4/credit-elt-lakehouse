"""Unit test của extract (user, card, transaction) và các hàm dùng chung của load (không cần RustFS)."""

from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import duckdb
import pandas as pd
import pyarrow as pa
import pytest
from cryptography.fernet import Fernet

from src.elt.extract import card, transaction, user
from src.elt.load import storage
from src.elt.load.config import (
    CARDS_SCHEMA, CVV_COLUMN, TRANSACTION_COLUMNS, USERS_PII_SCHEMA, USERS_PUBLIC_FIELDS, USERS_SCHEMA, BatchMetadata,
    to_snake_case,
)
from src.elt.load.quality import DataQualityReport, DQError, YearTotals, find_mismatched_years, query_year_totals, reconcile_years, sum_money

TEST_PAN: str = "4111111111111111"
HMAC_KEY: str = "k" * 32
METADATA: BatchMetadata = BatchMetadata("b1", "md5", datetime(2026, 1, 1, tzinfo=timezone.utc))
TRANSACTION_ROWS: list[str] = [
    '0,0,2002,9,1,06:21,$134.09,Swipe Transaction,3527213246127876953,La Verne,CA,91750.0,5300,,No',
    '0,1,2019,12,31,23:59,$-77.00,Online Transaction,-727612092139916043,ONLINE,,,5411,"Bad PIN,Insufficient Balance",Yes',
]


@pytest.fixture(autouse=True)
def no_lake_writes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(storage, "upsert_table", lambda *args, **kwargs: None)  # flush() không ghi lake/ops thật


def user_record(**overrides: str) -> dict:
    record = {
        "Person": "Test Person", "Current Age": "53", "Retirement Age": "66", "Birth Year": "1966",
        "Birth Month": "11", "Gender": "Female", "Address": "1 Test St", "City": "La Verne", "State": "CA",
        "Zipcode": "91750", "Latitude": "34.15", "Longitude": "-117.76", "Per Capita Income - Zipcode": "$29278",
        "Yearly Income - Person": "$59696", "Total Debt": "$127613", "FICO Score": "787", "Num Credit Cards": "1",
    }
    return record | overrides


def card_row(**overrides: str) -> dict:
    row = {
        "User": "0", "CARD INDEX": "0", "Card Brand": "Visa", "Card Type": "Debit", "Card Number": TEST_PAN,
        "Expires": "12/2022", "CVV": "075", "Has Chip": "YES", "Cards Issued": "2", "Credit Limit": "$24295",
        "Acct Open Date": "09/2002", "Year PIN last Changed": "2008", "Card on Dark Web": "No",
    }
    return row | overrides


def write_transactions_csv(folder: Path) -> Path:
    path = folder / "transactions.csv"
    path.write_text(",".join(TRANSACTION_COLUMNS) + "\n" + "\n".join(TRANSACTION_ROWS) + "\n")
    return path


def test_snake_case_names() -> None:
    assert to_snake_case("Per Capita Income - Zipcode") == "per_capita_income_zipcode"
    assert to_snake_case("Year PIN last Changed") == "year_pin_last_changed"
    assert to_snake_case("Errors?") == "errors"
    assert to_snake_case("Is Fraud?") == "is_fraud"


def test_sum_money_for_control_total() -> None:
    assert sum_money(["$1", "$2", "$-0.50"]) == Decimal("2.50")
    with pytest.raises(ValueError):
        sum_money(["59696"])


def test_users_keep_raw_values_and_split_pii() -> None:
    fernet = Fernet(Fernet.generate_key())
    raw = user.build_raw_frame([user_record(), user_record(Person="Other", Apartment="Apt 2")])
    users = user.select_columns(raw, USERS_PUBLIC_FIELDS).assign(**METADATA.as_columns())
    pii = user.build_pii_frame(raw, fernet).assign(**METADATA.as_columns())

    assert list(users["user"]) == [0, 1]
    assert users.loc[0, "yearly_income_person"] == "$59696"
    assert "person" not in users.columns
    assert pii.loc[0, "apartment"] is None
    assert fernet.decrypt(pii.loc[1, "person"].encode()).decode() == "Other"
    assert "Other" not in pii.to_string()
    assert pa.Table.from_pandas(users, schema=USERS_SCHEMA, preserve_index=False).schema == USERS_SCHEMA
    assert pa.Table.from_pandas(pii, schema=USERS_PII_SCHEMA, preserve_index=False).schema == USERS_PII_SCHEMA


def test_users_contract_rejects_bad_format_and_missing_fields() -> None:
    records = [user_record(**{"FICO Score": "9000", "Total Debt": "127613"}), user_record(Extra="x")]
    del records[1]["City"]
    users = user.select_columns(user.build_raw_frame(records), USERS_PUBLIC_FIELDS)
    report = DataQualityReport("t", "users")
    user.validate_users(records, users, report)

    assert report.failed_errors() == ["U1"]
    assert "thiếu trường=1, trường lạ=['Extra']" in report.results[0].observed
    assert report.results[1].rule_id == "U3" and report.results[1].status == "pass"


def test_cards_validation_merges_format_rules() -> None:
    rows = [card_row(), card_row(**{"CARD INDEX": "1", "CVV": "75", "Credit Limit": "24295"})]
    report = DataQualityReport("t", "cards")
    with pytest.raises(DQError, match="C3, C4$"):  # C1, C2 đạt
        card.validate_raw_cards(pd.DataFrame(rows, dtype=str), report)


def test_cards_keep_raw_values_and_tokenize_pan() -> None:
    rows = [card_row(), card_row(**{"CARD INDEX": "1", "Has Chip": "NO"})]
    raw = pd.DataFrame(rows, dtype=str).drop(columns=[CVV_COLUMN])
    cards = card.build_cards_frame(raw, HMAC_KEY)
    other_key = card.build_cards_frame(raw, "x" * 32)

    assert "cvv" not in cards.columns
    assert "card_number" not in cards.columns
    assert TEST_PAN not in cards.to_string()
    assert len(cards.loc[0, "pan_token"]) == 64
    assert cards.loc[0, "pan_token"] == cards.loc[1, "pan_token"]
    assert cards.loc[0, "pan_token"] != other_key.loc[0, "pan_token"]
    assert list(cards["pan_bin6"]) == ["411111", "411111"]
    assert list(cards["pan_last4"]) == ["1111", "1111"]
    assert list(cards["has_chip"]) == ["YES", "NO"]
    assert list(cards["credit_limit"]) == ["$24295", "$24295"]
    assert pa.Table.from_pandas(cards.assign(**METADATA.as_columns()), schema=CARDS_SCHEMA, preserve_index=False).schema == CARDS_SCHEMA


def test_transactions_keep_source_values(tmp_path: Path) -> None:
    sql = transaction.source_select_sql(write_transactions_csv(tmp_path))
    rows = duckdb.sql(sql).fetchall()
    columns = duckdb.sql(sql).columns

    assert columns[7] == "use_chip" and columns[13] == "errors" and columns[14] == "is_fraud"
    assert rows[0][6] == "$134.09"
    assert rows[0][11] == "91750.0"
    assert rows[1][2] == "2019"
    assert rows[1][10] is None
    assert rows[1][13] == "Bad PIN,Insufficient Balance"
    assert rows[1][14] == "Yes"


def test_transaction_quality_counts(tmp_path: Path) -> None:
    con = duckdb.connect()
    con.execute(f"CREATE TABLE bronze AS {transaction.source_select_sql(write_transactions_csv(tmp_path))}")
    transaction.validate(con, "bronze", DataQualityReport("t", "transactions"))  # dữ liệu đúng: không báo lỗi

    con.execute("""INSERT INTO bronze SELECT * REPLACE ('25:99' AS "time", 'Tap' AS use_chip, '134.09' AS amount) FROM bronze LIMIT 1""")
    assert con.sql(transaction.quality_sql("bronze")).fetchone() == (0, 1, 1, 1)
    with pytest.raises(DQError, match="T2"):
        transaction.validate(con, "bronze", DataQualityReport("t", "transactions"))


def test_reconcile_year_totals(tmp_path: Path) -> None:
    con = duckdb.connect()
    relation = f"({transaction.source_select_sql(write_transactions_csv(tmp_path))})"
    totals = query_year_totals(con, relation)

    assert totals[2002] == YearTotals(1, Decimal("134.09"), 0)
    assert totals[2019] == YearTotals(1, Decimal("-77.00"), 1)
    shifted = {2002: YearTotals(1, Decimal("134.10"), 0), 2019: totals[2019]}
    assert find_mismatched_years(totals, totals) == []
    assert find_mismatched_years(totals, shifted) == []
    assert find_mismatched_years(totals, {2002: totals[2002]}) == [2019]


def test_reconcile_years_reports_mismatch_and_returns_target_total() -> None:
    source = {2019: YearTotals(2, Decimal("10.00"), 1), 2020: YearTotals(1, Decimal("5.00"), 0)}
    target = {2019: YearTotals(2, Decimal("10.00"), 1)}
    report = DataQualityReport("t", "transactions")

    total = reconcile_years(report, "T3", ("source", "bronze"), source, target)

    assert total == YearTotals(2, Decimal("10.00"), 1)
    assert report.failed_errors() == ["T3"]
    assert "năm lệch=[2020]" in report.results[0].observed
