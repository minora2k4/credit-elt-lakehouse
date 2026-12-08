"""Transform: đổi các hàng đọc từ gold thành JSON cho biểu đồ và báo cáo. Tỉ lệ luôn tính lại từ số đếm đã cộng, không lấy trung bình của tỉ lệ."""

from datetime import date, datetime
from zoneinfo import ZoneInfo

from src.etl.extract.gold import HIGH_DEBT_TO_INCOME, HIGH_UTILIZATION, REPORT_TIME_ZONE, STREAM_TOPICS, to_json_value

AGE_ORDER: list[str] = ["18-24", "25-34", "35-44", "45-54", "55-64", "65+"]
INCOME_ORDER: list[str] = ["<25K", "25-50K", "50-75K", "75-100K", "100K+"]
FICO_ORDER: list[str] = ["Poor", "Fair", "Good", "Very good", "Exceptional"]
SEGMENT_ORDER: list[str] = ["Champions", "Loyal", "Potential", "At risk", "Lost"]
CHANNEL_ORDER: list[str] = ["Chip", "Swipe", "Online"]
KPI_CARD_FIELDS: list[str] = ["gross_amount", "txn_cnt", "avg_ticket", "active_users", "active_cards", "net_amount", "fraud_rate", "error_rate"]
# cột so sánh gold đã tính sẵn; các cột khác so với hàng kỳ trước / cùng kỳ năm trước trong chính chuỗi
GOLD_CHANGE_FIELDS: list[str] = ["txn_cnt", "net_amount", "active_users"]
TOP_RISK_CUSTOMERS: int = 50
REPORT_ZONE: ZoneInfo = ZoneInfo(REPORT_TIME_ZONE)


def clean(rows: list[dict]) -> list[dict]:
    """Đổi mọi giá trị của các hàng sang dạng JSON được.

    Args:
        rows: Hàng đọc từ gold.

    Returns:
        Hàng mới, cùng khoá.
    """
    cleaned = []
    for row in rows:
        values = {}
        for name, value in row.items():
            values[name] = to_json_value(value)
        cleaned.append(values)
    return cleaned


def ratio(numerator: float | None, denominator: float | None) -> float | None:
    """Thương của hai số; mẫu số bằng 0 hoặc rỗng thì NULL (giống quy ước của gold).

    Args:
        numerator: Tử số.
        denominator: Mẫu số.

    Returns:
        Thương, hoặc None.
    """
    if numerator is None or not denominator:
        return None
    return float(numerator) / float(denominator)


def change(current: float | None, previous: float | None) -> float | None:
    """Tỉ lệ thay đổi so với kỳ so sánh; kỳ so sánh rỗng hoặc bằng 0 thì NULL.

    Args:
        current: Giá trị kỳ này.
        previous: Giá trị kỳ so sánh.

    Returns:
        ``current / previous - 1``, hoặc None.
    """
    if current is None:
        return None
    quotient = ratio(current, previous)
    if quotient is None:
        return None
    return quotient - 1


def difference(current: float | None, previous: float | None) -> float | None:
    """Chênh lệch giữa hai giá trị; thiếu một trong hai thì NULL.

    Args:
        current: Giá trị kỳ này.
        previous: Giá trị kỳ so sánh.

    Returns:
        ``current - previous``, hoặc None.
    """
    if current is None or previous is None:
        return None
    return float(current) - float(previous)


def sort_by_order(rows: list[dict], order: list[str], key: str = "label") -> list[dict]:
    """Xếp hàng theo thứ tự nhãn cho trước (nhãn lạ đứng cuối).

    Args:
        rows: Các hàng.
        order: Thứ tự nhãn.
        key: Tên khoá chứa nhãn.

    Returns:
        Hàng đã xếp.
    """
    ranks = {}
    for position, label in enumerate(order):
        ranks[label] = position
    return sorted(rows, key=lambda row: ranks.get(row[key], len(order)))


def to_columns(rows: list[dict]) -> dict[str, list]:
    """Đổi danh sách hàng thành dict tên cột → danh sách giá trị (dạng ECharts dùng trực tiếp).

    Args:
        rows: Các hàng cùng khoá.

    Returns:
        Dict theo cột.
    """
    columns = {}
    for row in rows:
        for name, value in row.items():
            columns.setdefault(name, []).append(value)
    return columns


def one_year_earlier(iso_date: str) -> str:
    """Cùng ngày của năm trước (29/02 lùi về 28/02).

    Args:
        iso_date: Ngày dạng ``YYYY-MM-DD``.

    Returns:
        Ngày năm trước dạng ``YYYY-MM-DD``.
    """
    day = date.fromisoformat(iso_date)
    if day.month == 2 and day.day == 29:
        return date(day.year - 1, 2, 28).isoformat()
    return day.replace(year=day.year - 1).isoformat()


def kpi(rows: list[dict], as_of: list[dict], credit_totals: list[dict], selected: dict) -> dict:
    """KPI theo kỳ: chuỗi thời gian (cũ → mới), số của kỳ trọn vẹn gần nhất và % thay đổi so với kỳ trước, cùng kỳ năm trước.

    Args:
        rows: Các kỳ gần nhất, mới nhất đứng đầu.
        as_of: Kết quả câu ``as_of``.
        credit_totals: Kết quả câu ``credit_totals``.
        selected: Khoảng ngày hiển thị (``start``, ``end`` dạng ISO).

    Returns:
        ``as_of_date``, ``first_date``, ``range``, ``periods``, ``latest``, ``changes`` (mỗi chỉ số một dict ``prev``, ``yoy``) và ``credit``.
    """
    ordered = clean(list(reversed(rows)))
    by_start = {}
    for row in ordered:
        by_start[row["period_start"]] = row
    latest_index = None
    for index, row in enumerate(ordered):
        if row["is_complete_period"]:
            latest_index = index
    latest = ordered[latest_index] if latest_index is not None else None
    changes = {}
    if latest is not None:
        previous = ordered[latest_index - 1] if latest_index > 0 else {}
        year_before = by_start.get(one_year_earlier(latest["period_start"]), {})
        for field in KPI_CARD_FIELDS:
            if field in GOLD_CHANGE_FIELDS:
                changes[field] = {"prev": latest[f"{field}_prev"], "yoy": latest[f"{field}_yoy"]}
            elif field.endswith("_rate"):
                # tỉ lệ: so sánh bằng chênh lệch (điểm phần trăm), không dùng % thay đổi
                changes[field] = {"prev": difference(latest[field], previous.get(field)), "yoy": difference(latest[field], year_before.get(field))}
            else:
                changes[field] = {"prev": change(latest[field], previous.get(field)), "yoy": change(latest[field], year_before.get(field))}
    bounds = clean(as_of)[0]
    return {
        "as_of_date": bounds["as_of_date"],
        "first_date": bounds["first_date"],
        "range": selected,
        "periods": to_columns(ordered),
        "latest": latest,
        "changes": changes,
        "credit": clean(credit_totals)[0],
    }


def channel_mix(rows: list[dict]) -> dict:
    """Cơ cấu kênh: tổng toàn kỳ và tỉ trọng số giao dịch theo năm, kèm tỉ lệ lỗi và gian lận theo kênh.

    Args:
        rows: Kết quả câu ``channel_yearly``.

    Returns:
        ``total`` (mỗi kênh một dict) và ``yearly`` (năm và tỉ trọng mỗi kênh).
    """
    rows = clean(rows)
    totals = {}
    year_totals = {}
    for row in rows:
        total = totals.setdefault(row["channel"], {"channel": row["channel"], "txn_cnt": 0, "net_amount": 0.0, "error_cnt": 0, "fraud_cnt": 0})
        total["txn_cnt"] += row["txn_cnt"]
        total["net_amount"] += row["net_amount"]
        total["error_cnt"] += row["error_cnt"]
        total["fraud_cnt"] += row["fraud_cnt"]
        year_totals[row["year"]] = year_totals.get(row["year"], 0) + row["txn_cnt"]
    all_txn = sum(year_totals.values())
    total_list = sort_by_order(list(totals.values()), CHANNEL_ORDER, "channel")
    for total in total_list:
        total["share"] = ratio(total["txn_cnt"], all_txn)
        total["error_rate"] = ratio(total["error_cnt"], total["txn_cnt"])
        total["fraud_rate"] = ratio(total["fraud_cnt"], total["txn_cnt"])
    years = sorted(year_totals)
    shares = {}
    for row in rows:
        shares.setdefault(row["channel"], {})[row["year"]] = ratio(row["txn_cnt"], year_totals[row["year"]])
    yearly = []
    for channel in CHANNEL_ORDER:
        if channel in shares:
            values = []
            for year in years:
                values.append(shares[channel].get(year, 0))
            yearly.append({"channel": channel, "share": values})
    return {"total": total_list, "years": years, "yearly": yearly}


def spending(monthly: list[dict], yearly: list[dict], seasonality: list[dict], mcc_rows: list[dict], channel_rows: list[dict]) -> dict:
    """Trang Tổng quan: xu hướng theo tháng và năm, mùa vụ, nhóm ngành xếp theo giá trị ròng (dashboard tự chọn top N), cơ cấu kênh, điểm nổi bật.

    Args:
        monthly: Kết quả câu ``monthly_trend``.
        yearly: Kết quả câu ``yearly_trend``.
        seasonality: Kết quả câu ``seasonality``.
        mcc_rows: Kết quả câu ``mcc``.
        channel_rows: Kết quả câu ``channel_yearly``.

    Returns:
        Dict các biểu đồ và ``highlights``.
    """
    yearly_rows = clean(yearly)
    complete_years = []
    for row in yearly_rows:
        if row["is_complete_period"]:
            complete_years.append(row)
    mcc_list = []
    all_net = 0.0
    for row in clean(mcc_rows):
        all_net += row["net_amount"]
    for row in clean(mcc_rows):
        mcc_list.append({
            "mcc_group": row["mcc_group"],
            "net_amount": row["net_amount"],
            "txn_cnt": row["txn_cnt"],
            "share": ratio(row["net_amount"], all_net),
            "refund_rate": ratio(row["refund_amount"], row["gross_amount"]),
            "error_rate": ratio(row["error_cnt"], row["txn_cnt"]),
            "fraud_rate": ratio(row["fraud_cnt"], row["txn_cnt"]),
        })
    season = clean(seasonality)
    peak = max(season, key=lambda row: row["season_index"]) if season else None
    channels = channel_mix(channel_rows)
    highlights = {"peak_month": peak, "top_mcc": mcc_list[0] if mcc_list else None, "channels": channels["total"]}
    if complete_years:
        last_year = complete_years[-1]
        year_before = complete_years[-2] if len(complete_years) > 1 else {}
        highlights["last_year"] = {
            "year": last_year["year"],
            "gross_amount": last_year["gross_amount"],
            "txn_cnt": last_year["txn_cnt"],
            "gross_amount_yoy": change(last_year["gross_amount"], year_before.get("gross_amount")),
            "txn_cnt_yoy": change(last_year["txn_cnt"], year_before.get("txn_cnt")),
        }
    return {
        "monthly": to_columns(clean(monthly)),
        "yearly": to_columns(yearly_rows),
        "seasonality": season,
        "top_mcc": mcc_list,
        "channels": channels,
        "highlights": highlights,
    }


def cohort_matrix(rows: list[dict]) -> dict:
    """Ma trận giữ chân: năm khách giao dịch lần đầu × số năm sau đó, ô là % khách của cohort còn giao dịch.

    Args:
        rows: Kết quả câu ``cohort``.

    Returns:
        ``cohorts`` (năm, số khách), ``max_years_after`` và ``cells`` (mỗi ô ``[số năm sau, vị trí cohort, tỉ lệ]``).
    """
    rows = clean(rows)
    sizes = {}
    for row in rows:
        if row["years_after"] == 0:
            sizes[row["cohort_year"]] = row["customer_cnt"]
    cohort_years = sorted(sizes)
    positions = {}
    for position, year in enumerate(cohort_years):
        positions[year] = position
    cells = []
    max_years_after = 0
    for row in rows:
        if row["cohort_year"] in positions:
            cells.append([row["years_after"], positions[row["cohort_year"]], ratio(row["customer_cnt"], sizes[row["cohort_year"]])])
            max_years_after = max(max_years_after, row["years_after"])
    cohorts = []
    for year in cohort_years:
        cohorts.append({"year": year, "customer_cnt": sizes[year]})
    return {"cohorts": cohorts, "max_years_after": max_years_after, "cells": cells}


def card_mix(rows: list[dict]) -> dict:
    """Danh mục thẻ: từng nhóm hãng × loại × chip, gộp theo hãng và theo loại, các số tổng.

    Args:
        rows: Kết quả câu ``cards``.

    Returns:
        ``groups``, ``by_brand``, ``by_type`` và ``totals``.
    """
    groups = clean(rows)
    totals = {"card_cnt": 0, "no_chip_cnt": 0, "expired_active_cnt": 0, "old_pin_cnt": 0}
    brands = {}
    types = {}
    for row in groups:
        row["total_credit_limit"] = row["avg_credit_limit"] * row["card_cnt"]
        totals["card_cnt"] += row["card_cnt"]
        totals["expired_active_cnt"] += row["expired_active_cnt"]
        totals["old_pin_cnt"] += row["old_pin_cnt"]
        if not row["has_chip"]:
            totals["no_chip_cnt"] += row["card_cnt"]
        for name, bucket in ((row["card_brand"], brands), (row["card_type"], types)):
            item = bucket.setdefault(name, {"label": name, "card_cnt": 0, "total_credit_limit": 0.0})
            item["card_cnt"] += row["card_cnt"]
            item["total_credit_limit"] += row["total_credit_limit"]
    by_brand = sorted(brands.values(), key=lambda item: item["card_cnt"], reverse=True)
    by_type = sorted(types.values(), key=lambda item: item["card_cnt"], reverse=True)
    for item in by_brand + by_type:
        item["share"] = ratio(item["card_cnt"], totals["card_cnt"])
        item["avg_credit_limit"] = ratio(item["total_credit_limit"], item["card_cnt"])
    return {"groups": groups, "by_brand": by_brand, "by_type": by_type, "totals": totals}


def customers(totals: list[dict], age: list[dict], income: list[dict], state: list[dict], segments: list[dict], cohort: list[dict]) -> dict:
    """Trang Khách hàng: số tổng, chi tiêu và nợ / thu nhập theo nhóm tuổi, thu nhập, bang (đủ mọi bang; dashboard tự chọn top N), RFM, cohort.

    Args:
        totals: Kết quả câu ``customer_totals``.
        age: Kết quả câu ``age_profile``.
        income: Kết quả câu ``income_profile``.
        state: Kết quả câu ``state_profile``.
        segments: Kết quả câu ``segments``.
        cohort: Kết quả câu ``cohort``.

    Returns:
        Dict các biểu đồ.
    """
    summary = clean(totals)[0]
    summary["utilization"] = ratio(summary["monthly_spend"], summary["total_credit_limit"])
    summary["spend_per_active"] = ratio(summary["monthly_spend"], summary["active_cnt"])
    return {
        "totals": summary,
        "age": sort_by_order(clean(age), AGE_ORDER),
        "income": sort_by_order(clean(income), INCOME_ORDER),
        "states": clean(state),
        "segments": sort_by_order(clean(segments), SEGMENT_ORDER),
        "cohort": cohort_matrix(cohort),
    }


def cards(rows: list[dict], credit_totals: list[dict], as_of: list[dict]) -> dict:
    """Trang Thẻ: danh mục thẻ và các số tổng; mức dùng hạn mức chung tính theo trọng số hạn mức của từng nhóm.

    Args:
        rows: Kết quả câu ``cards``.
        credit_totals: Kết quả câu ``credit_totals``.
        as_of: Kết quả câu ``as_of``.

    Returns:
        ``as_of_date``, ``groups``, ``by_brand``, ``by_type`` và ``totals``.
    """
    mix = card_mix(rows)
    totals = mix["totals"]
    credit = clean(credit_totals)[0]
    total_limit = 0.0
    used_limit = 0.0
    for row in mix["groups"]:
        if row["credit_utilization"] is not None:
            total_limit += row["total_credit_limit"]
            used_limit += row["credit_utilization"] * row["total_credit_limit"]
    totals["customer_cnt"] = credit["customer_cnt"]
    totals["total_credit_limit"] = credit["total_credit_limit"]
    totals["cards_per_customer"] = ratio(totals["card_cnt"], credit["customer_cnt"])
    totals["avg_credit_limit"] = ratio(credit["total_credit_limit"], totals["card_cnt"])
    totals["chip_share"] = ratio(totals["card_cnt"] - totals["no_chip_cnt"], totals["card_cnt"])
    totals["utilization"] = ratio(used_limit, total_limit)
    mix["as_of_date"] = clean(as_of)[0]["as_of_date"]
    return mix


def fraud_rates(rows: list[dict]) -> list[dict]:
    """Số giao dịch, số gian lận và tỉ lệ gian lận theo nhãn.

    Args:
        rows: Hàng có ``label``, ``txn_cnt``, ``fraud_cnt``.

    Returns:
        Danh sách theo nhãn, kèm ``fraud_rate``.
    """
    result = []
    for row in clean(rows):
        result.append({"label": row["label"], "txn_cnt": row["txn_cnt"], "fraud_cnt": row["fraud_cnt"], "fraud_rate": ratio(row["fraud_cnt"], row["txn_cnt"])})
    return result


def error_pareto(rows: list[dict]) -> dict:
    """Pareto nguyên nhân lỗi: loại lỗi xếp giảm dần, % cộng dồn, và số lỗi theo kênh.

    Args:
        rows: Kết quả câu ``error_types``.

    Returns:
        ``error_types``, ``error_cnt``, ``cumulative_share`` và ``by_channel``.
    """
    rows = clean(rows)
    totals = {}
    for row in rows:
        totals[row["error_type"]] = totals.get(row["error_type"], 0) + row["error_cnt"]
    error_types = sorted(totals, key=lambda name: totals[name], reverse=True)
    grand_total = sum(totals.values())
    counts = []
    cumulative = []
    running = 0
    for name in error_types:
        running += totals[name]
        counts.append(totals[name])
        cumulative.append(ratio(running, grand_total))
    by_channel = []
    for channel in CHANNEL_ORDER:
        channel_counts = {}
        for row in rows:
            if row["channel"] == channel:
                channel_counts[row["error_type"]] = row["error_cnt"]
        values = []
        for name in error_types:
            values.append(channel_counts.get(name, 0))
        by_channel.append({"channel": channel, "error_cnt": values})
    return {"error_types": error_types, "error_cnt": counts, "cumulative_share": cumulative, "by_channel": by_channel}


def risk(monthly: list[dict], channel_rows: list[dict], error_rows: list[dict], mcc_rows: list[dict], state_rows: list[dict], hour_rows: list[dict], cards: list[dict]) -> dict:
    """Trang Rủi ro: lỗi giao dịch, gian lận theo kênh / ngành / bang (đủ mọi bang; dashboard tự chọn top N) / giờ, và rủi ro của thẻ.

    Args:
        monthly: Kết quả câu ``monthly_trend``.
        channel_rows: Kết quả câu ``channel_yearly``.
        error_rows: Kết quả câu ``error_types``.
        mcc_rows: Kết quả câu ``fraud_mcc``.
        state_rows: Kết quả câu ``fraud_state``.
        hour_rows: Kết quả câu ``fraud_hour``.
        cards: Kết quả câu ``cards``.

    Returns:
        Dict các biểu đồ và ``totals``.
    """
    channels = channel_mix(channel_rows)["total"]
    totals = {"txn_cnt": 0, "error_cnt": 0, "fraud_cnt": 0}
    for row in channels:
        totals["txn_cnt"] += row["txn_cnt"]
        totals["error_cnt"] += row["error_cnt"]
        totals["fraud_cnt"] += row["fraud_cnt"]
    totals["error_rate"] = ratio(totals["error_cnt"], totals["txn_cnt"])
    totals["fraud_rate"] = ratio(totals["fraud_cnt"], totals["txn_cnt"])
    card_totals = card_mix(cards)["totals"]
    totals.update(card_totals)
    states = []
    for row in fraud_rates(state_rows):
        if row["fraud_rate"] is not None:
            states.append(row)
    states.sort(key=lambda row: row["fraud_rate"], reverse=True)
    mcc_list = fraud_rates(mcc_rows)
    mcc_list.sort(key=lambda row: row["fraud_rate"] or 0, reverse=True)
    monthly_rows = []
    for row in clean(monthly):
        monthly_rows.append({
            "month": row["month"],
            "error_rate": ratio(row["error_cnt"], row["txn_cnt"]),
            "fraud_rate": ratio(row["fraud_cnt"], row["txn_cnt"]),
            "is_complete_period": row["is_complete_period"],
        })
    heatmap = []
    for row in clean(hour_rows):
        heatmap.append([row["hour_of_day"], row["day_of_week"] - 1, ratio(row["fraud_cnt"], row["txn_cnt"])])
    return {
        "totals": totals,
        "monthly": to_columns(monthly_rows),
        "channels": channels,
        "errors": error_pareto(error_rows),
        "fraud_mcc": mcc_list,
        "fraud_state": states,
        "heatmap": heatmap,
    }


def reconciliation(steps: list[dict], rules: list[dict], yearly: list[dict], dimensions: list[dict], as_of: list[dict]) -> dict:
    """Báo cáo đối soát: số dòng và tổng kiểm soát qua các bước nguồn → bronze → silver → gold, rule đối soát, tổng theo năm.

    Args:
        steps: Kết quả câu ``reconcile_steps``.
        rules: Kết quả câu ``reconcile_rules``.
        yearly: Kết quả câu ``reconcile_yearly``.
        dimensions: Kết quả câu ``reconcile_dimensions``.
        as_of: Kết quả câu ``as_of``.

    Returns:
        ``as_of_date``, ``steps``, ``rules``, ``yearly``, ``totals`` và ``all_passed``.
    """
    step_order = ["users", "cards", "transactions", "silver", "gold"]
    step_rows = sort_by_order(clean(steps), step_order, "source_id")
    for row in step_rows:
        row["difference"] = row["rows_read"] - row["rows_written"] if row["source_id"] in ("users", "cards", "transactions") else None
    yearly_rows = clean(yearly)
    totals = {"txn_cnt": 0, "net_amount": 0.0, "fraud_cnt": 0}
    for row in yearly_rows:
        totals["txn_cnt"] += row["txn_cnt"]
        totals["net_amount"] += row["net_amount"]
        totals["fraud_cnt"] += row["fraud_cnt"]
    totals["net_amount"] = round(totals["net_amount"], 2)
    totals.update(clean(dimensions)[0])
    rule_rows = clean(rules)
    all_passed = len(rule_rows) > 0
    for row in rule_rows:
        if row["status"] != "pass":
            all_passed = False
    return {
        "as_of_date": clean(as_of)[0]["as_of_date"],
        "steps": step_rows,
        "rules": rule_rows,
        "yearly": yearly_rows,
        "totals": totals,
        "all_passed": all_passed,
    }


def stream(status: list[dict], daily: list[dict], batches: list[dict], gold_version: float) -> dict:
    """Báo cáo dữ liệu stream (B3): sự kiện mới nhất, độ trễ sự kiện → gold, message còn chờ, số thêm / sửa theo ngày và các lô gần nhất.

    Args:
        status: Kết quả câu ``stream_status``.
        daily: Kết quả câu ``stream_daily``.
        batches: Kết quả câu ``stream_batches``.
        gold_version: Thời điểm file warehouse được ghi lần cuối (giây, epoch).

    Returns:
        ``status`` (kèm ``gold_updated_at``, ``latency_seconds``), ``daily`` (mỗi ngày một dòng, cột theo nguồn) và ``batches``.
    """
    summary = clean(status)[0] if status else {}
    latency = None
    # độ trễ chỉ có nghĩa khi gold đã dựng lại sau lô nạp cuối
    if summary.get("last_event_epoch") is not None and gold_version >= summary["last_loaded_epoch"]:
        latency = max(gold_version - summary["last_event_epoch"], 0.0)
    summary["gold_updated_at"] = datetime.fromtimestamp(gold_version, REPORT_ZONE).strftime("%Y-%m-%d %H:%M:%S")
    summary["latency_seconds"] = latency

    days: dict[str, dict] = {}
    for row in daily:
        day = days.setdefault(row["day"], {"day": row["day"], "rejected": 0})
        source = STREAM_TOPICS.get(row["topic"], row["topic"])
        day[f"{source}_inserts"] = int(row["inserts"])
        day[f"{source}_updates"] = int(row["updates"])
        day["rejected"] += int(row["rejected"])
    batch_rows = clean(batches)
    for row in batch_rows:
        row["source"] = STREAM_TOPICS.get(row["topic"], row["topic"])
    return {"status": summary, "daily": list(days.values()), "batches": batch_rows}


def credit_risk(groups: list[dict], customers: list[dict], as_of: list[dict]) -> dict:
    """Báo cáo rủi ro tín dụng: nhóm thu nhập × FICO có tỉ lệ nợ / thu nhập cao hoặc dùng quá nhiều hạn mức.

    Args:
        groups: Kết quả câu ``risk_groups``.
        customers: Kết quả câu ``risk_customers``.
        as_of: Kết quả câu ``as_of``.

    Returns:
        ``thresholds``, ``groups``, ``customers`` (toàn bộ khách vượt ngưỡng), ``top_customers`` và ``totals``.
    """
    group_rows = clean(groups)
    income_rank = {}
    for position, label in enumerate(INCOME_ORDER):
        income_rank[label] = position
    fico_rank = {}
    for position, label in enumerate(FICO_ORDER):
        fico_rank[label] = position
    group_rows.sort(key=lambda row: (income_rank.get(row["income_band"], 99), fico_rank.get(row["fico_band"], 99)))
    totals = {"customer_cnt": 0, "high_dti_cnt": 0, "high_utilization_cnt": 0, "both_cnt": 0, "flagged_credit_limit": 0.0}
    for row in group_rows:
        row["flagged_share"] = ratio(row["high_dti_cnt"] + row["high_utilization_cnt"] - row["both_cnt"], row["customer_cnt"])
        totals["customer_cnt"] += row["customer_cnt"]
        totals["high_dti_cnt"] += row["high_dti_cnt"]
        totals["high_utilization_cnt"] += row["high_utilization_cnt"]
        totals["both_cnt"] += row["both_cnt"]
        totals["flagged_credit_limit"] += row["flagged_credit_limit"] or 0.0
    customer_rows = clean(customers)
    totals["flagged_cnt"] = len(customer_rows)
    totals["flagged_share"] = ratio(totals["flagged_cnt"], totals["customer_cnt"])
    return {
        "as_of_date": clean(as_of)[0]["as_of_date"],
        "thresholds": {"debt_to_income": HIGH_DEBT_TO_INCOME, "utilization": HIGH_UTILIZATION},
        "groups": group_rows,
        "customers": customer_rows,
        "top_customers": customer_rows[:TOP_RISK_CUSTOMERS],
        "totals": totals,
    }
