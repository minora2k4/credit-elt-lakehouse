"""Load: FastAPI trả dữ liệu JSON cho từng trang (SQL API chỉ đọc), xuất báo cáo Excel và phục vụ các file của dashboard."""

import io
import zipfile
from collections.abc import Awaitable, Callable
from datetime import date, datetime
from pathlib import Path
from typing import Literal
from xml.sax.saxutils import escape

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse, Response
from fastapi.staticfiles import StaticFiles

from src.etl.extract import gold
from src.etl.transform import charts

WEB_DIR: Path = Path(__file__).resolve().parents[3] / "mis-ui"
UPDATING_MESSAGE: str = "Dữ liệu đang được cập nhật, thử lại sau ít phút"
BAD_RANGE_MESSAGE: str = "Ngày bắt đầu phải trước hoặc bằng ngày kết thúc"
NO_LOWER_BOUND: date = date(1900, 1, 1)  # chọn từ ngày đầu có dữ liệu: kỳ đầu tiên (tháng, tuần, năm) vẫn tính là trọn vẹn
XLSX_MEDIA_TYPE: str = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
Period = Literal["daily", "weekly", "monthly"]
Sheet = tuple[str, list[str], list[list]]

# Khung tối thiểu của một file .xlsx (Office Open XML); style 1 = chữ đậm cho dòng tiêu đề
XLSX_CONTENT_TYPES: str = (
    '<?xml version="1.0" encoding="UTF-8"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
    '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
    '<Default Extension="xml" ContentType="application/xml"/>'
    '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
    '<Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>'
    "{sheets}</Types>"
)
XLSX_ROOT_RELS: str = (
    '<?xml version="1.0" encoding="UTF-8"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
    '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>'
    "</Relationships>"
)
XLSX_STYLES: str = (
    '<?xml version="1.0" encoding="UTF-8"?><styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
    '<fonts count="2"><font><sz val="11"/><name val="Calibri"/></font><font><b/><sz val="11"/><name val="Calibri"/></font></fonts>'
    '<fills count="2"><fill><patternFill patternType="none"/></fill><fill><patternFill patternType="gray125"/></fill></fills>'
    '<borders count="1"><border/></borders><cellStyleXfs count="1"><xf/></cellStyleXfs>'
    '<cellXfs count="2"><xf fontId="0"/><xf fontId="1" applyFont="1"/></cellXfs></styleSheet>'
)

app = FastAPI(title="MIS", docs_url=None, redoc_url=None, openapi_url=None)


@app.middleware("http")
async def no_browser_cache(request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Response:
    """Bắt trình duyệt hỏi lại máy chủ mỗi lần tải, để luôn thấy file dashboard và số liệu mới nhất.

    Args:
        request: Yêu cầu hiện tại.
        call_next: Bước xử lý tiếp theo của FastAPI.

    Returns:
        Phản hồi kèm header ``Cache-Control: no-cache``.
    """
    response = await call_next(request)
    response.headers["Cache-Control"] = "no-cache"
    return response


@app.exception_handler(gold.DataUpdatingError)
def handle_updating(request: Request, error: gold.DataUpdatingError) -> JSONResponse:
    """Trả mã 503 kèm thông báo khi warehouse đang bị dbt ghi.

    Args:
        request: Yêu cầu hiện tại.
        error: Lỗi file đang bị ghi.

    Returns:
        Phản hồi 503.
    """
    return JSONResponse(status_code=503, content={"detail": UPDATING_MESSAGE})


@app.get("/health")
def health() -> dict:
    """Dịch vụ còn sống (không mở file warehouse).

    Returns:
        ``{"status": "ok"}``.
    """
    return {"status": "ok"}


@app.get("/api/version")
def version() -> dict:
    """Phiên bản dữ liệu = lúc gold được ghi xong lần cuối (không mở file). Dashboard hỏi theo chu kỳ người dùng chọn để tự tải lại khi gold đổi.

    Returns:
        ``version`` (giây, epoch), ``updated_at`` (giờ Việt Nam) và ``updating`` (dbt đang dựng lại warehouse).
    """
    modified_time, updating = gold.published_version()
    updated_at = datetime.fromtimestamp(modified_time, charts.REPORT_ZONE)
    return {"version": modified_time, "updated_at": updated_at.strftime("%Y-%m-%d %H:%M:%S"), "updating": updating}


def date_range(start: date | None, end: date | None) -> tuple[dict, dict]:
    """Khoảng ngày của yêu cầu, giới hạn trong khoảng gold có dữ liệu; bỏ trống thì lấy ngày đầu / ngày dữ liệu cuối.

    Args:
        start: Ngày bắt đầu người dùng chọn.
        end: Ngày kết thúc người dùng chọn.

    Returns:
        (tham số SQL ``start``, ``end``; khoảng ngày hiển thị dạng JSON).

    Raises:
        HTTPException: Mã 422 khi ngày bắt đầu sau ngày kết thúc.
    """
    bounds = gold.fetch("as_of")[0]
    start = max(start or bounds["first_date"], bounds["first_date"])
    end = min(end or bounds["as_of_date"], bounds["as_of_date"])
    if start > end:
        raise HTTPException(status_code=422, detail=BAD_RANGE_MESSAGE)
    sql_start = NO_LOWER_BOUND if start == bounds["first_date"] else start
    return {"start": sql_start, "end": end}, {"start": start.isoformat(), "end": end.isoformat()}


@app.get("/api/dates")
def dates() -> dict:
    """Ngày đầu và ngày cuối có dữ liệu ở gold, để dashboard giới hạn ô chọn ngày.

    Returns:
        ``first_date`` và ``as_of_date``.
    """
    return charts.clean(gold.fetch("as_of"))[0]


@app.get("/api/kpi")
def kpi(
    period: Period = "monthly", limit: int = Query(36, ge=1, le=400), start: date | None = None, end: date | None = None
) -> dict:
    """Ô KPI và xu hướng theo kỳ của trang Tổng quan, trong khoảng ngày đã chọn.

    Args:
        period: ``daily``, ``weekly`` hoặc ``monthly``.
        limit: Số kỳ gần nhất, 1–400.
        start: Ngày bắt đầu (bỏ trống: ngày đầu có dữ liệu).
        end: Ngày kết thúc (bỏ trống: ngày dữ liệu cuối).

    Returns:
        Chuỗi thời gian, số của kỳ trọn vẹn gần nhất, % thay đổi và tổng cả khoảng ngày (``totals``).
    """
    selected, shown = date_range(start, end)
    rows = gold.fetch_kpi(period, limit, selected["start"], selected["end"])
    body = charts.kpi(rows, gold.fetch("as_of"), gold.fetch("credit_totals"), shown)
    body["totals"] = charts.clean(gold.fetch("range_totals", selected))[0]
    return body


@app.get("/api/spending")
def spending(start: date | None = None, end: date | None = None) -> dict:
    """Trang Tổng quan: xu hướng, mùa vụ, nhóm ngành hàng, cơ cấu kênh trong khoảng ngày đã chọn.

    Args:
        start: Ngày bắt đầu.
        end: Ngày kết thúc.

    Returns:
        Dict các biểu đồ.
    """
    selected, shown = date_range(start, end)
    result = charts.spending(
        gold.fetch("monthly_trend", selected), gold.fetch("yearly_trend", selected), gold.fetch("seasonality", selected),
        gold.fetch("mcc", selected), gold.fetch("channel_yearly", selected),
    )
    result["range"] = shown
    return result


@app.get("/api/customers")
def customers(start: date | None = None, end: date | None = None) -> dict:
    """Trang Khách hàng: nhân khẩu học, thu nhập, bang, phân khúc RFM và mức giữ chân.

    Args:
        start: Ngày bắt đầu (dùng cho ma trận giữ chân).
        end: Ngày kết thúc (chi tiêu 12 tháng tính đến tháng chứa ngày này).

    Returns:
        Dict các biểu đồ.
    """
    selected, shown = date_range(start, end)
    only_end = {"end": selected["end"]}
    result = charts.customers(
        gold.fetch("customer_totals", only_end), gold.fetch("age_profile", only_end), gold.fetch("income_profile", only_end),
        gold.fetch("state_profile", only_end), gold.fetch("segments"), gold.fetch("cohort", selected),
    )
    result["range"] = shown
    return result


@app.get("/api/cards")
def cards() -> dict:
    """Trang Thẻ: danh mục thẻ theo tổ chức thẻ, loại thẻ và chip (ảnh chụp tại ngày dữ liệu cuối).

    Returns:
        Dict các biểu đồ.
    """
    return charts.cards(gold.fetch("cards"), gold.fetch("credit_totals"), gold.fetch("as_of"))


@app.get("/api/risk")
def risk(start: date | None = None, end: date | None = None) -> dict:
    """Trang Rủi ro: lỗi giao dịch, gian lận và rủi ro thẻ trong khoảng ngày đã chọn.

    Args:
        start: Ngày bắt đầu.
        end: Ngày kết thúc.

    Returns:
        Dict các biểu đồ.
    """
    selected, shown = date_range(start, end)
    result = charts.risk(
        gold.fetch("monthly_trend", selected), gold.fetch("channel_yearly", selected), gold.fetch("error_types", selected),
        gold.fetch("fraud_mcc", selected), gold.fetch("fraud_state", selected), gold.fetch("fraud_hour"), gold.fetch("cards"),
    )
    result["range"] = shown
    return result


def reconciliation_report() -> dict:
    """Báo cáo đối soát từ gold.

    Returns:
        Dữ liệu báo cáo.
    """
    return charts.reconciliation(
        gold.fetch("reconcile_steps"), gold.fetch("reconcile_rules"), gold.fetch("reconcile_yearly"), gold.fetch("reconcile_dimensions"),
        gold.fetch("as_of"),
    )


def credit_risk_report() -> dict:
    """Báo cáo rủi ro tín dụng từ gold.

    Returns:
        Dữ liệu báo cáo.
    """
    return charts.credit_risk(gold.fetch("risk_groups"), gold.fetch("risk_customers"), gold.fetch("as_of"))


@app.get("/api/reports/reconciliation")
def reconciliation() -> dict:
    """Báo cáo đối soát dữ liệu (JSON cho trang Báo cáo).

    Returns:
        Dữ liệu báo cáo.
    """
    return reconciliation_report()


@app.get("/api/reports/stream")
def stream_report() -> dict:
    """Báo cáo dữ liệu stream (B3): sự kiện Kafka nạp vào lakehouse, độ trễ tới gold, message lỗi.

    Returns:
        Dữ liệu báo cáo.
    """
    return charts.stream(gold.fetch("stream_status"), gold.fetch("stream_daily"), gold.fetch("stream_batches"), gold.published_version()[0])


@app.get("/api/reports/credit-risk")
def credit_risk() -> dict:
    """Báo cáo rủi ro tín dụng (JSON cho trang Báo cáo, chỉ 50 khách đầu danh sách).

    Returns:
        Dữ liệu báo cáo.
    """
    report = credit_risk_report()
    report.pop("customers")
    return report


def xlsx_cell(column: int, row: int, value: object, bold: bool = False) -> str:
    """Một ô của sheet: số ghi dạng số, còn lại ghi dạng chuỗi.

    Args:
        column: Vị trí cột, từ 0.
        row: Số dòng, từ 1.
        value: Giá trị ô.
        bold: Chữ đậm (dòng tiêu đề).

    Returns:
        Đoạn XML ``<c>``.
    """
    letters = ""
    number = column + 1
    while number > 0:
        number, remainder = divmod(number - 1, 26)
        letters = chr(65 + remainder) + letters
    style = ' s="1"' if bold else ""
    if value is None:
        return f'<c r="{letters}{row}"{style}/>'
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return f'<c r="{letters}{row}"{style}><v>{value}</v></c>'
    return f'<c r="{letters}{row}"{style} t="inlineStr"><is><t>{escape(str(value))}</t></is></c>'


def build_xlsx(sheets: list[Sheet]) -> bytes:
    """Ghi một file Excel (.xlsx) nhiều sheet, dòng đầu mỗi sheet là tiêu đề in đậm.

    Args:
        sheets: Mỗi sheet là (tên, tiêu đề cột, các dòng).

    Returns:
        Nội dung file .xlsx.
    """
    buffer = io.BytesIO()
    sheet_entries = ""
    sheet_overrides = ""
    sheet_rels = ""
    with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
        for index, (name, headers, rows) in enumerate(sheets, start=1):
            lines = []
            cells = []
            for column, header in enumerate(headers):
                cells.append(xlsx_cell(column, 1, header, bold=True))
            lines.append(f'<row r="1">{"".join(cells)}</row>')
            for row_number, values in enumerate(rows, start=2):
                cells = []
                for column, value in enumerate(values):
                    cells.append(xlsx_cell(column, row_number, value))
                lines.append(f'<row r="{row_number}">{"".join(cells)}</row>')
            archive.writestr(
                f"xl/worksheets/sheet{index}.xml",
                '<?xml version="1.0" encoding="UTF-8"?><worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
                f'<sheetData>{"".join(lines)}</sheetData></worksheet>',
            )
            sheet_entries += f'<sheet name="{escape(name)}" sheetId="{index}" r:id="rId{index}"/>'
            sheet_overrides += (
                f'<Override PartName="/xl/worksheets/sheet{index}.xml" '
                'ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
            )
            sheet_rels += (
                f'<Relationship Id="rId{index}" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" '
                f'Target="worksheets/sheet{index}.xml"/>'
            )
        styles_id = len(sheets) + 1
        sheet_rels += (
            f'<Relationship Id="rId{styles_id}" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>'
        )
        archive.writestr("[Content_Types].xml", XLSX_CONTENT_TYPES.format(sheets=sheet_overrides))
        archive.writestr("_rels/.rels", XLSX_ROOT_RELS)
        archive.writestr(
            "xl/workbook.xml",
            '<?xml version="1.0" encoding="UTF-8"?><workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
            f'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"><sheets>{sheet_entries}</sheets></workbook>',
        )
        archive.writestr(
            "xl/_rels/workbook.xml.rels",
            f'<?xml version="1.0" encoding="UTF-8"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">{sheet_rels}</Relationships>',
        )
        archive.writestr("xl/styles.xml", XLSX_STYLES)
    return buffer.getvalue()


def xlsx_response(sheets: list[Sheet], file_name: str) -> Response:
    """Phản hồi tải file Excel.

    Args:
        sheets: Các sheet của file.
        file_name: Tên file gợi ý khi tải.

    Returns:
        Phản hồi có header tải file.
    """
    return Response(build_xlsx(sheets), media_type=XLSX_MEDIA_TYPE, headers={"Content-Disposition": f'attachment; filename="{file_name}"'})


@app.get("/reports/reconciliation.xlsx")
def reconciliation_xlsx() -> Response:
    """Báo cáo đối soát dạng Excel: các bước, rule đối soát, tổng theo năm.

    Returns:
        File .xlsx.
    """
    report = reconciliation_report()
    steps = []
    for row in report["steps"]:
        steps.append([row["source_id"], row["batch_id"], row["rows_read"], row["rows_written"], row["difference"], row["control_total"], row["ended_at"]])
    rules = []
    for row in report["rules"]:
        rules.append([row["object"], row["rule_id"], row["status"], row["expected"], row["observed"], row["checked_at"]])
    yearly = []
    for row in report["yearly"]:
        yearly.append([row["year"], row["txn_cnt"], row["net_amount"], row["fraud_cnt"]])
    totals = report["totals"]
    yearly.append(["Tổng", totals["txn_cnt"], totals["net_amount"], totals["fraud_cnt"]])
    sheets = [
        ("Cac buoc", ["Bước", "Mã lần chạy", "Dòng đọc", "Dòng ghi", "Chênh lệch", "Tổng kiểm soát (USD)", "Kết thúc (giờ VN)"], steps),
        ("Rule doi soat", ["Tầng", "Rule", "Kết quả", "Điều kiện", "Quan sát", "Thời điểm (giờ VN)"], rules),
        ("Theo nam", ["Năm", "Số giao dịch", "Giá trị ròng (USD)", "Số gian lận"], yearly),
    ]
    return xlsx_response(sheets, f"doi_soat_{report['as_of_date']}.xlsx")


@app.get("/reports/credit-risk.xlsx")
def credit_risk_xlsx() -> Response:
    """Báo cáo rủi ro tín dụng dạng Excel: theo nhóm và toàn bộ khách vượt ngưỡng.

    Returns:
        File .xlsx.
    """
    report = credit_risk_report()
    groups = []
    for row in report["groups"]:
        groups.append([
            row["income_band"], row["fico_band"], row["customer_cnt"], row["high_dti_cnt"], row["high_utilization_cnt"], row["both_cnt"],
            row["flagged_share"], row["median_dti"], row["flagged_credit_limit"],
        ])
    customers = []
    for row in report["customers"]:
        customers.append([
            row["user_id"], row["age_band"], row["income_band"], row["fico_band"], row["state"], row["num_cards"], row["total_credit_limit"],
            row["debt_to_income"], row["monthly_spend"], row["utilization"], "Có" if row["high_dti"] else "", "Có" if row["high_utilization"] else "",
        ])
    sheets = [
        ("Theo nhom", ["Nhóm thu nhập", "Nhóm FICO", "Số khách", "Nợ/thu nhập cao", "Dùng hạn mức cao", "Cả hai", "Tỉ lệ cần theo dõi",
                       "Nợ/thu nhập trung vị", "Hạn mức của khách cần theo dõi (USD)"], groups),
        ("Khach can theo doi", ["user_id", "Nhóm tuổi", "Nhóm thu nhập", "Nhóm FICO", "Bang", "Số thẻ", "Tổng hạn mức (USD)", "Nợ/thu nhập",
                                "Chi tiêu TB tháng (USD)", "Mức dùng hạn mức", "Nợ/thu nhập cao", "Dùng hạn mức cao"], customers),
    ]
    return xlsx_response(sheets, f"rui_ro_tin_dung_{report['as_of_date']}.xlsx")


app.mount("/", StaticFiles(directory=WEB_DIR, html=True), name="web")
