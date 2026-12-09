# Hướng dẫn chạy B1, B2, B3

Mọi lệnh chạy từ **thư mục gốc của repo**. Lệnh `python -m …` chạy trong container `airflow-scheduler` (repo được mount ở `/opt/project`), nên đều có tiền tố `docker compose -f docker/docker-compose.yml exec airflow-scheduler`.

| Giao diện | Địa chỉ | Đăng nhập |
|---|---|---|
| Airflow (DAG, log task) | http://localhost:8080 | `admin`, mật khẩu là `_AIRFLOW_WWW_USER_PASSWORD` trong `docker/.env` |
| Dashboard MIS (B2) | http://localhost:8090 | không cần |
| Superset (SQL trên gold) | http://localhost:8088 | `admin`, mật khẩu là `SUPERSET_ADMIN_PASSWORD` trong `docker/.env` |
| RustFS console (xem bucket `lake`, `pii`) | http://localhost:19001 | `RUSTFS_ACCESS_KEY` / `RUSTFS_SECRET_KEY` trong `docker/.env` |

## 0. Khởi động (một lần)

Tạo `docker/.env` theo danh sách biến ở README §10, đặt 3 file nguồn vào `data/`.

```bash
docker compose -f docker/docker-compose.yml build
```

```bash
docker compose -f docker/docker-compose.yml up -d
```

Kiểm tra mọi container đã chạy (`airflow-init` chạy xong thì dừng, đó là bình thường):

```bash
docker compose -f docker/docker-compose.yml ps
```

## 1. B1: ELT nguồn → lakehouse (`cc_elt`)

Bật và chạy DAG (mất khoảng 7–9 phút):

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler airflow dags unpause cc_elt
```

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler airflow dags trigger cc_elt
```

Theo dõi trên Airflow UI (DAG `cc_elt` → Graph), hoặc bằng lệnh:

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler airflow dags list-runs cc_elt
```

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler airflow tasks states-for-dag-run cc_elt <run_id>
```

**Xem kết quả:** số dòng từng tầng (nguồn → bronze → silver → gold) và kết quả các rule kiểm tra chất lượng của lần chạy. `<run_id>` lấy từ `list-runs`; bỏ `--batch-id` thì xem lần chạy gần nhất của mọi DAG.

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler python -m src.elt.load.bronze report --batch-id <run_id>
```

Kết quả đúng: users 2,000 · cards 6,146 · transactions 24,386,900 dòng khớp ở mọi tầng; mọi rule `error` đạt; ST3 (`warn`) báo 9,240 dòng bất thường của dữ liệu synthetic, chỉ cảnh báo. Danh sách rule ở [tests/RULES.md](../tests/RULES.md).

Hai DAG chạy theo lịch, bật khi cần:

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler airflow dags unpause cc_source_guard
```

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler airflow dags unpause cc_maintenance
```

- `cc_source_guard` (hằng tuần): file nguồn đổi (MD5 khác lần nạp trước) thì tự chạy `cc_elt`.
- `cc_maintenance` (ngày 1 hằng tháng): gom file nhỏ, dọn file cũ của bảng Delta, xoá log Airflow cũ hơn 30 ngày.

**Chạy từng bước không qua DAG** (gỡ lỗi; tạm dừng `cc_stream` trước để không có hai tiến trình cùng ghi):

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler python -m src.elt.load.bronze prerequisites
```

Các bước khác cùng cú pháp, theo thứ tự: `users`, `cards`, `transactions`, `reconcile`, `dq`. Dựng silver bằng dbt rồi kiểm tra:

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler bash -c 'cd /opt/project/src/elt/transform && eval "$(python -m src.elt.transform.check_silver dbt-env)" && $DBT_EXECUTABLE build --profiles-dir . --select tag:silver'
```

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler python -m src.elt.transform.check_silver check
```

Gold tương tự với `--select tag:gold`, rồi `python -m src.elt.transform.check_gold check`. Cuối cùng chạy `check_gold publish-ops` để dashboard nhận dữ liệu mới:

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler python -m src.elt.transform.check_gold publish-ops
```

## 2. B2: ETL gold → MIS

Dashboard: http://localhost:8090, có 5 trang (Tổng quan chi tiêu, Khách hàng, Thẻ, Rủi ro & tuân thủ, Báo cáo).
- Ô **Từ – Đến** ở đầu trang lọc mọi biểu đồ có trục thời gian.
- Ô **Cập nhật mỗi … giây** chọn chu kỳ tự tải dữ liệu mới (dùng cho B3).
- Di chuột vào ô số liệu, tiêu đề biểu đồ hay tiêu đề cột để xem định nghĩa.

Dashboard đọc gold qua API (chỉ đọc). Gọi thử:

```bash
curl -s "http://localhost:8090/api/kpi?period=daily&limit=1" | python3 -c "import sys,json; d=json.load(sys.stdin); print('giao dịch', d['totals']['txn_cnt'], '· khách', d['credit']['customer_cnt'], '· thẻ', d['credit']['card_cnt'])"
```

```bash
curl -s http://localhost:8090/api/dates
```

Các API khác: `/api/spending`, `/api/customers`, `/api/cards`, `/api/risk`, `/api/reports/reconciliation`, `/api/reports/stream`, `/api/reports/credit-risk`.

Tải báo cáo Excel (cũng tải được ở trang **Báo cáo** của dashboard):

```bash
curl -o doi_soat.xlsx http://localhost:8090/reports/reconciliation.xlsx
```

```bash
curl -o rui_ro_tin_dung.xlsx http://localhost:8090/reports/credit-risk.xlsx
```

Superset: http://localhost:8088 → **SQL Lab** → database **Gold (DuckDB)** (chỉ đọc), ví dụ:

```sql
SELECT period_start, txn_cnt, net_amount, fraud_rate FROM gold.kpi_daily ORDER BY period_start DESC LIMIT 7
```

## 3. B3: dữ liệu thay đổi liên tục từ Kafka (`cc_stream`)

Cần chạy `cc_elt` thành công một lần trước. Bật `cc_stream` (chạy mỗi 30 giây; không có sự kiện mới thì dừng sau bước nạp):

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler airflow dags unpause cc_stream
```

**Gửi sự kiện** bằng producer giả lập core banking. Giao dịch mới rơi vào ngày mô phỏng **29/02/2020**, ngay sau ngày cuối của dữ liệu nguồn:

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler python -m src.stream.produce demo
```

`demo` gửi 1 user mới + 1 thẻ mới + 20 giao dịch (có 1 giao dịch gian lận $2,500), tăng thu nhập user 0 lên $120,000 và hạn mức thẻ 0-0 lên $40,000. Khoảng 1 phút sau dashboard tự tải lại (ô "Dữ liệu mới lúc …" chuyển xanh) và số giao dịch, khách, thẻ tăng (xem bằng lệnh `curl …/api/kpi` ở mục 2).

| Lệnh `python -m src.stream.produce …` | Việc |
|---|---|
| `demo` | Kịch bản demo ở trên |
| `load --tps 50 --minutes 5` | Bắn liên tục 50 giao dịch/giây (≈ 4,3 triệu/ngày), mỗi phút thêm user, thẻ, sửa thông tin; `--minutes 0` thì chạy tới khi bấm Ctrl+C |
| `new-user`, `update-user --user N --income 90000` | Thêm / sửa user |
| `new-card --user N`, `update-card --user N --card M --limit 30000` | Thêm / sửa thẻ |
| `txn --user N --card M --count 5` | Thêm giao dịch |
| `bad` | Gửi 2 message lỗi: không vào lake mà sang topic `cc.dead_letter` |
| `peek` | Xem message cuối của `cc.dead_letter` (số thẻ, CVV đã che) |

Bắn tải liên tục để xem dashboard cập nhật gần thời gian thực:

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler python -m src.stream.produce load --tps 50 --minutes 5
```

Thử message lỗi rồi xem dead letter:

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler python -m src.stream.produce bad
```

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler python -m src.stream.produce peek
```

**Theo dõi:** số message còn chờ nạp (lag) của từng topic và các lô nạp gần nhất:

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler python -m src.stream.consume status
```

Trên dashboard: trang **Báo cáo → Báo cáo dữ liệu stream** (sự kiện theo ngày, lô nạp, độ trễ, dead letter). Kết quả rule của lượt gần nhất: `python -m src.elt.load.bronze report`.

**Đo độ trễ** (bắn tải đều và đo từ lúc gửi tới lúc số giao dịch hiện trên dashboard; khoảng 12 phút; chạy khi không có producer nào khác):

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler python -m src.stream.bench --tps 50 --minutes 10 --label demo
```

Kết quả ghi ở `docs/benchmark/demo.json`. Lần đo sau tối ưu (`docs/benchmark/optimized.json`): độ trễ trung bình 38 giây, p95 52 giây, chậm nhất 58 giây; lúc trước tối ưu (`baseline.json`) là 100 / 137 / 150 giây.

Tạm dừng luồng stream:

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler airflow dags pause cc_stream
```

## 4. Unit test

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler python -m pytest /opt/project/tests -q -p no:cacheprovider
```

## 5. Dừng

Dừng container, giữ nguyên dữ liệu:

```bash
docker compose -f docker/docker-compose.yml stop
```

`docker compose -f docker/docker-compose.yml down -v` xoá **toàn bộ dữ liệu** (lake, warehouse, Kafka, metadata Airflow); sau đó phải chạy lại từ mục 0.

## Kịch bản trình bày gợi ý (khoảng 15 phút)

| # | Làm | Cho thấy |
|---|---|---|
| 1 | Airflow UI: Graph của `cc_elt` lần chạy gần nhất | Luồng B1: nguồn → bronze → silver → gold, kiểm tra chất lượng ở từng tầng |
| 2 | `bronze report --batch-id <run_id của cc_elt>` | 24,386,900 giao dịch khớp ở mọi tầng; các rule đạt |
| 3 | RustFS console: bucket `lake` và `pii` | PII nằm riêng ở bucket `pii`; bronze không có số thẻ, CVV |
| 4 | Dashboard 5 trang, đổi Từ – Đến, tải Excel đối soát | B2: MIS đọc gold |
| 5 | `curl …/api/kpi` → `produce demo` → chờ khoảng 1 phút → `curl …/api/kpi` | B3: ngày 29/02/2020 xuất hiện, số giao dịch, khách, thẻ tăng |
| 6 | `produce load --tps 50 --minutes 5`, để dashboard tự cập nhật | Tải ≈ 4,3 triệu giao dịch/ngày, dashboard có số mới mỗi 30 giây |
| 7 | `produce bad` → `produce peek` → trang Báo cáo dữ liệu stream | Message lỗi không vào lake; theo dõi lô nạp, độ trễ |
| 8 | Bảng hiệu năng trong README (mục B3) | Trước / sau tối ưu: độ trễ trung bình 100 → 38 giây |
