# Credit Card Data Lakehouse

## 1. Dữ liệu nguồn

| Nguồn | File (`data/`) | Số dòng | Ghi chú |
|---|---|---|---|
| Giao dịch | `credit_card_transactions-ibm_v2.csv` | 24,386,900 | 1991 → 02/2020; 29,757 giao dịch gian lận; tiền dạng `$134.09`, âm là hoàn tiền |
| Thẻ | `sd254_cards.csv` | 6,146 | Có số thẻ đầy đủ (PAN) và CVV |
| Chủ thẻ | `sd254_users.json` | 2,000 | Không có ID: `user_id` là vị trí trong mảng JSON; có họ tên, địa chỉ, toạ độ |

- Tham chiếu đến file địa chỉ: https://github.com/tungpx175/Data-Engineering-Workshop


## 2. Bảo mật dữ liệu

| Dữ liệu | Cách xử lý |
|---|---|
| CVV | Kiểm tra định dạng rồi **bỏ ngay trong bộ nhớ**, không ghi ở đâu |
| Số thẻ (PAN) | Thay bằng `pan_token` (HMAC-SHA256 có khoá bí mật) + 6 số đầu + 4 số cuối|
| Họ tên, địa chỉ, toạ độ, tháng sinh | Mã hoá từng cột (Fernet), tách sang bucket riêng `pii`|
| Thu nhập, nợ, FICO | Silver giữ số để tính; gold chỉ có **band** (nhóm khoảng giá trị) hoặc số tổng hợp |
| Gold | Chỉ có số tổng hợp, không có giao dịch từng dòng; MIS đọc ở chế độ chỉ đọc |

## 3. Kiến trúc tổng quát:

![Luồng ELT và ETL](docs/diagrams/elt_etl_diagram.svg)

## 4. Thiết kế schema:

### a. Bronze

![Star schema source/bronze](docs/diagrams/schema_source.svg)

### b. Silver

![Star schema silver](docs/diagrams/schema_silver.svg)

### c. Gold
![Star schema gold](docs/diagrams/schema_gold.svg)


## 5. Bài toán đặt ra:
**Mục tiêu**
- **B1:** gom 3 nguồn về **Centralized Data Lakehouse**, đảm bảo đủ, đúng, an toàn và chạy lặp được (idempotent: chạy lại vẫn cho cùng kết quả).
- **B2:** ETL từ lakehouse sang **MIS**: MIS đọc các bảng gold (preload) bằng SQL để làm báo cáo định kỳ **ngày / tuần / tháng** và dashboard HTML/CSS/JS.
- **B3:** nạp **dữ liệu thay đổi liên tục** từ **Kafka** (user, thẻ, giao dịch mới; user, thẻ sửa thông tin) vào chính lakehouse của B1, để dashboard MIS của B2 tự cập nhật **gần thời gian thực** (near real-time, độ trễ mục tiêu ≤ 1 phút từ lúc sự kiện vào Kafka tới lúc lên gold) mà không phải chạy lại `cc_elt`.

**Câu hỏi nghiệp vụ MIS phải trả lời**

| # | Câu hỏi | Bảng gold |
|---|---|---|
| Q1 | Kỳ này số giao dịch, giá trị ròng, số khách/thẻ hoạt động thay đổi bao nhiêu so với kỳ trước (DoD/WoW/MoM) và cùng kỳ năm trước (YoY)? | `kpi_daily` · `kpi_weekly` · `kpi_monthly` |
| Q2 | Cơ cấu kênh Swipe / Chip / Online thay đổi ra sao theo thời gian? | `kpi_*`, `agg_txn_daily` |
| Q3 | Tỉ lệ gian lận theo kênh, ngành hàng, bang? Khung giờ × thứ nào rủi ro nhất? | `agg_txn_daily`, `geo_spend_monthly`, `fraud_hour_dow` |
| Q4 | Ngành hàng nào có doanh số cao hoặc tỉ lệ hoàn tiền / lỗi / gian lận bất thường? | `agg_txn_daily` |
| Q5 | Phân khúc khách hàng theo RFM, thu nhập, FICO, tuổi; nhóm chi tiêu cao là ai? | `customer_360` |
| Q6 | Hành vi chi tiêu của từng khách thay đổi thế nào theo tháng? | `agg_customer_monthly` |
| Q7 | Danh mục thẻ: phân bổ brand/loại, thẻ không chip, thẻ hết hạn vẫn phát sinh giao dịch, thẻ không đổi PIN ≥ 10 năm? | `card_portfolio` |
| Q8 | Lỗi / từ chối nào phổ biến nhất, ở kênh nào? | `error_decline_monthly` |
| Q9 | Chi tiêu theo địa lý; tỉ lệ giao dịch online và nước ngoài? | `geo_spend_monthly` |
| Q10 | Mức sử dụng hạn mức và tỉ lệ nợ/thu nhập theo phân khúc? | `customer_360`, `card_portfolio` |
| Q11 | Dữ liệu có đáng tin không: lần nạp gần nhất, kết quả đối soát, rule kiểm tra chất lượng (DQ) nào cảnh báo? | `ops_dq_results`, `ops_ingestion_audit` (bản sao của `lake/ops` trong gold) |

### B3: Dữ liệu thay đổi liên tục (Kafka)

B1 nạp lịch sử **một lần** (backfill); B3 nạp tiếp các thay đổi phát sinh **sau đó** vào cùng bronze → silver → gold. Kafka đóng vai hệ thống nguồn (thực tế là core banking phát sự kiện); một producer giả lập các sự kiện này để demo.

**Sự kiện theo nguồn**

| Nguồn | Topic | Key | Thêm | Sửa | Xoá |
|---|---|---|---|---|---|
| Giao dịch | `cc.transactions` | `user` + `card` (giữ thứ tự giao dịch của từng thẻ) | ✔ | ✘ | ✘ |
| Thẻ | `cc.cards` | `user` + `card_index` | ✔ | ✔ hạn mức, ngày hết hạn, năm đổi PIN, chip, dark web | ✘ |
| Chủ thẻ | `cc.users` | `user` (vị trí trong `sd254_users.json`) | ✔ | ✔ thu nhập, nợ, FICO, địa chỉ, số thẻ | ✘ |

- Giao dịch đã ghi nhận thì **không sửa, không xoá**; điều chỉnh bằng một giao dịch hoàn tiền (số tiền âm), đúng như dữ liệu nguồn đang có.
- Thẻ và chủ thẻ **không xoá cứng** để giữ lịch sử giao dịch đã gắn với chúng.
- Nguồn không có ID chủ thẻ, nên user mới nhận `user` nối tiếp vị trí cuối của `sd254_users.json` (2000, 2001, …).

**Định dạng message**: key Kafka là các giá trị khoá nối bằng `|` (ví dụ `0|3`); value là JSON `{op, event_ts, key, data}`; `op` là `c` (thêm) hoặc `u` (sửa); `event_ts` là thời điểm phát sinh (ISO 8601, có múi giờ); `data` là **bản ghi đầy đủ** sau thay đổi, giữ đúng tên cột và định dạng của file nguồn (ví dụ `Amount = "$134.09"`, có PAN và CVV), để dùng lại phần kiểm tra và che dữ liệu của B1.

```json
{"op": "u", "event_ts": "2026-12-09T03:15:00+00:00", "key": {"User": "0", "CARD INDEX": "0"},
 "data": {"User": "0", "CARD INDEX": "0", "Card Brand": "Visa", "Credit Limit": "$40000", "...": "..."}}
```

**Kiến trúc B1 + B3**

![Kiến trúc B1 + B3](docs/diagrams/stream_architecture.svg)

**Dataflow Stream → Lakehouse**

![DFD Stream to Lakehouse](docs/diagrams/dfd_stream.svg)

**DAG `cc_stream`**

![DAG cc_stream](docs/diagrams/dags_stream.svg)

**Schema message và bảng thay đổi**

![Schema stream](docs/diagrams/schema_stream.svg)

**Nguyên tắc**

| Nguyên tắc | Cách làm |
|---|---|
| Bảo mật như B1 | Che dữ liệu bằng chính code của B1 (CVV bỏ, PAN → `pan_token`, PII sang bucket `pii`); message thô chỉ nằm ở Kafka |
| Chạy lặp được | `*_changes` chỉ thêm offset chưa có; commit offset sau khi ghi xong; lỗi giữa chừng thì lượt sau đọc lại, không sinh dòng trùng |
| Message lỗi không chặn luồng | Sai định dạng (K1) hoặc sai khoá (K2) → topic `cc.dead_letter`, không xuống lake |
| Thứ tự nạp | users → cards → transactions trong một lượt; thẻ, giao dịch đến trước bản ghi cha được giữ lại tối đa 2 phút |
| Không ghi đồng thời | Một lượt tại một lúc, pool `duckdb_warehouse`; `cc_stream` bỏ qua lượt khi `cc_elt`, `cc_maintenance` đang chạy và ngược lại các DAG đó chờ lượt `cc_stream` xong |
| Giá trị hiện tại (SCD1) | Silver lấy bản có offset lớn nhất của mỗi khoá trong bảng gốc ∪ `*_changes` |
| Chỉ xử lý phần mới | `fct_transactions` và 7 bảng gold incremental (chỉ tính lại các kỳ có giao dịch mới); dbt test và SR1 chỉ xét dòng chưa lên gold; `cc_elt` dựng lại toàn bộ |
| Kiểm tra chất lượng | K1, K2 (warn), K3, KR1 (error) cho message; phần bản ghi dùng lại rule B1 và silver, gold. Xem [tests/RULES.md](tests/RULES.md) |
| Không để file nhỏ tích tụ | Mỗi lượt thêm một file nhỏ vào mỗi bảng `cc_stream` ghi; task cuối `compact_small_files` gom bảng nào đủ 100 file nhỏ (đo: 557 file đọc 0,77 giây, gom xong 0,09 giây) |
| Gần thời gian thực | `cc_stream` chạy mỗi 30 giây; dashboard hỏi `/api/version` theo chu kỳ chọn ở đầu trang và tự tải lại khi `publish_ops` ghi xong một lượt |

**Hiệu năng** (`python -m src.stream.bench`, 50 giao dịch/giây ≈ 4,3 triệu/ngày trong 10 phút, kết quả ở `docs/benchmark/`)

| | Trước | Sau |
|---|---|---|
| Độ trễ gửi → gold: trung bình / p95 / max | 99,6 / 137 / 150 giây | **38,3 / 51,9 / 57,5 giây** |
| Gold cập nhật | mỗi 81 giây | mỗi 30 giây |
| Một lượt `cc_stream` | 79 giây | 27,5 giây |
| Nạp Kafka / dbt silver + test / dbt gold | 21,5 / 23,0 / 19,4 giây | 4,6 / 6,9 / 7,5 giây |
| CPU scheduler TB, RAM scheduler max | 94%, 2,0 GB | 104%, 2,1 GB |

Phần còn lại chủ yếu là thời gian khởi động dbt (khoảng 4–5 giây mỗi lệnh). Muốn độ trễ dưới 10 giây cần kiến trúc khác (stream engine + kho OLAP đọc ghi đồng thời).

**Câu hỏi nghiệp vụ thêm**

| # | Câu hỏi | Bảng gold |
|---|---|---|
| Q12 | Mỗi ngày có bao nhiêu user, thẻ, giao dịch mới; bao nhiêu user, thẻ sửa thông tin? | `ops_stream_audit` (bản sao của `lake/ops/stream_audit` trong gold; cột `inserts_written`, `updates_written` theo topic) |
| Q13 | Dữ liệu trên dashboard mới đến lúc nào: sự kiện cuối cùng vào gold lúc mấy giờ, độ trễ Kafka → gold, còn bao nhiêu message chưa xử lý? | `ops_stream_audit` |
| Q14 | Sau khi user, thẻ sửa thông tin (thu nhập, FICO, hạn mức), phân khúc và rủi ro tín dụng thay đổi ra sao? | `customer_360`, `card_portfolio` |

Q1–Q11 giữ nguyên câu hỏi, số liệu tự cập nhật theo dữ liệu mới.

**Đã chốt**

- Ngày của giao dịch mới: **ngày mô phỏng** nối tiếp dữ liệu nguồn (từ 29/02/2020, giờ trong ngày theo giờ thật), nên dashboard thấy ngày mới xuất hiện và tăng dần; chọn ngày khác bằng `--date`. `event_ts` là giờ thật, dùng để đo độ trễ.
- **SCD1** cho chủ thẻ, thẻ: đủ cho câu hỏi Q14 (phân khúc sau khi sửa); lịch sử thay đổi vẫn còn nguyên trong `*_changes` nếu sau này cần SCD2.

## 6. Workflow:
### Taskflow:
![Taskflow](docs/diagrams/taskflow.svg)

### ELT Dataflow to DataLakehouse:
![DFD ELT to Lakehouse](docs/diagrams/dfd_elt_lakehouse.svg)

### Dataflow Bronze -> Silver:
![DFD ELT to Silver](docs/diagrams/dfd_silver.svg)

### Dataflow Silver -> Gold:
![DFD ELT to Gold](docs/diagrams/dfd_gold.svg)
 
### ETL Pipeline to MIS:
![DFD ETL to MIS](docs/diagrams/dfd_etl_mis.svg)

### Dashboard MIS:
![MIS: trang Tổng quan chi tiêu](docs/images/mis_overview.png)

## 7. Data Orchestration:

![DAGs](docs/diagrams/dags.svg)

| DAG | Lịch | Việc |
|---|---|---|
| `cc_elt` | chạy tay | 26 task: kiểm tra điều kiện → nạp 3 nguồn → đối soát → dbt silver → test → kiểm tra silver → dbt gold → kiểm tra gold → chép nhật ký vào gold. Khoảng 7 phút (ước tính) |
| `cc_source_guard` | Thứ Hai 01:00 | 2 task: so MD5 file nguồn với lần nạp thành công gần nhất; không đổi thì dừng, đổi thì kích hoạt `cc_elt`. Khoảng 11 giây |
| `cc_maintenance` | ngày 1 hằng tháng 03:00 | 3 task: gom file nhỏ của 12 bảng Delta, xoá file cũ hơn 7 ngày không còn dùng, xoá log Airflow cũ hơn 30 ngày. Bỏ qua phần lake nếu `cc_elt` đang chạy, chờ lượt `cc_stream` đang chạy xong. Khoảng 10 giây |
| `cc_stream` | mỗi 30 giây | 8 task (B3): nạp Kafka users → cards → transactions vào `*_changes` và đối soát KR1; không có thay đổi thì dừng; có thì dbt silver (model + test) → kiểm tra silver → dbt gold (incremental) → kiểm tra gold → chép nhật ký → gom file nhỏ. Khoảng 30 giây

- DuckDB chỉ cho một tiến trình ghi, nên mọi task dbt dùng chung một pool Airflow 1 chỗ.
- Mỗi tầng có rule kiểm tra chất lượng (26 rule: 11 bronze, 8 silver, 3 gold, 4 stream); rule mức `error` không đạt thì DAG dừng. Danh sách đầy đủ: [tests/RULES.md](tests/RULES.md).
- Delta trên RustFS không có khoá ghi, nên các task ghi lake chạy lần lượt, mỗi DAG chỉ chạy một lần tại một lúc, và các DAG cùng ghi lake (`cc_elt`, `cc_stream`, `cc_maintenance`) không chạy chồng lên nhau.
- `cc_stream` gọi dbt bằng một lệnh cho cả tầng (BashOperator) thay vì mỗi model một task Cosmos như `cc_elt`, để lượt chạy ngắn.

## 8. Tools

| Việc | Công cụ |
|---|---|
| Đọc nguồn | DuckDB (transactions), Pandas (cards), Python `json` + Pandas + pandera (users) |
| Lưu bronze | Delta Lake (delta-rs) trên RustFS (S3 tương thích) |
| Biến đổi silver, gold | dbt-core + dbt-duckdb |
| Điều phối | Airflow 3 + Astronomer Cosmos (mỗi model dbt là một task) |
| Sự kiện thay đổi (B3) | Apache Kafka 4 (KRaft, một node) + confluent-kafka; producer giả lập `src/stream/produce.py` |
| Báo cáo | FastAPI + ECharts, Superset |
| Hạ tầng | Docker Compose; Postgres chỉ lưu metadata của Airflow và Superset |

![Tools flow](docs/diagrams/architecture.svg)


## 9. File System:

```text
DE-exercise/
├── .gitignore
├── README.md
├── requirements.txt                    
├── configs/
│   └── sources.yml                     # mô tả 3 nguồn, topic Kafka của B3
├── dags/
│   ├── cc_elt.py                       # DAG ELT chính: nguồn → bronze → silver → gold
│   ├── cc_source_guard.py              # DAG kiểm tra file nguồn đổi thì chạy lại cc_elt
│   ├── cc_maintenance.py               # DAG bảo trì: gom file nhỏ, dọn file cũ của Delta, xoá log cũ
│   └── cc_stream.py                    # DAG B3 mỗi 30 giây: Kafka → *_changes → silver → gold
├── data/                               
│   ├── credit_card_transactions-ibm_v2.csv
│   ├── sd254_cards.csv
│   └── sd254_users.json
├── docker/
│   ├── .env                           
│   ├── docker-compose.yml           
│   ├── airflow/
│   │   ├── Dockerfile                  # image Airflow + Cosmos + DuckDB
│   │   └── requirements-dbt.txt        # thư viện của venv dbt riêng
│   ├── mis/
│   │   └── Dockerfile                  # image FastAPI của MIS
│   ├── postgres/
│   │   └── init.sh                     # tạo user, db Airflow và Superset
│   ├── rustfs/
│   │   ├── init.sh                     # tạo bucket lake, pii
│   │   └── policies/
│   │       ├── lake-rw.json            # quyền đọc ghi bucket lake
│   │       └── pii-rw.json             # quyền đọc ghi bucket pii
│   └── superset/
│       ├── Dockerfile                  # image Superset + driver DuckDB
│       ├── init.sh                     # tạo admin, đăng ký kết nối chỉ đọc "Gold (DuckDB)"
│       └── superset_config.py         
├── docs/
│   ├── HUONG_DAN_CHAY.md               # lệnh chạy B1, B2, B3 và kịch bản trình bày
│   ├── images/
│   │   └── mis_overview.png            # ảnh chụp trang Tổng quan của MIS
│   ├── benchmark/                      # B3: kết quả đo độ trễ (trước, sau tối ưu)
│   └── diagrams/                     
│       ├── architecture.drawio, .svg      
│       ├── bpmn.drawio, .svg               
│       ├── dags.drawio, .svg               
│       ├── dfd_elt_lakehouse.drawio, .svg  
│       ├── dfd_silver.drawio, .svg        
│       ├── dfd_gold.drawio, .svg          
│       ├── dfd_etl_mis.drawio, .svg        
│       ├── elt_etl_diagram.drawio, .svg   
│       ├── schema_source.drawio, .svg      
│       ├── schema_silver.drawio, .svg     
│       ├── schema_gold.drawio, .svg      
│       ├── taskflow.drawio, .svg          
│       ├── stream_architecture.drawio, .svg  # B3: kiến trúc B1 + B3
│       ├── dfd_stream.drawio, .svg         # B3: Kafka → lakehouse
│       ├── dags_stream.drawio, .svg        # B3: DAG cc_stream
│       └── schema_stream.drawio, .svg      # B3: message, bảng *_changes, stream_audit
├── src/
│   ├── __init__.py
│   ├── main.ipynb                      # notebook EDA, check data
│   ├── elt/                            # ELT: nguồn → lakehouse
│   │   ├── extract/                    
│   │   │   ├── transaction.py          
│   │   │   ├── card.py                 
│   │   │   └── user.py                 
│   │   ├── load/                       
│   │   │   ├── bronze.py              
│   │   │   ├── config.py               
│   │   │   ├── quality.py              
│   │   │   └── storage.py              
│   │   └── transform/                  
│   │       ├── dbt_project.yml         
│   │       ├── profiles.yml            
│   │       ├── check_silver.py         # gom kết quả dbt test, đối soát silver với bronze
│   │       ├── check_gold.py           # kiểm tra gold, chép nhật ký chạy vào gold
│   │       ├── macros/
│   │       │   ├── generate_schema_name.sql  # giữ đúng tên schema silver, gold
│   │       │   ├── transform_helpers.sql     # đổi tiền, chia band tuổi / thu nhập / FICO
│   │       │   ├── gold_helpers.sql          # chỉ số KPI dùng chung, % thay đổi, địa điểm, đầu tháng
│   │       │   ├── stream_helpers.sql        # B3: bản mới nhất của bảng gốc ∪ *_changes (SCD1)
│   │       │   └── gold_incremental.sql      # B3: kỳ cần tính lại của gold, lọc dòng chưa lên gold
│   │       ├── seeds/
│   │       │   └── dim_mcc.csv         # 109 mã ngành hàng và 12 nhóm
│   │       └── models/
│   │           ├── silver/
│   │           │   ├── _sources.yml    # khai báo 3 bảng bronze và 3 bảng *_changes
│   │           │   ├── _silver.yml     # test đơn giản của silver
│   │           │   ├── fct_transactions.sql
│   │           │   ├── dim_card.sql
│   │           │   ├── dim_user.sql
│   │           │   └── ref_as_of.sql
│   │           └── gold/
│   │               ├── kpi_daily.sql
│   │               ├── kpi_weekly.sql
│   │               ├── kpi_monthly.sql
│   │               ├── agg_txn_daily.sql
│   │               ├── agg_customer_monthly.sql
│   │               ├── customer_360.sql
│   │               ├── card_portfolio.sql
│   │               ├── fraud_hour_dow.sql
│   │               ├── error_decline_monthly.sql
│   │               └── geo_spend_monthly.sql
│   ├── stream/                         # B3: sự kiện thay đổi từ Kafka
│   │   ├── broker.py                   # topic, producer, consumer đọc một lô rồi commit thủ công
│   │   ├── events.py                   # định dạng message, kiểm tra vỏ message và khoá tham chiếu
│   │   ├── consume.py                  # nạp lô vào *_changes, dead letter, nhật ký lô, KR1
│   │   ├── produce.py                  # producer giả lập core banking (CLI, có chế độ bắn liên tục)
│   │   └── bench.py                    # đo độ trễ từ lúc gửi tới lúc lên dashboard
│   └── etl/                          
│       ├── extract/
│       │   └── gold.py                 # câu SQL cố định đọc gold (chỉ đọc), cache theo thời điểm sửa file
│       ├── transform/
│       │   └── charts.py               # đổi kết quả thành dữ liệu biểu đồ và báo cáo
│       └── load/
│           └── app.py                  # FastAPI: SQL API, xuất báo cáo Excel, phục vụ dashboard
├── tests/
│   ├── RULES.md                        # danh sách rule kiểm tra chất lượng dữ liệu
│   ├── unit/                           # unit test Python (pytest)
│   │   ├── test_extract.py             # đọc nguồn, che dữ liệu, rule định dạng
│   │   ├── test_load.py                # ghi lại an toàn, upsert nhật ký, bảo trì Delta, dọn log
│   │   ├── test_transform.py           # check_silver, check_gold
│   │   ├── test_dags.py                # cc_source_guard, cc_maintenance, cc_stream
│   │   ├── test_stream.py              # B3: message, K1/K2, ghi chỉ thêm, nạp lô, đọc lại sau lỗi, đo độ trễ
│   │   └── test_etl.py                 # SQL API, báo cáo, cache
│   └── dbt/silver/                     # test SQL của dbt, tên file bắt đầu bằng mã rule
│       ├── su1_user.sql
│       ├── sc1_card.sql
│       ├── sm1_mcc_coverage.sql
│       ├── st1_txn_key.sql
│       ├── st2_txn_values.sql
│       ├── st3_txn_anomalies.sql
│       └── ss1_no_pii_columns.sql
└── mis-ui/                             # dashboard (file tĩnh, do src/etl/load/app.py phục vụ)
    ├── index.html                      # 5 trang: tổng quan chi tiêu, khách hàng, thẻ, rủi ro & tuân thủ, báo cáo
    ├── style.css
    └── app.js                          # gọi API, vẽ biểu đồ ECharts, tự tải lại khi gold đổi
```

## 10. Quick Start:

Lệnh chạy đầy đủ của B1, B2, B3 và kịch bản trình bày: [docs/HUONG_DAN_CHAY.md](docs/HUONG_DAN_CHAY.md).

Yêu cầu: Docker Desktop với 6 GB RAM, 3 file nguồn trong `data/` (`sd254_users.json`, `sd254_cards.csv`, `credit_card_transactions-ibm_v2.csv`).

### Tạo file `docker/.env`:

- `PAN_HMAC_KEY`, `PII_ENCRYPTION_KEY`, `AIRFLOW__CORE__FERNET_KEY` là khoá Fernet (tạo bằng `python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"`).
- `AIRFLOW_VAR_PAN_HMAC_KEY`, `AIRFLOW_VAR_PII_ENCRYPTION_KEY` lấy cùng giá trị với `PAN_HMAC_KEY`, `PII_ENCRYPTION_KEY`.
- `AIRFLOW_CONN_RUSTFS_LAKE`, `AIRFLOW_CONN_RUSTFS_PII` là Airflow Connection dạng URI kiểu `aws`, có `endpoint_url` trỏ tới RustFS, dùng cặp khoá `LAKE_*` và `PII_*`.

```text
# Docker Compose: tên project, image, cổng, giới hạn RAM
COMPOSE_PROJECT_NAME=
RUSTFS_IMAGE=
POSTGRES_IMAGE=
AIRFLOW_VERSION=
AIRFLOW_IMAGE_NAME=
SUPERSET_IMAGE=
MIS_IMAGE=
AIRFLOW_HOST_PORT=
SUPERSET_HOST_PORT=
MIS_HOST_PORT=
RUSTFS_S3_HOST_PORT=
RUSTFS_CONSOLE_HOST_PORT=
RUSTFS_MEMORY=
POSTGRES_MEMORY=
AIRFLOW_APISERVER_MEMORY=
AIRFLOW_SCHEDULER_MEMORY=
AIRFLOW_DAG_PROCESSOR_MEMORY=
AIRFLOW_TRIGGERER_MEMORY=
SUPERSET_MEMORY=
MIS_MEMORY=
KAFKA_IMAGE=
KAFKA_MEMORY=

# Kafka (B3): một node KRaft vừa là broker vừa là controller
KAFKA_NODE_ID=
KAFKA_PROCESS_ROLES=
KAFKA_LISTENERS=
KAFKA_ADVERTISED_LISTENERS=
KAFKA_CONTROLLER_LISTENER_NAMES=
KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=
KAFKA_CONTROLLER_QUORUM_VOTERS=
KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=
KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=
KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=
KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=
KAFKA_AUTO_CREATE_TOPICS_ENABLE=
KAFKA_LOG_DIRS=
KAFKA_LOG_RETENTION_HOURS=
KAFKA_HEAP_OPTS=
KAFKA_BOOTSTRAP_SERVERS=

# RustFS: tài khoản quản trị và hai khoá truy cập bucket lake, pii
RUSTFS_ACCESS_KEY=
RUSTFS_SECRET_KEY=
RUSTFS_VOLUMES=
RUSTFS_ADDRESS=
RUSTFS_CONSOLE_ADDRESS=
RUSTFS_CONSOLE_ENABLE=
RUSTFS_ENDPOINT=
LAKE_ACCESS_KEY=
LAKE_SECRET_KEY=
PII_ACCESS_KEY=
PII_SECRET_KEY=

# PostgreSQL: tài khoản quản trị và database của Airflow, Superset
POSTGRES_USER=
POSTGRES_PASSWORD=
POSTGRES_DB=
AIRFLOW_DB_NAME=
AIRFLOW_DB_USER=
AIRFLOW_DB_PASSWORD=
SUPERSET_DB_NAME=
SUPERSET_DB_USER=
SUPERSET_DB_PASSWORD=

# Khoá bảo mật dữ liệu: HMAC cho số thẻ, Fernet cho PII
PAN_HMAC_KEY=
PII_ENCRYPTION_KEY=

# Airflow
AIRFLOW_UID=
_AIRFLOW_DB_MIGRATE=
_AIRFLOW_WWW_USER_CREATE=
_AIRFLOW_WWW_USER_USERNAME=
_AIRFLOW_WWW_USER_PASSWORD=
AIRFLOW__CORE__EXECUTOR=
AIRFLOW__CORE__PARALLELISM=
AIRFLOW__CORE__AUTH_MANAGER=
AIRFLOW__CORE__FERNET_KEY=
AIRFLOW__CORE__DAGS_FOLDER=
AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=
AIRFLOW__CORE__LOAD_EXAMPLES=
AIRFLOW__CORE__EXECUTION_API_SERVER_URL=
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=
AIRFLOW__API__SECRET_KEY=
AIRFLOW__API__WORKERS=
AIRFLOW__API_AUTH__JWT_SECRET=
AIRFLOW__API_AUTH__JWT_ISSUER=
AIRFLOW__SCHEDULER__ENABLE_HEALTH_CHECK=
AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL=

# Airflow Connections và Variables
AIRFLOW_CONN_RUSTFS_LAKE=
AIRFLOW_CONN_RUSTFS_PII=
AIRFLOW_VAR_WAREHOUSE_PATH=
AIRFLOW_VAR_PAN_HMAC_KEY=
AIRFLOW_VAR_PII_ENCRYPTION_KEY=

# Đường dẫn warehouse, delta-rs, Python
WAREHOUSE_PATH=
AWS_ALLOW_HTTP=
AWS_S3_ALLOW_UNSAFE_RENAME=
PYTHONPATH=

# Superset
SUPERSET_SECRET_KEY=
SUPERSET_DATABASE_URI=
SUPERSET_ADMIN_USERNAME=
SUPERSET_ADMIN_PASSWORD=
SERVER_WORKER_AMOUNT=
SERVER_THREADS_AMOUNT=
```

### Build image :

```bash
docker compose -f docker/docker-compose.yml build
```

### Khởi động stack:

```bash
docker compose -f docker/docker-compose.yml up -d
```

### Bật và chạy DAG ELT:

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler airflow dags unpause cc_elt
```

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler airflow dags trigger cc_elt
```

Theo dõi trên http://localhost:8080, rồi mở dashboard ở http://localhost:8090.

Hai DAG chạy theo lịch, bật khi cần:

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler airflow dags unpause cc_source_guard
```

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler airflow dags unpause cc_maintenance
```

### Bật luồng stream (B3):

Chạy `cc_elt` thành công một lần trước (để có bảng gốc và bảng `*_changes` rỗng), rồi bật `cc_stream`:

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler airflow dags unpause cc_stream
```

Gửi sự kiện bằng producer giả lập (chạy trong container scheduler, xem mọi lệnh bằng `-h`):

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler python -m src.stream.produce demo
```

| Lệnh | Việc |
|---|---|
| `demo [--count 20]` | Kịch bản demo: user mới + thẻ mới + 20 giao dịch (và 1 giao dịch gian lận $2,500), user 0 tăng thu nhập lên $120,000, thẻ 0-0 tăng hạn mức lên $40,000 |
| `new-user [--income --fico --state …]` | Thêm user mới |
| `update-user --user N [--income --debt --fico --address …]` | Sửa thông tin user |
| `new-card --user N [--brand --type --limit]` | Thêm thẻ cho user (kèm sửa số thẻ của user) |
| `update-card --user N --card M [--limit --pin-year --dark-web …]` | Sửa thông tin thẻ |
| `txn --user N --card M [--count --amount --channel --fraud --date]` | Thêm giao dịch (mặc định vào ngày mô phỏng) |
| `load [--tps 50 --minutes 0 --speed 1]` | Bắn liên tục: giao dịch đều mỗi giây, thêm user, thẻ, sửa thông tin mỗi phút; Ctrl+C để dừng |
| `bad` | Gửi 2 message lỗi để thấy dead letter |
| `peek [--topic cc.dead_letter]` | Xem message cuối của một topic (che số thẻ, CVV) |

Khoảng 1 phút sau, dashboard tự tải lại (ô "Dữ liệu mới lúc …" ở đầu trang chuyển xanh); chu kỳ kiểm tra chọn ở ô "Cập nhật mỗi … giây" cạnh đó. Đo độ trễ: `python -m src.stream.bench --tps 50 --minutes 10 --label <tên>`. Trạng thái các lô nạp, độ trễ và message lỗi ở trang **Báo cáo → Báo cáo dữ liệu stream**; lag của consumer group: `python -m src.stream.consume status`.

Dashboard MIS có 5 trang. Chọn khoảng ngày (Từ – Đến) ở đầu trang cho mọi biểu đồ có thời gian; biểu đồ xếp hạng có ô chọn top N; di chuột vào ô số liệu, tiêu đề biểu đồ hay tiêu đề cột để xem định nghĩa; mọi biểu đồ có tên trục ngang và trục dọc.

| Trang | Nội dung |
|---|---|
| Tổng quan chi tiêu | Doanh số (TPV), số giao dịch, giá trị TB / giao dịch (AOV), khách hoạt động, tổng hạn mức; xu hướng theo tháng / năm; mùa vụ; top N nhóm ngành; cơ cấu Chip / Swipe / Online |
| Khách hàng | Chi tiêu 12 tháng và nợ / thu nhập theo nhóm tuổi, thu nhập, top N bang; hạn mức theo thu nhập; RFM; ma trận giữ chân khách (cohort) |
| Thẻ | Số thẻ, hạn mức, tỉ trọng thẻ có chip, mức dùng hạn mức; thị phần tổ chức thẻ và loại thẻ; bảng từng dòng thẻ |
| Rủi ro & tuân thủ | Tỉ lệ lỗi, tỉ lệ gian lận, thẻ không chip, thẻ hết hạn vẫn giao dịch, thẻ chưa đổi PIN ≥ 10 năm; Pareto nguyên nhân lỗi; lỗi theo loại × phương thức; tỉ lệ lỗi và gian lận theo phương thức, theo tháng; gian lận theo thứ × giờ, top N ngành, top N bang |
| Báo cáo | Báo cáo dữ liệu stream (sự kiện Kafka theo ngày, lô nạp, độ trễ, dead letter), báo cáo đối soát dữ liệu (nguồn → bronze → silver → gold) và báo cáo phân khúc rủi ro tín dụng; tải Excel hoặc in / lưu PDF |

### Unit test:

```bash
docker compose -f docker/docker-compose.yml exec airflow-scheduler python -m pytest /opt/project/tests -q -p no:cacheprovider
```

Rule kiểm tra chất lượng dữ liệu của từng tầng: [tests/RULES.md](tests/RULES.md).
