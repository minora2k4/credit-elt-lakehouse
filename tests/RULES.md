# Rule kiểm tra chất lượng dữ liệu

Danh sách đầy đủ các rule kiểm tra chất lượng của pipeline ELT (nguồn → bronze → silver → gold) và luồng stream B3 (Kafka → bronze). Mỗi lần chạy, kết quả từng rule được ghi vào bảng `lake/ops/dq_results` (một dòng cho mỗi lần chạy, đối tượng và rule) và được chép sang `gold.ops_dq_results` để MIS hiển thị.

- **Mức `error`**: rule không đạt thì task báo lỗi, các task sau không chạy.
- **Mức `warn`**: rule không đạt thì chỉ ghi cảnh báo, pipeline vẫn chạy.
- **Đối soát** (reconciliation): so số dòng, tổng tiền (lệch tối đa 0.01) và số giao dịch gian lận **theo từng năm** giữa hai tầng.
- Log của mỗi rule có dạng `DQ <mã> [<mức>] <đối tượng>: PASS/FAIL | observed=<kết quả đo được> | expected=<điều kiện cần đạt>`.

Nguyên tắc chọn rule: mỗi điều chỉ kiểm **một lần, ở tầng sớm nhất có thể**. Bronze kiểm định dạng giá trị gốc, khoá nguồn và quan hệ giữa 3 nguồn; silver chỉ kiểm điều bronze chưa kiểm được (miền giá trị sau khi đổi kiểu, khoá mới sinh, bảo mật); gold kiểm độ đầy đủ, bảo mật và đối soát. Rule luôn đúng do chính cách dựng bảng thì không viết.

Tổng cộng **26 rule**: 11 ở bronze, 8 ở silver, 3 ở gold (B1, B2) và 4 ở stream (B3). Mức `warn`: ST3, K1, K2.

## 1. Bronze (nguồn → `s3://lake/bronze`)

Mã: U = users, C = cards, T = giao dịch. Code ở `src/elt/extract/` (kiểm tra từng nguồn) và `src/elt/load/bronze.py` (kiểm tra cần ghép nhiều bảng, đối soát).

| Rule | Mức | Loại | Kiểm tra | Ở đâu |
|---|---|---|---|---|
| U1 | error | Hợp lệ | `users.json` đủ 17 trường bắt buộc (`Apartment` tuỳ chọn), không có trường lạ; giá trị đúng định dạng nguồn (pandera: số nguyên, tiền `$<số>`, năm 4 số, FICO 3 số, bang 2 chữ, zip 5 số, gender Female/Male) | `extract/user.py` |
| U2 | error | Nhất quán | Ba nguồn khớp nhau: `Num Credit Cards` của mỗi user bằng số thẻ thực tế (xác nhận `user` theo vị trí là đúng); mỗi thẻ thuộc một user có thật; mỗi cặp (user, card) của giao dịch có trong cards. Log kèm số thẻ chưa có giao dịch (7), không tính là lỗi | `load/bronze.py` (`dq_bronze`) |
| U3 | error | Bảo mật | `bronze.users` không có cột PII trực tiếp (`person`, `address`, `apartment`, `latitude`, `longitude`, `birth_month`) | `extract/user.py` |
| C1 | error | Cấu trúc | `cards.csv` đúng 13 cột, đúng tên và thứ tự trong `configs/sources.yml` | `extract/card.py` |
| C2 | error | Khoá | `(User, CARD INDEX)` duy nhất | `extract/card.py` |
| C3 | error | Hợp lệ | PAN toàn chữ số, 16 số (Amex 15); CVV 3 chữ số. Kiểm tra xong thì CVV bị bỏ khỏi bộ nhớ, PAN được thay bằng token | `extract/card.py` |
| C4 | error | Hợp lệ | `Expires`, `Acct Open Date` dạng `MM/YYYY`; `Has Chip` là `YES`/`NO`; `Card on Dark Web` là `Yes`/`No`; `Credit Limit` dạng `$<số>` | `extract/card.py` |
| C5 | error | Bảo mật | Bảng ghi ra không có cột PAN, CVV và không có giá trị nào là dãy 15–16 chữ số | `extract/card.py` |
| T1 | error | Cấu trúc | Dòng tiêu đề của file giao dịch khớp `sources.yml` (tên, thứ tự 15 cột) | `extract/transaction.py` |
| T2 | error | Hợp lệ | Trên bảng bronze đã ghi: `user`, `card`, `year`, `month`, `day`, `time`, `amount`, `use_chip`, `merchant_name`, `mcc`, `is_fraud` không rỗng; ngày giờ `Year-Month-Day HH:MM` hợp lệ; `Use Chip` thuộc Swipe / Chip / Online Transaction; `Amount` dạng `$<số>.<2 số>`; `Is Fraud?` là `Yes`/`No`; các cột mã và ngày là số nguyên. Log tách số dòng sai theo 4 nhóm | `extract/transaction.py` |
| T3 | error | Đối soát | File nguồn → bronze theo từng năm (quét lại file nguồn) | `load/bronze.py` (`reconcile_source`) |

## 2. Silver (bronze → `warehouse.duckdb`, schema `silver`)

Mã: SU = chủ thẻ, SC = thẻ, SM = MCC, ST = giao dịch, SS = bảo mật, SR = đối soát. Các rule SU, SC, SM, ST, SS là dbt test (`src/elt/transform/models/silver/_silver.yml` và `tests/dbt/silver/*.sql`); mỗi test gắn `meta.rule_id`, `check_silver.py` gom các test cùng mã thành một dòng kết quả. SR1 nằm trong `check_silver.py`.

| Rule | Mức | Loại | Kiểm tra | Test |
|---|---|---|---|---|
| SU1 | error | Hợp lệ, nhất quán | `fico_score` 300–850; thu nhập > 0; nợ ≥ 0; `birth_year` 1900–2010; `current_age` lệch không quá 1 so với 2020 − `birth_year` (tuổi lấy từ bản mới nhất của `users` ∪ `users_changes`) | `su1_user.sql` |
| SC1 | error | Hợp lệ, nhất quán | `card_brand` thuộc 4 hãng; `card_type` thuộc 3 loại; hạn mức ≥ 0; tháng hết hạn không trước tháng mở tài khoản | 2 `accepted_values` + `sc1_card.sql` |
| SM1 | error | Đầy đủ | `dim_mcc.mcc` duy nhất, không rỗng; mọi mã có nhóm thuộc 12 nhóm; mọi MCC trong giao dịch đều có trong `dim_mcc` | `unique`, 2 `not_null`, `accepted_values` + `sm1_mcc_coverage.sql` |
| ST1 | error | Khoá | `txn_key` duy nhất, không rỗng | `st1_txn_key.sql` |
| ST2 | error | Hợp lệ, nhất quán | `txn_date` không trước 1991-01-01; `amount_usd` trong ±100,000; dòng online không có bang, nước, zip; kênh `Online` thì thành phố là `ONLINE`; có bang thì zip đủ 5 số; mã bang thuộc 52 giá trị đã biết; mỗi lỗi trong `error_list` thuộc 7 loại đã biết | `st2_txn_values.sql` |
| ST3 | warn | Bất thường | Giao dịch nằm ngoài khoảng từ tháng mở tài khoản đến tháng hết hạn của thẻ (1,643 dòng); kênh Chip nhưng thành phố `ONLINE` (7,601 dòng). Đo được 9,240 dòng (4 dòng thuộc cả hai). Dữ liệu synthetic nên chỉ cảnh báo | `st3_txn_anomalies.sql` |
| SS1 | error | Bảo mật | Schema `silver` không có cột `person`, `address`, `apartment`, `latitude`, `longitude`, `birth_month`, `cvv`, `card_number`, `pan`; `pan_token` không phải dãy 15–16 số | `ss1_no_pii_columns.sql` |
| SR1 | error | Đối soát | `bronze.cc_transactions` ∪ `bronze.cc_transactions_changes` (giao dịch từ Kafka) → `fct_transactions` theo từng năm | `check_silver.py` |

## 3. Gold (silver → schema `gold` của `warehouse.duckdb`)

Code ở `src/elt/transform/check_gold.py`. Gold không có dbt test: khoá của các bảng KPI và `customer_360` luôn đúng do cách dựng.

| Rule | Mức | Loại | Kiểm tra |
|---|---|---|---|
| GR1 | error | Đối soát | `fct_transactions` → `agg_txn_daily` theo từng năm (Σ `txn_cnt`, Σ `net_amount`, Σ `fraud_cnt`) |
| GR2 | error | Đầy đủ | Đủ 10 bảng trong schema `gold`, mỗi bảng có dòng |
| GS1 | error | Bảo mật | Không bảng nào trong schema `gold` có cột `txn_key`, `card_key`, `pan_token`, `pan_bin6`, `pan_last4`, `merchant_city` |

## 4. Stream B3 (Kafka → `s3://lake/bronze/*_changes`)

Mã: K = message Kafka, KR = đối soát Kafka → bronze. Code ở `src/stream/` (`events.py` đọc vỏ message, `consume.py` kiểm tra và ghi), DAG `cc_stream`. Message không đạt K1, K2 không vào lake (message thô còn PAN, CVV, PII) mà chuyển sang topic `cc.dead_letter` kèm mã rule và lý do; số lượng ghi vào `lake/ops/stream_audit` (`events_rejected`). Vì message lỗi đã được cách ly nên K1, K2 ở mức `warn`, không chặn luồng.

Phần bản ghi (`data`) kiểm bằng **chính rule của B1**, áp cho từng message thay vì cả file: users dùng contract pandera của U1 (bỏ điều kiện `user` duy nhất, vì một lô có thể sửa cùng user nhiều lần), thẻ dùng điều kiện của C1, C3, C4, giao dịch dùng điều kiện SQL của T1, T2 (`row_problems` trong `src/elt/extract/`).

| Rule | Mức | Loại | Kiểm tra | Ở đâu |
|---|---|---|---|---|
| K1 | warn | Hợp lệ | Value là JSON đúng các trường `{op, event_ts, key, data}`; `op` được phép (`c`, `u` với users, cards; chỉ `c` với giao dịch); `event_ts` ISO 8601 có múi giờ; `key` là số nguyên không âm, khớp khoá Kafka và các cột khoá trong `data`; `data` đúng định dạng nguồn như U1, C1, C3, C4, T1, T2 | `events.py` (`parse_event`), `consume.py` (`check_*`) |
| K2 | warn | Khoá | Thêm bản ghi chưa có, sửa bản ghi đã có (so với bảng gốc ∪ `*_changes`, theo thứ tự đọc); thẻ thuộc user có thật, giao dịch thuộc thẻ có thật; MCC của giao dịch có trong `dim_mcc` (để SM1 ở silver không lỗi). Thẻ, giao dịch đến trước bản ghi cha (khác topic) được giữ lại tối đa `parent_grace_minutes` (2 phút) rồi mới tính là lỗi | `events.py` (`reference_problems`), `consume.py` |
| K3 | error | Bảo mật | Bảng sắp ghi (`users_changes`, `cards_changes`) không có cột PII trực tiếp, CVV, PAN và không có giá trị là dãy 15–16 chữ số. Không đạt thì không ghi, không commit offset | `consume.py` (`forbidden_values`) |
| KR1 | error | Đối soát | Mỗi partition của lô: số message đọc = số ghi + số bị loại, và đúng chừng ấy offset có trong bảng `*_changes` (users kiểm cả `users_pii_changes`) | `consume.py` (`dq_stream`) |

Sau KR1, `cc_stream` chạy lại các rule silver và gold ở trên (S\*, SR1, GR1, GR2, GS1). Rule trên giao dịch (ST1–ST3, SM1, SR1) chỉ xét các dòng chưa lên gold (`loaded_at` ≥ mốc của `gold.agg_txn_daily`): gold chỉ được dựng sau khi silver đạt, nên dòng cũ hơn đã đạt ở lượt trước. `cc_elt` kiểm cả bảng.

## 5. Rule MIS dùng

- **Báo cáo đối soát dữ liệu** (trang Báo cáo) hiện kết quả mới nhất của các rule đối soát: T3, SR1, GR1, GR2 (`RECONCILE_RULES` trong `src/etl/extract/gold.py`).
- **Báo cáo dữ liệu stream** (trang Báo cáo) đọc `gold.ops_stream_audit`: số sự kiện thêm, sửa, bị loại theo ngày, lô nạp gần nhất, message còn chờ.
- Kết quả của mọi rule khác nằm trong bảng `gold.ops_dq_results`, xem được bằng Superset.

