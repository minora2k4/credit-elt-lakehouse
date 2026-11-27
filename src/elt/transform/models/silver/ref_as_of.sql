-- Mốc dữ liệu dùng chung: as_of_date là ngày cuối có giao dịch, không phải ngày hôm nay
select
    max(txn_date) as as_of_date,
    min(txn_date) as first_txn_date
from {{ ref('fct_transactions') }}
