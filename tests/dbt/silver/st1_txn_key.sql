{{ config(severity='error', meta={'rule_id': 'ST1', 'expected': 'txn_key duy nhất, không rỗng'}) }}

-- Lượt cc_stream chỉ xét giao dịch chưa lên gold (macro unpublished_transactions); khoá Kafka khác tiền tố khoá file gốc
-- và fct_transactions xoá rồi ghi lại theo txn_key, nên dòng mới không thể trùng dòng cũ.
select txn_key, count(*) as row_cnt
from {{ ref('fct_transactions') }}
where {{ unpublished_transactions() }}
group by txn_key
having count(*) > 1 or txn_key is null
