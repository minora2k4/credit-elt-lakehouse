{{ config(severity='error', meta={'rule_id': 'SM1', 'expected': 'mcc duy nhất, có nhóm, đủ mọi MCC trong giao dịch'}) }}

select distinct f.mcc
from {{ ref('fct_transactions') }} as f
anti join {{ ref('dim_mcc') }} as m using (mcc)
where {{ unpublished_transactions('f') }}
