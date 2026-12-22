select
    merchant_id,
    merchant_name,
    count(*) as total_transactions,
    sum(amount_idr) as total_amount_idr,
    count(distinct user_id) as unique_customers
from {{ ref('stg_transaksi') }}
where transaction_type = 'merchant_payment'
and status = 'success'
group by 1,2