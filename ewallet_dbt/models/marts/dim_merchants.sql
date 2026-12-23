select
    merchant_id,
    merchant_name,
    case merchant_name
        when 'warung'     then 'food'
        when 'minimarket' then 'retail'
        when 'ojol'       then 'transport'
        when 'pulsa'      then 'telco'
    end as category,
    count(*) as total_transactions,
    sum(amount_idr) as total_amount_idr,
    count(distinct user_id) as unique_customers
from {{ ref('stg_transaksi') }}
where transaction_type = 'merchant_payment'
and status = 'success'
group by 1,2