select
    user_id,
    min(event_time_wib)          as first_seen_wib,
    max(event_time_wib)          as last_seen_wib,
    count(*)                     as total_transactions,
    sum(amount_idr)              as total_amount_idr
from {{ ref('stg_transaksi') }}
where status = 'success'
group by user_id