select 
    t.transaction_id,
    t.event_time_utc,
    t.event_time_wib,
    DATE(t.event_time_wib) as date_wib,
    t.user_id,
    t.amount_idr,
    t.transaction_type,
    t.merchant_id,
    t.merchant_name,
    t.receiver_id,
    t.city,
    t.status,
    f.user_id is not null as is_fraud_window
from {{ ref('stg_transaksi') }} as t
left join {{ ref('stg_fraud_alerts') }} as f 
    on t.user_id = f.user_id
    and t.transaction_type = 'transfer'
    and t.event_time_utc >= f.window_start_utc
    and t.event_time_utc <  f.window_end_utc
