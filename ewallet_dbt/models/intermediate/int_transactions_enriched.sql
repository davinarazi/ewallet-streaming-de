with btc as (
    select
        price_idr,
        price_time_utc                                       as berlaku_dari,
        lead(price_time_utc) over (order by price_time_utc)  as berlaku_sampai
    from {{ ref('stg_harga_btc') }}
)

select
    t.*,
    f.user_id is not null                                as is_fraud_window,
    b.price_idr                                          as btc_price_idr,
    round(t.amount_idr / b.price_idr, 8)                 as btc_amount
from {{ ref('stg_transaksi') }} t
left join {{ ref('stg_fraud_alerts') }} f
    on  t.user_id = f.user_id
    and t.transaction_type = 'transfer'
    and t.event_time_utc >= f.window_start_utc
    and t.event_time_utc <  f.window_end_utc
left join btc b
    on  t.transaction_type = 'buy_crypto'
    and t.event_time_utc >= b.berlaku_dari
    and (t.event_time_utc < b.berlaku_sampai or b.berlaku_sampai is null)