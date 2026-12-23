with beli as(
    select 
        datetime_trunc(event_time_wib, hour) as hour_wib,
        count(*) as buy_count,
        sum(amount_idr) as buy_amount_idr
    from {{ ref('fct_transactions') }}
    where transaction_type = 'buy_crypto'
    and status = 'success'
    group by 1
), harga as(
    select * from {{ ref('mart_btc_hourly') }}
)
select 
    h.hour_wib, 
    h.open_price_idr, 
    h.close_price_idr,
    round((h.close_price_idr - h.open_price_idr) / h.open_price_idr * 100, 2) as price_change_pct,
    coalesce(b.buy_count, 0) as buy_count,
    coalesce(b.buy_amount_idr, 0) as buy_amount_idr
from harga as h
left join beli as b on b.hour_wib = h.hour_wib
