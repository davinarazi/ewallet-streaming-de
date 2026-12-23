select
    datetime_trunc(price_time_wib, hour) as hour_wib,
    array_agg(price_idr order by price_time_utc limit 1)[offset(0)] as open_price_idr,
    max(price_idr) as high_price_idr,
    min(price_idr) as low_price_idr,
    array_agg(price_idr order by price_time_utc desc limit 1)[offset(0)] as close_price_idr
from {{ ref('stg_harga_btc') }}
group by 1

