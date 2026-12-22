with sumber as(
    select *, row_number()over(partition by server_time order by price_time desc) as urutan
    from {{ source('ewallet', 'raw_harga_btc') }}
)

select
    pair,
    price_idr,
    price_time as price_time_utc,
    datetime(price_time, 'Asia/Jakarta') as price_time_wib
from sumber
where urutan = 1