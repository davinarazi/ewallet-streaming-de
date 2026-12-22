with sumber as (
    select
        *,
        row_number() over (partition by trx_id order by event_time) as urutan
    from {{ source('ewallet', 'raw_transaksi') }}
)

select
    trx_id                                  as transaction_id,
    event_time                              as event_time_utc,
    datetime(event_time, 'Asia/Jakarta')    as event_time_wib,
    user_id,
    trx_type                                as transaction_type,
    amount_idr,
    to_hex(md5(merchant))                   as merchant_id,
    merchant                                as merchant_name,
    receiver_id,
    city,
    status
from sumber
where urutan = 1



