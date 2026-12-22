select
    user_id,
    window_start                              as window_start_utc,
    window_end                                as window_end_utc,
    datetime(window_start, 'Asia/Jakarta')    as window_start_wib,
    jumlah_transfer                           as transfer_count
from {{ source('ewallet', 'raw_fraud_alerts') }}