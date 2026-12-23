select
    transaction_id,
    event_time_utc,
    event_time_wib,
    date(event_time_wib)                                          as date_wib,
    cast(format_date('%Y%m%d', date(event_time_wib)) as int64)    as date_id,
    user_id,
    amount_idr,
    transaction_type,
    merchant_id,
    merchant_name,
    receiver_id,
    city,
    status,
    is_fraud_window,
    btc_price_idr,
    btc_amount
from {{ ref('int_transactions_enriched') }}