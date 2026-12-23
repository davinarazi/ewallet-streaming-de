CREATE TABLE IF NOT EXISTS ewallet.fct_transactions (
    transaction_id    String,
    event_time_utc    DateTime('UTC'),
    event_time_wib    DateTime,
    date_wib          Date,
    date_id           UInt32,
    user_id           String,
    amount_idr        Int64,
    transaction_type  LowCardinality(String),
    merchant_id       Nullable(String),
    merchant_name     Nullable(String),
    receiver_id       Nullable(String),
    city              LowCardinality(String),
    status            LowCardinality(String),
    is_fraud_window   Bool,
    btc_price_idr     Nullable(Int64),
    btc_amount        Nullable(Float64)
) ENGINE = MergeTree ORDER BY (date_wib, user_id);

CREATE TABLE IF NOT EXISTS ewallet.mart_hourly_summary (
    hour_wib             DateTime,
    total_transactions   Int64,
    failed_transactions  Int64,
    total_amount_idr     Int64,
    fraud_transactions   Int64
) ENGINE = MergeTree ORDER BY hour_wib;