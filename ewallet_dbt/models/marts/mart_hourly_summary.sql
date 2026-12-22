select
    datetime_trunc(event_time_wib,hour) as hour_wib,
    count(*) as total_transactions,
    countif(status='failed') as failed_transactions,
    sum(if(status = 'success',amount_idr,0)) as total_amount_idr,
    countif(is_fraud_window is True )as fraud_transactions
from {{ ref('fct_transactions') }}
group by 1