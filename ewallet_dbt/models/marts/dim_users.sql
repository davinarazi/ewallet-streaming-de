with kota as (
    select
        user_id,
        city,
        row_number() over (
            partition by user_id
            order by count(*) desc, max(event_time_utc) desc
        ) as urutan
    from {{ ref('stg_transaksi') }}
    group by user_id, city
)

select
    t.user_id,
    k.city                      as home_city,
    min(t.event_time_wib)       as first_seen_wib,
    max(t.event_time_wib)       as last_seen_wib,
    count(*)                    as total_transactions,
    sum(t.amount_idr)           as total_amount_idr
from {{ ref('stg_transaksi') }} t
left join kota k
    on t.user_id = k.user_id and k.urutan = 1
where t.status = 'success'
group by t.user_id, k.city