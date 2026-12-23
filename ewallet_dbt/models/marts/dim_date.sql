select
    cast(format_date('%Y%m%d', d) as int64) as date_id,
    d                                   as date_wib,
    extract(year from d)                as year,
    extract(month from d)               as month,
    extract(day from d)                 as day,
    format_date('%A', d)                as day_name,
    extract(dayofweek from d) in (1, 7) as is_weekend
from unnest(generate_date_array('2026-12-01', '2027-12-31')) as d