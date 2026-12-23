select *
from {{ ref('fct_transactions') }}
where amount_idr <= 0