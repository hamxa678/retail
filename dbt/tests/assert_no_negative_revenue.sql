select *
from {{ ref('fct_daily_sales') }}
where net_revenue < 0 or refunded_amount < 0
