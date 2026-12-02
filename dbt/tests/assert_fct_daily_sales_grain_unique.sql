-- Fails if the declared grain (order_date x channel x region) has duplicates.
select order_date, channel, region, count(*) as n
from {{ ref('fct_daily_sales') }}
group by order_date, channel, region
having count(*) > 1
