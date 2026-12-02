-- Grain: one row per order_date x channel x region.
-- Open (not yet invoiced) wholesale orders are excluded from revenue; refunds are reported separately.

select
    order_date,
    channel,
    region,
    count_if(status_normalized = 'completed')                                    as completed_orders,
    count_if(status_normalized = 'refunded')                                     as refunded_orders,
    sum(case when status_normalized = 'completed' then order_amount else 0 end)  as net_revenue,
    sum(case when status_normalized = 'refunded' then order_amount else 0 end)   as refunded_amount,
    sum(case when status_normalized = 'completed' then item_count else 0 end)    as units_sold,
    round(
        try_divide(
            sum(case when status_normalized = 'completed' then order_amount else 0 end),
            count_if(status_normalized = 'completed')
        ), 2
    )                                                                            as avg_order_value
from {{ ref('int_orders_enriched') }}
where status_normalized in ('completed', 'refunded')
group by order_date, channel, region
