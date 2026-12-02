-- Grain: one row per sku x channel. Completed orders only.

with lines as (
    select
        l.sku,
        l.channel,
        l.qty,
        l.line_amount
    from {{ source('silver', 'order_lines') }} l
    join {{ source('silver', 'orders') }} o
        on l.order_id = o.order_id
    where o.status_normalized = 'completed'
)

select
    p.sku,
    p.product_name,
    p.category,
    l.channel,
    sum(l.qty)         as units_sold,
    sum(l.line_amount) as revenue,
    rank() over (partition by p.category, l.channel order by sum(l.line_amount) desc) as rank_in_category
from lines l
join {{ source('silver', 'products') }} p
    on l.sku = p.sku
group by p.sku, p.product_name, p.category, l.channel
