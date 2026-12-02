-- Grain: one row per CRM customer, with cross-channel purchase history matched on normalised email.

with orders as (
    select
        customer_email,
        min(order_date)                                                             as first_order_date,
        max(order_date)                                                             as last_order_date,
        count_if(status_normalized = 'completed')                                   as completed_orders,
        sum(case when status_normalized = 'completed' then order_amount else 0 end) as lifetime_value,
        count(distinct channel)                                                     as channels_used,
        collect_set(channel)                                                        as channel_list
    from {{ ref('int_orders_enriched') }}
    where customer_email is not null
    group by customer_email
)

select
    c.crm_id,
    c.email,
    c.first_name,
    c.last_name,
    c.region,
    o.first_order_date,
    o.last_order_date,
    coalesce(o.completed_orders, 0)  as completed_orders,
    coalesce(o.lifetime_value, 0)    as lifetime_value,
    coalesce(o.channels_used, 0)     as channels_used,
    coalesce(o.channels_used, 0) > 1 as is_omnichannel,
    o.channel_list
from {{ source('silver', 'customers') }} c
left join orders o
    on c.email = o.customer_email
