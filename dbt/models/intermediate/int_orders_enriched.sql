-- Orders with a single "region" dimension across channels:
--   store     -> the store's region
--   online    -> the customer's CRM region (Unknown if the email isn't in the CRM)
--   wholesale -> 'B2B'

select
    o.order_id,
    o.channel,
    o.order_ts,
    o.order_date,
    o.status_normalized,
    o.customer_email,
    o.store_id,
    o.account_no,
    o.order_amount,
    o.item_count,
    case
        when o.channel = 'store' then coalesce(s.region, 'Unknown')
        when o.channel = 'online' then coalesce(c.region, 'Unknown')
        else 'B2B'
    end as region,
    c.crm_id
from {{ source('silver', 'orders') }} o
left join {{ source('silver', 'stores') }} s
    on o.store_id = s.store_id
left join {{ source('silver', 'customers') }} c
    on o.customer_email = c.email
