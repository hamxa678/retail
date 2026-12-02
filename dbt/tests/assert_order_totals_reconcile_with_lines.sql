-- Reconciliation: each order's header amount must equal the sum of its lines (to the cent).
-- Catches broken joins, lost lines and double-counted change records in Silver.
select
    o.order_id,
    o.order_amount,
    sum(l.line_amount) as lines_total
from {{ source('silver', 'orders') }} o
join {{ source('silver', 'order_lines') }} l
    on o.order_id = l.order_id
group by o.order_id, o.order_amount
having abs(o.order_amount - sum(l.line_amount)) > 0.01
