-- Paste each query into a Databricks AI/BI dashboard dataset (Dashboards > Create).
-- Replace `workspace` if you deployed to a different catalog.

-- 1. Revenue trend by channel
select order_date, channel, sum(net_revenue) as net_revenue
from workspace.retail_gold.fct_daily_sales
group by order_date, channel
order by order_date;

-- 2. Revenue by region (last 7 simulated days)
select region, channel, sum(net_revenue) as net_revenue, sum(completed_orders) as orders
from workspace.retail_gold.fct_daily_sales
where order_date >= (select max(order_date) - interval 7 days from workspace.retail_gold.fct_daily_sales)
group by region, channel;

-- 3. Top products per category
select category, product_name, channel, units_sold, revenue
from workspace.retail_gold.fct_product_performance
where rank_in_category <= 3
order by category, channel, rank_in_category;

-- 4. Omnichannel customers
select is_omnichannel, count(*) as customers, round(avg(lifetime_value), 2) as avg_ltv
from workspace.retail_gold.dim_customers
group by is_omnichannel;

-- 5. Pipeline health: schema drift events
select detected_at, source, severity, added, removed, renamed, unmapped, missing_required, rescued_rows
from workspace.retail_ops.schema_drift_log
order by detected_at desc;

-- 6. Pipeline health: quarantined rows by reason
select source, reason, count(*) as rows, max(quarantined_at) as last_seen
from workspace.retail_ops.quarantine
group by source, reason
order by rows desc;
