-- Private order-line contract used for reconciliation, not granted to AI/report readers.
-- Completed USD lines only. Retain transaction IDs to calculate distinct orders.
CREATE OR REPLACE VIEW ai_semantic.revenue AS
SELECT order_id, line_id, order_date, month_start, region, segment, product_family,
       recognized_gross AS gross_revenue, recognized_discount AS discounts,
       recognized_return AS returns, net_revenue
FROM ai_gold.fct_order_line
WHERE is_completed = 1;

-- Approved revenue subject. Each order has exactly one date/customer (quality gate);
-- month, region, segment are disjoint order cohorts, so their distinct counts roll up.
-- No order, line or customer identifiers exposed.
CREATE OR REPLACE VIEW ai_semantic.revenue_monthly AS
SELECT month_start,region,segment,SUM(gross_revenue) AS gross_revenue,
       SUM(discounts) AS discounts,SUM(returns) AS returns,SUM(net_revenue) AS net_revenue,
       COUNT(DISTINCT order_id) AS completed_orders
FROM ai_semantic.revenue GROUP BY month_start,region,segment;

-- Product is a separate additive dollar model. A single order can span products:
-- never derive an organization-wide order count or AOV from product-level aggregates.
CREATE OR REPLACE VIEW ai_semantic.revenue_product AS
SELECT month_start,region,segment,product_family,SUM(gross_revenue) AS gross_revenue,
       SUM(discounts) AS discounts,SUM(returns) AS returns,SUM(net_revenue) AS net_revenue
FROM ai_semantic.revenue GROUP BY month_start,region,segment,product_family;

-- Separate no-identifier regional sources. Native policies must reproduce this scope.
CREATE OR REPLACE VIEW ai_semantic.revenue_monthly_east AS
SELECT month_start,region,segment,gross_revenue,discounts,returns,net_revenue,completed_orders
FROM ai_semantic.revenue_monthly WHERE region='EAST';
CREATE OR REPLACE VIEW ai_semantic.revenue_product_east AS
SELECT month_start,region,segment,product_family,gross_revenue,discounts,returns,net_revenue
FROM ai_semantic.revenue_product WHERE region='EAST';
