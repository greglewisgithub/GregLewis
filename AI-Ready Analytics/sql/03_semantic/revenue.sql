-- Certified consumption contract: completed lines only, USD.
-- Retain order_id (synthetic transaction key) to calculate distinct order count.
-- Do not sum precomputed averages or count order lines as orders.
CREATE OR REPLACE VIEW ai_semantic.revenue AS
SELECT order_id, line_id, order_date, month_start, region, segment, product_family,
       recognized_gross AS gross_revenue, recognized_discount AS discounts,
       recognized_return AS returns, net_revenue
FROM ai_gold.fct_order_line
WHERE is_completed = 1;
