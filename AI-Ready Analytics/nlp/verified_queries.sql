-- Canonical reference answers. Execute in the core SQL database.
-- Register equivalent native semantic queries with each AI platform only after validating.
-- Q01: What is Q1 2026 net revenue?
SELECT SUM(net_revenue) AS net_revenue FROM ai_semantic.revenue
WHERE month_start >= '2026-01-01' AND month_start < '2026-04-01';

-- Q02: Monthly net sales; actual-only revenue view does not fabricate future zero months.
SELECT month_start, SUM(net_revenue) AS net_revenue
FROM ai_semantic.revenue GROUP BY month_start ORDER BY month_start;

-- Q03: Average order value for Q1 (weighted across all orders, not average of segments).
SELECT SUM(net_revenue)*1.0 / NULLIF(COUNT(DISTINCT order_id),0) AS average_order_value
FROM ai_semantic.revenue WHERE month_start >= '2026-01-01' AND month_start < '2026-04-01';

-- Q04: How many completed orders? O01 has two lines, but is one order.
SELECT COUNT(DISTINCT order_id) AS completed_orders FROM ai_semantic.revenue;

-- Q05: Attainment in January across regions, including plan-only Central.
SELECT SUM(CASE WHEN has_target=1 THEN actual_revenue END) AS targeted_actual,
       SUM(target_amount) AS sales_target,
       SUM(CASE WHEN has_target=1 THEN actual_revenue END)*1.0/NULLIF(SUM(target_amount),0) AS attainment
FROM ai_semantic.target_attainment WHERE month_start = '2026-01-01';

-- Q06: Which regions have a plan but no actual in January?
SELECT region, target_amount FROM ai_semantic.target_attainment
WHERE month_start = '2026-01-01' AND has_target = 1 AND actual_revenue = 0 ORDER BY region;

-- Q07: Current weighted pipeline?
SELECT snapshot_date, SUM(weighted_pipeline) AS weighted_pipeline
FROM ai_semantic.pipeline GROUP BY snapshot_date;

-- Q08: What is the current deal win rate?
SELECT snapshot_date, SUM(won_count)*1.0/NULLIF(SUM(closed_count),0) AS win_rate
FROM ai_semantic.pipeline GROUP BY snapshot_date;

-- H01: Show gross, discounts, returns, and net bridge for the entire fixture.
SELECT SUM(gross_revenue) AS gross, SUM(discounts) AS discounts,
       SUM(returns) AS returns, SUM(net_revenue) AS net FROM ai_semantic.revenue;

-- H02: What is net sales for East in February?
SELECT SUM(net_revenue) AS net_revenue FROM ai_semantic.revenue
WHERE region='EAST' AND month_start='2026-02-01';

-- H03: Does March have a target even with no sales yet?
SELECT region, actual_revenue, target_amount FROM ai_semantic.target_attainment
WHERE month_start='2026-03-01';

-- H04: Current unweighted open pipeline.
SELECT snapshot_date, SUM(open_pipeline) AS open_pipeline
FROM ai_semantic.pipeline GROUP BY snapshot_date;
