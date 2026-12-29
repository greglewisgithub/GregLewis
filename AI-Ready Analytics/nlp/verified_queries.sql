-- All statements use approved aggregate sources only. Q01-Q10 are curation examples;
-- H01-H07/H10 are numeric holdouts. Verify native SQL results before registration.
-- Q01: Q1 net revenue
SELECT SUM(net_revenue) AS net_revenue FROM ai_semantic.revenue_monthly
WHERE month_start >= '2026-01-01' AND month_start < '2026-04-01';
-- Q02: Actual months only; do not fabricate March sales.
SELECT month_start,SUM(net_revenue) AS net_revenue
FROM ai_semantic.revenue_monthly GROUP BY month_start ORDER BY month_start;
-- Q03: Weighted average order value, disjoint order cohorts.
SELECT SUM(net_revenue)*1.0/NULLIF(SUM(completed_orders),0) AS average_order_value
FROM ai_semantic.revenue_monthly;
-- Q04: Completed orders, not order lines.
SELECT SUM(completed_orders) AS completed_orders FROM ai_semantic.revenue_monthly;
-- Q05: January attainment; disclose key coverage and untargeted actual.
SELECT SUM(CASE WHEN has_target=1 THEN actual_revenue END) AS targeted_actual,
 SUM(target_amount) AS sales_target,
 1.0*SUM(CASE WHEN has_target=1 THEN actual_revenue END)/NULLIF(SUM(target_amount),0) AS attainment,
 1.0*SUM(has_target)/NULLIF(COUNT(*),0) AS target_key_coverage
FROM ai_semantic.target_attainment WHERE month_start='2026-01-01';
-- Q06: Plan-only January regions
SELECT region,target_amount FROM ai_semantic.target_attainment
WHERE month_start='2026-01-01' AND has_target=1 AND actual_revenue=0 ORDER BY region;
-- Q07: Weighted pipeline at latest complete cutoff
SELECT snapshot_date,SUM(weighted_pipeline) AS weighted_pipeline
FROM ai_semantic.pipeline_summary GROUP BY snapshot_date;
-- Q08: Latest closed-deal win rate
SELECT snapshot_date,1.0*SUM(won_count)/NULLIF(SUM(closed_count),0) AS win_rate
FROM ai_semantic.pipeline_summary GROUP BY snapshot_date;
-- Q09: Product mix, dollars only
SELECT product_family,SUM(net_revenue) AS net_revenue
FROM ai_semantic.revenue_product GROUP BY product_family ORDER BY product_family;
-- Q10: East-only reader's revenue (run as ai_east_reader)
SELECT region,SUM(net_revenue) AS net_revenue,SUM(completed_orders) AS completed_orders
FROM ai_semantic.revenue_monthly_east GROUP BY region;
-- H01: Gross-to-net bridge
SELECT SUM(gross_revenue) AS gross,SUM(discounts) AS discounts,
 SUM(returns) AS returns,SUM(net_revenue) AS net FROM ai_semantic.revenue_monthly;
-- H02: East net sales in February
SELECT SUM(net_revenue) AS net_revenue FROM ai_semantic.revenue_monthly
WHERE region='EAST' AND month_start='2026-02-01';
-- H03: March plan-only
SELECT region,actual_revenue,target_amount FROM ai_semantic.target_attainment WHERE month_start='2026-03-01';
-- H04: Open pipeline before weighting
SELECT snapshot_date,SUM(open_pipeline) AS open_pipeline
FROM ai_semantic.pipeline_summary GROUP BY snapshot_date;
-- H05: Overall Q1 attainment with key coverage and untargeted dollars
SELECT SUM(CASE WHEN has_target=1 THEN actual_revenue END) AS targeted_actual,
 SUM(target_amount) AS target,1.0*SUM(CASE WHEN has_target=1 THEN actual_revenue END)/NULLIF(SUM(target_amount),0) AS attainment,
 1.0*SUM(has_target)/NULLIF(COUNT(*),0) AS coverage,
 SUM(CASE WHEN has_target=0 THEN actual_revenue ELSE 0 END) AS untargeted_actual
FROM ai_semantic.target_attainment;
-- H06: No closed deals on March 15 expected close date; NULL rate, not zero.
SELECT snapshot_date,SUM(closed_count) AS closed_count,1.0*SUM(won_count)/NULLIF(SUM(closed_count),0) AS win_rate
FROM ai_semantic.pipeline_summary WHERE expected_close_date='2026-03-15' GROUP BY snapshot_date;
-- H07: East-only attainment (run as ai_east_reader)
SELECT region,SUM(actual_revenue) AS actual_revenue,SUM(target_amount) AS target,
 1.0*SUM(CASE WHEN has_target=1 THEN actual_revenue END)/NULLIF(SUM(target_amount),0) AS attainment
FROM ai_semantic.target_attainment_east GROUP BY region;
-- H10: East-only latest pipeline
SELECT snapshot_date,region,SUM(weighted_pipeline) AS weighted_pipeline
FROM ai_semantic.pipeline_summary_east GROUP BY snapshot_date,region;
