-- Deterministic fixture acceptance tests. Zero rows = pass.
-- Values derive independently from the seed, not from another copy of the same view.
WITH checks AS (
    SELECT 'silver_order_line_count' AS test, COUNT(*)*1.0 AS observed, 11.0 AS expected FROM ai_silver.stg_order_lines
    UNION ALL SELECT 'gold_order_line_count',COUNT(*)*1.0,11 FROM ai_gold.fct_order_line
    UNION ALL SELECT 'completed_order_count',COUNT(DISTINCT order_id)*1.0,8 FROM ai_semantic.revenue
    UNION ALL SELECT 'completed_line_count',COUNT(*)*1.0,9 FROM ai_semantic.revenue
    UNION ALL SELECT 'net_revenue',SUM(net_revenue),2545 FROM ai_semantic.revenue
    UNION ALL SELECT 'gross_revenue',SUM(gross_revenue),3050 FROM ai_semantic.revenue
    UNION ALL SELECT 'discounts',SUM(discounts),185 FROM ai_semantic.revenue
    UNION ALL SELECT 'returns',SUM(returns),320 FROM ai_semantic.revenue
    UNION ALL SELECT 'revenue_bridge',SUM(gross_revenue-discounts-returns-net_revenue),0 FROM ai_semantic.revenue
    UNION ALL SELECT 'average_order_value',SUM(net_revenue)*1.0/NULLIF(COUNT(DISTINCT order_id),0),318.125 FROM ai_semantic.revenue
    UNION ALL SELECT 'january_revenue',SUM(net_revenue),1180 FROM ai_semantic.revenue WHERE month_start='2026-01-01'
    UNION ALL SELECT 'february_revenue',SUM(net_revenue),1365 FROM ai_semantic.revenue WHERE month_start='2026-02-01'
    UNION ALL SELECT 'east_february',SUM(net_revenue),765 FROM ai_semantic.revenue WHERE month_start='2026-02-01' AND region='EAST'
    UNION ALL SELECT 'target_total',SUM(target_amount),4000 FROM ai_semantic.target_attainment
    UNION ALL SELECT 'actual_not_fanned_out',SUM(actual_revenue),2545 FROM ai_semantic.target_attainment
    UNION ALL SELECT 'plan_keys',COUNT(*)*1.0,7 FROM ai_semantic.target_attainment
    UNION ALL SELECT 'plan_only_march',COUNT(*)*1.0,1 FROM ai_semantic.target_attainment WHERE month_start='2026-03-01' AND actual_revenue=0 AND target_amount=100
    UNION ALL SELECT 'plan_only_central_jan',COUNT(*)*1.0,1 FROM ai_semantic.target_attainment WHERE month_start='2026-01-01' AND region='CENTRAL' AND actual_revenue=0 AND target_amount=300
    UNION ALL SELECT 'january_attainment',SUM(CASE WHEN has_target=1 THEN actual_revenue END)*1.0/NULLIF(SUM(target_amount),0),1180.0/2200 FROM ai_semantic.target_attainment WHERE month_start='2026-01-01'
    UNION ALL SELECT 'full_attainment',SUM(CASE WHEN has_target=1 THEN actual_revenue END)*1.0/NULLIF(SUM(target_amount),0),0.63625 FROM ai_semantic.target_attainment
    UNION ALL SELECT 'latest_snapshot_count',COUNT(DISTINCT snapshot_date)*1.0,1 FROM ai_semantic.pipeline
    UNION ALL SELECT 'latest_snapshot_date',COUNT(*)*1.0,6 FROM ai_semantic.pipeline WHERE snapshot_date='2026-02-28'
    UNION ALL SELECT 'open_pipeline',SUM(open_pipeline),1600 FROM ai_semantic.pipeline
    UNION ALL SELECT 'weighted_pipeline',SUM(weighted_pipeline),700 FROM ai_semantic.pipeline
    UNION ALL SELECT 'win_rate',SUM(won_count)*1.0/NULLIF(SUM(closed_count),0),2.0/3 FROM ai_semantic.pipeline
    UNION ALL SELECT 'registry_metric_count',COUNT(*)*1.0,9 FROM ai_governance.metric_registry
)
SELECT test,observed,expected FROM checks
WHERE observed IS NULL OR ABS(observed-expected)>0.00001;
