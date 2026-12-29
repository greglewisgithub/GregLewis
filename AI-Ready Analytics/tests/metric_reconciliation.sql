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
    UNION ALL SELECT 'registry_metric_count',COUNT(*)*1.0,12 FROM ai_governance.metric_registry
    UNION ALL SELECT 'subject_contract_count',COUNT(*)*1.0,8 FROM ai_governance.subject_contract
    UNION ALL SELECT 'regional_contract_count',COUNT(*)*1.0,4 FROM ai_governance.regional_subject_contract
    UNION ALL SELECT 'aggregate_order_count',SUM(completed_orders)*1.0,8 FROM ai_semantic.revenue_monthly
    UNION ALL SELECT 'aggregate_revenue',SUM(net_revenue),2545 FROM ai_semantic.revenue_monthly
    UNION ALL SELECT 'product_revenue',SUM(net_revenue),2545 FROM ai_semantic.revenue_product
    UNION ALL SELECT 'east_revenue',SUM(net_revenue),1485 FROM ai_semantic.revenue_monthly_east
    UNION ALL SELECT 'east_order_count',SUM(completed_orders)*1.0,4 FROM ai_semantic.revenue_monthly_east
    UNION ALL SELECT 'east_product_revenue',SUM(net_revenue),1485 FROM ai_semantic.revenue_product_east
    UNION ALL SELECT 'east_target',SUM(target_amount),1900 FROM ai_semantic.target_attainment_east
    UNION ALL SELECT 'east_weighted_pipeline',SUM(weighted_pipeline),400 FROM ai_semantic.pipeline_summary_east
    UNION ALL SELECT 'aggregate_pipeline',SUM(open_pipeline),1600 FROM ai_semantic.pipeline_summary
    UNION ALL SELECT 'aggregate_weighted_pipeline',SUM(weighted_pipeline),700 FROM ai_semantic.pipeline_summary
    UNION ALL SELECT 'partial_snapshot_not_ready',COUNT(*)*1.0,1 FROM ai_gold.snapshot_readiness WHERE snapshot_date='2026-03-01' AND ready=0 AND loaded_opportunities=1
    UNION ALL SELECT 'published_snapshot_is_february',COUNT(DISTINCT snapshot_date)*1.0,1 FROM ai_semantic.pipeline_summary WHERE snapshot_date='2026-02-28'
    UNION ALL SELECT 'target_key_coverage',1.0*SUM(has_target)/NULLIF(COUNT(*),0),1 FROM ai_semantic.target_attainment
    UNION ALL SELECT 'untargeted_actual',SUM(CASE WHEN has_target=0 THEN actual_revenue ELSE 0 END),0 FROM ai_semantic.target_attainment
    UNION ALL SELECT 'fully_returned_order_counts',COUNT(*)*1.0,1 FROM ai_semantic.revenue WHERE order_id='O06' AND net_revenue=0
    UNION ALL SELECT 'latest_order_correction',COUNT(*)*1.0,1 FROM ai_semantic.revenue WHERE order_id='O10' AND net_revenue=140
    UNION ALL SELECT 'excluded_noncompleted_orders',COUNT(*)*1.0,0 FROM ai_semantic.revenue WHERE order_id IN ('O03','O07')
    UNION ALL SELECT 'no_closed_deal_denominator',COUNT(*)*1.0,1 FROM ai_semantic.pipeline_summary
        WHERE expected_close_date='2026-03-15' AND closed_count=0
)
SELECT test,observed,expected FROM checks
WHERE observed IS NULL OR ABS(observed-expected)>0.00001;
