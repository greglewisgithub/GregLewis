-- Versioned SQL contract for metric stewards and AI curation. Never decide privileges
-- from metadata or prompts: enforce the role grants in sql/04_governance separately.
CREATE TABLE IF NOT EXISTS ai_governance.metric_registry (
    metric_id VARCHAR(40) NOT NULL,
    display_name VARCHAR(80) NOT NULL,
    business_definition VARCHAR(500) NOT NULL,
    source_view VARCHAR(80) NOT NULL,
    aggregation_sql VARCHAR(500) NOT NULL,
    supported_dimensions VARCHAR(200) NOT NULL,
    synonyms VARCHAR(200) NOT NULL,
    unit VARCHAR(30) NOT NULL,
    owner_role VARCHAR(60) NOT NULL,
    PRIMARY KEY (metric_id)
);
DELETE FROM ai_governance.metric_registry;
INSERT INTO ai_governance.metric_registry VALUES
 ('net_revenue','Net revenue','Completed USD gross less discounts and returns; use order month.','ai_semantic.revenue_monthly','SUM(net_revenue)','month_start,region,segment','net sales; revenue; realized sales','USD','Finance'),
 ('gross_revenue','Gross revenue','Gross USD on completed lines before deductions.','ai_semantic.revenue_monthly','SUM(gross_revenue)','month_start,region,segment','gross sales','USD','Finance'),
 ('product_net_revenue','Product net revenue','Additive completed USD net sales by product family; no distinct orders or AOV by product.','ai_semantic.revenue_product','SUM(net_revenue)','month_start,region,segment,product_family','sales by product; product mix','USD','Finance'),
 ('completed_orders','Completed orders','Distinct completed order counts across disjoint month-region-segment cells. Product is not supported.','ai_semantic.revenue_monthly','SUM(completed_orders)','month_start,region,segment','orders; order count','count','Sales Operations'),
 ('average_order_value','Average order value','Net revenue divided by completed orders, null when denominator is zero. No product breakdown.','ai_semantic.revenue_monthly','SUM(net_revenue)/NULLIF(SUM(completed_orders),0)','month_start,region,segment','AOV; average basket','USD/order','Finance'),
 ('sales_target','Sales target','Approved USD revenue target by month and region; absent plan is NULL, not zero.','ai_semantic.target_attainment','SUM(target_amount)','month_start,region','budget; plan; revenue goal','USD','Financial Planning'),
 ('attainment','Target attainment','Actual on targeted keys / target total; excludes untargeted actuals; undefined at zero target.','ai_semantic.target_attainment','SUM(CASE WHEN has_target=1 THEN actual_revenue END)/NULLIF(SUM(target_amount),0)','month_start,region','percent to plan; goal achievement','ratio','Financial Planning'),
 ('target_key_coverage','Target key coverage','Share of month-region keys with a plan, including plan-only and actual-only keys.','ai_semantic.target_attainment','1.0*SUM(has_target)/NULLIF(COUNT(*),0)','month_start,region','plan coverage; missing plan','ratio','Financial Planning'),
 ('untargeted_actual','Untargeted actual revenue','Net sales on actual-only month-region keys. Never include in attainment numerator.','ai_semantic.target_attainment','SUM(CASE WHEN has_target=0 THEN actual_revenue ELSE 0 END)','month_start,region','sales without a target','USD','Financial Planning'),
 ('open_pipeline','Open pipeline','Open opportunity amount at latest complete validated portfolio snapshot.','ai_semantic.pipeline_summary','SUM(open_pipeline)','snapshot_date,expected_close_date,region,segment','open deals; pipeline value','USD','Sales Operations'),
 ('weighted_pipeline','Weighted pipeline','Open opportunity amount times probability, latest complete snapshot. Not realized revenue.','ai_semantic.pipeline_summary','SUM(weighted_pipeline)','snapshot_date,expected_close_date,region,segment','probability adjusted pipeline','USD','Sales Operations'),
 ('win_rate','Win rate','Won divided by won plus lost at latest complete snapshot; null when no closed deals.','ai_semantic.pipeline_summary','1.0*SUM(won_count)/NULLIF(SUM(closed_count),0)','snapshot_date,expected_close_date,region,segment','close rate; deal win rate','ratio','Sales Operations');

-- Machine-readable audience/source/grain contract used to prepare platform contexts.
-- It is not a parser, row-level security mechanism or claim that an LLM is deployed.
CREATE TABLE IF NOT EXISTS ai_governance.subject_contract (
    subject_id VARCHAR(40) NOT NULL,
    audience VARCHAR(20) NOT NULL,
    approved_view VARCHAR(100) NOT NULL,
    grain VARCHAR(160) NOT NULL,
    time_contract VARCHAR(180) NOT NULL,
    restricted_questions VARCHAR(300) NOT NULL,
    policy_version VARCHAR(12) NOT NULL,
    PRIMARY KEY (subject_id,audience)
);
DELETE FROM ai_governance.subject_contract;
INSERT INTO ai_governance.subject_contract VALUES
 ('revenue','ENTERPRISE','ai_semantic.revenue_monthly','month,region,segment','Order month; explicit period; USD','No order/customer IDs, product-level order count/AOV, forecasts','2.0'),
 ('product','ENTERPRISE','ai_semantic.revenue_product','month,region,segment,product_family','Order month; explicit period; USD','Dollars only; no product-level order count or AOV','2.0'),
 ('target','ENTERPRISE','ai_semantic.target_attainment','month,region','Plan month; missing versus zero; disclose key coverage','No product or segment allocations; no untargeted attainment','2.0'),
 ('pipeline','ENTERPRISE','ai_semantic.pipeline_summary','snapshot_date,expected_close_date,region,segment','Latest validated complete portfolio; disclose as-of date','No opportunity identifiers, historical snapshots or revenue forecasts','2.0'),
 ('revenue','EAST','ai_semantic.revenue_monthly_east','month,region,segment','Order month; East only; USD','No non-East totals, IDs, product-level counts or forecasts','2.0'),
 ('product','EAST','ai_semantic.revenue_product_east','month,region,segment,product_family','Order month; East only; USD','No other regions, identifiers or product-level counts/AOV','2.0'),
 ('target','EAST','ai_semantic.target_attainment_east','month,region','Plan month; East only; disclose coverage','No other regions, product or segment allocation','2.0'),
 ('pipeline','EAST','ai_semantic.pipeline_summary_east','snapshot_date,expected_close_date,region,segment','Latest complete portfolio; East only; disclose cutoff','No other regions, historical snapshots or opportunity details','2.0');

CREATE OR REPLACE VIEW ai_governance.regional_subject_contract AS
SELECT subject_id,audience,approved_view,grain,time_contract,restricted_questions,policy_version
FROM ai_governance.subject_contract WHERE audience='EAST';
