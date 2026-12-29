-- Executable metadata contract; consumed by human curators/catalog tools, not a magic NLP engine.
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
 ('net_revenue','Net revenue','Completed USD gross less discounts and returns; use order date.','ai_semantic.revenue','SUM(net_revenue)','month_start,region,segment,product_family','net sales; revenue; realized sales','USD','Finance'),
 ('gross_revenue','Gross revenue','Gross USD on completed lines before deductions.','ai_semantic.revenue','SUM(gross_revenue)','month_start,region,segment,product_family','gross sales','USD','Finance'),
 ('completed_orders','Completed orders','Distinct completed orders with at least one completed line. Non-additive across products.','ai_semantic.revenue','COUNT(DISTINCT order_id)','month_start,region,segment,product_family','orders; order count','count','Sales Operations'),
 ('average_order_value','Average order value','Net revenue divided by distinct completed orders; null for no orders.','ai_semantic.revenue','SUM(net_revenue)/NULLIF(COUNT(DISTINCT order_id),0)','month_start,region,segment,product_family','AOV; average basket','USD/order','Finance'),
 ('sales_target','Sales target','Approved USD revenue target by month and region.','ai_semantic.target_attainment','SUM(target_amount)','month_start,region','budget; plan; revenue goal','USD','Financial Planning'),
 ('attainment','Target attainment','Actual on targeted keys divided by target total; excludes untargeted actuals and undefined at zero target.','ai_semantic.target_attainment','SUM(CASE WHEN has_target=1 THEN actual_revenue END)/NULLIF(SUM(target_amount),0)','month_start,region','percent to plan; goal achievement','ratio','Financial Planning'),
 ('open_pipeline','Open pipeline','Open opportunity amount at the latest portfolio snapshot.','ai_semantic.pipeline','SUM(open_pipeline)','snapshot_date,expected_close_date,region,segment','open deals; pipeline value','USD','Sales Operations'),
 ('weighted_pipeline','Weighted pipeline','Open opportunity amount times probability, latest snapshot.','ai_semantic.pipeline','SUM(weighted_pipeline)','snapshot_date,expected_close_date,region,segment','probability adjusted pipeline','USD','Sales Operations'),
 ('win_rate','Win rate','Won opportunities divided by won plus lost at latest snapshot; not revenue or conversion of all leads.','ai_semantic.pipeline','SUM(won_count)*1.0/NULLIF(SUM(closed_count),0)','snapshot_date,region,segment','close rate; deal win rate','ratio','Sales Operations');
