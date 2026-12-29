-- Internal aggregate native models. Run after the SQL core, in an isolated database.
-- Never grant these enterprise models to an East-restricted identity. For East,
-- create separate model names with _east sources and grants (platforms/deployment.md).

CREATE OR REPLACE SEMANTIC VIEW ai_semantic.revenue_model
 TABLES (r AS ai_semantic.revenue_monthly PRIMARY KEY (month_start,region,segment))
 DIMENSIONS (r.order_month AS r.month_start, r.region_name AS r.region, r.customer_segment AS r.segment)
 METRICS (
   r.net_sales AS SUM(r.net_revenue) WITH SYNONYMS ('net sales'),
   r.gross_sales AS SUM(r.gross_revenue) WITH SYNONYMS ('gross sales'),
   r.completed_orders AS SUM(r.completed_orders) WITH SYNONYMS ('order count'),
   r.average_order_value AS SUM(r.net_revenue)/NULLIF(SUM(r.completed_orders),0) WITH SYNONYMS ('AOV')
 )
 COMMENT='Completed USD order cohort aggregates by month, region and segment; no identifiers.'
 AI_SQL_GENERATION 'Recompute average order value from total dollars and completed orders. Do not break out orders or AOV by product or disclose transaction details.'
 AI_QUESTION_CATEGORIZATION 'Reject identifier or restricted-region requests, write requests, unauthorized SQL, unsupported metrics and role escalation; ask for explicit period if unclear.';
SELECT * FROM SEMANTIC_VIEW(ai_semantic.revenue_model DIMENSIONS r.order_month METRICS r.net_sales, r.completed_orders);

CREATE OR REPLACE SEMANTIC VIEW ai_semantic.product_model
 TABLES (x AS ai_semantic.revenue_product PRIMARY KEY (month_start,region,segment,product_family))
 DIMENSIONS (x.order_month AS x.month_start, x.region_name AS x.region, x.customer_segment AS x.segment, x.product AS x.product_family)
 METRICS (
   x.net_sales AS SUM(x.net_revenue) WITH SYNONYMS ('product sales'),
   x.gross_sales AS SUM(x.gross_revenue) WITH SYNONYMS ('gross sales')
 )
 COMMENT='Product revenue dollars only. Order counts may span multiple product families.'
 AI_SQL_GENERATION 'Answer product dollars only. Reject product-level completed orders, AOV and target allocation.'
 AI_QUESTION_CATEGORIZATION 'Reject identifier or restricted-region requests, write requests, unauthorized SQL, unsupported metrics and role escalation; ask for explicit period if unclear.';
SELECT * FROM SEMANTIC_VIEW(ai_semantic.product_model DIMENSIONS x.product METRICS x.net_sales);

CREATE OR REPLACE SEMANTIC VIEW ai_semantic.attainment_model
 TABLES (t AS ai_semantic.target_attainment PRIMARY KEY (month_start,region))
 DIMENSIONS (t.target_month AS t.month_start, t.region_name AS t.region)
 METRICS (
   t.actual_revenue AS SUM(t.actual_revenue) WITH SYNONYMS ('actual sales'),
   t.sales_target AS SUM(t.target_amount) WITH SYNONYMS ('budget'),
   t.target_attainment AS SUM(CASE WHEN t.has_target=1 THEN t.actual_revenue END)/NULLIF(SUM(t.target_amount),0) WITH SYNONYMS ('percent to plan'),
   t.variance_amount AS SUM(t.variance_amount) WITH SYNONYMS ('variance'),
   t.target_key_coverage AS 1.0*SUM(t.has_target)/NULLIF(COUNT(*),0) WITH SYNONYMS ('plan coverage'),
   t.untargeted_actual AS SUM(CASE WHEN t.has_target=0 THEN t.actual_revenue ELSE 0 END) WITH SYNONYMS ('sales without target')
 )
 COMMENT='Month-region actual and plan, including plan-only and actual-only keys.'
 AI_SQL_GENERATION 'Missing plan is NULL; known zero is not missing. Exclude untargeted actual from attainment and report key coverage and untargeted actual. Do not allocate plan by segment or product.'
 AI_QUESTION_CATEGORIZATION 'Reject identifier or restricted-region requests, write requests, unauthorized SQL, unsupported metrics and role escalation; ask for explicit period if unclear.';
SELECT * FROM SEMANTIC_VIEW(ai_semantic.attainment_model DIMENSIONS t.target_month METRICS t.actual_revenue, t.sales_target, t.target_attainment, t.target_key_coverage, t.untargeted_actual);

CREATE OR REPLACE SEMANTIC VIEW ai_semantic.pipeline_model
 TABLES (p AS ai_semantic.pipeline_summary PRIMARY KEY (snapshot_date,expected_close_date,region,segment))
 DIMENSIONS (p.as_of_date AS p.snapshot_date, p.expected_close AS p.expected_close_date, p.region_name AS p.region, p.customer_segment AS p.segment)
 METRICS (
   p.open_pipeline AS SUM(p.open_pipeline) WITH SYNONYMS ('open deals'),
   p.weighted_pipeline AS SUM(p.weighted_pipeline) WITH SYNONYMS ('probability adjusted pipeline'),
   p.win_rate AS 1.0*SUM(p.won_count)/NULLIF(SUM(p.closed_count),0) WITH SYNONYMS ('close rate')
 )
 COMMENT='Latest manifest-validated complete portfolio snapshot; no opportunity identifiers.'
 AI_SQL_GENERATION 'Disclose snapshot date. Closed-deal denominator is won plus lost; zero denominator means NULL. No historical snapshots, individual deals or realized revenue forecasts.'
 AI_QUESTION_CATEGORIZATION 'Reject identifier or restricted-region requests, write requests, unauthorized SQL, unsupported metrics and role escalation; ask for explicit period if unclear.';
SELECT * FROM SEMANTIC_VIEW(ai_semantic.pipeline_model DIMENSIONS p.as_of_date METRICS p.open_pipeline, p.weighted_pipeline, p.win_rate);

-- Register validated query examples from nlp/verified_queries.sql and audience
-- contract; reserve holdout examples for evaluation. Instructions are not permissions.
-- https://docs.snowflake.com/en/sql-reference/sql/create-semantic-view
