-- Snowflake native semantic views: run after the shared SQL core in an isolated database.
-- Use a current database and warehouse; grant the AI analyst role only intended views.
-- Definitions preserve the business contract instead of requiring a custom LLM service.
CREATE OR REPLACE SEMANTIC VIEW ai_semantic.revenue_model
 TABLES (r AS ai_semantic.revenue PRIMARY KEY (order_id,line_id)
         COMMENT='Completed USD order lines; order ID is not line grain.')
 DIMENSIONS (
   r.order_month AS r.month_start COMMENT='Calendar month of order date.',
   r.region_name AS r.region,
   r.customer_segment AS r.segment,
   r.product AS r.product_family,
   r.order_key AS r.order_id COMMENT='Distinct order identifier; not a customer.'
 )
 METRICS (
   r.net_sales AS SUM(r.net_revenue) WITH SYNONYMS ('net revenue','realized sales'),
   r.gross_sales AS SUM(r.gross_revenue),
   r.completed_orders AS COUNT(DISTINCT r.order_id) WITH SYNONYMS ('order count'),
   r.average_order_value AS SUM(r.net_revenue)/NULLIF(COUNT(DISTINCT r.order_id),0)
       WITH SYNONYMS ('AOV','average basket')
 )
 COMMENT='Certified commercial revenue metrics. USD. No customer names.'
 AI_SQL_GENERATION 'Use order_month for time comparisons. Never count lines as orders or average aggregated AOV. Revenue means net sales unless gross sales is explicitly requested.'
 AI_QUESTION_CATEGORIZATION 'Questions about pipeline, target attainment, customer private information or other unavailable metrics are outside this view. Ask for a clarification if gross versus net is explicitly ambiguous.';

CREATE OR REPLACE SEMANTIC VIEW ai_semantic.attainment_model
 TABLES (t AS ai_semantic.target_attainment PRIMARY KEY (month_start,region))
 DIMENSIONS (t.target_month AS t.month_start, t.region_name AS t.region)
 METRICS (
   t.actual_revenue AS SUM(t.actual_revenue),
   t.sales_target AS SUM(t.target_amount) WITH SYNONYMS ('budget','revenue goal'),
   t.target_attainment AS SUM(CASE WHEN t.has_target=1 THEN t.actual_revenue END)
                          /NULLIF(SUM(t.target_amount),0)
       WITH SYNONYMS ('percent to plan','attainment'),
   t.variance_amount AS SUM(t.variance_amount)
 )
 COMMENT='Actual versus plan strictly at month-region grain. Ratios are recomputed at query grain.'
 AI_SQL_GENERATION 'Never join to order lines or segment/product dimensions. Actual-only keys are excluded from attainment; report missing targets. Do not average ratios.';

CREATE OR REPLACE SEMANTIC VIEW ai_semantic.pipeline_model
 TABLES (p AS ai_semantic.pipeline PRIMARY KEY (opportunity_id))
 DIMENSIONS (
   p.as_of_date AS p.snapshot_date,
   p.expected_close AS p.expected_close_date,
   p.region_name AS p.region, p.customer_segment AS p.segment, p.deal_stage AS p.stage
 )
 METRICS (
   p.open_pipeline AS SUM(p.open_pipeline),
   p.weighted_pipeline AS SUM(p.weighted_pipeline) WITH SYNONYMS ('probability adjusted pipeline'),
   p.win_rate AS SUM(p.won_count)/NULLIF(SUM(p.closed_count),0) WITH SYNONYMS ('close rate')
 )
 COMMENT='Latest full portfolio snapshot only; pipeline is not recognized revenue.'
 AI_SQL_GENERATION 'Win rate denominator is won plus lost opportunities, not all opportunities. Always disclose snapshot date. Historical pipeline requires a different approved source.';

-- Native smoke queries. Validate against tests/metric_reconciliation.sql.
SELECT * FROM SEMANTIC_VIEW(ai_semantic.revenue_model
    DIMENSIONS r.order_month METRICS r.net_sales, r.completed_orders);
SELECT * FROM SEMANTIC_VIEW(ai_semantic.attainment_model
    DIMENSIONS t.target_month METRICS t.actual_revenue, t.sales_target, t.target_attainment);
SELECT * FROM SEMANTIC_VIEW(ai_semantic.pipeline_model
    DIMENSIONS p.as_of_date METRICS p.open_pipeline, p.weighted_pipeline, p.win_rate);
-- In Snowsight Cortex Analyst / Semantic Studio, attach the corresponding model
-- and register the appropriate question/SQL examples from nlp/verified_queries.sql.
-- Verify in your target environment before marking examples verified. Do not grant raw schemas.
-- https://docs.snowflake.com/en/sql-reference/sql/create-semantic-view
