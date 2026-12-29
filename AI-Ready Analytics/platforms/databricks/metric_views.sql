-- Databricks SQL / Unity Catalog metric views. Run in the same demo catalog as the core.
-- Requires a SQL warehouse that supports metric views and appropriate Unity Catalog rights.
CREATE OR REPLACE VIEW ai_semantic.revenue_model WITH METRICS LANGUAGE YAML AS
$$
version: 1.1
comment: Completed USD order-line metrics. Use order date and recompute distinct orders.
source: ai_semantic.revenue
fields:
  - name: Order Month
    expr: month_start
    comment: Calendar month in which the order occurred.
  - name: Region
    expr: region
  - name: Segment
    expr: segment
  - name: Product Family
    expr: product_family
measures:
  - name: Net Revenue
    expr: SUM(net_revenue)
    comment: Gross less discounts and returns on completed lines.
  - name: Gross Revenue
    expr: SUM(gross_revenue)
  - name: Completed Orders
    expr: COUNT(DISTINCT order_id)
    comment: Distinct orders, not line count; non-additive across product.
  - name: Average Order Value
    expr: SUM(net_revenue) / NULLIF(COUNT(DISTINCT order_id), 0)
$$;

CREATE OR REPLACE VIEW ai_semantic.attainment_model WITH METRICS LANGUAGE YAML AS
$$
version: 1.1
comment: Month-region actual versus target. No product or segment attribution.
source: ai_semantic.target_attainment
fields:
  - name: Target Month
    expr: month_start
  - name: Region
    expr: region
measures:
  - name: Actual Revenue
    expr: SUM(actual_revenue)
  - name: Sales Target
    expr: SUM(target_amount)
  - name: Target Attainment
    expr: SUM(CASE WHEN has_target = 1 THEN actual_revenue END) / NULLIF(SUM(target_amount), 0)
  - name: Variance Amount
    expr: SUM(variance_amount)
$$;

CREATE OR REPLACE VIEW ai_semantic.pipeline_model WITH METRICS LANGUAGE YAML AS
$$
version: 1.1
comment: Latest common snapshot; open pipeline is not achieved revenue.
source: ai_semantic.pipeline
fields:
  - name: Snapshot Date
    expr: snapshot_date
  - name: Expected Close
    expr: expected_close_date
  - name: Region
    expr: region
  - name: Segment
    expr: segment
measures:
  - name: Open Pipeline
    expr: SUM(open_pipeline)
  - name: Weighted Pipeline
    expr: SUM(weighted_pipeline)
  - name: Win Rate
    expr: SUM(won_count) / NULLIF(SUM(closed_count), 0)
$$;

-- Native SQL smoke queries. Measure values must agree with canonical SQL.
SELECT `Order Month`, MEASURE(`Net Revenue`), MEASURE(`Completed Orders`)
FROM ai_semantic.revenue_model GROUP BY `Order Month`;
SELECT `Target Month`, MEASURE(`Actual Revenue`), MEASURE(`Sales Target`), MEASURE(`Target Attainment`)
FROM ai_semantic.attainment_model GROUP BY `Target Month`;
SELECT `Snapshot Date`, MEASURE(`Open Pipeline`), MEASURE(`Weighted Pipeline`), MEASURE(`Win Rate`)
FROM ai_semantic.pipeline_model GROUP BY `Snapshot Date`;

-- Create a focused Genie Agent on each metric view, use descriptions and register
-- corresponding native example statements (nlp/verified_queries.sql as reference).
-- Do not expose raw tables. Set clear ambiguity/out-of-domain behavior, run benchmark
-- questions, and verify restricted identities before sharing.
-- https://docs.databricks.com/aws/en/uc-semantics/metric-views/create
