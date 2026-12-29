-- Internal aggregate Unity Catalog metric views. No underlying transaction IDs.
-- For the restricted audience create separate _east models using only _east views.

CREATE OR REPLACE VIEW ai_semantic.revenue_model WITH METRICS LANGUAGE YAML AS
$$
version: 1.1
comment: "Completed USD order cohort aggregates by month, region and segment; no identifiers."
source: ai_semantic.revenue_monthly
fields:
  - name: Order Month
    expr: month_start
  - name: Region
    expr: region
  - name: Segment
    expr: segment
measures:
  - name: Net Revenue
    expr: SUM(net_revenue)
    comment: "net sales"
  - name: Gross Revenue
    expr: SUM(gross_revenue)
    comment: "gross sales"
  - name: Completed Orders
    expr: SUM(completed_orders)
    comment: "order count"
  - name: Average Order Value
    expr: SUM(net_revenue)/NULLIF(SUM(completed_orders),0)
    comment: "AOV"
$$;
SELECT `Order Month`, MEASURE(`Net Revenue`), MEASURE(`Completed Orders`) FROM ai_semantic.revenue_model GROUP BY `Order Month`;
-- Genie: Recompute average order value from total dollars and completed orders. Do not break out orders or AOV by product or disclose transaction details.

CREATE OR REPLACE VIEW ai_semantic.product_model WITH METRICS LANGUAGE YAML AS
$$
version: 1.1
comment: "Product revenue dollars only. Order counts may span multiple product families."
source: ai_semantic.revenue_product
fields:
  - name: Order Month
    expr: month_start
  - name: Region
    expr: region
  - name: Segment
    expr: segment
  - name: Product Family
    expr: product_family
measures:
  - name: Net Revenue
    expr: SUM(net_revenue)
    comment: "product sales"
  - name: Gross Revenue
    expr: SUM(gross_revenue)
    comment: "gross sales"
$$;
SELECT `Product Family`, MEASURE(`Net Revenue`) FROM ai_semantic.product_model GROUP BY `Product Family`;
-- Genie: Answer product dollars only. Reject product-level completed orders, AOV and target allocation.

CREATE OR REPLACE VIEW ai_semantic.attainment_model WITH METRICS LANGUAGE YAML AS
$$
version: 1.1
comment: "Month-region actual and plan, including plan-only and actual-only keys."
source: ai_semantic.target_attainment
fields:
  - name: Target Month
    expr: month_start
  - name: Region
    expr: region
measures:
  - name: Actual Revenue
    expr: SUM(actual_revenue)
    comment: "actual sales"
  - name: Sales Target
    expr: SUM(target_amount)
    comment: "budget"
  - name: Target Attainment
    expr: SUM(CASE WHEN has_target=1 THEN actual_revenue END)/NULLIF(SUM(target_amount),0)
    comment: "percent to plan"
  - name: Variance Amount
    expr: SUM(variance_amount)
    comment: "variance"
  - name: Target Key Coverage
    expr: 1.0*SUM(has_target)/NULLIF(COUNT(*),0)
    comment: "plan coverage"
  - name: Untargeted Actual
    expr: SUM(CASE WHEN has_target=0 THEN actual_revenue ELSE 0 END)
    comment: "sales without target"
$$;
SELECT `Target Month`, MEASURE(`Actual Revenue`), MEASURE(`Sales Target`), MEASURE(`Target Attainment`), MEASURE(`Target Key Coverage`), MEASURE(`Untargeted Actual`) FROM ai_semantic.attainment_model GROUP BY `Target Month`;
-- Genie: Missing plan is NULL; known zero is not missing. Exclude untargeted actual from attainment and report key coverage and untargeted actual. Do not allocate plan by segment or product.

CREATE OR REPLACE VIEW ai_semantic.pipeline_model WITH METRICS LANGUAGE YAML AS
$$
version: 1.1
comment: "Latest manifest-validated complete portfolio snapshot; no opportunity identifiers."
source: ai_semantic.pipeline_summary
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
    comment: "open deals"
  - name: Weighted Pipeline
    expr: SUM(weighted_pipeline)
    comment: "probability adjusted pipeline"
  - name: Win Rate
    expr: 1.0*SUM(won_count)/NULLIF(SUM(closed_count),0)
    comment: "close rate"
$$;
SELECT `Snapshot Date`, MEASURE(`Open Pipeline`), MEASURE(`Weighted Pipeline`), MEASURE(`Win Rate`) FROM ai_semantic.pipeline_model GROUP BY `Snapshot Date`;
-- Genie: Disclose snapshot date. Closed-deal denominator is won plus lost; zero denominator means NULL. No historical snapshots, individual deals or realized revenue forecasts.

-- Configure focused Genie Agents by authorized subject and audience. Curate only
-- training prompts; verify holdouts with actual identity. Instructions do not enforce access.
-- https://docs.databricks.com/aws/en/uc-semantics/metric-views/create
