# Tableau: certified SQL data sources and AI consumption

Connect to a Snowflake or Databricks SQL warehouse using Tableau's supported connector, or to the reference PostgreSQL database. Create three published data sources based on ai_semantic.revenue, ai_semantic.target_attainment and ai_semantic.pipeline. Set field names, descriptions, number formats and folder grouping from ai_governance.metric_registry. Do not physically join facts of different grain; if building a multi-fact model, use tested conformed dimensions and logical relationships.

## Calculated fields

Use these Tableau aggregations, not aggregates of row ratios. Tableau field names below assume the default SQL column names and can be renamed consistently.

    // Revenue source
    Net Revenue: SUM([net_revenue])
    Gross Revenue: SUM([gross_revenue])
    Completed Orders: COUNTD([order_id])
    Average Order Value: SUM([net_revenue]) / COUNTD([order_id])

    // Attainment source
    Sales Target: SUM([target_amount])
    Target Attainment: IF SUM([target_amount]) <> 0 THEN
      SUM(IF [has_target] = 1 THEN [actual_revenue] END) / SUM([target_amount])
    END
    Variance: SUM([variance_amount])

    // Pipeline source
    Open Pipeline: SUM([open_pipeline])
    Weighted Pipeline: SUM([weighted_pipeline])
    Win Rate: IF SUM([closed_count]) <> 0 THEN SUM([won_count]) / SUM([closed_count]) END
    Snapshot Date: MAX([snapshot_date])

## Publishing and AI setup

- In Revenue, create monthly net sales and segment/product drill-down; distinct order counts are recomputed at the view grain.
- In Attainment, chart actual versus target by month and region. Never bring product into this view; show missing-target keys separately and keep plan-only months present.
- In Pipeline, show the as-of date alongside weighted/open pipeline and win rate.
- Certify each published data source after a data owner validates definitions and totals. Avoid exposing raw customer names or unnecessary identifiers. Restrict publishing and downloadable data permissions; test extract access separately from live identity.
- In an eligible Tableau deployment, use Tableau Agent with each source and test the natural-language benchmark questions. The source model, descriptions and curated fields guide responses; do not assume Tableau automatically imports Snowflake or Databricks native semantic metadata.
- Compare Tableau totals with SQL. Do not certify a dashboard or generated answer when its aggregation, access scope or grain disagrees.

Expected January $1,180, February $1,365, $2,545 total, $4,000 plan, $700 weighted pipeline at 2026-02-28.

This is an implementation specification with actual calculated field definitions, not a packaged Tableau workbook or live Agent deployment.

Official references:
- https://help.tableau.com/current/pro/desktop/en-us/datasource_multitable_normalized.htm
- https://help.tableau.com/current/online/en-us/web_author_einstein_faq.htm
