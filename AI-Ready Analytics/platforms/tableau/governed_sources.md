# Tableau: certified aggregate sources and AI consumption

Publish separate SQL data sources for revenue_monthly, revenue_product, target_attainment and pipeline_summary. Connect via supported Snowflake, Databricks or PostgreSQL connectors. Do not physically join facts of different grain. Use the business glossary and validated logical relationships to shared dimensions where needed.

## Calculated fields

    // Revenue
    Net Revenue: SUM([net_revenue])
    Completed Orders: SUM([completed_orders])
    Average Order Value: IF SUM([completed_orders]) > 0 THEN
      SUM([net_revenue]) / SUM([completed_orders]) END
    // Product revenue only
    Product Net Revenue: SUM([net_revenue])
    // Target
    Target Attainment: IF SUM([target_amount]) <> 0 THEN
      SUM(IF [has_target] = 1 THEN [actual_revenue] END) / SUM([target_amount]) END
    Target Key Coverage: SUM([has_target]) / COUNT([region])
    Untargeted Actual: SUM(IF [has_target] = 0 THEN [actual_revenue] ELSE 0 END)
    // Pipeline
    Open Pipeline: SUM([open_pipeline])
    Weighted Pipeline: SUM([weighted_pipeline])
    Win Rate: IF SUM([closed_count]) > 0 THEN SUM([won_count]) / SUM([closed_count]) END
    Snapshot Date: MAX([snapshot_date])

No product order count/AOV or segment/product target allocation. Display target coverage, absent vs zero plan, and the latest complete pipeline cutoff. No transaction IDs. Use registry labels and unit formatting.

Publish distinct East sources using only *_east views with restricted identity; withhold enterprise sources and extracts, and test sharing and download permissions. In eligible Tableau Agent deployments configure the approved subjects and policy 2.0 from the subject contract. Validate training queries, independent holdouts, wrong-grain and unauthorized requests against SQL and actual roles. Do not assume the warehouse's native semantic metadata automatically transfers. This is an authoring specification, not packaged workbook or live Agent deployment.
Reference: https://help.tableau.com/current/online/en-us/web_author_einstein_faq.htm
