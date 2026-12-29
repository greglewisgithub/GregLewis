# Power BI: semantic model and Copilot

Connect using the supported Snowflake, Azure Databricks or Databricks SQL connector. Select Import or DirectQuery based on security, latency and refresh requirements. For the local PostgreSQL demo, use the PostgreSQL connector in Import mode.

Load the three SQL consumption views as separate tables: Revenue, TargetAttainment and Pipeline. Do not create fact-to-fact joins. Keep these three report subject areas separate unless an explicit conformed date or region dimension with one-to-many single-direction relationships is supplied. Target does not support product or segment. Pipeline date is a snapshot date, not order date.

## Explicit DAX measures

Define these measures on the indicated table. Hide the raw amount/flag fields from report authors after validation. Use currency formats and percentage formats, not text conversion. Set the aggregation of identifiers to Do not summarize.

    -- Revenue table
    Net Revenue = SUM(Revenue[net_revenue])
    Gross Revenue = SUM(Revenue[gross_revenue])
    Completed Orders = DISTINCTCOUNT(Revenue[order_id])
    Average Order Value = DIVIDE([Net Revenue], [Completed Orders])

    -- TargetAttainment table
    Actual Revenue = SUM(TargetAttainment[actual_revenue])
    Sales Target = SUM(TargetAttainment[target_amount])
    Actual with Target = CALCULATE([Actual Revenue], TargetAttainment[has_target] = 1)
    Target Attainment = DIVIDE([Actual with Target], [Sales Target])
    Variance = SUM(TargetAttainment[variance_amount])

    -- Pipeline table
    Open Pipeline = SUM(Pipeline[open_pipeline])
    Weighted Pipeline = SUM(Pipeline[weighted_pipeline])
    Win Rate = DIVIDE(SUM(Pipeline[won_count]), SUM(Pipeline[closed_count]))
    As Of Date = MAX(Pipeline[snapshot_date])

## AI setup and testing

1. Mark the three subject areas clearly, add measure/field descriptions from the SQL metric registry, and set currency/date formats. Add synonyms from the registry where supported.
2. Use Prep data for AI to select relevant fields, hide unneeded columns and enter instructions: "Revenue means net completed USD sales. Target is only at month-region grain; never attribute it to product. Always identify pipeline snapshot date. Ask if requested scope is unclear."
3. Build a revenue-by-month visual, target vs actual by region/month and latest pipeline card. Configure verified answers using the corresponding question phrases in nlp/benchmark_questions.csv; validate the visuals against the SQL results before approval.
4. Test with Copilot on a workspace with the necessary licensing and tenant configuration. Mark the semantic model approved only after reconciliation and security review.
5. For Import mode, enforce and test model RLS; do not assume warehouse user permissions propagate to consumers of a cached extract. For DirectQuery verify effective identity and connector-specific SSO behavior.

Expected fixture: January $1,180 net; February $1,365; total $2,545; target $4,000, 63.625% attainment; latest weighted pipeline $700.

This is a reproducible semantic model authoring specification, not an exported PBIX or a claim of a live Copilot deployment.

Official reference: https://learn.microsoft.com/en-us/power-bi/create-reports/copilot-prepare-data-ai
