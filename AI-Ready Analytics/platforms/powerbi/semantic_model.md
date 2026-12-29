# Power BI: aggregate semantic model and Copilot

Use the supported Snowflake, Databricks or PostgreSQL connector. Load four separate approved aggregate views: Revenue = revenue_monthly, Product = revenue_product, Target = target_attainment, Pipeline = pipeline_summary. Never load order-line or opportunity detail, or physically join subject facts. Use validated conformed dimensions if a cross-subject report is required.

## DAX measures

    -- Revenue (non-product order cohorts)
    Net Revenue = SUM(Revenue[net_revenue])
    Gross Revenue = SUM(Revenue[gross_revenue])
    Completed Orders = SUM(Revenue[completed_orders])
    Average Order Value = DIVIDE([Net Revenue], [Completed Orders])
    -- Product (dollars only)
    Product Net Revenue = SUM(Product[net_revenue])
    -- Target
    Actual Revenue = SUM(Target[actual_revenue])
    Sales Target = SUM(Target[target_amount])
    Actual with Target = CALCULATE([Actual Revenue], Target[has_target] = 1)
    Target Attainment = DIVIDE([Actual with Target], [Sales Target])
    Target Key Coverage = DIVIDE(SUM(Target[has_target]), COUNTROWS(Target))
    Untargeted Actual = CALCULATE([Actual Revenue], Target[has_target] = 0)
    Variance = SUM(Target[variance_amount])
    -- Pipeline
    Open Pipeline = SUM(Pipeline[open_pipeline])
    Weighted Pipeline = SUM(Pipeline[weighted_pipeline])
    Win Rate = DIVIDE(SUM(Pipeline[won_count]), SUM(Pipeline[closed_count]))
    As Of Date = MAX(Pipeline[snapshot_date])

Use explicit measure formats and hide unneeded columns. Keep Product orders/AOV and Target product/segment unsupported. Explain missing plan versus zero, show target coverage and snapshot date. Do not treat BLANK ratios as zero.

## Enforced audience and Copilot preparation

Create a separate East semantic model loading ONLY corresponding *_east views, under the restricted warehouse identity. Do not load enterprise views into its cache or share the enterprise model with restricted users. Import mode needs tested workspace/model permissions and RLS where applicable; source permissions do not propagate through cached datasets. Test DirectQuery effective identity, sharing, Build/export rights and refresh credentials.

Use Prep data for AI, select approved fields, add registry definitions/synonyms and subject_contract policy 2.0 instructions. Register verified answers from training prompts after validating actual visuals. Test holdouts with enterprise and restricted identities, deny write/role-override requests, and compare totals before approval. No live Copilot deployment or exported PBIX claimed.

Expected total net $2,545; East only $1,485; plan $4,000; attainment 63.625%; latest complete weighted pipeline $700 (2026-02-28).
Reference: https://learn.microsoft.com/en-us/power-bi/create-reports/copilot-prepare-data-ai
