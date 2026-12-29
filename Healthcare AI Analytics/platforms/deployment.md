# Deploy to warehouse or lakehouse

Reference engine: PostgreSQL 16. Use a disposable database/catalog; seed resets dedicated synthetic tables. Run sql/00_setup through sql/03_semantic in scripts/deploy.sh order. Core SQL is largely portable; two date arithmetic expressions need engine-specific adaptation.

## Snowflake

Select a demo database and warehouse and least-privilege build role. If PostgreSQL interval syntax is not accepted, replace:
- CAST(i.discharge_date + INTERVAL '30 days' AS DATE) -> DATEADD(day,30,i.discharge_date)
- CAST(c.month_end - INTERVAL '89 days' AS DATE) -> DATEADD(day,-89,c.month_end)

Run tests/data_quality.sql and tests/metric_reconciliation.sql; zero rows expected. Compile snowflake/semantic_views.sql, compare native smoke results, then configure Cortex Analyst/Semantic Studio with focused subject views and validated training SQL.

## Databricks SQL

Select an isolated Unity Catalog catalog. Use Delta for source tables (append USING DELTA if required); adapt string definitions to workspace support. Replace date expressions with date_add(i.discharge_date,30) and date_sub(c.month_end,89). Run core and acceptance queries, compile databricks/metric_views.sql and reconcile MEASURE results. Configure focused Genie Agents with reviewed instructions and native example SQL. Production ingestion is append/versioned; persist curated tables incrementally as needed.

## Governance and BI

Use native grants, access policies, lineage and audit; do not port PostgreSQL role DDL verbatim. Give the restricted identity/model access only to released_utilization, not overlapping totals or internal subject views. Test denied identities, query result limits and BI exports; never send PHI to an unapproved service. Use Power BI and Tableau model specs; test source definitions and training/holdout prompts before release. Native DDL and BI authoring are reference implementations, not deployed cloud services or compliance claims.
