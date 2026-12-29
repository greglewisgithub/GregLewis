# Warehouse and lakehouse deployment

PostgreSQL 16 is the reference engine. Use a disposable demo database/catalog. The core is ANSI-style SQL; the seed resets dedicated synthetic tables. Run sql/00_setup through sql/03_semantic in scripts/deploy.sh dependency order. PostgreSQL deployment runs baseline and rolled-back mutation checks; optional role DDL requires administration.

## Snowflake

Select a demo database, warehouse and least-privilege build role. Run shared core DDL and zero-row quality/reconciliation tests. Compile snowflake/semantic_views.sql and reconcile native SEMANTIC_VIEW smoke outputs. Create a focused Cortex Analyst context per subject/audience, add confirmed training questions and translated SQL only after actual validation. No raw or transaction-detail sources.

## Databricks

Select an isolated Unity Catalog catalog. Run shared core, using Delta for Bronze (append USING DELTA if required and adapt VARCHAR definitions as needed). Run quality/reconciliation tests. Compile databricks/metric_views.sql, validate MEASURE queries, and curate focused Genie Agents using the stored business definitions, examples and audience contract.

## Audience isolation on both engines

Enterprise role may consume only revenue_monthly, revenue_product, target_attainment and pipeline_summary plus governance definitions. For a restricted role, duplicate each native definition with a distinct model name such as revenue_model_east and change its underlying source to revenue_monthly_east; similarly product_model_east -> revenue_product_east, attainment_model_east -> target_attainment_east, pipeline_model_east -> pipeline_summary_east. Copy metric definitions unchanged; scope instruction and agent context to East. Do not grant enterprise semantic objects or source views to the restricted role. Use native platform grants and row/masking policies where necessary; do not port PostgreSQL role DDL verbatim. Test effective allowed and denied identities, native semantic queries, logs, query budgets, cache and exports. BI authoring guides specify separate aggregate sources/models.

## Production extension

Use immutable versioned ingestion, actual complete-load manifests with validation and atomic publication, conformed dimensions and SCD2 when needed; replace fixture calendar and USD-only scope with governed enterprise policies. Monitor data freshness, rejected rows, snapshot completeness and target coverage. Attainment preserves missing versus zero; order counts roll up only across disjoint cohorts. Do not publish failed versions. Use native change/lineage catalogs and steward review. The demo requires a nonempty expected portfolio; a production empty-but-complete portfolio needs an explicit zero-snapshot contract and status display.

Native code and BI specifications still require platform accounts, compilation, role verification and live AI benchmark execution. No cloud deployment or LLM accuracy claimed.
