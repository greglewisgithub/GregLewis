# Warehouse and lakehouse deployment

The common core uses ANSI-style SQL with PostgreSQL as the reference engine. It includes versioned synthetic data, views and metric definitions. It does not require Python, dbt or an external LLM API. Execute only in a disposable demo database/catalog.

## PostgreSQL reference

Run scripts/deploy.sh with DATABASE_URL set and psql installed (see README). The shell driver wraps model deployment and SQL reconciliation in a transaction. Optional security SQL is separate because role creation requires extra privileges.

## Snowflake

1. Create an isolated database, warehouse and least-privilege build role. Select the database with USE DATABASE and a warehouse with USE WAREHOUSE.
2. Run sql/00_setup, sql/01_staging, sql/02_marts and sql/03_semantic in their documented dependency order. Use worksheets or Snowflake CLI; the two-part names refer to the current database. The common core is intended to be portable but validate statements against the account's supported feature set.
3. Run tests/data_quality.sql and tests/metric_reconciliation.sql; both must return zero rows.
4. Run platforms/snowflake/semantic_views.sql. Confirm metrics using the native SEMANTIC_VIEW smoke queries; the native semantic definitions are separate from the relational views used by BI connectors.
5. Set up Cortex Analyst with a narrowly scoped role. Add trusted example questions from nlp/benchmark_questions.csv with the corresponding validated SQL translated to the selected semantic view. Register only after actual result verification; see Snowflake's verified-query instructions.
6. Apply role grants and policy controls to the exposed data. Review whether row access/masking policies carry through each route; test using a restricted identity and check query history.

## Databricks SQL / Unity Catalog

1. Create an isolated Unity Catalog catalog and use it as current catalog. Create/assign a SQL warehouse that supports metric views. The two-part schema names resolve within the selected catalog.
2. Run the shared core in dependency order. Keep Bronze tables in Delta (append/versioned in production); Silver and Gold use SQL views in this demo. If the workspace requires explicit table format, append USING DELTA to each CREATE TABLE definition before its terminating semicolon. Use a string type compatible with the workspace if VARCHAR constraints are rejected.
3. Validate the zero-row quality and reconciliation tests. Enable enforced identity/access controls on the published objects; constraints in cloud engines may be informational, so tests remain essential.
4. Run platforms/databricks/metric_views.sql. Validate its native MEASURE queries.
5. Create focused Genie Agents with the appropriate metric views. Add column descriptions, trusted SQL examples and concise instructions from the registry. Run the holdout questions, including unsupported granularity and sensitive data requests.

## Production evolution

Replace seed writes with incremental ingestion and immutable source events. Replace the finite calendar with a maintained enterprise date dimension, migrate Type 1 customer attributes to effective-dated Type 2 where business history requires it, and validate source version uniqueness. Persist frequently queried Gold models as incremental tables where appropriate. Optimize Snowflake clustering or Delta layout only after examining workload and query profiles, not by copying PostgreSQL indexes. Keep native semantic model changes under review and reconcile with canonical SQL after every release.

Native objects and live AI experiences require platform accounts, feature availability and privileges. No live platform credentials are included; the scripts are authored reference implementations and must be compiled/tested in the destination environment.
