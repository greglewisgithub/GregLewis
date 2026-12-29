# AI-Ready Enterprise Analytics

A SQL-first reference implementation for transforming enterprise warehouse and lakehouse data into governed, natural-language-queryable analytical products. A fictitious enterprise combines CRM opportunities, ERP sales and financial targets. Zero Python; the business logic lives in SQL.

## Business questions

- What is net sales by month, region and product, and how does it compare to plan?
- How many orders did we actually complete, and what is average order value?
- What is open and weighted pipeline at the latest portfolio snapshot?
- Can the AI and BI interfaces produce the same answer, respect data grain and refuse unsupported requests?

## Architecture and operating model

Bronze (versioned raw sources) -> Silver (normalized and deduplicated) -> Gold (conformed dimensions and facts) -> semantic views and metric registry -> native AI / BI. The semantic views establish three focused subject areas: completed revenue, month-region target attainment and latest opportunity snapshot. No raw customer names enter the consumption layer. See ARCHITECTURE.md for grain, identity and lineage.

## Quick start: reference PostgreSQL

Create an empty disposable database, install PostgreSQL client tools, then from this folder run:

    export DATABASE_URL='postgresql://localhost/ai_demo'
    bash scripts/deploy.sh

This seeds synthetic data, builds all SQL layers and runs two acceptance suites transactionally. Run it twice to check rerun behavior. Do not use this fixture against a production database. Both SQL test files return zero rows if the model is valid. Optional PostgreSQL access-control examples are in sql/04_governance.

## Explore

- sql/00_setup: demo schemas and seeded CRM, ERP and financial sources.
- sql/01_staging and sql/02_marts: normalization, dimensions, facts and snapshots.
- sql/03_semantic: subject views and SQL metric registry.
- platforms: Snowflake native semantic views/Cortex Analyst, Databricks metric views/Genie, Power BI and Tableau implementations.
- nlp: canonical SQL, natural language training/holdout questions, answer and evaluation contract.
- tests: integrity, grain, financial reconciliation and expected fixture results.
- scripts and bitbucket-pipelines.yml: repeatable SQL deployment and CI example.

Start with sql/03_semantic/target_attainment.sql for grain-safe cross-domain reporting, sql/03_semantic/metric_registry.sql for shared definitions, and tests/metric_reconciliation.sql for verification. Then review nlp/benchmark_questions.csv.

## Expected fixture results

| KPI | Expected |
|---|---:|
| Gross completed revenue | USD 3,050 |
| Discounts / returns | USD 185 / 320 |
| Net revenue | USD 2,545 |
| Completed orders | 8 |
| Average order value | USD 318.125 |
| January / February net sales | USD 1,180 / 1,365 |
| Q1 sales target | USD 4,000 |
| Q1 target attainment | 63.625% |
| Open / weighted pipeline (2026-02-28) | USD 1,600 / 700 |
| Latest closed-deal win rate | 66.6667% |

March is a planned month with no observed revenue. This is a small deterministic fixture, not real business performance or a production forecast.

## Platform status

The relational contracts, SQL tests and synthetic data are the reference. The native warehouse semantic statements and BI authoring specifications are included, but their compilation and actual AI answer accuracy require appropriate cloud/workspace licenses and have not been asserted here. See platforms/deployment.md for integration steps, reconciliation and platform-specific security. The BI instructions are not exported workbooks or live configurations.

## Validation performed

The deterministic core was executed twice using an in-memory SQLite compatibility harness (schema qualifiers flattened, DATE casts represented as ISO strings, and replace-view syntax adapted). Both SQL suites returned zero violations on both runs; all 12 canonical reference queries matched expected fixture outputs. A deliberately duplicated target was detected by the grain tests. This is a portable logic check, not a PostgreSQL or native cloud execution report. The included PostgreSQL deployment and CI configuration provide the next validation step.
