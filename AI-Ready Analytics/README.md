# AI-Ready Enterprise Analytics

SQL-first warehouse/lakehouse preparation for governed natural-language analytics. Fictional CRM opportunities, ERP sales and finance targets. Zero Python. Policy 2.0 adds aggregate-only AI access, explicit regional scope, manifest-backed pipeline readiness and adversarial validation while preserving baseline commercial KPIs.

## Business questions and data products

- Revenue by month, region and segment, completed orders and weighted average order value.
- Product sales mix (dollars only; order counts and AOV are not supported across product families).
- Actual versus target at month-region grain, including missing and zero plans, plan-only periods, target-key coverage and untargeted actuals.
- Open/weighted pipeline and closed-deal win rate at the latest validated complete portfolio snapshot.

Bronze -> Silver -> Gold -> private reconciliation detail -> four approved aggregate semantic views -> native AI/BI. Separate East-only views contain no transaction identifiers and are the only sources for the restricted role. See ARCHITECTURE.md and sql/03_semantic/metric_registry.sql (12 metrics; eight subject/audience contracts).

## PostgreSQL reference

Use an empty disposable database, PostgreSQL 16 client/server and:

    export DATABASE_URL='postgresql://localhost/ai_demo'
    bash scripts/deploy.sh

Deployment and 33 data-quality rules, 46 metric assertions, and 10 rollback mutation scenarios execute transactionally. Run twice to check repeatability. Optional administrator-run hardening (only in the isolated database):

    psql "$DATABASE_URL" -X -v ON_ERROR_STOP=1 -f sql/04_governance/postgres_access.sql

ai_demo_reader now grants enterprise aggregates only, not private revenue/pipeline details. ai_east_reader sees East views and scoped contract; it cannot inherit enterprise access. The script revokes PUBLIC and prior project grants, applies regional security barriers and checks effective rights. Provision actual login identities separately.

## Expected fixture results

| KPI | Expected |
|---|---:|
| Gross completed revenue | USD 3,050 |
| Discounts / returns | USD 185 / 320 |
| Net revenue | USD 2,545 |
| Completed orders / average order value | 8 / USD 318.125 |
| January / February net sales | USD 1,180 / 1,365 |
| Q1 target / attainment | USD 4,000 / 63.625% |
| Target-key coverage / untargeted actual | 100% / USD 0 |
| Open / weighted pipeline (2026-02-28) | USD 1,600 / 700 |
| Latest closed-deal win rate | 66.6667% |
| Authorized East revenue / order count / weighted pipeline | USD 1,485 / 4 / USD 400 |

March is planned but has no observed sales. A newer March 1 pipeline extract is LOADING and excluded; false completion must fail. This synthetic fixture is not performance or a forecast.

## Review first

- sql/03_semantic/revenue.sql: private detail versus safe subject aggregates.
- sql/03_semantic/target_attainment.sql: grain-safe plan comparison.
- sql/03_semantic/pipeline.sql: validated snapshot manifest.
- sql/04_governance/postgres_access.sql: enterprise/East least-privilege grants.
- tests/adversarial.sql: duplicate, orphan, currency/amount, grain, partial snapshot, missing/zero target and revised order scenarios.
- nlp/benchmark_questions.csv: 30 authorisation-aware natural language examples (10 training, 20 holdout); 18 canonical SQL queries and grounded answer contract.
- platforms: native Snowflake Cortex Analyst and Databricks Genie metric definitions, Power BI/Tableau authoring and release guidance.

## Validation

Local adapted SQLite execution passed twice: zero baseline violations, 18 expected canonical outputs, 10 equivalent rollback mutation checks and restoration. [PostgreSQL 16 GitHub Actions validation passed](https://github.com/greglewisgithub/GregLewis/actions/runs/52431731105): repeat deployments, baseline and rollback mutation tests, reapplicable permission grants, actual authorized and denied queries, restricted login escalation denial, and canonical SQL under each audience login. Native cloud compilation and live LLM/BI accuracy still require actual platform workspaces. No production credentials, client data or live AI deployment included.
