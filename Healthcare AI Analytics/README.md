# Healthcare Intelligence & AI

SQL-first healthcare warehouse/lakehouse reference architecture for governed natural-language querying and executive reporting. Synthetic EHR, payer enrollment, laboratory and claims data; zero Python. Unlike the commercial AI-Ready Analytics project or the existing RCM example, this integrates clinical, operational and financial data while preserving independent grains.

## Highlights

- Enterprise identity crosswalk, versioned monthly eligibility, payer and assigned-provider attribution.
- Eligible-member utilization; cross-facility 30-day unplanned readmission proxy with right-censored cases excluded and reported.
- Scoped ICD-10-CM cohort and LOINC/percent HbA1c evidence normalization, including rejected evidence.
- Latest claim-line adjudication and denial/financial reconciliation.
- Four aggregate semantic subjects, SQL metric registry and restricted fixed-cell access.
- Native Snowflake/Cortex Analyst and Databricks/Genie metric definitions; Power BI/Tableau model specifications; natural-language training and holdout questions.

## Run the reference model

From this folder, use PostgreSQL 16 and an empty disposable database:

    export DATABASE_URL='postgresql://localhost/hc_demo'
    bash scripts/deploy.sh

Models, 30 quality rules, 45 metric assertions and five rollback mutation scenarios run transactionally. Run twice to test repeatability. Optional administrator role setup and assertions:

    psql "$DATABASE_URL" -X -v ON_ERROR_STOP=1 -f sql/04_governance/postgres_access.sql

Do not execute the synthetic reset in production. See ARCHITECTURE.md and platforms/deployment.md for grains, engine adaptations and permissions.

## Expected synthetic results

| Indicator | Expected |
|---|---:|
| Eligible member-months | 16 |
| ED visits / rate per 1,000 member-months | 7 / 437.5 |
| IP admissions | 11 |
| 30-day readmission proxy | 2 / 8 = 25% |
| Immature discharges excluded (cutoff 2026-04-15) | 1 |
| HbA1c test evidence Jan / Feb / Mar | 2/2 / 3/4 / 2/4 |
| Claim lines / adjudicated / denied / pending | 8 / 7 / 2 / 1 |
| Adjudicated-line denial rate | 28.5714% |
| Billed / allowed / paid | USD 5,800 / 3,600 / 3,050 |
| Released utilization cells | 4 |

These are illustrative operational indicators, NOT official CMS, HEDIS, risk-adjusted or certified quality measures. HbA1c evidence means testing, not disease control. No medical advice or real clinical finding.

## Review first

- sql/02_marts/fct_readmissions.sql: cross-facility follow-up, cohort and censoring.
- sql/01_staging/stg_clinical.sql: terminology and excluded evidence.
- sql/03_semantic/metric_registry.sql: 12 definitions, dimensions, time contracts and stewardship.
- sql/04_governance/postgres_access.sql: separated roles and privilege assertions.
- tests/adversarial.sql: transactional counterfactual and failure cases.
- nlp/benchmark_questions.csv: 26 questions with audience and expected response.

## Validation scope

The core executed twice using SQLite compatibility adaptations (flattened schema names, replace-view syntax and calendar intervals). Both suites returned no violations; all 15 canonical queries matched expected results; five equivalent mutation scenarios passed, then fixture totals were restored. Actual PostgreSQL validation uses the included deployment/CI path. Native cloud compilation, permissions and LLM answers require target workspace testing; no such live accuracy or compliance is claimed.
