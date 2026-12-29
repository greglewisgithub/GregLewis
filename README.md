# Greg Lewis | Data, Analytics & AI Leadership

**Greg Lewis, MBA**  
Data & Analytics Leadership | Business Intelligence | Data Engineering | Enterprise AI  
[LinkedIn](https://www.linkedin.com/in/gregmlewis/)

<p align="left">
  <a href="https://www.postgresql.org/docs/" target="_blank"><img alt="PostgreSQL" src="https://img.shields.io/badge/PostgreSQL-Analytics%20Engineering-336791?logo=postgresql&logoColor=white"></a>
  <a href="https://docs.getdbt.com/docs/introduction" target="_blank"><img alt="ELT Design" src="https://img.shields.io/badge/ELT-Modular%20SQL-FF694B?logo=dbt&logoColor=white"></a>
  <a href="https://www.atlassian.com/software/bitbucket/pipelines" target="_blank"><img alt="Bitbucket Pipelines" src="https://img.shields.io/badge/CI%2FCD-Bitbucket%20Pipelines-0052CC?logo=bitbucket&logoColor=white"></a>
  <a href="https://www.tableau.com/" target="_blank"><img alt="Tableau Ready" src="https://img.shields.io/badge/BI-Tableau%20Ready-E97627?logo=tableau&logoColor=white"></a>
</p>

## From data to metrics that impact the bottom line.

I use analytics to help businesses understand where performance is falling short, why it is happening, and what they can do about it. The examples here cover KPI design, SQL data modeling, operational reporting and the preparation of data for AI-assisted analysis.

## Projects

### 1) Revenue Cycle Management analytics
The `RCM` project models the healthcare claims lifecycle, denial categorization, and root-cause analysis needed to improve collections, reduce write-offs, and prioritize interventions. It includes:

- staging and intermediate transformations for claims, payments, and denials.
- fact tables for claims lifecycle and denial analytics.
- a prioritization query for identifying the highest-impact denial interventions.
- automated data-quality checks and deployment scripts for repeatable execution.

**Representative assets:**
- [`RCM/fct_claims_lifecycle.sql`](./RCM/fct_claims_lifecycle.sql)
- [`RCM/fct_denial_analytics.sql`](./RCM/fct_denial_analytics.sql)
- [`RCM/denial_root_cause_priority.sql`](./RCM/denial_root_cause_priority.sql)
- [`RCM/data_quality_tests.sql`](./RCM/data_quality_tests.sql)

### 2) Sales Operations and pipeline performance analytics
The `Sales Ops` project demonstrates SQL models for pipeline visibility, conversion performance, rep productivity, and RFP execution. It includes:

- staging models for leads, opportunities, accounts, activities, quota, and RFPs.
- intermediate models for enriched pipeline, funnel conversion, rep productivity, and RFP lifecycle analysis.
- fact and aggregate metric tables at daily, weekly, monthly, and quarterly grains.
- CI/CD and deployment automation for a repeatable analytics workflow.

**Representative assets:**
- [`Sales Ops/sql/03_marts/fct_sales_pipeline_lifecycle.sql`](./Sales%20Ops/sql/03_marts/fct_sales_pipeline_lifecycle.sql)
- [`Sales Ops/sql/03_marts/fct_rfp_operations.sql`](./Sales%20Ops/sql/03_marts/fct_rfp_operations.sql)
- [`Sales Ops/sql/03_marts/metrics_salesops_daily.sql`](./Sales%20Ops/sql/03_marts/metrics_salesops_daily.sql)
- [`Sales Ops/scripts/deploy_salesops.sh`](./Sales%20Ops/scripts/deploy_salesops.sh)

### 3) Finance Operations and revenue forecasting analytics
The `Finance Ops` project bridges pipeline planning to realized outcomes through forecast lifecycle analytics, quota attainment, ARR/MRR movement, revenue leakage monitoring, budget-versus-actual analysis, and cash conversion timing. It includes:

- staging models for bookings, forecast snapshots, quota, budget, and actual financials.
- intermediate models for forecast blending, bookings-to-quota reconciliation, ARR/MRR movement, revenue leakage, and cash conversion analysis.
- fact and aggregate metric tables at monthly and quarterly grains for executive operating reviews, including forecast accuracy by segment/rep/region.
- SQL tests and deployment automation for repeatable deployments.

**Representative assets:**
- [`Finance Ops/sql/03_marts/fct_revenue_forecast_lifecycle.sql`](./Finance%20Ops/sql/03_marts/fct_revenue_forecast_lifecycle.sql)
- [`Finance Ops/sql/03_marts/fct_bookings_attainment.sql`](./Finance%20Ops/sql/03_marts/fct_bookings_attainment.sql)
- [`Finance Ops/sql/03_marts/fct_budget_actual_variance.sql`](./Finance%20Ops/sql/03_marts/fct_budget_actual_variance.sql)
- [`Finance Ops/sql/03_marts/fct_arr_mrr_movement.sql`](./Finance%20Ops/sql/03_marts/fct_arr_mrr_movement.sql)
- [`Finance Ops/sql/03_marts/fct_revenue_leakage.sql`](./Finance%20Ops/sql/03_marts/fct_revenue_leakage.sql)
- [`Finance Ops/sql/03_marts/metrics_financeops_monthly.sql`](./Finance%20Ops/sql/03_marts/metrics_financeops_monthly.sql)
- [`Finance Ops/scripts/deploy_financeops.sh`](./Finance%20Ops/scripts/deploy_financeops.sh)

### 4) AI-ready enterprise analytics and semantic modeling
The [`AI-Ready Analytics`](./AI-Ready%20Analytics/) project demonstrates SQL-first preparation of warehouse and lakehouse data for governed AI and natural-language business reporting. It includes layered synthetic CRM, ERP and finance models; grain-safe aggregate revenue, product, target and manifest-validated pipeline subjects; a metric registry and audience-specific source contract; native Snowflake and Databricks semantic definitions; and Power BI/Tableau authoring specifications. Separate enterprise and East-only access roles, rollback adversarial testing, natural-language holdout questions and PostgreSQL CI demonstrate how to validate AI-driven reporting and permissions before release.

**Representative assets:**
- [Grain-safe actual vs target semantic view](./AI-Ready%20Analytics/sql/03_semantic/target_attainment.sql)
- [Business metric registry](./AI-Ready%20Analytics/sql/03_semantic/metric_registry.sql)
- [Snowflake semantic views](./AI-Ready%20Analytics/platforms/snowflake/semantic_views.sql)
- [Databricks metric views](./AI-Ready%20Analytics/platforms/databricks/metric_views.sql)
- [Natural-language evaluation questions](./AI-Ready%20Analytics/nlp/benchmark_questions.csv)
- [SQL metric reconciliation tests](./AI-Ready%20Analytics/tests/metric_reconciliation.sql)
- [Least-privilege audience roles](./AI-Ready%20Analytics/sql/04_governance/postgres_access.sql)
- [Adversarial SQL mutation tests](./AI-Ready%20Analytics/tests/adversarial.sql)

### 5) Healthcare intelligence and AI-ready clinical analytics
The [`Healthcare AI Analytics`](./Healthcare%20AI%20Analytics/) project integrates synthetic EHR, payer eligibility, clinical observations and claim-line data into governed SQL semantic products. It demonstrates source identity reconciliation, time-specific payer/provider attribution, utilization, an illustrative 30-day readmission proxy, HbA1c test evidence, and financial claim analytics. Aggregate-only data products, separated access roles, native Snowflake/Databricks metric definitions, Power BI/Tableau authoring recipes and natural-language evaluation questions support trusted AI-enabled reporting.

**Representative assets:**
- [Cross-facility readmission cohort and censoring](./Healthcare%20AI%20Analytics/sql/02_marts/fct_readmissions.sql)
- [Clinical terminology and lab evidence](./Healthcare%20AI%20Analytics/sql/01_staging/stg_clinical.sql)
- [Governed healthcare metric registry](./Healthcare%20AI%20Analytics/sql/03_semantic/metric_registry.sql)
- [Audience access-control SQL](./Healthcare%20AI%20Analytics/sql/04_governance/postgres_access.sql)
- [Native Snowflake semantic views](./Healthcare%20AI%20Analytics/platforms/snowflake/semantic_views.sql)
- [Databricks metric views](./Healthcare%20AI%20Analytics/platforms/databricks/metric_views.sql)
- [SQL adversarial tests and rollback](./Healthcare%20AI%20Analytics/tests/adversarial.sql)
- [Natural-language benchmarks](./Healthcare%20AI%20Analytics/nlp/benchmark_questions.csv)

This is a synthetic reference implementation, not an official CMS/HEDIS measure calculation or production PHI/AI deployment.

---

## My approach to analytics

I start with the business question, then work backward to the data. Before building a dashboard or giving an AI tool access to a warehouse, I want to know how the metrics are defined, whether the underlying data reconciles, and who should be able to see it.

That applies whether the problem is revenue leakage, forecast accuracy, sales conversion or healthcare utilization. I also care about what happens after delivery: who owns the metrics, how changes are tested, and whether the business actually uses the reporting.

## Technical capabilities

| Area | Examples in this repository |
|---|---|
| Analytics engineering | SQL, PostgreSQL, layered ELT, fact tables, indexing and aggregation |
| Business intelligence | KPI definitions, executive scorecards, Tableau and Power BI authoring specifications |
| Warehouse and lakehouse semantics | Snowflake semantic views, Databricks metric views, metric registries and grain-safe SQL |
| Natural-language reporting | Natural-language-to-SQL evaluation questions and reference calculations |
| AI governance and security | Least-privilege roles, audience-specific data access, aggregate-only healthcare reporting |
| Data quality | Schema checks, metric reconciliation, edge cases and adversarial SQL tests |
| Deployment | GitHub Actions, Bitbucket Pipelines and Bash |

## Testing and deployment

[![RCM SQL tests](https://github.com/greglewisgithub/GregLewis/actions/workflows/rcm-sql.yml/badge.svg?branch=main)](https://github.com/greglewisgithub/GregLewis/actions/workflows/rcm-sql.yml)
[![Sales Ops SQL tests](https://github.com/greglewisgithub/GregLewis/actions/workflows/sales-ops-sql.yml/badge.svg?branch=main)](https://github.com/greglewisgithub/GregLewis/actions/workflows/sales-ops-sql.yml)
[![Finance Ops SQL tests](https://github.com/greglewisgithub/GregLewis/actions/workflows/finance-ops-sql.yml/badge.svg?branch=main)](https://github.com/greglewisgithub/GregLewis/actions/workflows/finance-ops-sql.yml)
[![Enterprise AI SQL tests](https://github.com/greglewisgithub/GregLewis/actions/workflows/enterprise-ai-sql.yml/badge.svg?branch=main)](https://github.com/greglewisgithub/GregLewis/actions/workflows/enterprise-ai-sql.yml)
[![Healthcare AI SQL tests](https://github.com/greglewisgithub/GregLewis/actions/workflows/healthcare-ai-sql.yml/badge.svg?branch=main)](https://github.com/greglewisgithub/GregLewis/actions/workflows/healthcare-ai-sql.yml)

Each of the five projects includes automated PostgreSQL testing through GitHub Actions. The tests use synthetic data to check SQL execution, data quality, metric calculations and repeat deployments. The AI projects also test access controls and governance rules.

The PostgreSQL implementations are tested in CI. Snowflake and Databricks definitions and Power BI/Tableau specifications are included as platform-specific examples; they have not been validated in live platform environments. The natural-language benchmarks provide a basis for evaluating AI-generated queries, not evidence of a completed live LLM evaluation.

---

## Repository map

```text
GregLewis/
├── .github/workflows/ (automated SQL tests)
├── AI-Ready Analytics/
│   ├── warehouse/lakehouse SQL layers and governed semantic views
│   ├── native platform models and BI integration specifications
│   └── natural-language query benchmarks, governance and SQL tests
├── Finance Ops/
│   ├── staging + intermediate + mart SQL for forecast / quota / budget / actuals
│   ├── data quality and schema tests
│   ├── deployment automation
│   └── Bitbucket pipeline configuration
├── Healthcare AI Analytics/
│   ├── synthetic EHR, payer and claim SQL models
│   ├── clinical/financial semantic products and access patterns
│   └── native AI/BI adapters, reconciliation and mutation tests
├── RCM/
│   ├── staging + intermediate + mart SQL for claims / denials / payments
│   ├── data quality tests
│   ├── deployment script
│   └── analysis query for denial intervention prioritization
├── Sales Ops/
│   ├── staging + intermediate + mart SQL for pipeline / RFP / productivity analytics
│   ├── tests for data quality and schema validation
│   ├── deployment automation
│   └── Bitbucket pipeline configuration
└── README.md
```

---

## Where to start

If you only have time to review a few files, these are the ones I would suggest.

| Example | What it covers |
|---|---|
| [Enterprise metric registry](./AI-Ready%20Analytics/sql/03_semantic/metric_registry.sql) | Consistent business metric definitions |
| [Snowflake semantic views](./AI-Ready%20Analytics/platforms/snowflake/semantic_views.sql) | Warehouse semantic modeling |
| [Databricks metric views](./AI-Ready%20Analytics/platforms/databricks/metric_views.sql) | Lakehouse semantic modeling |
| [Natural-language benchmarks](./AI-Ready%20Analytics/nlp/benchmark_questions.csv) | Evaluation of natural-language reporting |
| [PostgreSQL access controls](./AI-Ready%20Analytics/sql/04_governance/postgres_access.sql) | Role-based security |
| [Healthcare readmission model](./Healthcare%20AI%20Analytics/sql/02_marts/fct_readmissions.sql) | Clinical cohort logic and follow-up |
| [Finance forecast lifecycle](./Finance%20Ops/sql/03_marts/fct_revenue_forecast_lifecycle.sql) | Financial forecasting |
| [Denial root-cause analysis](./RCM/denial_root_cause_priority.sql) | Prioritizing operational interventions |

I've spent much of my career working between business leaders and technical teams. I am equally comfortable discussing financial performance with executives and working through the SQL behind the numbers. These projects reflect that combination.
