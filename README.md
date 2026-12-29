# Greg Lewis | Modern Analytics Leadership

<p align="left">
  <a href="https://www.postgresql.org/docs/" target="_blank"><img alt="PostgreSQL" src="https://img.shields.io/badge/PostgreSQL-Analytics%20Engineering-336791?logo=postgresql&logoColor=white"></a>
  <a href="https://docs.getdbt.com/docs/introduction" target="_blank"><img alt="ELT Design" src="https://img.shields.io/badge/ELT-Modular%20SQL-FF694B?logo=dbt&logoColor=white"></a>
  <a href="https://www.atlassian.com/software/bitbucket/pipelines" target="_blank"><img alt="Bitbucket Pipelines" src="https://img.shields.io/badge/CI%2FCD-Bitbucket%20Pipelines-0052CC?logo=bitbucket&logoColor=white"></a>
  <a href="https://www.tableau.com/" target="_blank"><img alt="Tableau Ready" src="https://img.shields.io/badge/BI-Tableau%20Ready-E97627?logo=tableau&logoColor=white"></a>
</p>

## From data to metrics that impact the bottom line.

This repository showcases how to approach analytics as a business leader, translating messy operational workflows into decision-grade data products, KPI frameworks, and deployment-ready SQL pipelines.

For businesses needing to step into the modern age of data, these examples reflect a rock-solid way to minimize noise and maximize change:

Strategic mindset:
- **Executive-minded analytics strategy** tied to business outcomes.
- **Hands-on analytics engineering** across staging, intermediate, fact, and metric layers.
- **Operational performance management** for revenue, service, and process improvement teams.
- **Data quality and deployment discipline** that supports scalable, trustworthy reporting.
- **Cross-functional thinking** across finance, operations, sales, and healthcare revenue cycle domains.

Mission critical deliverables:
- KPI architectures for executive dashboards.
- Funnel and pipeline analytics for go-to-market teams.
- Revenue cycle / denial / claims analytics for healthcare operators.
- SLA, workflow, and throughput measurement for operational teams.
- Production-ready SQL assets and repeatable deployment patterns.

---

## What is in here:

### 1) Revenue Cycle Management analytics
The `RCM` project models the healthcare claims lifecycle, denial categorization, and root-cause analysis needed to improve collections, reduce write-offs, and prioritize interventions. It includes:

- staging and intermediate transformations for claims, payments, and denials.
- fact tables for claims lifecycle and denial analytics.
- a prioritization query for identifying the highest-impact denial interventions.
- automated data-quality checks and deployment scripts for production execution.

**Representative assets:**
- [`RCM/fct_claims_lifecycle.sql`](./RCM/fct_claims_lifecycle.sql)
- [`RCM/fct_denial_analytics.sql`](./RCM/fct_denial_analytics.sql)
- [`RCM/denial_root_cause_priority.sql`](./RCM/denial_root_cause_priority.sql)
- [`RCM/data_quality_tests.sql`](./RCM/data_quality_tests.sql)

### 2) Sales Operations and pipeline performance analytics
The `Sales Ops` project demonstrates a clean analytics stack for pipeline visibility, conversion performance, rep productivity, and RFP execution. It includes:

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
- SQL tests and deployment automation for repeatable production rollouts.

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

## Leadership lens: what businesses should see here

This repository is intentionally structured to show more than technical competence. It reflects how I think about analytics leadership at scale:

### Business alignment first
Each data product is tied to a real operational question such as:
- Where is revenue leaking?
- Which workflows are slowing speed-to-close?
- Which teams are hitting SLA and throughput expectations?
- Which interventions will generate the biggest financial return?

### Metrics that drive action
These models go beyond descriptive reporting. They are designed to surface:
- performance flags,
- operational bottlenecks,
- conversion rates,
- recovery opportunities,
- capacity and productivity signals,
- and decision-ready aggregates for executive review.

### Repeatable operating model
A strong analytics function needs more than dashboards. This repo includes patterns for:
- standardized SQL layering,
- indexing and performance considerations,
- deployment scripting,
- test execution,
- and pipeline orchestration through Bitbucket Pipelines.

### Cross-functional credibility
The examples span domains that require partnering with stakeholders in:
- sales leadership,
- operations,
- finance,
- revenue cycle teams,
- and executive leadership.

That is the level where I add the most value: connecting strategy, process, analytics, and adoption.

---

## Core capabilities represented in this repo

| Capability | Evidence in repository |
|---|---|
| Analytics strategy | KPI marts and business-rule flags designed for operational decision-making |
| Analytics engineering | Modular SQL architecture across staging, intermediate, and mart layers |
| Revenue cycle analytics | Claims lifecycle, denial categorization, recovery analysis, and root-cause prioritization |
| Sales / GTM analytics | Funnel conversion, pipeline performance, rep productivity, and RFP operations |
| Finance operations analytics | Bookings-vs-forecast, quota attainment, ARR/MRR movement, revenue leakage, budget-vs-actual variance, and cash conversion timing |
| Data quality management | SQL-based data quality tests and monitoring inserts |
| Deployment discipline | Shell-based deployment scripts and Bitbucket pipeline definitions |
| Executive reporting readiness | Aggregations at daily, weekly, monthly, and quarterly grains |
| AI-ready semantic modeling | Governed SQL metric contracts, native Snowflake and Databricks semantics, BI integration and natural-language benchmarks |
| AI-ready healthcare intelligence | Time-aware eligibility, clinical terminology, readmission follow-up, aggregated clinical and claim analytics, audience permissions and adversarial validation |

---

## Repository map

```text
GregLewis/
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
│   ├── production deployment script
│   └── analysis query for denial intervention prioritization
├── Sales Ops/
│   ├── staging + intermediate + mart SQL for pipeline / RFP / productivity analytics
│   ├── tests for data quality and schema validation
│   ├── deployment automation
│   └── Bitbucket pipeline configuration
└── README.md
```

---

## How this helps businesses

If you are hiring for a senior analytics leader or engaging a consultant, this portfolio reflects the type of outcomes I help create:

### Can be built:
Create or scale an analytics function that:
- aligns roadmaps to business priorities,
- improves trust in KPI reporting,
- creates stronger visibility into operational performance,
- upgrades reporting from reactive to decision-driving,
- and establishes better partnership between analytics and the business.

### Can be delivered:
Implement:
- KPI framework design,
- data model redesign,
- SQL pipeline modernization,
- Tableau / BI-ready semantic layers,
- workflow and SLA analytics,
- revenue integrity and denial performance analytics,
- and operating reviews that connect data to action plans.

---

## Highlighted technologies and practices

- **SQL / PostgreSQL** for transformation and analytics modeling.
- **Layered ELT design** using staging, intermediate, and mart patterns.
- **Operational KPI modeling** for executive and manager-level scorecards.
- **CI/CD** with Bitbucket Pipelines.
- **Deployment scripting** with Bash.
- **BI-consumption readiness** for tools such as Power BI, Tableau, Looker, ThoughtSpot, QuickSights, Alteryx, and Informatica.

---

## A few strong examples to review first

If you only review a handful of files, start here:

1. **Healthcare claims lifecycle fact model**  
   [`RCM/fct_claims_lifecycle.sql`](./RCM/fct_claims_lifecycle.sql)
2. **Denial analytics fact model**  
   [`RCM/fct_denial_analytics.sql`](./RCM/fct_denial_analytics.sql)
3. **Denial intervention prioritization analysis**  
   [`RCM/denial_root_cause_priority.sql`](./RCM/denial_root_cause_priority.sql)
4. **Sales pipeline lifecycle fact model**  
   [`Sales Ops/sql/03_marts/fct_sales_pipeline_lifecycle.sql`](./Sales%20Ops/sql/03_marts/fct_sales_pipeline_lifecycle.sql)
5. **Daily Sales Ops KPI model**  
   [`Sales Ops/sql/03_marts/metrics_salesops_daily.sql`](./Sales%20Ops/sql/03_marts/metrics_salesops_daily.sql)
6. **Sales Ops deployment automation**  
   [`Sales Ops/scripts/deploy_salesops.sh`](./Sales%20Ops/scripts/deploy_salesops.sh)
7. **Finance Ops forecast lifecycle fact model**  
   [`Finance Ops/sql/03_marts/fct_revenue_forecast_lifecycle.sql`](./Finance%20Ops/sql/03_marts/fct_revenue_forecast_lifecycle.sql)
8. **Finance Ops monthly KPI model**  
   [`Finance Ops/sql/03_marts/metrics_financeops_monthly.sql`](./Finance%20Ops/sql/03_marts/metrics_financeops_monthly.sql)

---

## Final note

This is a portfolio repository, but it is also a statement about how to deliver powerful, high-impact simplicity from disparate and complex data sources:

> Build analytics that hold up under scrutiny, drive operations, and scale with growth.

These are metrics that operate comfortably in both the **boardroom conversation** and the **SQL details underneath it**.
