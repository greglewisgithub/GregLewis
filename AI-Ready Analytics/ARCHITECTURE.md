# Design decisions and lineage

## Layers

| Layer | Warehouse | Lakehouse | Responsibility |
|---|---|---|---|
| Bronze | ai_bronze source tables | Delta raw tables | Retain source corrections and snapshots |
| Silver | ai_silver views | Cleansed SQL views/tables | Latest version, canonical keys, casing |
| Gold | ai_gold facts/dimensions | Curated Delta products | Stable grains, business rules |
| Semantic | ai_semantic views | SQL/metric views | Certified subject areas and aggregation |
| Governance | ai_governance registry | Unity Catalog metadata + contracts | Terms, sources, access, testing |

## Grain and lineage

- CRM customers -> stg_customers -> dim_customer; one current version per customer.
- ERP order lines -> stg_order_lines -> fct_order_line -> revenue; order_id + line_id. Distinct completed order count is non-additive by product. Gross, discounts and returns are recognized only for completed lines.
- Finance target -> stg_targets -> fct_sales_target -> target_attainment. Aggregate revenue independently to month + region BEFORE joining to target. Preserve plan-only and actual-only keys; do not invent product-level budget. Calculate attainment on target-covered keys with aggregate denominator, not average of row rates.
- CRM opportunity snapshot -> stg_opportunities -> fct_opportunity -> pipeline. Grain opportunity + snapshot date in Gold; semantic layer chooses the one latest portfolio cutoff. Historical analysis must explicitly use historical data. Win rate = won / closed; probability-weighted open pipeline is not sales.
- Registry -> platform-specific model field descriptions and definitions -> verified questions and tests. All consumers reconcile with the same SQL fixture; no native semantic metadata is assumed to automatically transfer between vendors.

## Security and operations

Sources are synthetic. Real production data requires data classification, least privilege and audit logging. Use the optional SQL access pattern as a starting point, then implement identity-aware roles/row policies/masking on each engine and BI model. Test both denied and granted identities, and enforce downstream extract permissions. The agent is not a security boundary.

The example uses Type 1 customer attributes, USD only, three fixed months, editable synthetic seed data and full portfolio snapshots. Real-world changes require data contracts, version ordering/tie controls, SCD2 where relevant, data freshness SLAs, source reconciliation, incremental materialization and enterprise calendar/currency policies. The certified KPI owner approves metric changes; engineering runs tests and verifies AI answers before release. No third-party client code or real business data is represented.
