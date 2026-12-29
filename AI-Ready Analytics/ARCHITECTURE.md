# Design decisions and lineage

Bronze versioned CRM/ERP/finance + portfolio manifest -> Silver canonical source keys -> Gold facts and conformed dimensions -> private detail views -> governed aggregate subjects -> native Snowflake/Databricks models / BI -> grounded AI. PostgreSQL reference, deployable lakehouse layout.

| Subject | Declared grain | Rule |
|---|---|---|
| Revenue detail (private) | order + line | Completed USD only; latest revision |
| Revenue monthly | month, region, segment | Disjoint distinct order cohorts; SUM counts |
| Revenue product | month, region, segment, product | Dollars only; orders can span products |
| Target attainment | month, region | Aggregate actual BEFORE join to plan |
| Pipeline detail (private) | opportunity, snapshot | Latest manifest-validated complete date |
| Pipeline summary | snapshot, expected close date, region, segment | Summed open, weighted, won/closed counts |
| East variants | identical approved grain | Fixed East scope only |

Target-only and actual-only keys survive a union of keys. Missing target = NULL, known zero remains zero, denominator zero = NULL; disclose key coverage and untargeted sales. Win rate uses closed deals and is NULL if no closed deals. The fixture has a newer LOADING portfolio manifest that is deliberately excluded. A COMPLETE manifest mismatch fails the release gate. Source revision ties, orphan IDs, mixed order cohorts and unsupported currency/amounts fail validation rather than being silently published.

## Access and AI governance

Private detail objects retain transaction IDs for reconciliation; approved subjects have no customer, order, line or opportunity IDs. PostgreSQL ai_demo_reader is enterprise aggregate only; ai_east_reader sees four East sources and scoped subject contract. Separate contexts/caches/BI models prevent cross-region exposure; no role escalation or reconstructing withheld totals. Grants and actual impersonated checks enforce database access, not prompt text. Small commercial cohorts may still reveal facts; this is not anonymization. Review inherited/access rights, identity isolation, query limits, audits, exports and data owner approval in production.

Metric registry + audience/subject_contract policy 2.0 + canonical reference SQL, training and holdout prompts define source/grain/time/release rules. Every metric change requires baseline, mutation, role and actual platform AI revalidation. Do not claim a live LLM accuracy score without executing the native models. Source data is synthetic, Type 1 customer dimension and fixed USD/calendar. Use effective dating, currency controls, snapshot manifests and incremental materialization as appropriate for production.
