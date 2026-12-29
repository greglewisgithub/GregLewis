# Architecture and grain

Bronze (versioned sources) -> Silver (deduplication, identity and terminology) -> Gold (conformed cohort and private facts) -> Semantic (aggregate subjects) -> native platform metric adapters -> grounded AI/BI. Business definitions live in the SQL registry and reconciliation suite.

| Data product | Grain / time | Attribution |
|---|---|---|
| Crosswalk | Source system + local ID | Fictional enterprise key |
| Enrollment | Person + month, latest version | Assigned provider, payer of month |
| EHR encounters | Encounter, arrival/discharge | Treating facility; private |
| Utilization | Eligible person-month | Assignment at arrival month |
| Readmission proxy | Eligible unplanned index discharge, maturity | Assignment at discharge month |
| Monitoring | Eligible diagnosed person-month, test evidence | Assignment at report month |
| Claim lines | Claim + line latest status, service month | Claim payer, billing provider |
| Restricted utilization | Fixed month-region cells | Region only |

Only aggregate semantic subjects are exposed. Do not join different subject grains or equate treating, assigned and billing providers.

## Decisions and production extensions

- Crosswalk is supplied, not probabilistic matching. Production master patient indexes need stewardship, merge/split handling and exceptions. Version ties fail validation. Enrollment snapshots represent whole member-months; production partial coverage, retroactive edits and overlapping payers require explicit rules.
- Readmission proxy tracks cross-facility unplanned returns 1–30 days after discharge; same-day arrivals are not outcomes, planned stays excluded, immature indices excluded from denominator even if an early return has occurred. Does not consolidate transfers, prove continuous eligibility/cross-network capture, exclude death/hospice or risk-adjust. Not an official measure.
- Limited illustrative ICD-10-CM cohort and LOINC 4548-4 lab map (percent, FINAL). Wrong units and unmapped results stay private with rejection reason. Production needs versioned terminology/value sets and broader cohort definitions. Reference: https://loinc.org/4548-4. A1c evidence is not control; monthly cohorts cannot be summed as unique patients.
- Latest claim lines are not first-pass adjudication, remittance ledger or collectible AR. Zero denied/pending amounts are fixture conventions; handle real adjustments, reversals and partial payments separately.
- Synthetic/internal aggregate access and separate no-overlap restricted cube are patterns, not compliance certifications. Toy minimum cell 3 is not a real privacy threshold; require secondary suppression, linkage/differencing and disclosure review, IAM, audit and authorized processing before production. Never expose raw lab values or patient identifiers.
- Production: append immutable source events, materialize incrementally at declared grains, reconcile control totals, track cutoff/freshness/completeness and mapping exceptions. Govern catalog descriptions, lineage, ownership, policy versions and release tests. Verify permissions and data exports in each platform.
