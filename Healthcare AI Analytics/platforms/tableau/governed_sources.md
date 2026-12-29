# Tableau: governed clinical and financial data sources

Publish one certified source per subject on PostgreSQL, Snowflake or Databricks SQL: utilization, readmissions, diabetes_monitoring and claims in hc_semantic. Do not physically join facts with different cohort, date or provider attribution. If using a logical multi-fact model, validate a shared calendar and provider roles against the individual SQL subjects.

## Calculated fields

    // Utilization
    ED per 1000: IF SUM([eligible_member_months]) > 0 THEN
      1000 * SUM([ed_visits]) / SUM([eligible_member_months]) END
    Member Months: SUM([eligible_member_months])
    // Readmissions
    Readmission Proxy: IF SUM([mature_discharges]) > 0 THEN
      SUM([readmitted_discharges]) / SUM([mature_discharges]) END
    Immature Discharges: SUM([immature_discharges])
    Observed Through: MAX([observed_through])
    // Monitoring (month must be present; avoid misleading grand totals)
    A1c Evidence Coverage: IF COUNTD([month_start]) = 1 AND SUM([diabetes_members]) > 0 THEN
      SUM([tested_members]) / SUM([diabetes_members]) END
    // Claims
    Denial Rate: IF SUM([adjudicated_lines]) > 0 THEN
      SUM([denied_lines]) / SUM([adjudicated_lines]) END
    Paid Amount: SUM([paid_amount])

Use registry descriptions and date/provider roles; show monthly cohort size, readmission cutoff and censored counts.

In eligible Tableau use Agent with each certified subject and benchmark questions. Reconcile SQL, roles and filters before certification; do not assume native semantic metadata transfers.

Publish a separate restricted source from released_utilization alone. Enforce permissions for sources, live connections, exports and extracts; do not accidentally distribute unrestricted balances or individual-level records. The toy k=3 cell threshold is not sufficient for a real privacy-safe release.

This file is a model and calculation specification; it is not a packaged Tableau workbook or live Agent deployment.
Reference: https://help.tableau.com/current/online/en-us/web_author_einstein_faq.htm
