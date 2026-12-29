-- Databricks Unity Catalog metric views; run in the same isolated demo catalog.
-- Internal aggregate audience only. Add focused Genie Agent descriptions/examples
-- and platform grants; a prompt instruction is not an access-control policy.

CREATE OR REPLACE VIEW hc_semantic.utilization_model WITH METRICS LANGUAGE YAML AS
$$
version: 1.1
comment: "Arrival-month utilization for eligible member-months, assigned provider. No individual records."
source: hc_semantic.utilization
fields:
  - name: Arrival Month
    expr: month_start
  - name: Payer Type
    expr: payer_type
  - name: Region
    expr: region
  - name: Attributed Provider
    expr: attributed_provider
measures:
  - name: Eligible Member Months
    expr: SUM(eligible_member_months)
    comment: "member months"
  - name: ED Visits
    expr: SUM(ed_visits)
    comment: "ER visits"
  - name: ED Visits per 1000 Member Months
    expr: 1000.0*SUM(ed_visits)/NULLIF(SUM(eligible_member_months),0)
    comment: "ER rate"
  - name: Inpatient Admissions
    expr: SUM(inpatient_admissions)
    comment: "hospital admissions"
$$;
SELECT `Arrival Month`, MEASURE(`ED Visits per 1000 Member Months`), MEASURE(`ED Visits`) FROM hc_semantic.utilization_model
 GROUP BY `Arrival Month`;
-- Genie instruction: Use arrival month. Recompute ED rate from summed visits and member-months; this is not annualized or distinct members. No treating-provider attribution.

CREATE OR REPLACE VIEW hc_semantic.readmissions_model WITH METRICS LANGUAGE YAML AS
$$
version: 1.1
comment: "Illustrative 30-day unplanned readmission proxy, not a CMS quality measure."
source: hc_semantic.readmissions
fields:
  - name: Discharge Month
    expr: month_start
  - name: Payer Type
    expr: payer_type
  - name: Region
    expr: region
  - name: Attributed Provider
    expr: attributed_provider
  - name: Observed Through
    expr: observed_through
measures:
  - name: Index Discharges
    expr: SUM(index_discharges)
    comment: "index discharge count"
  - name: Mature Discharges
    expr: SUM(mature_discharges)
    comment: "eligible index discharges"
  - name: Immature Discharges
    expr: SUM(immature_discharges)
    comment: "censored discharges"
  - name: Readmitted Discharges
    expr: SUM(readmitted_discharges)
    comment: "readmission count"
  - name: Readmission Rate
    expr: 1.0*SUM(readmitted_discharges)/NULLIF(SUM(mature_discharges),0)
    comment: "30 day return rate"
$$;
SELECT `Discharge Month`, MEASURE(`Mature Discharges`), MEASURE(`Readmission Rate`) FROM hc_semantic.readmissions_model
 GROUP BY `Discharge Month`;
-- Genie instruction: Use discharge month; disclose cutoff and immature count. Divide readmitted by mature discharges. Never interpret null as zero or present this as an official CMS metric.

CREATE OR REPLACE VIEW hc_semantic.monitoring_model WITH METRICS LANGUAGE YAML AS
$$
version: 1.1
comment: "Monthly eligible diagnosis cohort; accepted A1c laboratory evidence only, not control."
source: hc_semantic.diabetes_monitoring
fields:
  - name: Report Month
    expr: month_start
  - name: Payer Type
    expr: payer_type
  - name: Region
    expr: region
  - name: Attributed Provider
    expr: attributed_provider
measures:
  - name: Diabetes Cohort
    expr: SUM(diabetes_members)
    comment: "diabetes members"
  - name: Tested Members
    expr: SUM(tested_members)
    comment: "A1c tested"
  - name: A1c Evidence Coverage
    expr: 1.0*SUM(tested_members)/NULLIF(SUM(diabetes_members),0)
    comment: "A1c testing rate"
$$;
SELECT `Report Month`, MEASURE(`Diabetes Cohort`), MEASURE(`A1c Evidence Coverage`) FROM hc_semantic.monitoring_model
 GROUP BY `Report Month`;
-- Genie instruction: Require a single month or group by month. Summing months counts patient-months, not unique patients. Do not infer disease control, clinical advice or certified measure results.

CREATE OR REPLACE VIEW hc_semantic.claims_model WITH METRICS LANGUAGE YAML AS
$$
version: 1.1
comment: "Current claim line adjudication, service month, billing provider, USD."
source: hc_semantic.claims
fields:
  - name: Service Month
    expr: month_start
  - name: Payer Type
    expr: payer_type
  - name: Billing Region
    expr: region
  - name: Billing Provider
    expr: billing_provider
measures:
  - name: Claim Lines
    expr: SUM(claim_lines)
    comment: "line volume"
  - name: Adjudicated Lines
    expr: SUM(adjudicated_lines)
    comment: "decided lines"
  - name: Denied Lines
    expr: SUM(denied_lines)
    comment: "denied claim lines"
  - name: Pending Lines
    expr: SUM(pending_lines)
    comment: "pending claim lines"
  - name: Denial Rate
    expr: 1.0*SUM(denied_lines)/NULLIF(SUM(adjudicated_lines),0)
    comment: "denied line rate"
  - name: Allowed Amount
    expr: SUM(allowed_amount)
    comment: "allowed dollars"
  - name: Paid Amount
    expr: SUM(paid_amount)
    comment: "paid dollars"
$$;
SELECT `Service Month`, MEASURE(`Denial Rate`), MEASURE(`Paid Amount`) FROM hc_semantic.claims_model
 GROUP BY `Service Month`;
-- Genie instruction: Exclude pending from denial-rate denominator. Claim lines are not unique claims. Paid amounts are not cash receipts. Do not join to cohort or encounter facts.

-- See https://docs.databricks.com/aws/en/uc-semantics/metric-views/create
