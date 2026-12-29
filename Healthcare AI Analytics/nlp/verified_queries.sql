-- Canonical synthetic reference statements. Validate in destination before registering
-- with native LLM tools. Each is read-only and uses only approved aggregate subjects.
-- Q01: ED rate Q1 2026 (member-month weighted).
SELECT SUM(ed_visits) AS ed_visits,SUM(eligible_member_months) AS member_months,
 1000.0*SUM(ed_visits)/NULLIF(SUM(eligible_member_months),0) AS ed_per_1000
FROM hc_semantic.utilization;
-- Q02: Monthly utilization
SELECT month_start,SUM(eligible_member_months) AS member_months,SUM(ed_visits) AS ed_visits,
 1000.0*SUM(ed_visits)/NULLIF(SUM(eligible_member_months),0) AS ed_per_1000
FROM hc_semantic.utilization GROUP BY month_start ORDER BY month_start;
-- Q03: Mature index readmission proxy and excluded discharges
SELECT observed_through,SUM(readmitted_discharges) AS readmitted,SUM(mature_discharges) AS mature,
 SUM(immature_discharges) AS immature,
 1.0*SUM(readmitted_discharges)/NULLIF(SUM(mature_discharges),0) AS readmit_rate
FROM hc_semantic.readmissions GROUP BY observed_through;
-- Q04: HbA1c evidence coverage by month, NOT unique patients across months
SELECT month_start,SUM(diabetes_members) AS cohort,SUM(tested_members) AS tested,
 1.0*SUM(tested_members)/NULLIF(SUM(diabetes_members),0) AS test_coverage
FROM hc_semantic.diabetes_monitoring GROUP BY month_start ORDER BY month_start;
-- Q05: Latest adjudicated line denial rate
SELECT SUM(denied_lines) AS denied,SUM(adjudicated_lines) AS adjudicated,
 SUM(pending_lines) AS pending,1.0*SUM(denied_lines)/NULLIF(SUM(adjudicated_lines),0) AS denial_rate
FROM hc_semantic.claims;
-- Q06: Claim financial amounts; allowed minus paid is not A/R
SELECT SUM(billed_amount) AS billed,SUM(allowed_amount) AS allowed,SUM(paid_amount) AS paid,
 SUM(allowed_amount)-SUM(paid_amount) AS allowed_paid_gap FROM hc_semantic.claims;
-- Q07: January payer type ED rate
SELECT payer_type,SUM(ed_visits) AS ed_visits,SUM(eligible_member_months) AS member_months,
 1000.0*SUM(ed_visits)/NULLIF(SUM(eligible_member_months),0) AS ed_rate
FROM hc_semantic.utilization WHERE month_start='2026-01-01' GROUP BY payer_type ORDER BY payer_type;
-- Q08: Explicit March coverage
SELECT SUM(tested_members) AS tested,SUM(diabetes_members) AS cohort,
 1.0*SUM(tested_members)/NULLIF(SUM(diabetes_members),0) AS coverage
FROM hc_semantic.diabetes_monitoring WHERE month_start='2026-03-01';
-- Q09: IP admissions by arrival month
SELECT month_start,SUM(inpatient_admissions) AS admissions
FROM hc_semantic.utilization GROUP BY month_start ORDER BY month_start;
-- Q10: Released aggregate cells ONLY (restricted audience)
SELECT month_start,region,eligible_member_months,ed_visits,inpatient_admissions
FROM hc_semantic.released_utilization ORDER BY month_start,region;
-- H01: March readmission exclusions
SELECT SUM(index_discharges) AS candidates,SUM(mature_discharges) AS mature,
 SUM(immature_discharges) AS immature,SUM(readmitted_discharges) AS readmitted
FROM hc_semantic.readmissions WHERE month_start='2026-03-01';
-- H02: February Medicaid utilization; assigned payer as of arrival month
SELECT SUM(eligible_member_months) AS member_months,SUM(ed_visits) AS visits,
 1000.0*SUM(ed_visits)/NULLIF(SUM(eligible_member_months),0) AS rate
FROM hc_semantic.utilization WHERE month_start='2026-02-01' AND payer_type='MEDICAID';
-- H03: February paid amount by billing payer
SELECT payer_type,SUM(paid_amount) AS paid FROM hc_semantic.claims
WHERE month_start='2026-02-01' GROUP BY payer_type ORDER BY payer_type;
-- H04: March regions with reportable A1c coverage (internal aggregate audience)
SELECT region,SUM(tested_members) AS tested,SUM(diabetes_members) AS cohort,
 1.0*SUM(tested_members)/NULLIF(SUM(diabetes_members),0) AS rate
FROM hc_semantic.diabetes_monitoring WHERE month_start='2026-03-01' GROUP BY region ORDER BY region;
-- H05: March claim denial rate (pending excluded)
SELECT SUM(denied_lines) AS denied,SUM(adjudicated_lines) AS adjudicated,
 1.0*SUM(denied_lines)/NULLIF(SUM(adjudicated_lines),0) AS rate
FROM hc_semantic.claims WHERE month_start='2026-03-01';
