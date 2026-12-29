-- Zero rows = pass. Explicit fixture expectations are independent of model calculations.
WITH checks AS (
 SELECT 'eligible_member_months' AS test,SUM(eligible_member_months)*1.0 AS observed,16.0 AS expected FROM hc_semantic.utilization
 UNION ALL SELECT 'january_members',SUM(eligible_member_months)*1.0,5 FROM hc_semantic.utilization WHERE month_start='2026-01-01'
 UNION ALL SELECT 'february_members',SUM(eligible_member_months)*1.0,6 FROM hc_semantic.utilization WHERE month_start='2026-02-01'
 UNION ALL SELECT 'march_members',SUM(eligible_member_months)*1.0,5 FROM hc_semantic.utilization WHERE month_start='2026-03-01'
 UNION ALL SELECT 'ed_visits',SUM(ed_visits)*1.0,7 FROM hc_semantic.utilization
 UNION ALL SELECT 'ed_rate_per_1000',1000.0*SUM(ed_visits)/NULLIF(SUM(eligible_member_months),0),437.5 FROM hc_semantic.utilization
 UNION ALL SELECT 'jan_ed_rate',1000.0*SUM(ed_visits)/NULLIF(SUM(eligible_member_months),0),600 FROM hc_semantic.utilization WHERE month_start='2026-01-01'
 UNION ALL SELECT 'ip_admissions',SUM(inpatient_admissions)*1.0,11 FROM hc_semantic.utilization
 UNION ALL SELECT 'nonenrolled_ed_not_counted',COUNT(*)*1.0,0 FROM hc_gold.fct_member_utilization WHERE person_key='P006' AND month_start='2026-01-01'
 UNION ALL SELECT 'member_month_attribution_change',COUNT(*)*1.0,1 FROM hc_gold.dim_member_month WHERE person_key='P002' AND month_start='2026-02-01' AND payer_id='PB' AND provider_id='PR2'
 UNION ALL SELECT 'readmission_index_discharges',SUM(index_discharges)*1.0,9 FROM hc_semantic.readmissions
 UNION ALL SELECT 'mature_discharges',SUM(mature_discharges)*1.0,8 FROM hc_semantic.readmissions
 UNION ALL SELECT 'immature_discharges',SUM(immature_discharges)*1.0,1 FROM hc_semantic.readmissions
 UNION ALL SELECT 'readmitted',SUM(readmitted_discharges)*1.0,2 FROM hc_semantic.readmissions
 UNION ALL SELECT 'readmission_rate',1.0*SUM(readmitted_discharges)/NULLIF(SUM(mature_discharges),0),0.25 FROM hc_semantic.readmissions
 UNION ALL SELECT 'day_30_inclusive',COUNT(*)*1.0,1 FROM hc_gold.fct_readmissions WHERE encounter_id='IP04' AND readmitted=1 AND mature=1
 UNION ALL SELECT 'cross_facility_return',COUNT(*)*1.0,1 FROM hc_gold.fct_readmissions WHERE encounter_id='IP01' AND readmitted=1
 UNION ALL SELECT 'same_day_not_readmission',COUNT(*)*1.0,1 FROM hc_gold.fct_readmissions WHERE encounter_id='IP06' AND readmitted=0
 UNION ALL SELECT 'planned_return_not_readmission',COUNT(*)*1.0,1 FROM hc_gold.fct_readmissions WHERE encounter_id='IP10' AND readmitted=0
 UNION ALL SELECT 'censored_even_observed_return',COUNT(*)*1.0,1 FROM hc_gold.fct_readmissions WHERE encounter_id='IP08' AND mature=0 AND readmitted IS NULL
 UNION ALL SELECT 'diabetes_jan',SUM(diabetes_members)*1.0,2 FROM hc_semantic.diabetes_monitoring WHERE month_start='2026-01-01'
 UNION ALL SELECT 'tested_jan',SUM(tested_members)*1.0,2 FROM hc_semantic.diabetes_monitoring WHERE month_start='2026-01-01'
 UNION ALL SELECT 'diabetes_feb',SUM(diabetes_members)*1.0,4 FROM hc_semantic.diabetes_monitoring WHERE month_start='2026-02-01'
 UNION ALL SELECT 'tested_feb',SUM(tested_members)*1.0,3 FROM hc_semantic.diabetes_monitoring WHERE month_start='2026-02-01'
 UNION ALL SELECT 'diabetes_mar',SUM(diabetes_members)*1.0,4 FROM hc_semantic.diabetes_monitoring WHERE month_start='2026-03-01'
 UNION ALL SELECT 'tested_mar',SUM(tested_members)*1.0,2 FROM hc_semantic.diabetes_monitoring WHERE month_start='2026-03-01'
 UNION ALL SELECT 'a1c_coverage_mar',1.0*SUM(tested_members)/NULLIF(SUM(diabetes_members),0),0.5 FROM hc_semantic.diabetes_monitoring WHERE month_start='2026-03-01'
 UNION ALL SELECT 'lab_latest_versions',COUNT(*)*1.0,7 FROM hc_silver.stg_labs
 UNION ALL SELECT 'accepted_labs',COUNT(*)*1.0,4 FROM hc_silver.stg_labs WHERE evidence_status='ACCEPTED'
 UNION ALL SELECT 'invalid_unit_quarantined',COUNT(*)*1.0,1 FROM hc_silver.stg_labs WHERE evidence_status='UNSUPPORTED_UNIT'
 UNION ALL SELECT 'unmapped_lab_quarantined',COUNT(*)*1.0,1 FROM hc_silver.stg_labs WHERE evidence_status='UNMAPPED_CODE'
 UNION ALL SELECT 'cancelled_lab_excluded',COUNT(*)*1.0,1 FROM hc_silver.stg_labs WHERE evidence_status='NOT_FINAL'
 UNION ALL SELECT 'claim_lines',SUM(claim_lines)*1.0,8 FROM hc_semantic.claims
 UNION ALL SELECT 'adjudicated_lines',SUM(adjudicated_lines)*1.0,7 FROM hc_semantic.claims
 UNION ALL SELECT 'pending_lines',SUM(pending_lines)*1.0,1 FROM hc_semantic.claims
 UNION ALL SELECT 'denied_lines',SUM(denied_lines)*1.0,2 FROM hc_semantic.claims
 UNION ALL SELECT 'denial_rate',1.0*SUM(denied_lines)/NULLIF(SUM(adjudicated_lines),0),2.0/7 FROM hc_semantic.claims
 UNION ALL SELECT 'billed',SUM(billed_amount),5800 FROM hc_semantic.claims
 UNION ALL SELECT 'allowed',SUM(allowed_amount),3600 FROM hc_semantic.claims
 UNION ALL SELECT 'paid',SUM(paid_amount),3050 FROM hc_semantic.claims
 UNION ALL SELECT 'latest_claim_revision',COUNT(*)*1.0,1 FROM hc_gold.fct_claim_lines WHERE claim_id='C01' AND line_id=1 AND allowed_amount=1100 AND paid_amount=900
 UNION ALL SELECT 'released_cell_count',COUNT(*)*1.0,4 FROM hc_semantic.released_utilization
 UNION ALL SELECT 'released_member_months',SUM(eligible_member_months)*1.0,12 FROM hc_semantic.released_utilization
 UNION ALL SELECT 'jan_south_cell_suppressed',COUNT(*)*1.0,0 FROM hc_semantic.released_utilization WHERE month_start='2026-01-01' AND region='SOUTH'
 UNION ALL SELECT 'registry_count',COUNT(*)*1.0,12 FROM hc_governance.metric_registry
)
SELECT test,observed,expected FROM checks WHERE observed IS NULL OR ABS(observed-expected)>0.00001;
