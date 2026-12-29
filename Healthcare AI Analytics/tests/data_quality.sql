-- Returns zero violations. Explicit controls catch join fanout and broken source contracts.
SELECT 'duplicate_xwalk' AS failure,source_person_id AS record_key FROM hc_bronze.person_xwalk
 GROUP BY source_system,source_person_id HAVING COUNT(*)>1
UNION ALL SELECT 'multiple_aliases_in_fixture',person_key FROM hc_bronze.person_xwalk
 GROUP BY source_system,person_key HAVING COUNT(*)>1
UNION ALL SELECT 'duplicate_payer',payer_id FROM hc_bronze.payers GROUP BY payer_id HAVING COUNT(*)>1
UNION ALL SELECT 'duplicate_provider',provider_id FROM hc_bronze.providers GROUP BY provider_id HAVING COUNT(*)>1
UNION ALL SELECT 'duplicate_lab_map',local_code FROM hc_bronze.lab_code_map GROUP BY local_code HAVING COUNT(*)>1
UNION ALL SELECT 'duplicate_reporting_month',CAST(month_start AS VARCHAR(20))
 FROM hc_bronze.reporting_month GROUP BY month_start HAVING COUNT(*)>1
UNION ALL SELECT 'invalid_month_boundary',CAST(month_start AS VARCHAR(20)) FROM hc_bronze.reporting_month
 WHERE month_start>month_end OR month_end>=next_month_start
UNION ALL SELECT 'refresh_control_count','observed_through' WHERE (SELECT COUNT(*) FROM hc_bronze.refresh_control)<>1
UNION ALL SELECT 'duplicate_enrollment_version',plan_member_id FROM hc_bronze.enrollment
 GROUP BY plan_member_id,month_start,source_version HAVING COUNT(*)>1
UNION ALL SELECT 'duplicate_encounter_version',encounter_id FROM hc_bronze.encounter
 GROUP BY encounter_id,source_version HAVING COUNT(*)>1
UNION ALL SELECT 'duplicate_lab_version',result_id FROM hc_bronze.laboratory
 GROUP BY result_id,source_version HAVING COUNT(*)>1
UNION ALL SELECT 'duplicate_diagnosis',diagnosis_id FROM hc_bronze.diagnosis
 GROUP BY diagnosis_id HAVING COUNT(*)>1
UNION ALL SELECT 'duplicate_claim_version',claim_id FROM hc_bronze.claim_line
 GROUP BY claim_id,line_id,source_version HAVING COUNT(*)>1
UNION ALL SELECT 'enrollment_crosswalk',plan_member_id FROM hc_silver.stg_enrollment WHERE person_key IS NULL
UNION ALL SELECT 'encounter_crosswalk',encounter_id FROM hc_silver.stg_encounters WHERE person_key IS NULL
UNION ALL SELECT 'diagnosis_crosswalk',diagnosis_id FROM hc_silver.stg_diagnoses WHERE person_key IS NULL
UNION ALL SELECT 'lab_crosswalk',result_id FROM hc_silver.stg_labs WHERE person_key IS NULL
UNION ALL SELECT 'claim_crosswalk',claim_id FROM hc_silver.stg_claim_lines WHERE person_key IS NULL
UNION ALL SELECT 'invalid_enrollment',e.plan_member_id FROM hc_silver.stg_enrollment e
 LEFT JOIN hc_bronze.reporting_month m ON m.month_start=e.month_start
 LEFT JOIN hc_bronze.payers p ON p.payer_id=e.payer_id
 LEFT JOIN hc_bronze.providers v ON v.provider_id=e.provider_id
 WHERE m.month_start IS NULL OR p.payer_id IS NULL OR v.provider_id IS NULL OR e.eligible NOT IN (0,1)
UNION ALL SELECT 'invalid_encounter',e.encounter_id FROM hc_silver.stg_encounters e
 LEFT JOIN hc_bronze.providers p ON p.provider_id=e.encounter_provider_id
 WHERE p.provider_id IS NULL OR encounter_class NOT IN ('ED','IP') OR planned NOT IN (0,1)
  OR arrival_date>discharge_date OR arrival_date>(SELECT observed_through FROM hc_bronze.refresh_control)
  OR discharge_date>(SELECT observed_through FROM hc_bronze.refresh_control)
UNION ALL SELECT 'diagnosis_after_cutoff',diagnosis_id FROM hc_silver.stg_diagnoses
 WHERE recorded_date>(SELECT observed_through FROM hc_bronze.refresh_control)
UNION ALL SELECT 'lab_after_cutoff',result_id FROM hc_silver.stg_labs
 WHERE specimen_date>(SELECT observed_through FROM hc_bronze.refresh_control)
UNION ALL SELECT 'unexpected_lab_status',result_id FROM hc_silver.stg_labs
 WHERE UPPER(TRIM(result_status)) NOT IN ('FINAL','PRELIM','CANCELLED')
UNION ALL SELECT 'invalid_claim',c.claim_id FROM hc_silver.stg_claim_lines c
 LEFT JOIN hc_bronze.reporting_month m ON c.service_date>=m.month_start AND c.service_date<m.next_month_start
 LEFT JOIN hc_bronze.payers p ON p.payer_id=c.payer_id
 LEFT JOIN hc_bronze.providers v ON v.provider_id=c.billing_provider_id
 WHERE m.month_start IS NULL OR p.payer_id IS NULL OR v.provider_id IS NULL
 OR c.service_date>(SELECT observed_through FROM hc_bronze.refresh_control)
 OR status NOT IN ('PAID','DENIED','PENDING') OR billed_amount<0 OR allowed_amount<0 OR paid_amount<0
 OR allowed_amount>billed_amount OR paid_amount>allowed_amount
 OR (status IN ('DENIED','PENDING') AND (allowed_amount<>0 OR paid_amount<>0))
UNION ALL SELECT 'duplicate_member_month',person_key FROM hc_gold.dim_member_month
 GROUP BY person_key,month_start HAVING COUNT(*)>1
UNION ALL SELECT 'duplicate_readmission_index',encounter_id FROM hc_gold.fct_readmissions
 GROUP BY encounter_id HAVING COUNT(*)>1
UNION ALL SELECT 'duplicate_current_claim_line',claim_id FROM hc_gold.fct_claim_lines
 GROUP BY claim_id,line_id HAVING COUNT(*)>1
UNION ALL SELECT 'quality_numerator_exceeds_cohort',person_key FROM hc_gold.fct_diabetes_monitoring
 WHERE tested_member>diabetes_member
UNION ALL SELECT 'immature_outcome_not_null',encounter_id FROM hc_gold.fct_readmissions
 WHERE mature=0 AND readmitted IS NOT NULL
UNION ALL SELECT 'suppression_threshold_violation',region FROM hc_semantic.released_utilization
 WHERE eligible_member_months<3;
