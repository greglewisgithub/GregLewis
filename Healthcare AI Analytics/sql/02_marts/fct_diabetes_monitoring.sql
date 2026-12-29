-- One eligible person-month. Illustrative process-monitoring cohort only:
-- recorded scoped ICD-10-CM diagnosis by month-end; accepted HbA1c lab in inclusive
-- trailing 90 calendar days (month_end minus 89 through month_end).
-- EXISTS avoids multiplying person-months by diagnoses or clinical observations.
CREATE OR REPLACE VIEW hc_gold.fct_diabetes_monitoring AS
WITH cohort AS (
 SELECT m.*,CASE WHEN EXISTS (
   SELECT 1 FROM hc_silver.stg_diagnoses d WHERE d.person_key=m.person_key
    AND d.demo_diabetes_flag=1 AND d.recorded_date<=m.month_end
 ) THEN 1 ELSE 0 END AS diabetes_member
 FROM hc_gold.dim_member_month m
 WHERE m.month_end<=(SELECT observed_through FROM hc_bronze.refresh_control)
)
SELECT c.person_key,c.month_start,c.payer_id,c.payer_type,c.provider_id,c.region,
 c.diabetes_member,
 CASE WHEN diabetes_member=1 AND EXISTS (
    SELECT 1 FROM hc_silver.stg_labs l WHERE l.person_key=c.person_key
     AND l.standard_code='4548-4' AND l.evidence_status='ACCEPTED'
     AND l.specimen_date BETWEEN CAST(c.month_end - INTERVAL '89 days' AS DATE) AND c.month_end
 ) THEN 1 ELSE 0 END AS tested_member
FROM cohort c;
