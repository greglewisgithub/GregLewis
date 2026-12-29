-- Scoped terminology maps with explicit rejected evidence; never convert mmol/mol
-- as if it were percent. All non-final, unsupported-unit or unmapped results stay private.
CREATE OR REPLACE VIEW hc_silver.stg_diagnoses AS
SELECT d.diagnosis_id,x.person_key,d.recorded_date,UPPER(TRIM(d.code_system)) code_system,
 UPPER(TRIM(d.diagnosis_code)) diagnosis_code,
 CASE WHEN UPPER(TRIM(d.code_system))='ICD-10-CM'
       AND UPPER(TRIM(d.diagnosis_code)) IN ('E11.9','E11.65') THEN 1 ELSE 0 END AS demo_diabetes_flag
FROM hc_bronze.diagnosis d LEFT JOIN hc_bronze.person_xwalk x
 ON x.source_system='EHR' AND x.source_person_id=d.ehr_patient_id;

CREATE OR REPLACE VIEW hc_silver.stg_labs AS
WITH ranked AS (
 SELECT l.*,ROW_NUMBER() OVER (PARTITION BY result_id ORDER BY source_version DESC) rn
 FROM hc_bronze.laboratory l
), normalized AS (
 SELECT r.*,CASE WHEN UPPER(TRIM(result_unit)) IN ('PERCENT','%') THEN '%'
              ELSE LOWER(TRIM(result_unit)) END standardized_unit
 FROM ranked r WHERE rn=1
)
SELECT n.result_id,x.person_key,n.specimen_date,m.code_system,m.standard_code,n.standardized_unit,
 n.result_status,n.result_value,
 CASE WHEN m.standard_code IS NULL THEN 'UNMAPPED_CODE'
      WHEN n.standardized_unit<>m.required_unit THEN 'UNSUPPORTED_UNIT'
      WHEN UPPER(TRIM(n.result_status))<>'FINAL' THEN 'NOT_FINAL'
      WHEN n.result_value IS NULL THEN 'MISSING_RESULT'
      ELSE 'ACCEPTED' END AS evidence_status
FROM normalized n LEFT JOIN hc_bronze.lab_code_map m ON m.local_code=UPPER(TRIM(n.local_code))
LEFT JOIN hc_bronze.person_xwalk x ON x.source_system='EHR' AND x.source_person_id=n.ehr_patient_id;
