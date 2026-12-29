-- Do not filter to enrolled members here: follow-up may cross payer/facility/month.
CREATE OR REPLACE VIEW hc_silver.stg_encounters AS
WITH ranked AS (
 SELECT e.*, ROW_NUMBER() OVER (PARTITION BY encounter_id ORDER BY source_version DESC) rn
 FROM hc_bronze.encounter e
)
SELECT e.encounter_id,x.person_key,e.arrival_date,e.discharge_date,
       UPPER(TRIM(e.encounter_class)) encounter_class,e.planned,e.encounter_provider_id
FROM ranked e LEFT JOIN hc_bronze.person_xwalk x
 ON x.source_system='EHR' AND x.source_person_id=e.ehr_patient_id
WHERE e.rn=1;
