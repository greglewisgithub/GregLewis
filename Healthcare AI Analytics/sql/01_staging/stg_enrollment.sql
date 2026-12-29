-- Monthly eligibility is an explicit snapshot, not prorated coverage days.
-- Source version ties are prohibited by tests. Identity mapping must be unique.
CREATE OR REPLACE VIEW hc_silver.stg_enrollment AS
WITH ranked AS (
 SELECT e.*, ROW_NUMBER() OVER (
  PARTITION BY plan_member_id,month_start ORDER BY source_version DESC
 ) rn FROM hc_bronze.enrollment e
)
SELECT x.person_key,e.plan_member_id,e.month_start,e.payer_id,e.provider_id,e.eligible,e.source_version
FROM ranked e
LEFT JOIN hc_bronze.person_xwalk x ON x.source_system='PLAN' AND x.source_person_id=e.plan_member_id
WHERE e.rn=1;
