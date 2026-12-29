-- Latest claim-line status, not first-pass status; never sum all versions.
CREATE OR REPLACE VIEW hc_silver.stg_claim_lines AS
WITH ranked AS (
 SELECT c.*,ROW_NUMBER() OVER (PARTITION BY claim_id,line_id ORDER BY source_version DESC) rn
 FROM hc_bronze.claim_line c
)
SELECT c.claim_id,c.line_id,x.person_key,c.service_date,c.payer_id,c.billing_provider_id,
 UPPER(TRIM(c.status)) status,c.billed_amount,c.allowed_amount,c.paid_amount
FROM ranked c LEFT JOIN hc_bronze.person_xwalk x
 ON x.source_system='PLAN' AND x.source_person_id=c.plan_member_id
WHERE rn=1;
