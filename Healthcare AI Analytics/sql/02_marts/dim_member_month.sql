-- Conformed month-specific eligibility and attribution. Do not join on person alone.
-- The provider is the assigned provider, not necessarily the treating or billing provider.
CREATE OR REPLACE VIEW hc_gold.dim_member_month AS
SELECT e.person_key,e.month_start,m.month_end,m.next_month_start,e.payer_id,p.payer_type,
 e.provider_id,v.region
FROM hc_silver.stg_enrollment e
JOIN hc_bronze.reporting_month m ON m.month_start=e.month_start
JOIN hc_bronze.payers p ON p.payer_id=e.payer_id
JOIN hc_bronze.providers v ON v.provider_id=e.provider_id
WHERE e.eligible=1;
