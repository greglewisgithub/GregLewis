-- Grain: current claim ID + line ID, amounts USD. Fiscal attribution is billed
-- provider and claim payer at service month, independent of enrollment attribution.
-- No assumptions about first-pass denials, cash receipts, AR or patient liability.
CREATE OR REPLACE VIEW hc_gold.fct_claim_lines AS
SELECT c.claim_id,c.line_id,c.person_key,m.month_start,c.payer_id,p.payer_type,
 c.billing_provider_id AS provider_id,v.region,c.status,c.billed_amount,c.allowed_amount,c.paid_amount,
 CASE WHEN c.status IN ('PAID','DENIED') THEN 1 ELSE 0 END adjudicated_line,
 CASE WHEN c.status='DENIED' THEN 1 ELSE 0 END denied_line,
 CASE WHEN c.status='PENDING' THEN 1 ELSE 0 END pending_line
FROM hc_silver.stg_claim_lines c
JOIN hc_bronze.reporting_month m ON c.service_date>=m.month_start AND c.service_date<m.next_month_start
JOIN hc_bronze.payers p ON p.payer_id=c.payer_id
JOIN hc_bronze.providers v ON v.provider_id=c.billing_provider_id
WHERE c.service_date<=(SELECT observed_through FROM hc_bronze.refresh_control);
