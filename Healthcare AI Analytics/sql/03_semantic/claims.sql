-- Current claim-line adjudication by service month, claim payer and BILLING provider.
-- Claim counts would need a distinct claim-ID measure at a different grain; not exposed.
CREATE OR REPLACE VIEW hc_semantic.claims AS
SELECT month_start,payer_type,region,provider_id AS billing_provider,
 COUNT(*) AS claim_lines,SUM(adjudicated_line) AS adjudicated_lines,
 SUM(denied_line) AS denied_lines,SUM(pending_line) AS pending_lines,
 SUM(billed_amount) AS billed_amount,SUM(allowed_amount) AS allowed_amount,
 SUM(paid_amount) AS paid_amount
FROM hc_gold.fct_claim_lines
GROUP BY month_start,payer_type,region,provider_id;
-- Denial rate = denied adjudicated lines / all adjudicated lines. Excludes pending.
-- Allowed minus paid is a difference only; does not establish collectible A/R.
