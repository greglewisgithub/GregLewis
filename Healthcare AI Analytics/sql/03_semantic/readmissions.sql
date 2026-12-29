-- Discharge-month cohort; counts-only public interface. Always expose mature denominator
-- and excluded immature cases to prevent right-censoring from appearing as a lower rate.
CREATE OR REPLACE VIEW hc_semantic.readmissions AS
SELECT month_start,payer_type,region,provider_id AS attributed_provider,observed_through,
 COUNT(*) AS index_discharges,SUM(mature) AS mature_discharges,
 SUM(CASE WHEN mature=0 THEN 1 ELSE 0 END) AS immature_discharges,
 SUM(CASE WHEN mature=1 THEN readmitted ELSE 0 END) AS readmitted_discharges
FROM hc_gold.fct_readmissions
GROUP BY month_start,payer_type,region,provider_id,observed_through;
-- Rate = SUM(readmitted_discharges)/NULLIF(SUM(mature_discharges),0).
-- Zero denominator => NULL, not zero. Proxy, not an official quality measure.
