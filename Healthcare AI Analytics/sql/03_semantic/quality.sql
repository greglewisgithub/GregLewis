-- Monthly process indicator. Do not aggregate months into a unique patient count.
-- If deliberately pooling, label numerator and denominator as eligible patient-months,
-- not a point-in-time patient coverage rate. Default: answer only at one month.
CREATE OR REPLACE VIEW hc_semantic.diabetes_monitoring AS
SELECT month_start,payer_type,region,provider_id AS attributed_provider,
 SUM(diabetes_member) AS diabetes_members,SUM(tested_member) AS tested_members
FROM hc_gold.fct_diabetes_monitoring
GROUP BY month_start,payer_type,region,provider_id;
-- Monthly coverage = SUM(tested_members)/NULLIF(SUM(diabetes_members),0).
-- This measures presence of accepted lab evidence, NOT clinical control or outcome.
