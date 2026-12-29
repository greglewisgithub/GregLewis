-- Internal analytical aggregate (synthetic demo), eligible person-month denominator.
-- No patient, encounter, diagnosis or lab identifiers. Do not join to another subject.
CREATE OR REPLACE VIEW hc_semantic.utilization AS
SELECT month_start,payer_type,region,provider_id AS attributed_provider,
 SUM(eligible_member_month) AS eligible_member_months,
 SUM(ed_visits) AS ed_visits,SUM(inpatient_admissions) AS inpatient_admissions
FROM hc_gold.fct_member_utilization
GROUP BY month_start,payer_type,region,provider_id;
-- ED visits per 1000 member-months = 1000 * SUM(ed_visits) / SUM(eligible_member_months).
-- This is not an annualized measure or unique-member count.
-- Restricted single-cube illustration: fixed month/region cells, no payer/provider
-- breakdown, no unrestricted totals or overlapping cubes for this audience.
CREATE OR REPLACE VIEW hc_semantic.released_utilization AS
SELECT month_start,region,SUM(eligible_member_months) AS eligible_member_months,
 SUM(ed_visits) AS ed_visits,SUM(inpatient_admissions) AS inpatient_admissions
FROM hc_semantic.utilization GROUP BY month_start,region
HAVING SUM(eligible_member_months)>=3;
-- 3 is intentionally tiny for synthetic tests. Not a real privacy threshold; primary
-- suppression alone does not prevent differencing/re-identification. See access policy.
