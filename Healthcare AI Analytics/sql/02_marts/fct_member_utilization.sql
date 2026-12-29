-- One eligible person-month even when the member has zero encounters.
-- ED visits and acute IP admissions are counted by arrival date; no claims join.
-- Attribution: assigned provider and payer at the arrival month, not treating facility.
CREATE OR REPLACE VIEW hc_gold.fct_member_utilization AS
SELECT m.person_key,m.month_start,m.payer_id,m.payer_type,m.provider_id,m.region,
 1 AS eligible_member_month,
 SUM(CASE WHEN e.encounter_class='ED' THEN 1 ELSE 0 END) AS ed_visits,
 SUM(CASE WHEN e.encounter_class='IP' THEN 1 ELSE 0 END) AS inpatient_admissions
FROM hc_gold.dim_member_month m
LEFT JOIN hc_silver.stg_encounters e ON e.person_key=m.person_key
 AND e.arrival_date>=m.month_start AND e.arrival_date<m.next_month_start
 AND e.arrival_date<=(SELECT observed_through FROM hc_bronze.refresh_control)
GROUP BY m.person_key,m.month_start,m.payer_id,m.payer_type,m.provider_id,m.region;
