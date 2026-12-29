-- Illustrative, NOT CMS/HEDIS: one eligible unplanned IP index discharge.
-- Attribute at discharge month, evaluate cross-facility events, count first unplanned
-- IP arrival 1-30 days inclusive. Same-day transfers are not readmission outcomes,
-- but remain distinct index encounters; production requires a transfer episode algorithm.
-- Exclude right-censored cases even if a return is already observed. No complete
-- follow-up/continuous-enrollment assertion beyond the explicit fixture cutoff.
CREATE OR REPLACE VIEW hc_gold.fct_readmissions AS
WITH index_discharges AS (
 SELECT i.encounter_id,i.person_key,i.discharge_date,
        CAST(i.discharge_date + INTERVAL '30 days' AS DATE) AS window_end,
        m.month_start,m.payer_id,m.payer_type,m.provider_id,m.region,
        r.observed_through
 FROM hc_silver.stg_encounters i
 JOIN hc_gold.dim_member_month m ON m.person_key=i.person_key
  AND i.discharge_date>=m.month_start AND i.discharge_date<m.next_month_start
 CROSS JOIN hc_bronze.refresh_control r
 WHERE i.encounter_class='IP' AND i.planned=0 AND i.discharge_date<=r.observed_through
), evaluated AS (
 SELECT i.*,
        CASE WHEN window_end<=observed_through THEN 1 ELSE 0 END AS mature,
        CASE WHEN window_end<=observed_through AND EXISTS (
          SELECT 1 FROM hc_silver.stg_encounters n
          WHERE n.person_key=i.person_key AND n.encounter_id<>i.encounter_id
           AND n.encounter_class='IP' AND n.planned=0
           AND n.arrival_date>i.discharge_date AND n.arrival_date<=i.window_end
           AND n.arrival_date<=i.observed_through
        ) THEN 1 WHEN window_end<=observed_through THEN 0 ELSE NULL END AS readmitted
 FROM index_discharges i
)
SELECT encounter_id,person_key,discharge_date,window_end,month_start,payer_id,payer_type,
 provider_id,region,observed_through,mature,readmitted
FROM evaluated;
