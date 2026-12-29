-- Grain: opportunity x snapshot_date (full extracts, not incremental history).
-- Weighted open pipeline is not booked or recognized revenue.
CREATE OR REPLACE VIEW ai_gold.fct_opportunity AS
SELECT o.opportunity_id, o.snapshot_date, o.expected_close_date, c.region, c.segment,
       o.stage, o.amount, o.probability,
       CASE WHEN o.stage = 'OPEN' THEN o.amount ELSE 0 END AS open_pipeline,
       CASE WHEN o.stage = 'OPEN' THEN o.amount * o.probability ELSE 0 END AS weighted_pipeline,
       CASE WHEN o.stage = 'WON' THEN 1 ELSE 0 END AS won_count,
       CASE WHEN o.stage IN ('WON','LOST') THEN 1 ELSE 0 END AS closed_count
FROM ai_silver.stg_opportunities o
JOIN ai_gold.dim_customer c ON c.customer_id = o.customer_id;
