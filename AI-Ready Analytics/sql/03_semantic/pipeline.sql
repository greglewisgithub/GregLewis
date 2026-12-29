-- One portfolio-wide snapshot date: do not independently pick each opportunity's latest row.
-- Historical analysis uses the Gold fact with explicit snapshot_date grouping.
CREATE OR REPLACE VIEW ai_semantic.pipeline AS
SELECT opportunity_id, snapshot_date, expected_close_date, region, segment, stage,
       amount, probability, open_pipeline, weighted_pipeline, won_count, closed_count
FROM ai_gold.fct_opportunity
WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM ai_gold.fct_opportunity);
