-- Manifest-backed readiness. Counts are compared after correction deduplication and
-- valid customer joins. A later LOADING extract must not become the current portfolio.
CREATE OR REPLACE VIEW ai_gold.snapshot_readiness AS
SELECT m.snapshot_date,m.expected_opportunities,UPPER(TRIM(m.load_state)) AS load_state,
       COUNT(o.opportunity_id) AS loaded_opportunities,
       CASE WHEN UPPER(TRIM(m.load_state))='COMPLETE'
                 AND m.expected_opportunities>0
                 AND COUNT(o.opportunity_id)=m.expected_opportunities THEN 1 ELSE 0 END AS ready
FROM ai_bronze.crm_snapshot_manifest m
LEFT JOIN ai_gold.fct_opportunity o ON o.snapshot_date=m.snapshot_date
GROUP BY m.snapshot_date,m.expected_opportunities,UPPER(TRIM(m.load_state));

-- Private latest complete portfolio snapshot, not independent latest per opportunity.
-- A COMPLETE manifest mismatch blocks deployment via the quality gate; a LOADING
-- snapshot is explicitly not ready. No raw transaction IDs in the published subject.
CREATE OR REPLACE VIEW ai_semantic.pipeline AS
SELECT opportunity_id, snapshot_date, expected_close_date, region, segment, stage,
       amount, probability, open_pipeline, weighted_pipeline, won_count, closed_count
FROM ai_gold.fct_opportunity
WHERE snapshot_date = (SELECT MAX(snapshot_date) FROM ai_gold.snapshot_readiness WHERE ready=1);

CREATE OR REPLACE VIEW ai_semantic.pipeline_summary AS
SELECT snapshot_date,expected_close_date,region,segment,
       SUM(open_pipeline) AS open_pipeline,SUM(weighted_pipeline) AS weighted_pipeline,
       SUM(won_count) AS won_count,SUM(closed_count) AS closed_count
FROM ai_semantic.pipeline GROUP BY snapshot_date,expected_close_date,region,segment;

CREATE OR REPLACE VIEW ai_semantic.pipeline_summary_east AS
SELECT snapshot_date,expected_close_date,region,segment,open_pipeline,weighted_pipeline,won_count,closed_count
FROM ai_semantic.pipeline_summary WHERE region='EAST';
