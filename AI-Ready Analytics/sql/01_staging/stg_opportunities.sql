-- Snapshots are full portfolio extracts; select latest correction per opportunity/date.
CREATE OR REPLACE VIEW ai_silver.stg_opportunities AS
WITH ranked AS (
    SELECT s.*, ROW_NUMBER() OVER (
        PARTITION BY opportunity_id, snapshot_date ORDER BY source_version DESC
    ) AS rn
    FROM ai_bronze.crm_opportunity_snapshot s
)
SELECT opportunity_id, customer_id, snapshot_date, expected_close_date,
       UPPER(TRIM(stage)) AS stage, amount, probability, source_version
FROM ranked WHERE rn = 1;
