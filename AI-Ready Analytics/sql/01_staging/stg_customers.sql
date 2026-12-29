-- Silver: deterministic latest version per natural key.
-- Duplicate key/version is rejected by quality tests, not resolved arbitrarily.
CREATE OR REPLACE VIEW ai_silver.stg_customers AS
WITH ranked AS (
    SELECT customer_id, customer_name, region, segment, source_version,
           ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY source_version DESC) AS rn
    FROM ai_bronze.crm_customer
)
SELECT customer_id, TRIM(customer_name) AS customer_name,
       UPPER(TRIM(region)) AS region, UPPER(TRIM(segment)) AS segment,
       source_version
FROM ranked WHERE rn = 1;
