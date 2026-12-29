-- Prior versions are retained in Bronze for lineage. Only newest version enters Silver.
CREATE OR REPLACE VIEW ai_silver.stg_order_lines AS
WITH ranked AS (
    SELECT o.*, ROW_NUMBER() OVER (
        PARTITION BY order_id, line_id ORDER BY source_version DESC
    ) AS rn
    FROM ai_bronze.erp_order_line o
)
SELECT order_id, line_id, customer_id, order_date,
       TRIM(product_family) AS product_family, UPPER(TRIM(currency_code)) AS currency_code,
       UPPER(TRIM(line_status)) AS line_status,
       gross_amount, discount_amount, return_amount, source_version
FROM ranked WHERE rn = 1;
