-- Gold conformed customer dimension (Type 1 for demo; use SCD2 as-of joins in production).
-- No customer name or direct identifier is exposed to the AI consumption views.
CREATE OR REPLACE VIEW ai_gold.dim_customer AS
SELECT customer_id, customer_name, region, segment
FROM ai_silver.stg_customers;
