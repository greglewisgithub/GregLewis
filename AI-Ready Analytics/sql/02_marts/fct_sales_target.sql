-- Grain: month x region. Never attach these targets to order lines.
CREATE OR REPLACE VIEW ai_gold.fct_sales_target AS
SELECT t.month_start, t.region, t.target_amount
FROM ai_silver.stg_targets t
JOIN ai_gold.dim_month m ON m.month_start = t.month_start;
