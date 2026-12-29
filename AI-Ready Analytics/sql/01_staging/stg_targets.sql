-- Do not sum duplicate targets: source contract requires one row per month/region.
CREATE OR REPLACE VIEW ai_silver.stg_targets AS
SELECT month_start, UPPER(TRIM(region)) AS region, target_amount
FROM ai_bronze.finance_target;
