-- Calendar dimension across the demonstration horizon, including plan-only periods.
-- Fixed fixture calendar avoids dialect-specific date generators.
CREATE OR REPLACE VIEW ai_gold.dim_month AS
SELECT CAST('2026-01-01' AS DATE) AS month_start, CAST('2026-02-01' AS DATE) AS next_month_start, '2026-Q1' AS fiscal_quarter
UNION ALL SELECT CAST('2026-02-01' AS DATE), CAST('2026-03-01' AS DATE), '2026-Q1'
UNION ALL SELECT CAST('2026-03-01' AS DATE), CAST('2026-04-01' AS DATE), '2026-Q1';
