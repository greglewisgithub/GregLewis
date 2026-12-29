-- Join only AFTER each source has the same month-region grain.
-- UNION of keys includes actual-only and target-only regions; missing target is NULL.
CREATE OR REPLACE VIEW ai_semantic.target_attainment AS
WITH actual AS (
    SELECT month_start, region, SUM(net_revenue) AS actual_revenue
    FROM ai_semantic.revenue GROUP BY month_start, region
),
keys AS (
    SELECT month_start, region FROM actual
    UNION
    SELECT month_start, region FROM ai_gold.fct_sales_target
)
SELECT k.month_start, k.region,
       COALESCE(a.actual_revenue, 0) AS actual_revenue,
       t.target_amount,
       CASE WHEN t.target_amount IS NULL THEN NULL
            ELSE COALESCE(a.actual_revenue, 0) - t.target_amount END AS variance_amount,
       CASE WHEN t.target_amount IS NULL THEN 0 ELSE 1 END AS has_target
FROM keys k
LEFT JOIN actual a ON k.month_start = a.month_start AND k.region = a.region
LEFT JOIN ai_gold.fct_sales_target t ON k.month_start = t.month_start AND k.region = t.region;
-- Attainment at any supported rollup: SUM(actual_revenue for targeted keys)
-- / NULLIF(SUM(target_amount),0). Report target coverage separately. No product/segment filter.

-- Missing plans remain NULL; zero is a real target, not "missing".
-- Use SUM(has_target)/COUNT(*) for target-key coverage, and separately disclose
-- SUM(CASE WHEN has_target=0 THEN actual_revenue ELSE 0 END) as untargeted actual.
CREATE OR REPLACE VIEW ai_semantic.target_attainment_east AS
SELECT month_start,region,actual_revenue,target_amount,variance_amount,has_target
FROM ai_semantic.target_attainment WHERE region='EAST';
