-- Return zero rows on success. Each row identifies a broken contract.
SELECT 'duplicate_customer_version' AS failure, customer_id AS record_key
FROM ai_bronze.crm_customer GROUP BY customer_id,source_version HAVING COUNT(*)>1
UNION ALL
SELECT 'duplicate_order_version',order_id FROM ai_bronze.erp_order_line
GROUP BY order_id,line_id,source_version HAVING COUNT(*)>1
UNION ALL
SELECT 'duplicate_target_key',region FROM ai_silver.stg_targets
GROUP BY month_start,region HAVING COUNT(*)>1
UNION ALL
SELECT 'duplicate_opportunity_version',opportunity_id FROM ai_bronze.crm_opportunity_snapshot
GROUP BY opportunity_id,snapshot_date,source_version HAVING COUNT(*)>1
UNION ALL
SELECT 'invalid_customer',customer_id FROM ai_gold.dim_customer
WHERE region NOT IN ('EAST','WEST','CENTRAL') OR segment NOT IN ('ENTERPRISE','SMB')
UNION ALL
SELECT 'invalid_order_values',order_id FROM ai_silver.stg_order_lines
WHERE currency_code<>'USD' OR line_status NOT IN ('COMPLETED','PENDING','CANCELLED')
   OR gross_amount<0 OR discount_amount<0 OR return_amount<0 OR discount_amount+return_amount>gross_amount
UNION ALL
SELECT 'unknown_order_customer',s.order_id FROM ai_silver.stg_order_lines s
LEFT JOIN ai_gold.dim_customer c ON s.customer_id=c.customer_id WHERE c.customer_id IS NULL
UNION ALL
SELECT 'unknown_order_month',s.order_id FROM ai_silver.stg_order_lines s
LEFT JOIN ai_gold.dim_month m ON s.order_date>=m.month_start AND s.order_date<m.next_month_start
WHERE m.month_start IS NULL
UNION ALL
SELECT 'order_attributes_inconsistent',order_id FROM ai_silver.stg_order_lines
GROUP BY order_id HAVING COUNT(DISTINCT customer_id)>1 OR COUNT(DISTINCT order_date)>1
UNION ALL
SELECT 'invalid_target',t.region FROM ai_silver.stg_targets t
LEFT JOIN ai_gold.dim_month m ON t.month_start=m.month_start
WHERE m.month_start IS NULL OR t.region NOT IN ('EAST','WEST','CENTRAL') OR target_amount<0
UNION ALL
SELECT 'invalid_opportunity',s.opportunity_id FROM ai_silver.stg_opportunities s
LEFT JOIN ai_gold.dim_customer c ON s.customer_id=c.customer_id
WHERE c.customer_id IS NULL OR s.probability<0 OR s.probability>1 OR s.amount<0
   OR s.stage NOT IN ('OPEN','WON','LOST') OR (s.stage='WON' AND s.probability<>1)
   OR (s.stage='LOST' AND s.probability<>0)
UNION ALL
SELECT 'duplicate_gold_order_line',order_id FROM ai_gold.fct_order_line
GROUP BY order_id,line_id HAVING COUNT(*)>1
UNION ALL
SELECT 'duplicate_semantic_target',region FROM ai_semantic.target_attainment
GROUP BY month_start,region HAVING COUNT(*)>1
UNION ALL
SELECT 'duplicate_latest_opportunity',opportunity_id FROM ai_semantic.pipeline
GROUP BY opportunity_id HAVING COUNT(*)>1;
