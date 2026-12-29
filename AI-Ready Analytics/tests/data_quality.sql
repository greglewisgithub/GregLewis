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
GROUP BY opportunity_id HAVING COUNT(*)>1
UNION ALL
SELECT 'invalid_customer_key',customer_id FROM ai_bronze.crm_customer
WHERE TRIM(customer_id)='' OR source_version<1 OR TRIM(customer_name)=''
UNION ALL
SELECT 'invalid_order_key',order_id FROM ai_bronze.erp_order_line
WHERE TRIM(order_id)='' OR line_id<1 OR TRIM(customer_id)='' OR source_version<1 OR TRIM(product_family)=''
UNION ALL
SELECT 'invalid_opportunity_key',opportunity_id FROM ai_bronze.crm_opportunity_snapshot
WHERE TRIM(opportunity_id)='' OR source_version<1 OR TRIM(customer_id)=''
UNION ALL
SELECT 'duplicate_snapshot_manifest',CAST(snapshot_date AS VARCHAR(20))
FROM ai_bronze.crm_snapshot_manifest GROUP BY snapshot_date HAVING COUNT(*)>1
UNION ALL
SELECT 'invalid_snapshot_manifest',CAST(snapshot_date AS VARCHAR(20))
FROM ai_bronze.crm_snapshot_manifest
WHERE expected_opportunities<1 OR UPPER(TRIM(load_state)) NOT IN ('COMPLETE','LOADING')
UNION ALL
SELECT 'unmanifested_snapshot',CAST(s.snapshot_date AS VARCHAR(20)) FROM ai_silver.stg_opportunities s
LEFT JOIN ai_bronze.crm_snapshot_manifest m ON m.snapshot_date=s.snapshot_date
WHERE m.snapshot_date IS NULL
UNION ALL
SELECT 'complete_snapshot_count_mismatch',CAST(snapshot_date AS VARCHAR(20))
FROM ai_gold.snapshot_readiness WHERE load_state='COMPLETE' AND ready<>1
UNION ALL
SELECT 'snapshot_count_overflow',CAST(snapshot_date AS VARCHAR(20))
FROM ai_gold.snapshot_readiness WHERE loaded_opportunities>expected_opportunities
UNION ALL
SELECT 'no_complete_snapshot','portfolio'
WHERE NOT EXISTS (SELECT 1 FROM ai_gold.snapshot_readiness WHERE ready=1)
UNION ALL
SELECT 'multiple_current_snapshots','portfolio'
WHERE (SELECT COUNT(DISTINCT snapshot_date) FROM ai_semantic.pipeline_summary)>1
UNION ALL
SELECT 'current_snapshot_not_ready',CAST(p.snapshot_date AS VARCHAR(20))
FROM ai_semantic.pipeline_summary p LEFT JOIN ai_gold.snapshot_readiness m
ON p.snapshot_date=m.snapshot_date AND m.ready=1 WHERE m.snapshot_date IS NULL
UNION ALL
SELECT 'duplicate_revenue_cohort',region FROM ai_semantic.revenue_monthly
GROUP BY month_start,region,segment HAVING COUNT(*)>1
UNION ALL
SELECT 'duplicate_product_cohort',region FROM ai_semantic.revenue_product
GROUP BY month_start,region,segment,product_family HAVING COUNT(*)>1
UNION ALL
SELECT 'order_count_fanout','revenue'
WHERE COALESCE((SELECT SUM(completed_orders) FROM ai_semantic.revenue_monthly),0)
  <> (SELECT COUNT(DISTINCT order_id) FROM ai_semantic.revenue)
UNION ALL
SELECT 'product_revenue_drift','revenue'
WHERE COALESCE((SELECT SUM(net_revenue) FROM ai_semantic.revenue_product),0)
  <> COALESCE((SELECT SUM(net_revenue) FROM ai_semantic.revenue_monthly),0)
UNION ALL
SELECT 'invalid_target_presence',region FROM ai_semantic.target_attainment
WHERE (has_target=0 AND (target_amount IS NOT NULL OR variance_amount IS NOT NULL))
   OR (has_target=1 AND (target_amount IS NULL OR variance_amount IS NULL))
UNION ALL
SELECT 'invalid_pipeline_cohort',region FROM ai_semantic.pipeline_summary
WHERE won_count>closed_count OR weighted_pipeline>open_pipeline
UNION ALL
SELECT 'regional_scope_violation',region FROM (
 SELECT region FROM ai_semantic.revenue_monthly_east
 UNION ALL SELECT region FROM ai_semantic.revenue_product_east
 UNION ALL SELECT region FROM ai_semantic.target_attainment_east
 UNION ALL SELECT region FROM ai_semantic.pipeline_summary_east
) regional_rows WHERE region<>'EAST'
UNION ALL
SELECT 'metric_source_not_approved',metric_id FROM ai_governance.metric_registry r
WHERE NOT EXISTS (SELECT 1 FROM ai_governance.subject_contract c
                  WHERE c.audience='ENTERPRISE' AND c.approved_view=r.source_view);
