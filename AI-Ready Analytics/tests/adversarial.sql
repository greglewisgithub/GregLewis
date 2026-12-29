-- PostgreSQL mutation checks run inside the deployment transaction. Requires
-- check_quality and check_metrics temp views. Each scenario rolls back before the next.
SAVEPOINT duplicate_target;
INSERT INTO ai_bronze.finance_target VALUES ('2026-01-01','East',1000);
DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM check_quality WHERE failure='duplicate_target_key')
 THEN RAISE EXCEPTION 'Duplicate month-region target must fail'; END IF;
END $$;
ROLLBACK TO SAVEPOINT duplicate_target;

SAVEPOINT unknown_customer;
INSERT INTO ai_bronze.erp_order_line VALUES ('O99',1,'UNKNOWN','2026-02-15','Software','USD','completed',100,0,0,1);
DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM check_quality WHERE failure='unknown_order_customer')
 THEN RAISE EXCEPTION 'Unknown order customer must fail'; END IF;
END $$;
ROLLBACK TO SAVEPOINT unknown_customer;

SAVEPOINT invalid_amount_currency;
INSERT INTO ai_bronze.erp_order_line VALUES
 ('O99',1,'C01','2026-02-15','Software','EUR','completed',100,0,0,1),
 ('O98',1,'C01','2026-02-15','Software','USD','completed',100,30,80,1);
DO $$ BEGIN
 IF (SELECT COUNT(*) FROM check_quality WHERE failure='invalid_order_values' AND record_key IN ('O98','O99'))<>2
 THEN RAISE EXCEPTION 'Unsupported currency and excess returns must fail'; END IF;
END $$;
ROLLBACK TO SAVEPOINT invalid_amount_currency;

SAVEPOINT inconsistent_order;
-- Same order ID on a different customer/date would make aggregate order counts unsafe.
INSERT INTO ai_bronze.erp_order_line VALUES ('O01',3,'C02','2026-02-15','Software','USD','completed',100,0,0,1);
DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM check_quality WHERE failure='order_attributes_inconsistent')
 OR NOT EXISTS (SELECT 1 FROM check_quality WHERE failure='order_count_fanout')
 THEN RAISE EXCEPTION 'Cross-cohort order must fail grain and count gates'; END IF;
END $$;
ROLLBACK TO SAVEPOINT inconsistent_order;

SAVEPOINT duplicate_revision;
INSERT INTO ai_bronze.erp_order_line SELECT * FROM ai_bronze.erp_order_line
 WHERE order_id='O10' AND line_id=1 AND source_version=2;
DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM check_quality WHERE failure='duplicate_order_version')
 THEN RAISE EXCEPTION 'Duplicate order revision must fail'; END IF;
END $$;
ROLLBACK TO SAVEPOINT duplicate_revision;

SAVEPOINT incomplete_manifest;
UPDATE ai_bronze.crm_snapshot_manifest SET load_state='COMPLETE' WHERE snapshot_date='2026-03-01';
DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM check_quality WHERE failure='complete_snapshot_count_mismatch')
 OR (SELECT MAX(snapshot_date) FROM ai_semantic.pipeline_summary) IS DISTINCT FROM DATE '2026-02-28'
 THEN RAISE EXCEPTION 'False complete snapshot must fail and never supersede current'; END IF;
END $$;
ROLLBACK TO SAVEPOINT incomplete_manifest;

SAVEPOINT new_complete_snapshot;
INSERT INTO ai_bronze.crm_snapshot_manifest VALUES ('2026-03-02',1,'COMPLETE');
INSERT INTO ai_bronze.crm_opportunity_snapshot VALUES ('P99','C01','2026-03-02','2026-03-20','OPEN',100,0.5,1);
DO $$ BEGIN
 IF (SELECT MAX(snapshot_date) FROM ai_semantic.pipeline_summary) IS DISTINCT FROM DATE '2026-03-02'
 OR (SELECT SUM(weighted_pipeline) FROM ai_semantic.pipeline_summary) IS DISTINCT FROM 50
 THEN RAISE EXCEPTION 'A complete newer snapshot must replace the prior cohort'; END IF;
END $$;
ROLLBACK TO SAVEPOINT new_complete_snapshot;

SAVEPOINT actual_without_plan;
DELETE FROM ai_bronze.finance_target WHERE month_start='2026-02-01' AND region='East';
DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM ai_semantic.target_attainment WHERE month_start='2026-02-01'
    AND region='EAST' AND actual_revenue=765 AND has_target=0 AND target_amount IS NULL AND variance_amount IS NULL)
 OR (SELECT SUM(CASE WHEN has_target=1 THEN actual_revenue END) FROM ai_semantic.target_attainment) IS DISTINCT FROM 1780
 OR (SELECT SUM(actual_revenue) FROM ai_semantic.target_attainment) IS DISTINCT FROM 2545
 THEN RAISE EXCEPTION 'Actual-only key must survive without fabricated target or attainment'; END IF;
END $$;
ROLLBACK TO SAVEPOINT actual_without_plan;

SAVEPOINT zero_target;
UPDATE ai_bronze.finance_target SET target_amount=0 WHERE month_start='2026-03-01' AND region='East';
DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM ai_semantic.target_attainment WHERE month_start='2026-03-01'
    AND region='EAST' AND target_amount=0 AND has_target=1)
 OR (SELECT SUM(CASE WHEN has_target=1 THEN actual_revenue END)/NULLIF(SUM(target_amount),0)
     FROM ai_semantic.target_attainment WHERE month_start='2026-03-01') IS NOT NULL
 THEN RAISE EXCEPTION 'Zero is a known target; zero-denominator attainment must be NULL'; END IF;
END $$;
ROLLBACK TO SAVEPOINT zero_target;

SAVEPOINT revised_order;
INSERT INTO ai_bronze.erp_order_line VALUES ('O10',1,'C01','2026-02-17','Software','USD','completed',180,10,0,3);
DO $$ BEGIN
 IF (SELECT SUM(net_revenue) FROM ai_semantic.revenue_monthly) IS DISTINCT FROM 2575
 OR (SELECT SUM(completed_orders) FROM ai_semantic.revenue_monthly) IS DISTINCT FROM 8
 THEN RAISE EXCEPTION 'Corrected amount must propagate without counting an extra order'; END IF;
END $$;
ROLLBACK TO SAVEPOINT revised_order;

DO $$ BEGIN
 IF EXISTS (SELECT 1 FROM check_quality) OR EXISTS (SELECT 1 FROM check_metrics)
 THEN RAISE EXCEPTION 'Post-mutation fixture restoration failed'; END IF;
END $$;
