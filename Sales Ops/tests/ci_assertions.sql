DO $$
BEGIN
  IF (SELECT count(*) FROM information_schema.columns WHERE table_schema='analytics' AND table_name='metrics_salesops_daily' AND column_name IN ('_loaded_at','_transformed_at')) <> 2 THEN RAISE EXCEPTION 'Missing required metadata'; END IF;
  IF (SELECT count(*) FROM analytics.fct_sales_pipeline_lifecycle) <> 2 THEN RAISE EXCEPTION 'Opportunity grain mismatch'; END IF;
  IF NOT EXISTS (SELECT 1 FROM analytics.fct_sales_pipeline_lifecycle WHERE opportunity_id='O1' AND closed_won_amount=1000 AND total_activities=1) THEN RAISE EXCEPTION 'Won opportunity mismatch'; END IF;
  IF NOT EXISTS (SELECT 1 FROM analytics.fct_sales_pipeline_lifecycle WHERE opportunity_id='O2' AND open_pipeline_amount=500) THEN RAISE EXCEPTION 'Open pipeline mismatch'; END IF;
  IF NOT EXISTS (SELECT 1 FROM analytics.fct_rfp_operations WHERE rfp_id='RFP1' AND sla_days=5 AND met_sla=1) THEN RAISE EXCEPTION 'RFP SLA mismatch'; END IF;
  IF (SELECT count(*) FROM analytics.metrics_salesops_daily) <> 1 THEN RAISE EXCEPTION 'Daily grain mismatch'; END IF;
  IF NOT EXISTS (SELECT 1 FROM analytics.metrics_salesops_daily WHERE opp_created=2 AND won_amount=1000 AND open_pipeline_amount=500 AND rfp_intake_count=1) THEN RAISE EXCEPTION 'Daily rollup mismatch'; END IF;
  IF NOT EXISTS (SELECT 1 FROM analytics.metrics_salesops_weekly WHERE opp_created=2 AND won_amount=1000) OR NOT EXISTS (SELECT 1 FROM analytics.metrics_salesops_monthly WHERE opp_created=2 AND won_amount=1000) OR NOT EXISTS (SELECT 1 FROM analytics.metrics_salesops_quarterly WHERE opp_created=2 AND won_amount=1000) THEN RAISE EXCEPTION 'Period rollup mismatch'; END IF;
END $$;
