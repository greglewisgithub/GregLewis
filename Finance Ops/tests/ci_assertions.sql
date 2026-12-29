-- Known-answer tests: exact values, not merely successful compilation.
DO $$
BEGIN
  IF (SELECT count(*) FROM information_schema.columns WHERE table_schema='analytics' AND table_name='metrics_financeops_monthly' AND column_name IN ('metric_month','owner_id','_transformed_at')) <> 3 THEN RAISE EXCEPTION 'Missing required metadata'; END IF;
  IF NOT EXISTS (SELECT 1 FROM analytics.fct_bookings_attainment WHERE bookings_amount=1000 AND quota_amount=800 AND attainment_rate=1.25) THEN RAISE EXCEPTION 'Bookings/quota mismatch'; END IF;
  IF NOT EXISTS (SELECT 1 FROM analytics.fct_revenue_forecast_lifecycle WHERE blended_forecast_amount=1000 AND realized_bookings=1000 AND days_to_period_start=1) THEN RAISE EXCEPTION 'Forecast mismatch'; END IF;
  IF NOT EXISTS (SELECT 1 FROM analytics.fct_budget_actual_variance WHERE planned_amount=600 AND actual_amount=550 AND variance_amount=-50) THEN RAISE EXCEPTION 'Variance mismatch'; END IF;
  IF NOT EXISTS (SELECT 1 FROM analytics.fct_revenue_leakage WHERE cash_received=700 AND gross_leakage_amount=300 AND total_leakage_exposure=400) THEN RAISE EXCEPTION 'Leakage mismatch'; END IF;
  IF NOT EXISTS (SELECT 1 FROM analytics.fct_arr_mrr_movement WHERE ending_arr=1200 AND ending_mrr=100) THEN RAISE EXCEPTION 'ARR/MRR mismatch'; END IF;
  IF (SELECT count(*) FROM analytics.metrics_financeops_monthly) <> 1 OR (SELECT count(*) FROM analytics.metrics_financeops_quarterly) <> 1 THEN RAISE EXCEPTION 'Rollup grain mismatch'; END IF;
  IF NOT EXISTS (SELECT 1 FROM analytics.metrics_financeops_quarterly WHERE total_bookings=1000 AND total_budget=600 AND total_leakage_exposure=400) THEN RAISE EXCEPTION 'Quarterly rollup mismatch'; END IF;
END $$;
