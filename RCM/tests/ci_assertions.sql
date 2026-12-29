DO $$
BEGIN
  IF (SELECT count(*) FROM analytics.fct_claims_lifecycle) <> 2 OR (SELECT count(*) FROM analytics.fct_denial_analytics) <> 1 THEN RAISE EXCEPTION 'Fact grain mismatch'; END IF;
  IF NOT EXISTS (SELECT 1 FROM analytics.fct_claims_lifecycle WHERE claim_id='C1' AND actual_payments_received=700 AND denied_amount=100 AND days_to_payment=5 AND net_collection_rate=.875) THEN RAISE EXCEPTION 'Claim payment mismatch'; END IF;
  IF NOT EXISTS (SELECT 1 FROM analytics.fct_claims_lifecycle WHERE claim_id='C2' AND is_clean_claim=1 AND is_first_pass_paid=1) THEN RAISE EXCEPTION 'Clean claim mismatch'; END IF;
  IF NOT EXISTS (SELECT 1 FROM analytics.fct_denial_analytics WHERE denial_id='D1' AND recovery_rate=1 AND days_to_resolution=2) THEN RAISE EXCEPTION 'Denial recovery mismatch'; END IF;
  IF EXISTS (SELECT 1 FROM analytics.fct_denial_analytics d LEFT JOIN analytics.fct_claims_lifecycle c USING (claim_id) WHERE c.claim_id IS NULL) THEN RAISE EXCEPTION 'Orphan denial'; END IF;
  IF NOT EXISTS (SELECT 1 FROM analytics.metrics_rcm_daily WHERE total_claims_submitted=2 AND total_payments=1100 AND total_denied=100 AND denial_rate=.5) THEN RAISE EXCEPTION 'Daily KPI mismatch'; END IF;
END $$;
