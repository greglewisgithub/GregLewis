-- Synthetic acceptance inputs only; never point this at production.
CREATE SCHEMA raw;
CREATE SCHEMA staging;
CREATE SCHEMA intermediate;
CREATE SCHEMA analytics;
CREATE TABLE raw.finance_actuals(actual_id text,fiscal_month date,department text,cost_center text,account text,actual_amount numeric,source_system text,created_at timestamp);
INSERT INTO raw.finance_actuals VALUES ('A1','2026-01-01','Operations','CC1','Labor',550,'CI',now());
CREATE TABLE raw.bookings(booking_id text,opportunity_id text,account_id text,owner_id text,segment text,region text,product_family text,booking_date date,close_date date,contract_start_date date,contract_end_date date,booking_amount numeric,annualized_arr numeric,billing_frequency text,payment_terms_days integer,source_system text,created_at timestamp);
INSERT INTO raw.bookings VALUES ('B1','O1','SYN1','R1','SMB','West','Core','2026-01-10','2026-01-10','2026-01-10','2027-01-09',1000,1200,'Monthly',30,'CI',now());
CREATE TABLE raw.finance_budget(budget_id text,fiscal_month date,department text,cost_center text,budget_category text,planned_amount numeric,source_system text,created_at timestamp);
INSERT INTO raw.finance_budget VALUES ('BU1','2026-01-01','Operations','CC1','Labor',600,'CI',now());
CREATE TABLE raw.forecast_snapshots(snapshot_id text,snapshot_date date,forecast_month date,owner_id text,segment text,region text,forecast_category text,committed_amount numeric,best_case_amount numeric,pipeline_amount numeric,source_system text,created_at timestamp);
INSERT INTO raw.forecast_snapshots VALUES ('F1','2025-12-31','2026-01-01','R1','SMB','West','Commit',800,200,400,'CI',now());
CREATE TABLE raw.quota_assignments(quota_id text,owner_id text,manager_id text,segment text,region text,quota_month date,quota_amount numeric,source_system text,created_at timestamp);
INSERT INTO raw.quota_assignments VALUES ('Q1','R1','M1','SMB','West','2026-01-01',800,'CI',now());
-- Mock the external RCM fact contract; this is not a live cross-system integration.
CREATE TABLE analytics.fct_claims_lifecycle(patient_id text,first_payment_date date,actual_payments_received numeric,days_to_payment integer,denied_amount numeric,claim_submitted_date date);
INSERT INTO analytics.fct_claims_lifecycle VALUES ('SYN1','2026-01-20',700,10,100,'2026-01-10');
