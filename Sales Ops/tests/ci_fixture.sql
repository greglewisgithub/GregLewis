-- All names, amounts and source rows are invented.
CREATE SCHEMA raw_data;
CREATE SCHEMA staging;
CREATE SCHEMA intermediate;
CREATE SCHEMA analytics;
CREATE TABLE raw_data.accounts_raw(account_id text,account_name text,industry text,territory text,arr_band text,employee_band text,customer_tier text,load_date timestamp);
INSERT INTO raw_data.accounts_raw VALUES ('A1','Synthetic Account','Technology','NA-West','250K-1M','51-200','Customer',now());
CREATE TABLE raw_data.activities_raw(activity_id text,opportunity_id text,account_id text,rep_id text,activity_type text,activity_date timestamp,outcome text,duration_minutes integer,load_date timestamp);
INSERT INTO raw_data.activities_raw VALUES ('ACT1','O1','A1','R1','Call',current_date-interval '9 days','Connected',30,now()),('ACT2','O2','A1','R1','Meeting',current_date-interval '8 days','Completed',60,now());
CREATE TABLE raw_data.leads_raw(lead_id text,account_id text,owner_id text,lead_source text,qualification_status text,lead_status text,lifecycle_stage text,created_at timestamp,mql_at timestamp,sal_at timestamp,sql_at timestamp,converted_at timestamp,disqualified_at timestamp,last_activity_at timestamp,load_date timestamp);
INSERT INTO raw_data.leads_raw VALUES ('L1','A1','R1','Web','Qualified','Converted','Customer',current_date-interval '15 days',current_date-interval '14 days',current_date-interval '13 days',current_date-interval '12 days',current_date-interval '10 days',NULL,current_date-interval '8 days',now());
CREATE TABLE raw_data.opportunities_raw(opportunity_id text,account_id text,owner_id text,segment text,stage_name text,forecast_category text,amount numeric,created_at timestamp,close_date timestamp,won_at timestamp,lost_at timestamp,pipeline_source text,load_date timestamp);
INSERT INTO raw_data.opportunities_raw VALUES ('O1','A1','R1','SMB','Closed Won','Commit',1000,current_date-interval '10 days',current_date-interval '5 days',current_date-interval '5 days',NULL,'Web',now()),('O2','A1','R1','SMB','Negotiation','Best Case',500,current_date-interval '10 days',current_date+interval '10 days',NULL,NULL,'Web',now());
CREATE TABLE raw_data.quota_comp_raw(rep_id text,plan_period_start timestamp,plan_period_end timestamp,quota_amount numeric,attainment_amount numeric,variable_comp_earned numeric,load_date timestamp);
INSERT INTO raw_data.quota_comp_raw VALUES ('R1',current_date-interval '30 days',current_date+interval '30 days',800,1000,100,now());
CREATE TABLE raw_data.rfps_raw(rfp_id text,account_id text,owner_id text,intake_date timestamp,due_date timestamp,submitted_date timestamp,status text,outcome text,legal_participant_id text,finance_participant_id text,product_participant_id text,load_date timestamp);
INSERT INTO raw_data.rfps_raw VALUES ('RFP1','A1','R1',current_date-interval '10 days',current_date-interval '5 days',current_date-interval '8 days','Submitted','Won','L1','F1','P1',now());
