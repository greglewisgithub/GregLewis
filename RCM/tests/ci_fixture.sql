-- Fictional claims and payer/provider identifiers; no PHI.
CREATE SCHEMA raw_data;
CREATE SCHEMA staging;
CREATE SCHEMA intermediate;
CREATE SCHEMA analytics;
CREATE ROLE tableau_user NOLOGIN;
CREATE TABLE analytics.pipeline_metrics(table_name text,row_count bigint,run_date date,notes text);
CREATE TABLE raw_data.claims_raw(claim_id text,patient_id text,payer_id text,rendering_provider_id text,billing_provider_id text,claim_created_date date,claim_submitted_date date,claim_status text,claim_type text,place_of_service text,total_charge_amount numeric,total_allowed_amount numeric,total_paid_amount numeric,patient_responsibility numeric,load_date timestamp);
INSERT INTO raw_data.claims_raw VALUES ('C1','SYN1','P1','PR1','PR1',current_date-12,current_date-10,'Paid','Professional','Office',1000,800,700,100,now()),('C2','SYN2','P1','PR1','PR1',current_date-12,current_date-10,'Paid','Professional','Office',500,400,400,0,now());
CREATE TABLE raw_data.denial_data(denial_id text,claim_id text,denial_date date,denial_reason_code text,denial_reason_description text,denial_category text,payer_id text,denied_amount numeric,denial_status text,appeal_date date,resolution_date date,resolution_amount numeric,rework_hours numeric,load_date timestamp);
INSERT INTO raw_data.denial_data VALUES ('D1','C1',current_date-10,'CO-16','Synthetic denial','Authorization','P1',100,'Overturned',current_date-9,current_date-8,100,2,now());
CREATE TABLE raw_data.payments_raw(payment_id text,claim_id text,payment_date date,payment_amount numeric,payment_method text,payer_id text,load_date timestamp);
INSERT INTO raw_data.payments_raw VALUES ('PAY1','C1',current_date-5,700,'EFT','P1',now()),('PAY2','C2',current_date-5,400,'EFT','P1',now());
CREATE TABLE raw_data.adjustments_raw(adjustment_id text,claim_id text,adjustment_date date,adjustment_amount numeric,adjustment_reason text,payer_id text,load_date timestamp);
INSERT INTO raw_data.adjustments_raw VALUES ('ADJ1','C1',current_date-7,-100,'Contractual','P1',now());
CREATE TABLE raw_data.payers(payer_id text,payer_name text,payer_type text);
INSERT INTO raw_data.payers VALUES ('P1','Synthetic Payer','Commercial');
CREATE TABLE raw_data.providers(provider_id text,provider_name text,specialty text);
INSERT INTO raw_data.providers VALUES ('PR1','Synthetic Provider','Primary Care');
