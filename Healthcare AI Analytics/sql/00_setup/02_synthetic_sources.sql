-- Fictional records only; demo reset only. No PHI.
CREATE TABLE IF NOT EXISTS hc_bronze.person_xwalk (
 source_system VARCHAR(16) NOT NULL, source_person_id VARCHAR(20) NOT NULL,
 person_key VARCHAR(20) NOT NULL
);
CREATE TABLE IF NOT EXISTS hc_bronze.providers (
 provider_id VARCHAR(12) NOT NULL, region VARCHAR(12) NOT NULL
);
CREATE TABLE IF NOT EXISTS hc_bronze.payers (
 payer_id VARCHAR(12) NOT NULL, payer_type VARCHAR(20) NOT NULL
);
CREATE TABLE IF NOT EXISTS hc_bronze.reporting_month (
 month_start DATE NOT NULL, month_end DATE NOT NULL, next_month_start DATE NOT NULL,
 period_label VARCHAR(20) NOT NULL
);
CREATE TABLE IF NOT EXISTS hc_bronze.refresh_control (
 observed_through DATE NOT NULL
);
CREATE TABLE IF NOT EXISTS hc_bronze.enrollment (
 plan_member_id VARCHAR(20) NOT NULL, month_start DATE NOT NULL,
 payer_id VARCHAR(12) NOT NULL, provider_id VARCHAR(12) NOT NULL,
 eligible INTEGER NOT NULL, source_version INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS hc_bronze.diagnosis (
 diagnosis_id VARCHAR(12) NOT NULL, ehr_patient_id VARCHAR(20) NOT NULL,
 recorded_date DATE NOT NULL, code_system VARCHAR(20) NOT NULL, diagnosis_code VARCHAR(20) NOT NULL
);
CREATE TABLE IF NOT EXISTS hc_bronze.encounter (
 encounter_id VARCHAR(12) NOT NULL, ehr_patient_id VARCHAR(20) NOT NULL,
 arrival_date DATE NOT NULL, discharge_date DATE NOT NULL, encounter_class VARCHAR(12) NOT NULL,
 planned INTEGER NOT NULL, encounter_provider_id VARCHAR(12) NOT NULL, source_version INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS hc_bronze.laboratory (
 result_id VARCHAR(12) NOT NULL, ehr_patient_id VARCHAR(20) NOT NULL,
 specimen_date DATE NOT NULL, local_code VARCHAR(20) NOT NULL,
 result_value DECIMAL(8,2), result_unit VARCHAR(20) NOT NULL,
 result_status VARCHAR(12) NOT NULL, source_version INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS hc_bronze.claim_line (
 claim_id VARCHAR(12) NOT NULL, line_id INTEGER NOT NULL, plan_member_id VARCHAR(20) NOT NULL,
 service_date DATE NOT NULL, payer_id VARCHAR(12) NOT NULL, billing_provider_id VARCHAR(12) NOT NULL,
 status VARCHAR(12) NOT NULL, billed_amount DECIMAL(18,2) NOT NULL,
 allowed_amount DECIMAL(18,2) NOT NULL, paid_amount DECIMAL(18,2) NOT NULL,
 source_version INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS hc_bronze.lab_code_map (
 local_code VARCHAR(20) NOT NULL, code_system VARCHAR(12) NOT NULL,
 standard_code VARCHAR(20) NOT NULL, required_unit VARCHAR(12) NOT NULL
);
DELETE FROM hc_bronze.person_xwalk;
DELETE FROM hc_bronze.providers;
DELETE FROM hc_bronze.payers;
DELETE FROM hc_bronze.reporting_month;
DELETE FROM hc_bronze.refresh_control;
DELETE FROM hc_bronze.enrollment;
DELETE FROM hc_bronze.diagnosis;
DELETE FROM hc_bronze.encounter;
DELETE FROM hc_bronze.laboratory;
DELETE FROM hc_bronze.claim_line;
DELETE FROM hc_bronze.lab_code_map;

INSERT INTO hc_bronze.person_xwalk VALUES
 ('EHR','E1','P001'),('EHR','E2','P002'),('EHR','E3','P003'),
 ('EHR','E4','P004'),('EHR','E5','P005'),('EHR','E6','P006'),
 ('PLAN','M1','P001'),('PLAN','M2','P002'),('PLAN','M3','P003'),
 ('PLAN','M4','P004'),('PLAN','M5','P005'),('PLAN','M6','P006');
INSERT INTO hc_bronze.providers VALUES ('PR1','NORTH'),('PR2','SOUTH');
INSERT INTO hc_bronze.payers VALUES ('PA','MEDICAID'),('PB','COMMERCIAL');
INSERT INTO hc_bronze.reporting_month VALUES
 ('2026-01-01','2026-01-31','2026-02-01','2026-Q1'),
 ('2026-02-01','2026-02-28','2026-03-01','2026-Q1'),
 ('2026-03-01','2026-03-31','2026-04-01','2026-Q1');
-- Explicit encounter observation cutoff. March discharges may still lack 30-day follow-up.
INSERT INTO hc_bronze.refresh_control VALUES ('2026-04-15');

-- Member-month eligibility snapshot with an actual payer/provider attribution change for M2.
-- M6 is not enrolled in January or March. M2 February version 2 corrects attribution.
INSERT INTO hc_bronze.enrollment VALUES
 ('M1','2026-01-01','PA','PR1',1,1),('M2','2026-01-01','PA','PR1',1,1),('M3','2026-01-01','PA','PR1',1,1),
 ('M4','2026-01-01','PB','PR2',1,1),('M5','2026-01-01','PB','PR2',1,1),('M6','2026-01-01','PA','PR1',0,1),
 ('M1','2026-02-01','PA','PR1',1,1),('M2','2026-02-01','PA','PR1',1,1),('M2','2026-02-01','PB','PR2',1,2),
 ('M3','2026-02-01','PA','PR1',1,1),('M4','2026-02-01','PB','PR2',1,1),('M5','2026-02-01','PB','PR2',1,1),
 ('M6','2026-02-01','PA','PR1',1,1),
 ('M1','2026-03-01','PA','PR1',1,1),('M2','2026-03-01','PB','PR2',1,1),('M3','2026-03-01','PA','PR1',1,1),
 ('M4','2026-03-01','PB','PR2',1,1),('M5','2026-03-01','PB','PR2',1,1),('M6','2026-03-01','PA','PR1',0,1);

-- Illustrative diagnosis cohort: only these two ICD-10-CM codes in this fixture.
-- Not the complete clinical definition of diabetes and not a certified measure.
INSERT INTO hc_bronze.diagnosis VALUES
 ('DX1','E1','2025-08-01','ICD-10-CM','E11.9'),
 ('DX2','E2','2025-12-01','ICD-10-CM','E11.65'),
 ('DX3','E3','2026-02-15','ICD-10-CM','E11.9'),
 ('DX4','E4','2026-03-01','ICD-10-CM','E11.9'),
 ('DX5','E5','2025-10-01','ICD-10-CM','I10'),
 ('DX6','E6','2026-02-01','ICD-10-CM','E11.9');

INSERT INTO hc_bronze.encounter VALUES
 ('ED01','E1','2026-01-10','2026-01-10','ed',0,'PR1',1),
 ('ED02','E1','2026-01-20','2026-01-20','ED',0,'PR1',1),
 ('ED03','E2','2026-01-22','2026-01-22','ED',0,'PR1',1),
 ('ED04','E4','2026-02-04','2026-02-04','ED',0,'PR2',1),
 ('ED05','E6','2026-02-15','2026-02-15','ED',0,'PR1',1),
 ('ED06','E3','2026-03-07','2026-03-07','ED',0,'PR1',1),
 ('ED07','E5','2026-03-22','2026-03-22','ED',0,'PR2',1),
 ('ED08','E6','2026-01-14','2026-01-14','ED',0,'PR1',1),
 ('IP01','E1','2026-01-02','2026-01-05','IP',0,'PR1',1),
 ('IP02','E1','2026-01-25','2026-01-28','IP',0,'PR2',1),
 ('IP03','E1','2026-03-05','2026-03-08','IP',1,'PR1',1),
 ('IP04','E2','2026-02-01','2026-02-03','IP',0,'PR2',1),
 ('IP05','E2','2026-03-05','2026-03-06','IP',0,'PR2',1),
 ('IP06','E3','2026-02-10','2026-02-12','IP',0,'PR1',1),
 ('IP07','E3','2026-02-12','2026-02-14','IP',0,'PR2',1),
 ('IP08','E4','2026-03-20','2026-03-23','IP',0,'PR2',1),
 ('IP09','E4','2026-04-01','2026-04-04','IP',0,'PR2',1),
 ('IP10','E5','2026-01-15','2026-01-17','IP',0,'PR2',1),
 ('IP11','E5','2026-02-16','2026-02-18','IP',1,'PR2',1),
 ('IP12','E6','2026-01-03','2026-01-04','IP',0,'PR1',1),
 ('IP13','E6','2026-02-20','2026-02-22','IP',0,'PR1',1);

-- Explicitly scoped LOINC mapping; local codes are fictional. Only percent accepted.
INSERT INTO hc_bronze.lab_code_map VALUES
 ('A1C_PCT','LOINC','4548-4','%'),('4548-4','LOINC','4548-4','%');
INSERT INTO hc_bronze.laboratory VALUES
 ('L01','E1','2026-01-10','A1C_PCT',7.1,'percent','PRELIM',1),
 ('L01','E1','2026-01-10','A1C_PCT',7.2,'percent','FINAL',2),
 ('L02','E2','2025-12-01','4548-4',6.8,'%','FINAL',1),
 ('L03','E2','2026-03-02','A1C_PCT',52,'mmol/mol','FINAL',1),
 ('L04','E3','2026-03-05','A1C_PCT',8.1,'%','FINAL',1),
 ('L05','E4','2026-03-10','A1C_PCT',7.5,'%','CANCELLED',1),
 ('L06','E6','2026-02-10','4548-4',7.0,'%','FINAL',1),
 ('L07','E5','2026-03-10','GLU_LOCAL',110,'mg/dL','FINAL',1);

-- Latest adjudication line, not a payment ledger. Claim C01 has two lines; correction to line 1.
INSERT INTO hc_bronze.claim_line VALUES
 ('C01',1,'M1','2026-01-10','PA','PR1','PAID',1300,1000,800,1),
 ('C01',1,'M1','2026-01-10','PA','PR1','PAID',1300,1100,900,2),
 ('C01',2,'M1','2026-01-10','PA','PR1','PAID',300,200,200,1),
 ('C02',1,'M2','2026-01-22','PA','PR1','DENIED',500,0,0,1),
 ('C03',1,'M4','2026-02-04','PB','PR2','PAID',1000,800,700,1),
 ('C04',1,'M6','2026-02-15','PA','PR1','PENDING',200,0,0,1),
 ('C05',1,'M3','2026-03-07','PA','PR1','DENIED',600,0,0,1),
 ('C06',1,'M5','2026-03-22','PB','PR2','PAID',1500,1200,1000,1),
 ('C07',1,'M2','2026-02-01','PB','PR2','PAID',400,300,250,1);
