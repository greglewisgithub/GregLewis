-- Synthetic fixture only; no real customer, commercial or employee information.
-- Idempotent in the demo schemas. NEVER point this seed script at production.
CREATE TABLE IF NOT EXISTS ai_bronze.crm_customer (
    customer_id VARCHAR(20) NOT NULL,
    customer_name VARCHAR(80) NOT NULL,
    region VARCHAR(20) NOT NULL,
    segment VARCHAR(20) NOT NULL,
    source_version INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS ai_bronze.erp_order_line (
    order_id VARCHAR(20) NOT NULL,
    line_id INTEGER NOT NULL,
    customer_id VARCHAR(20) NOT NULL,
    order_date DATE NOT NULL,
    product_family VARCHAR(40) NOT NULL,
    currency_code VARCHAR(3) NOT NULL,
    line_status VARCHAR(20) NOT NULL,
    gross_amount DECIMAL(18,2) NOT NULL,
    discount_amount DECIMAL(18,2) NOT NULL,
    return_amount DECIMAL(18,2) NOT NULL,
    source_version INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS ai_bronze.finance_target (
    month_start DATE NOT NULL,
    region VARCHAR(20) NOT NULL,
    target_amount DECIMAL(18,2) NOT NULL
);
CREATE TABLE IF NOT EXISTS ai_bronze.crm_opportunity_snapshot (
    opportunity_id VARCHAR(20) NOT NULL,
    customer_id VARCHAR(20) NOT NULL,
    snapshot_date DATE NOT NULL,
    expected_close_date DATE NOT NULL,
    stage VARCHAR(20) NOT NULL,
    amount DECIMAL(18,2) NOT NULL,
    probability DECIMAL(5,4) NOT NULL,
    source_version INTEGER NOT NULL
);
-- Manifest is the publication contract, not an inferred maximum row date.
CREATE TABLE IF NOT EXISTS ai_bronze.crm_snapshot_manifest (
    snapshot_date DATE NOT NULL,
    expected_opportunities INTEGER NOT NULL,
    load_state VARCHAR(20) NOT NULL
);
DELETE FROM ai_bronze.crm_snapshot_manifest;
DELETE FROM ai_bronze.crm_customer;
DELETE FROM ai_bronze.erp_order_line;
DELETE FROM ai_bronze.finance_target;
DELETE FROM ai_bronze.crm_opportunity_snapshot;

-- A correction and inconsistent casing exercise normalization and deduplication.
INSERT INTO ai_bronze.crm_customer VALUES
 ('C01','Fictional Northstar','east','enterprise',1),
 ('C01','Fictional Northstar',' EAST ','Enterprise',2),
 ('C02','Fictional Solstice','West','SMB',1),
 ('C03','Fictional Meridian','East','SMB',1),
 ('C04','Fictional Zenith','West','Enterprise',1),
 ('C05','Fictional Harbor','Central','Enterprise',1),
 ('C06','Fictional Summit','Central','SMB',1);

-- A completed line is treated as recognized SALES for this simplified example.
-- A fully returned completed order counts as an order but contributes zero net revenue.
INSERT INTO ai_bronze.erp_order_line VALUES
 ('O01',1,'C01','2026-01-05','Software','USD','completed',600,60,0,1),
 ('O01',2,'C01','2026-01-05','Services','USD','completed',200,0,20,1),
 ('O02',1,'C02','2026-01-10','Software','USD','completed',400,40,0,1),
 ('O03',1,'C03','2026-01-18','Services','USD','cancelled',300,0,0,1),
 ('O04',1,'C04','2026-02-03','Software','USD','completed',750,50,100,1),
 ('O05',1,'C01','2026-02-04','Services','USD','completed',400,0,0,1),
 ('O06',1,'C05','2026-02-05','Software','USD','completed',200,0,200,1),
 ('O07',1,'C02','2026-02-10','Software','USD','pending',100,0,0,1),
 ('O08',1,'C03','2026-02-11','Services','USD','completed',250,25,0,1),
 ('O09',1,'C04','2026-01-21','Services','USD','completed',100,0,0,1),
 ('O10',1,'C01','2026-02-17','Software','USD','completed',100,0,0,1),
 ('O10',1,'C01','2026-02-17','Software','USD','completed',150,10,0,2);

-- Target grain is month x region, never customer, order or product.
INSERT INTO ai_bronze.finance_target VALUES
 ('2026-01-01','East',1000),('2026-01-01','West',900),('2026-01-01','Central',300),
 ('2026-02-01','East',800),('2026-02-01','West',700),('2026-02-01','Central',200),
 ('2026-03-01','East',100);

-- Two dates; latest snapshot is a single common portfolio cutoff.
INSERT INTO ai_bronze.crm_opportunity_snapshot VALUES
 ('P01','C01','2026-01-31','2026-02-15','OPEN',500,0.6,1),
 ('P01','C01','2026-02-28','2026-02-15','WON',500,1,1),
 ('P02','C02','2026-01-31','2026-02-20','OPEN',300,0.4,1),
 ('P02','C02','2026-02-28','2026-02-20','LOST',300,0,1),
 ('P03','C03','2026-02-28','2026-03-15','OPEN',800,0.5,1),
 ('P04','C04','2026-02-28','2026-03-17','OPEN',600,0.25,1),
 ('P05','C05','2026-02-28','2026-02-25','WON',1000,1,1),
 ('P06','C06','2026-02-28','2026-03-19','OPEN',200,0.75,1),
 -- Newer but incomplete extract: never publish as the current portfolio.
 ('P03','C03','2026-03-01','2026-03-15','OPEN',999,0.5,1);
INSERT INTO ai_bronze.crm_snapshot_manifest VALUES
 ('2026-01-31',2,'COMPLETE'),('2026-02-28',6,'COMPLETE'),('2026-03-01',6,'LOADING');
