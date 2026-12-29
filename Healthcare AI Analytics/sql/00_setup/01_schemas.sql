-- Dedicated demo schemas; use a disposable database/catalog. No production writes.
CREATE SCHEMA IF NOT EXISTS hc_bronze;
CREATE SCHEMA IF NOT EXISTS hc_silver;
CREATE SCHEMA IF NOT EXISTS hc_gold;
CREATE SCHEMA IF NOT EXISTS hc_semantic;
CREATE SCHEMA IF NOT EXISTS hc_governance;
