-- Isolated demonstration schemas. In a warehouse these are conventional schemas;
-- in a lakehouse the same layers map to Unity Catalog schemas / Delta tables.
CREATE SCHEMA IF NOT EXISTS ai_bronze;
CREATE SCHEMA IF NOT EXISTS ai_silver;
CREATE SCHEMA IF NOT EXISTS ai_gold;
CREATE SCHEMA IF NOT EXISTS ai_semantic;
CREATE SCHEMA IF NOT EXISTS ai_governance;
