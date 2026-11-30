-- FreshTrack: one-time Databricks setup (Unity Catalog).
-- Run in Databricks: SQL Editor -> paste -> Run all.
--
-- If CREATE CATALOG fails with a permission error on Free Edition, delete the first
-- line, replace `freshtrack` with `workspace` everywhere below, and set
-- DATABRICKS_CATALOG=workspace in your .env file.

CREATE CATALOG IF NOT EXISTS freshtrack COMMENT 'FreshTrack food-waste lakehouse';

CREATE SCHEMA IF NOT EXISTS freshtrack.bronze COMMENT 'Raw files as received, never edited';
CREATE SCHEMA IF NOT EXISTS freshtrack.silver COMMENT 'Cleaned, validated, deduplicated';
CREATE SCHEMA IF NOT EXISTS freshtrack.gold   COMMENT 'Business-ready: forecast, risk, alerts, KPIs';

-- A volume is a folder in the lake where files (our CSV exports) are uploaded.
CREATE VOLUME IF NOT EXISTS freshtrack.bronze.landing COMMENT 'Nightly store exports (CSV)';

-- Check: should list bronze, silver, gold (plus default / information_schema)
SHOW SCHEMAS IN freshtrack;