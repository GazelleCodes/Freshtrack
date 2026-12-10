-- FreshTrack: tidy views for Power BI (run in the Databricks SQL editor after every change to this file).
-- Views always show the latest data, so they never need to be re-run after a pipeline run.
-- Power BI imports these and joins them in a star: dim_* tables around the fact views.

USE CATALOG freshtrack;

-- ---------------------------------------------------------------- dimensions
CREATE OR REPLACE VIEW gold.dim_store AS
SELECT store_id, store_name, city
FROM silver.stores;

CREATE OR REPLACE VIEW gold.dim_product AS
SELECT product_id, product_name, category,
       CASE date_type WHEN 'TGT' THEN 'use-by' WHEN 'THT' THEN 'best-before' ELSE 'no date (loose)' END AS date_label,
       shelf_life_days, CAST(unit_cost_eur AS DOUBLE) AS unit_cost_eur,
       CAST(unit_price_eur AS DOUBLE) AS unit_price_eur, weight_kg, donatable
FROM silver.products;

CREATE OR REPLACE VIEW gold.dim_date AS
SELECT cal_date AS date,
       year(cal_date) AS year,
       month(cal_date) AS month_number,
       date_format(cal_date, 'MMM yyyy') AS month,
       trunc(cal_date, 'MM') AS month_start,                -- sort "month" by this column in Power BI
       date_format(cal_date, 'EEE') AS weekday,
       dayofweek(cal_date) AS weekday_number,             -- 1 = Sunday (for sorting)
       is_holiday, holiday_name, store_closed,
       cal_date >= DATE'2026-12-01' AS freshtrack_live      -- go-live date (FreshTrack alerts start)
FROM silver.calendar;

-- ---------------------------------------------------------------- page 1: this morning (latest run only)
CREATE OR REPLACE VIEW gold.vw_alerts AS
SELECT a.run_date, a.store_id, a.alert_rank, a.risk_level, a.product_id, a.lot_id,
       a.date_type, a.expiry_date, a.days_to_expiry, a.qty_on_hand,
       a.expected_sales_before_expiry, a.expected_surplus,
       CAST(a.value_at_risk_eur AS DOUBLE) AS value_at_risk_eur, a.kg_at_risk,
       a.donatable, a.recommended_action, a.why
FROM gold.fct_alerts a
WHERE a.run_date = (SELECT MAX(run_date) FROM gold.fct_alerts);

CREATE OR REPLACE VIEW gold.vw_orders AS
SELECT *
FROM gold.fct_order_recommendations
WHERE run_date = (SELECT MAX(run_date) FROM gold.fct_order_recommendations);

-- every morning's alerts (for alert accuracy and trends)
CREATE OR REPLACE VIEW gold.vw_alerts_history AS
SELECT a.run_date, a.store_id, a.alert_rank, a.risk_level, a.product_id, a.lot_id,
       a.date_type, a.expiry_date, a.qty_on_hand, a.expected_surplus,
       CAST(a.value_at_risk_eur AS DOUBLE) AS value_at_risk_eur, a.kg_at_risk, a.recommended_action
FROM gold.fct_alerts a;

-- ---------------------------------------------------------------- page 2: waste over time
CREATE OR REPLACE VIEW gold.vw_kpi_daily AS
SELECT kpi_date AS date, store_id, units_sold, CAST(revenue_eur AS DOUBLE) AS revenue_eur,
       units_wasted, CAST(waste_cost_eur AS DOUBLE) AS waste_cost_eur, waste_kg, units_donated,
       waste_rate_pct
FROM gold.kpi_daily_store;

CREATE OR REPLACE VIEW gold.vw_waste AS                  -- one row per wasted lot: for category and product charts
SELECT w.waste_date AS date, w.store_id, w.product_id, w.lot_id, w.qty AS units_wasted, w.outcome, w.reason,
       ROUND(w.qty * CAST(p.unit_cost_eur AS DOUBLE), 2) AS waste_cost_eur,
       ROUND(w.qty * p.weight_kg, 2) AS waste_kg
FROM silver.waste w
JOIN silver.products p ON w.product_id = p.product_id;

-- ---------------------------------------------------------------- page 3: forecast quality
CREATE OR REPLACE VIEW gold.vw_forecast_quality AS
SELECT level, `group`, method,
       CASE method WHEN 'baseline' THEN 'Baseline (4-week average)'
                   WHEN 'ml' THEN 'Machine learning'
                   ELSE 'Machine learning + weather' END AS method_label,
       wape, bias, rows, actual_units, test_start, test_end
FROM gold.forecast_backtest;

-- ---------------------------------------------------------------- page 4: data quality
CREATE OR REPLACE VIEW gold.vw_data_quality AS
SELECT table_name, severity, rule, record, _batch AS batch,
       CASE WHEN _batch LIKE 'dt=%' THEN to_date(substr(_batch, 4)) END AS export_date,
       detected_at
FROM silver.quarantine;

CREATE OR REPLACE VIEW gold.vw_load_log AS
SELECT silver_table, bronze_rows, silver_rows, rejected, warnings, latest_batch,
       CASE WHEN latest_batch LIKE 'dt=%' THEN to_date(substr(latest_batch, 4)) END AS export_date,
       loaded_at
FROM silver.load_log;