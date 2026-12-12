# Databricks notebook source
# MAGIC %md
# MAGIC # FreshTrack - Alert accuracy
# MAGIC
# MAGIC Were the predictions right? For every batch whose expiry date has passed, compare what Gold
# MAGIC **predicted** would be left at expiry (`fct_lot_risk.expected_surplus`) with what was **actually**
# MAGIC thrown away or donated because it expired (`silver.waste`, reason = expired).
# MAGIC
# MAGIC | Table | What it holds |
# MAGIC |---|---|
# MAGIC | `gold.fct_alert_outcomes` | One row per morning x batch: predicted surplus, actual surplus, came true, alerted or not |
# MAGIC | `gold.alert_accuracy` | Scores per risk level, for predictions made 0-2 days before expiry |
# MAGIC | `gold.alert_coverage` | Of all packs that expired unsold, the share in batches FreshTrack had flagged |
# MAGIC
# MAGIC Rebuilt from scratch on every run (small tables), so it improves as days pass.
# MAGIC Note: in the simulation the stores do NOT act on the alerts, so the outcome is "what happens
# MAGIC if nobody acts", a clean test of the prediction itself.

# COMMAND ----------

dbutils.widgets.text("catalog", "freshtrack")
catalog = dbutils.widgets.get("catalog").strip()

from pyspark.sql import functions as F

CAME_TRUE_UNITS = 3          # "the batch really had a surplus": at least 3 packs expired (the MEDIUM minimum)

# Sales and waste of day D arrive in the export of D+1, so the last fully known day is the last sale day
last_closed = spark.sql(f"SELECT MAX(sale_date) FROM {catalog}.silver.sales").first()[0]
print(f"Outcomes known up to and including {last_closed}")

# COMMAND ----------

# MAGIC %md ## 1. Every prediction next to what really happened

# COMMAND ----------

outcomes = spark.sql(f"""
WITH actual AS (
    SELECT store_id, lot_id,
           SUM(qty) AS actual_units,
           SUM(CASE WHEN outcome = 'donated' THEN qty ELSE 0 END) AS actual_donated
    FROM {catalog}.silver.waste
    WHERE reason = 'expired'
    GROUP BY store_id, lot_id
),
alerted AS (
    SELECT run_date, lot_id, MIN(alert_rank) AS alert_rank
    FROM {catalog}.gold.fct_alerts
    GROUP BY run_date, lot_id
)
SELECT r.run_date, r.store_id, r.product_id, r.product_name, r.category, r.lot_id, r.date_type,
       r.expiry_date, r.days_to_expiry, r.qty_on_hand, r.risk_level,
       r.expected_surplus                                        AS predicted_surplus,
       COALESCE(a.actual_units, 0)                               AS actual_surplus,
       COALESCE(a.actual_donated, 0)                             AS actual_donated,
       r.expected_surplus - COALESCE(a.actual_units, 0)          AS error_units,
       COALESCE(a.actual_units, 0) >= {CAME_TRUE_UNITS}          AS came_true,
       al.alert_rank IS NOT NULL                                 AS was_alerted,
       al.alert_rank,
       ROUND(COALESCE(a.actual_units, 0) * CAST(r.unit_cost_eur AS DOUBLE), 2) AS actual_waste_eur
FROM {catalog}.gold.fct_lot_risk r
LEFT JOIN actual  a  ON r.store_id = a.store_id AND r.lot_id = a.lot_id
LEFT JOIN alerted al ON r.run_date = al.run_date AND r.lot_id = al.lot_id
WHERE r.expected_surplus IS NOT NULL                 -- batches that outlive the forecast window are not judged
  AND r.expiry_date <= DATE'{last_closed}'           -- only batches whose fate is known
""")
outcomes.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable(f"{catalog}.gold.fct_alert_outcomes")
n = spark.table(f"{catalog}.gold.fct_alert_outcomes").count()
print(f"fct_alert_outcomes: {n:,} predictions with a known outcome")

# COMMAND ----------

# MAGIC %md ## 2. Scores per risk level (predictions made 0-2 days before expiry)

# COMMAND ----------

accuracy = spark.sql(f"""
WITH o AS (
    SELECT * FROM {catalog}.gold.fct_alert_outcomes WHERE days_to_expiry BETWEEN 0 AND 2
),
groups AS (
    SELECT risk_level AS group_name, * FROM o
    UNION ALL
    SELECT 'ALERTED (top 10)' AS group_name, * FROM o WHERE was_alerted
)
SELECT group_name,
       COUNT(*)                                                        AS predictions,
       ROUND(AVG(CASE WHEN came_true THEN 1.0 ELSE 0.0 END), 3)        AS share_came_true,
       ROUND(SUM(predicted_surplus), 0)                                AS predicted_units,
       ROUND(SUM(actual_surplus), 0)                                   AS actual_units,
       ROUND((SUM(predicted_surplus) - SUM(actual_surplus)) / GREATEST(SUM(actual_surplus), 1), 3) AS bias,
       ROUND(AVG(ABS(error_units)), 1)                                 AS mean_abs_error_units,
       DATE'{last_closed}'                                             AS outcomes_known_until
FROM groups
GROUP BY group_name
""")
accuracy.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable(f"{catalog}.gold.alert_accuracy")
display(spark.table(f"{catalog}.gold.alert_accuracy").orderBy("group_name"))

# COMMAND ----------

# MAGIC %md ## 3. Coverage: how much of the real waste did FreshTrack see coming?

# COMMAND ----------

coverage = spark.sql(f"""
WITH lots AS (                                   -- one row per batch, over all mornings it was on the shelf
    SELECT store_id, lot_id,
           MAX(actual_surplus) AS actual_units,
           MAX(actual_waste_eur) AS actual_eur,
           MAX(CASE WHEN risk_level IN ('HIGH', 'MEDIUM') THEN 1 ELSE 0 END) AS flagged,
           MAX(CASE WHEN was_alerted THEN 1 ELSE 0 END) AS alerted
    FROM {catalog}.gold.fct_alert_outcomes
    GROUP BY store_id, lot_id
)
SELECT COUNT(*)                                                                     AS settled_lots,
       SUM(actual_units)                                                            AS expired_units,
       ROUND(SUM(actual_eur), 0)                                                    AS expired_eur,
       ROUND(SUM(CASE WHEN flagged = 1 THEN actual_units ELSE 0 END) / GREATEST(SUM(actual_units), 1), 3) AS share_units_flagged,
       ROUND(SUM(CASE WHEN alerted = 1 THEN actual_units ELSE 0 END) / GREATEST(SUM(actual_units), 1), 3) AS share_units_alerted,
       ROUND(SUM(CASE WHEN alerted = 1 THEN actual_eur ELSE 0 END) / GREATEST(SUM(actual_eur), 1), 3)     AS share_eur_alerted,
       DATE'{last_closed}'                                                          AS outcomes_known_until
FROM lots
""")
coverage.write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
    .saveAsTable(f"{catalog}.gold.alert_coverage")
display(spark.table(f"{catalog}.gold.alert_coverage"))

# COMMAND ----------

# The headline, in words
acc = {r["group_name"]: r for r in spark.table(f"{catalog}.gold.alert_accuracy").collect()}
cov = spark.table(f"{catalog}.gold.alert_coverage").first()
if "HIGH" in acc and cov["expired_units"]:
    h = acc["HIGH"]
    print(f"Of {h['predictions']} HIGH predictions made 0-2 days before expiry, "
          f"{h['share_came_true']:.0%} really ended with {CAME_TRUE_UNITS}+ packs expired. "
          f"The alerted batches held {cov['share_units_alerted']:.0%} of all expired packs "
          f"({cov['share_eur_alerted']:.0%} of the euros).")
else:
    print("Not enough settled batches yet: run more days first.")