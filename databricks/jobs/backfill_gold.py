# Databricks notebook source
# MAGIC %md
# MAGIC # FreshTrack - Backfill Gold history (run by hand, not part of the daily job)
# MAGIC
# MAGIC For every open day from `start_date` to `end_date`:
# MAGIC 1. loads the nightly folder into Bronze if that batch is not there yet,
# MAGIC 2. rebuilds Silver once,
# MAGIC 3. runs the forecast and Gold for each day in turn (each day only uses data from before it),
# MAGIC 4. scores the alerts (alert_accuracy).
# MAGIC
# MAGIC The nightly folders must already be uploaded from the laptop (`python -m ft_pipeline.upload --dt ...`).
# MAGIC Expect about 2-4 minutes per day.

# COMMAND ----------

dbutils.widgets.text("catalog", "freshtrack")
dbutils.widgets.text("start_date", "2026-12-01")
dbutils.widgets.text("end_date", "2026-12-10")
catalog = dbutils.widgets.get("catalog").strip()
start = dt_start = dbutils.widgets.get("start_date").strip()
end = dbutils.widgets.get("end_date").strip()

import datetime as dt
import time

d0, d1 = dt.date.fromisoformat(start), dt.date.fromisoformat(end)
closed = {r[0] for r in spark.table(f"{catalog}.silver.calendar").where("store_closed").select("cal_date").collect()}
days = [d0 + dt.timedelta(days=i) for i in range((d1 - d0).days + 1)]
days = [d for d in days if d not in closed]
print(f"{len(days)} open days: {days[0]} to {days[-1]}")

# COMMAND ----------

# 1. Bronze: only the batches that are missing
volume = f"/Volumes/{catalog}/bronze/landing"
uploaded = {f.name.rstrip("/") for f in dbutils.fs.ls(volume)}
not_uploaded = [str(d) for d in days if f"dt={d}" not in uploaded]
if not_uploaded:
    raise RuntimeError(f"Upload these folders from the laptop first: {not_uploaded}")

loaded = {r[0] for r in spark.sql(f"SELECT DISTINCT _batch FROM {catalog}.bronze.sales_daily").collect()}
for d in days:
    if f"dt={d}" in loaded:
        print(f"bronze  dt={d}: already loaded")
        continue
    t0 = time.time()
    dbutils.notebook.run("./bronze_load", 0, {"catalog": catalog, "folder": f"dt={d}"})
    print(f"bronze  dt={d}: loaded ({time.time() - t0:.0f} s)")

# COMMAND ----------

# 2. Silver once, from all of Bronze
t0 = time.time()
dbutils.notebook.run("./silver_build", 0, {"catalog": catalog})
print(f"silver rebuilt ({time.time() - t0:.0f} s)")

# COMMAND ----------

# 3. Forecast + Gold, one morning at a time
for d in days:
    t0 = time.time()
    dbutils.notebook.run("./forecast_ml", 0, {"catalog": catalog, "run_date": str(d), "backtest": "false"})
    dbutils.notebook.run("./gold_build", 0, {"catalog": catalog, "run_date": str(d)})
    print(f"gold    {d}: done ({time.time() - t0:.0f} s)")

# COMMAND ----------

# 4. Score the alerts
dbutils.notebook.run("./alert_accuracy", 0, {"catalog": catalog})
display(spark.table(f"{catalog}.gold.alert_accuracy").orderBy("group_name"))
display(spark.table(f"{catalog}.gold.alert_coverage"))