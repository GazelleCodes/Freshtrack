# Databricks notebook source
# MAGIC %md
# MAGIC # FreshTrack step 8: demand forecast (machine learning)
# MAGIC
# MAGIC Runs between Silver and Gold. Trains a gradient-boosted tree model on all sales before `run_date`
# MAGIC and writes a 14-day forecast to **`gold.demand_forecast_ml`**. Gold uses it instead of the simple
# MAGIC baseline (and falls back to the baseline if this table has no rows for that day).
# MAGIC
# MAGIC With `backtest = true` it also runs the fair test (6 unseen months: baseline vs ml vs ml_weather),
# MAGIC writes **`gold.forecast_backtest`** and logs the scores to MLflow.
# MAGIC
# MAGIC The model code is `ft_forecast.py` next to this notebook: the same file as `ft_pipeline/forecast.py`
# MAGIC in the repo, tested with pytest. `scripts/deploy_databricks.py` copies it here.

# COMMAND ----------

dbutils.widgets.text("catalog", "freshtrack")
dbutils.widgets.text("run_date", "")            # empty = latest stock count in Silver
dbutils.widgets.dropdown("backtest", "false", ["false", "true"])
catalog = dbutils.widgets.get("catalog")
run_date_text = dbutils.widgets.get("run_date").strip() # type: ignore
do_backtest = dbutils.widgets.get("backtest") == "true" # type: ignore

import datetime as dt
import os
import sys

import pandas as pd
from pyspark.sql import functions as F # type: ignore

sys.path.insert(0, os.getcwd())                 # the folder of this notebook, where ft_forecast.py is
import ft_forecast as fc # type: ignore


def t(schema, name):
    return f"{catalog}.{schema}.{name}"


if run_date_text:
    run_date = dt.date.fromisoformat(run_date_text)
else:
    run_date = spark.table(t("silver", "inventory_lots")).agg(F.max("snapshot_date")).first()[0]
print(f"Forecast for run_date = {run_date}, backtest = {do_backtest}")

# COMMAND ----------

# MAGIC %md ## 1. Silver tables into pandas (small: about 150,000 sales rows)

# COMMAND ----------

def silver(name, columns):
    return spark.table(t("silver", name)).select(*columns).toPandas()

sales = silver("sales", ["sale_date", "store_id", "product_id", "units_sold", "promo_flag"])
sales = sales[pd.to_datetime(sales["sale_date"]) < pd.Timestamp(run_date)]       # only what is known that morning
calendar = silver("calendar", ["cal_date", "is_holiday", "store_closed"])
promotions = silver("promotions", ["product_id", "store_id", "start_date", "end_date", "discount_pct"])
products = silver("products", ["product_id", "category"])
weather = silver("weather_actual", ["weather_date", "store_id", "temp_max_c", "precipitation_mm"])

panel = fc.build_panel(sales, calendar, promotions, products, weather)
print(f"panel: {len(panel):,} rows, {panel['date'].min().date()} to {panel['date'].max().date()}")

# COMMAND ----------

# MAGIC %md ## 2. Fair test (only when backtest = true)

# COMMAND ----------

if do_backtest:
    test_start = run_date - dt.timedelta(days=182)
    test_end = run_date - dt.timedelta(days=14)           # every scored target date is before run_date
    known = panel[panel["date"] < pd.Timestamp(run_date)]
    metrics, scored = fc.backtest(known, test_start, test_end)
    metrics.insert(0, "tested_at", run_date)
    metrics.insert(1, "test_start", test_start)
    metrics.insert(2, "test_end", test_end)
    spark.createDataFrame(metrics).write.format("delta").mode("overwrite") \
        .option("overwriteSchema", "true").saveAsTable(t("gold", "forecast_backtest"))
    display(metrics.pivot_table(index=["level", "group"], columns="method", values="wape").reset_index())

    try:
        import mlflow
        user = spark.sql("SELECT current_user()").first()[0]
        mlflow.set_experiment(f"/Users/{user}/freshtrack_forecast")
        with mlflow.start_run(run_name=f"backtest {test_start} to {test_end}"):
            mlflow.log_params({"model": "HistGradientBoostingRegressor(poisson)", "test_start": str(test_start),
                               "test_end": str(test_end), "weather_days": fc.WEATHER_DAYS,
                               "test_rows": int(len(scored))})
            for r in metrics[metrics["level"] != "category"].itertuples():
                key = r.group.replace(" ", "_").replace("-", "_")
                mlflow.log_metric(f"wape_{r.method}_{key}", r.wape)
                mlflow.log_metric(f"bias_{r.method}_{key}", r.bias)
        print("Scores logged to MLflow experiment freshtrack_forecast")
    except Exception as e:                                     # MLflow is a bonus, never a reason to fail
        print(f"MLflow logging skipped: {e}")

# COMMAND ----------

# MAGIC %md ## 3. Today's 14-day forecast (every run)

# COMMAND ----------

out, model = fc.forecast(panel, run_date, use_weather=False)
spark.createDataFrame(out).write.format("delta").mode("overwrite") \
    .option("overwriteSchema", "true").saveAsTable(t("gold", "demand_forecast_ml"))
print(f"demand_forecast_ml: {len(out):,} rows ({out['method'].iloc[0]})")
display(out.groupby("target_date", as_index=False)["forecast_units"].sum()) # type: ignore