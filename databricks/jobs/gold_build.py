# Databricks notebook source
# MAGIC %md
# MAGIC # FreshTrack - Gold build
# MAGIC
# MAGIC Turns Silver into the morning's decisions for one `run_date` (default: the latest stock count).
# MAGIC
# MAGIC | Table | What it holds |
# MAGIC |---|---|
# MAGIC | `gold.demand_forecast` | Expected sales per store x product for the next 14 days (ML forecast, baseline as fallback) |
# MAGIC | `gold.fct_lot_risk` | Every batch on the shelf: expected sales before expiry, **expected surplus**, risk level |
# MAGIC | `gold.fct_alerts` | Top 10 alerts per store with a **"why" line** and a recommended action |
# MAGIC | `gold.fct_order_recommendations` | Order more or less, based on the last 4 weeks |
# MAGIC | `gold.kpi_daily_store` | Daily sales, waste and waste cost per store (for Power BI) |
# MAGIC
# MAGIC **History:** the first four tables keep every `run_date`. A run replaces only its own day
# MAGIC (Delta `replaceWhere`), so re-running a day is safe and earlier mornings are never lost.

# COMMAND ----------

dbutils.widgets.text("catalog", "freshtrack")
dbutils.widgets.text("run_date", "")            # empty = latest stock count in Silver
catalog = dbutils.widgets.get("catalog")


def t(layer, name):
    return f"{catalog}.{layer}.{name}"


import datetime as dt

import pandas as pd
from pyspark.sql import Window
from pyspark.sql import functions as F

# Risk rules (same values as config/risk.yml)
HIGH = {"min_units": 5, "min_share": 0.25, "max_days": 2}
MEDIUM = {"min_units": 3, "min_share": 0.10, "max_days": 4}
MAX_ALERTS_PER_STORE = 10
CUSTOMER_FIFO_SHARE = 0.8        # share of shoppers who take the oldest pack
HORIZON_DAYS = 14

run_date_text = dbutils.widgets.get("run_date").strip()
if run_date_text:
    run_date = dt.date.fromisoformat(run_date_text)
else:
    run_date = spark.table(t("silver", "inventory_lots")).agg(F.max("snapshot_date")).first()[0]
print(f"Building Gold for run_date = {run_date}")


def save_day(df, name):
    """Write one run_date to a Gold table, keeping all other days. Returns that day's rows."""
    target = t("gold", name)
    writer = df.write.format("delta")
    if spark.catalog.tableExists(target):
        # one transaction: replace this run_date only; re-running a day never duplicates it
        writer.mode("overwrite").option("replaceWhere", f"run_date = DATE'{run_date}'").saveAsTable(target)
    else:
        writer.mode("append").saveAsTable(target)
    return spark.table(target).where(F.col("run_date") == F.lit(run_date))

# COMMAND ----------

# MAGIC %md ## 1. Demand forecast (ML when available, baseline as fallback)

# COMMAND ----------

sales = spark.table(t("silver", "sales")).where(F.col("sale_date") < F.lit(run_date))
calendar = spark.table(t("silver", "calendar"))
promotions = spark.table(t("silver", "promotions"))
products = spark.table(t("silver", "products"))
stores = spark.table(t("silver", "stores"))

# Baseline: same weekday, last 4 weeks, normal (non-promotion) days only
recent = (sales.where(F.col("sale_date") >= F.date_sub(F.lit(run_date), 28))
          .where(~F.col("promo_flag"))
          .withColumn("weekday", F.dayofweek("sale_date")))
weekday_avg = recent.groupBy("store_id", "product_id", "weekday").agg(F.avg("units_sold").alias("base"))

# Promotion uplift learned from history, per product: promo days vs normal days (between 1x and 2x)
uplift = (sales.groupBy("product_id")
          .agg((F.avg(F.when(F.col("promo_flag"), F.col("units_sold"))) /
                F.avg(F.when(~F.col("promo_flag"), F.col("units_sold")))).alias("u"))
          .select("product_id", F.least(F.greatest(F.coalesce("u", F.lit(1.0)), F.lit(1.0)), F.lit(2.0)).alias("promo_uplift")))

days = (spark.range(HORIZON_DAYS)
        .select(F.date_add(F.lit(run_date), F.col("id").cast("int")).alias("target_date"),
                (F.col("id") + 1).alias("horizon")))
promo_days = (promotions.join(days, (days.target_date >= promotions.start_date) & (days.target_date <= promotions.end_date))
              .select("product_id", "target_date").distinct().withColumn("on_promo", F.lit(True)))

forecast = (stores.select("store_id").crossJoin(products.select("product_id")).crossJoin(days)
            .withColumn("weekday", F.dayofweek("target_date"))
            .join(weekday_avg, ["store_id", "product_id", "weekday"], "left")
            .join(uplift, "product_id", "left")
            .join(promo_days, ["product_id", "target_date"], "left")
            .join(calendar.select(F.col("cal_date").alias("target_date"), "store_closed"), "target_date", "left")
            .withColumn("forecast_units",
                        F.when(F.coalesce("store_closed", F.lit(False)), F.lit(0.0))
                         .otherwise(F.coalesce("base", F.lit(0.0)) *
                                    F.when(F.col("on_promo"), F.col("promo_uplift")).otherwise(F.lit(1.0))))
            .select(F.lit(run_date).alias("run_date"), "store_id", "product_id", "target_date", "horizon",
                    F.round("forecast_units", 2).alias("forecast_units"),
                    F.lit("baseline_weekday_4w").alias("method")))

# Step 8: use the machine-learning forecast when forecast_ml has produced one for this run_date
ml_table = t("gold", "demand_forecast_ml")
if spark.catalog.tableExists(ml_table):
    ml = spark.table(ml_table).where(F.col("run_date") == F.lit(run_date))
    if ml.count() > 0:
        forecast = ml.select("run_date", "store_id", "product_id", "target_date", "horizon",
                             F.col("forecast_units").cast("double").alias("forecast_units"), "method")
print("Forecast method used:", forecast.select("method").first()[0])

forecast = save_day(forecast, "demand_forecast")
print(f"demand_forecast: {forecast.count():,} rows for {run_date}")

# COMMAND ----------

# MAGIC %md ## 2. Batch risk: expected surplus = stock - expected sales before expiry

# COMMAND ----------

lots_pd = (spark.table(t("silver", "inventory_lots"))
           .where(F.col("snapshot_date") == F.lit(run_date))
           .select("store_id", "product_id", "lot_id", "date_type", "expiry_date", "qty_on_hand", "days_to_expiry")
           .toPandas())
fc_pd = forecast.select("store_id", "product_id", "target_date", "forecast_units").toPandas()   # this run_date only
fc = {(r.store_id, r.product_id, r.target_date): r.forecast_units for r in fc_pd.itertuples()}


def expected_sales_per_lot(group: pd.DataFrame) -> pd.DataFrame:
    """Day by day: most shoppers take the oldest pack, some the freshest; a lot leaves after its date."""
    group = group.sort_values("expiry_date").copy()
    left = dict(zip(group["lot_id"], group["qty_on_hand"].astype(float)))
    sold = dict.fromkeys(left, 0.0)
    expiry = dict(zip(group["lot_id"], group["expiry_date"]))
    store, product = group["store_id"].iloc[0], group["product_id"].iloc[0]
    for i in range(HORIZON_DAYS):
        day = run_date + dt.timedelta(days=i)
        on_shelf = [l for l in group["lot_id"] if expiry[l] >= day and left[l] > 0]
        if not on_shelf:
            break
        demand = fc.get((store, product, day), 0.0)
        # oldest-first shoppers, then freshest-first shoppers; if their lot is gone they take another
        for share, order in ((CUSTOMER_FIFO_SHARE, on_shelf), (1 - CUSTOMER_FIFO_SHARE, on_shelf[::-1])):
            want = demand * share
            for l in order:
                take = min(left[l], want)
                left[l] -= take
                sold[l] += take
                want -= take
    group["expected_sales_before_expiry"] = group["lot_id"].map(sold).round(1)
    group["expected_surplus"] = group["lot_id"].map(left).round(1)
    # lots that outlive the forecast window are not judged
    group.loc[group["expiry_date"] > run_date + dt.timedelta(days=HORIZON_DAYS - 1), "expected_surplus"] = None
    return group


risk_pd = pd.concat([expected_sales_per_lot(g) for _, g in lots_pd.groupby(["store_id", "product_id"])],
                    ignore_index=True)

surplus = risk_pd["expected_surplus"].fillna(0)
share = surplus / risk_pd["qty_on_hand"].where(risk_pd["qty_on_hand"] > 0)
risk_pd["risk_level"] = "LOW"
risk_pd.loc[(surplus >= MEDIUM["min_units"]) & (share >= MEDIUM["min_share"]) &
            (risk_pd["days_to_expiry"] <= MEDIUM["max_days"]), "risk_level"] = "MEDIUM"
risk_pd.loc[(surplus >= HIGH["min_units"]) & (share >= HIGH["min_share"]) &
            (risk_pd["days_to_expiry"] <= HIGH["max_days"]), "risk_level"] = "HIGH"
risk_pd["run_date"] = run_date

lot_risk = (spark.createDataFrame(risk_pd)
            .withColumn("expected_surplus",           # NaN from pandas -> a proper empty value
                        F.when(F.isnan("expected_surplus"), None).otherwise(F.col("expected_surplus")))
            .join(products.select("product_id", "product_name", "category", "unit_cost_eur",
                                  "unit_price_eur", "weight_kg", "donatable"), "product_id")
            .withColumn("value_at_risk_eur", F.round(F.col("expected_surplus") * F.col("unit_cost_eur"), 2))
            .withColumn("kg_at_risk", F.round(F.col("expected_surplus") * F.col("weight_kg"), 1)))
lot_risk = save_day(lot_risk, "fct_lot_risk")
display(lot_risk.groupBy("risk_level").agg(
    F.count("*").alias("lots"), F.round(F.sum("expected_surplus"), 0).alias("units_at_risk"),
    F.round(F.sum("value_at_risk_eur"), 0).alias("eur_at_risk")))

# COMMAND ----------

# MAGIC %md ## 3. Alerts: top 10 per store, with a "why" line and an action

# COMMAND ----------

when_text = (F.when(F.col("days_to_expiry") == 0, F.lit("closing today"))
              .when(F.col("days_to_expiry") == 1, F.lit("closing tomorrow"))
              .otherwise(F.date_format("expiry_date", "EEEE")))

action = (
    F.when((F.col("risk_level") == "HIGH") & (F.col("days_to_expiry") == 0) & (F.col("date_type") == "TGT") & F.col("donatable"),
           F.lit("Discount 50% now; donate what is left before closing (use-by: never after the date)"))
     .when((F.col("risk_level") == "HIGH") & (F.col("days_to_expiry") == 0) & (F.col("date_type") == "TGT"),
           F.lit("Discount 50% now; discard what is left at closing (use-by)"))
     .when((F.col("risk_level") == "HIGH") & (F.col("days_to_expiry") == 0) & F.col("donatable"),
           F.lit("Discount 50% now; donate what is left (best-before: check quality)"))
     .when((F.col("risk_level") == "HIGH") & (F.col("days_to_expiry") == 0),
           F.lit("Discount 50% now"))
     .when(F.col("risk_level") == "HIGH", F.lit("Discount 30% today and move to the front"))
     .otherwise(F.lit("Move to the front of the shelf or 20% off"))
)

why = F.format_string("%d on hand, about %d will sell by %s, %d at risk (EUR %.0f)",
                      F.col("qty_on_hand").cast("int"), F.round("expected_sales_before_expiry").cast("int"),
                      when_text, F.round("expected_surplus").cast("int"), F.col("value_at_risk_eur").cast("double"))

# Ranking, stated explicitly: HIGH before MEDIUM, then use-by (TGT) before the rest, then most euros at risk
ranked = (lot_risk
          .where(F.col("risk_level").isin("HIGH", "MEDIUM"))
          .withColumn("_risk_order", F.when(F.col("risk_level") == "HIGH", 0).otherwise(1))
          .withColumn("_prio", F.when(F.col("date_type") == "TGT", 0).otherwise(1)))
w = Window.partitionBy("store_id").orderBy("_risk_order", "_prio", F.col("value_at_risk_eur").desc())

alerts = (ranked.withColumn("alert_rank", F.row_number().over(w))
          .where(F.col("alert_rank") <= MAX_ALERTS_PER_STORE)
          .join(stores.select("store_id", "store_name", "manager_email"), "store_id")
          .select(F.concat_ws("-", F.lit(str(run_date)), "store_id", "lot_id").alias("alert_id"),
                  "run_date", "store_id", "store_name", "manager_email", "alert_rank", "risk_level",
                  "product_id", "product_name", "lot_id", "date_type", "expiry_date", "days_to_expiry",
                  "qty_on_hand", "expected_sales_before_expiry", "expected_surplus",
                  "value_at_risk_eur", "kg_at_risk", "donatable",
                  action.alias("recommended_action"), why.alias("why")))
alerts = save_day(alerts, "fct_alerts")
display(alerts.orderBy("store_id", "alert_rank")
        .select("store_id", "alert_rank", "risk_level", "product_name", "why", "recommended_action"))

# COMMAND ----------

# MAGIC %md ## 4. Order recommendations (last 4 weeks)

# COMMAND ----------

last28 = F.date_sub(F.lit(run_date), 28)
delivered = (spark.table(t("silver", "deliveries")).where((F.col("delivery_date") >= last28) & (F.col("delivery_date") < F.lit(run_date)))
             .groupBy("store_id", "product_id").agg(F.sum("qty_received").alias("delivered_28d")))
sold = (spark.table(t("silver", "sales")).where((F.col("sale_date") >= last28) & (F.col("sale_date") < F.lit(run_date)))
        .groupBy("store_id", "product_id").agg(F.sum("units_sold").alias("sold_28d")))
wasted = (spark.table(t("silver", "waste")).where((F.col("waste_date") >= last28) & (F.col("waste_date") < F.lit(run_date)))
          .groupBy("store_id", "product_id").agg(F.sum("qty").alias("wasted_28d")))
next7 = (forecast.where(F.col("horizon") <= 7)                      # this run_date's forecast only
         .groupBy("store_id", "product_id").agg(F.round(F.sum("forecast_units") / 7, 1).alias("forecast_per_day")))

orders = (delivered.join(sold, ["store_id", "product_id"], "full").join(wasted, ["store_id", "product_id"], "left")
          .join(next7, ["store_id", "product_id"], "left").join(products.select("product_id", "product_name"), "product_id")
          .fillna(0, ["delivered_28d", "sold_28d", "wasted_28d"])
          .withColumn("waste_share", F.round(F.col("wasted_28d") / F.greatest(F.col("delivered_28d"), F.lit(1)), 3))
          .withColumn("recommendation",
                      F.when(F.col("waste_share") >= 0.10, F.lit("Order less"))
                       .when(F.col("waste_share") <= 0.01, F.lit("Keep or order slightly more"))
                       .otherwise(F.lit("Keep")))
          .withColumn("why", F.format_string("Last 4 weeks: received %d, sold %d, wasted %d (%.0f%%); expected %.1f a day next week",
                                             F.col("delivered_28d").cast("int"), F.col("sold_28d").cast("int"),
                                             F.col("wasted_28d").cast("int"), F.col("waste_share") * 100,
                                             F.coalesce("forecast_per_day", F.lit(0.0)).cast("double")))
          .withColumn("run_date", F.lit(run_date)))
orders = save_day(orders, "fct_order_recommendations")
print(f"fct_order_recommendations: {orders.count():,} rows for {run_date}")

# COMMAND ----------

# MAGIC %md ## 5. Daily KPIs per store (for Power BI) - rebuilt from all of Silver, so it is already a full history

# COMMAND ----------

cost = products.select("product_id", "unit_cost_eur", "weight_kg")
s = (spark.table(t("silver", "sales")).groupBy(F.col("sale_date").alias("kpi_date"), "store_id")
     .agg(F.sum("units_sold").alias("units_sold"), F.sum("revenue_eur").alias("revenue_eur")))
wst = (spark.table(t("silver", "waste")).join(cost, "product_id")
       .groupBy(F.col("waste_date").alias("kpi_date"), "store_id")
       .agg(F.sum("qty").alias("units_wasted"),
            F.round(F.sum(F.col("qty") * F.col("unit_cost_eur")), 2).alias("waste_cost_eur"),
            F.round(F.sum(F.col("qty") * F.col("weight_kg")), 1).alias("waste_kg"),
            F.sum(F.when(F.col("outcome") == "donated", F.col("qty")).otherwise(0)).alias("units_donated")))
kpi = (s.join(wst, ["kpi_date", "store_id"], "left").fillna(0)
       .withColumn("waste_rate_pct", F.round(100 * F.col("units_wasted") / F.greatest(F.col("units_sold") + F.col("units_wasted"), F.lit(1)), 2)))
kpi.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(t("gold", "kpi_daily_store"))
print(f"kpi_daily_store: {spark.table(t('gold', 'kpi_daily_store')).count():,} rows")