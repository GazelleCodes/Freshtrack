# Databricks notebook source
# MAGIC %md
# MAGIC # FreshTrack - Silver build
# MAGIC
# MAGIC Turns raw Bronze text into clean, typed, de-duplicated Silver tables.
# MAGIC
# MAGIC 1. **Types** - text becomes dates, numbers and true/false (`try_cast`: bad values become empty, never crash).
# MAGIC 2. **Reject** - rows that are unusable (a value that cannot be converted, a missing key) are kept OUT of
# MAGIC    Silver and written to `silver.quarantine` with the reason.
# MAGIC 3. **Warn** - suspicious but usable rows (rulebook WARN rules) stay in Silver and are ALSO logged in
# MAGIC    `silver.quarantine`, so nothing odd goes unnoticed.
# MAGIC 4. **De-duplicate** - if the same row arrived twice (e.g. a corrected export), the latest one wins.
# MAGIC
# MAGIC Silver is rebuilt from all of Bronze on every run: simple, and re-running is always safe.

# COMMAND ----------

dbutils.widgets.text("catalog", "freshtrack")
catalog = dbutils.widgets.get("catalog")


def t(layer, name):
    return f"{catalog}.{layer}.{name}"


from pyspark.sql import Window
from pyspark.sql import functions as F

quarantine = []        # DataFrames of problem rows, written at the end
summary = []           # (table, rows_in_bronze, rows_in_silver, rejected, warnings)

# COMMAND ----------

def typed(bronze_table, types, keys):
    """Read a Bronze table, convert types, split into (good rows, rejected rows).

    types: {column: spark type}. A row is REJECTED when a key is missing, or when a
    value was present in Bronze but could not be converted to its type.
    """
    raw = spark.table(t("bronze", bronze_table))
    cols = [F.expr(f"try_cast(`{c}` AS {ty})").alias(c) for c, ty in types.items()]
    meta = [F.col(c) for c in ("_batch", "_load_date", "_ingested_at")]
    bad_cast = [F.col(f"_raw_{c}").isNotNull() & F.col(c).isNull() for c in types]
    missing_key = [F.col(k).isNull() for k in keys]
    df = raw.select(*cols, *meta, *[F.col(c).alias(f"_raw_{c}") for c in types])
    problem = F.lit(False)
    for cond in bad_cast + missing_key:
        problem = problem | cond
    rejected = df.where(problem)
    good = df.where(~problem).drop(*[f"_raw_{c}" for c in types])
    return raw.count(), good, rejected


def latest(df, keys):
    """Keep only the most recently ingested row per key (a re-sent export replaces the old one)."""
    w = Window.partitionBy(*keys).orderBy(F.col("_ingested_at").desc())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def log(df, table, severity, rule):
    """Add problem rows to the quarantine list, the whole row stored as JSON."""
    data_cols = [c for c in df.columns if not c.startswith("_")]
    quarantine.append(df.select(
        F.lit(table).alias("table_name"),
        F.lit(severity).alias("severity"),
        F.lit(rule).alias("rule"),
        F.to_json(F.struct(*data_cols)).alias("record"),
        F.col("_batch"),
        F.current_timestamp().alias("detected_at"),
    ))


def save(df, name, bronze_rows, rejected, warnings=0):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(t("silver", name))
    summary.append((name, bronze_rows, spark.table(t("silver", name)).count(), rejected, warnings))


def build(bronze_table, silver_name, types, keys, warn_rules=None, dedupe_keys=None):
    """Type, reject, de-duplicate, apply WARN rules, save. Returns the Silver DataFrame."""
    n, good, rejected = typed(bronze_table, types, keys)
    n_rej = rejected.count()
    if n_rej:
        log(rejected, silver_name, "REJECT", "missing key or value that cannot be converted")
    df = latest(good, dedupe_keys or keys)
    n_warn = 0
    for rule, condition in (warn_rules or {}).items():
        flagged = df.where(condition)
        k = flagged.count()
        if k:
            log(flagged, silver_name, "WARN", rule)
            n_warn += k
    save(df, silver_name, n, n_rej, n_warn)
    return spark.table(t("silver", silver_name))

# COMMAND ----------

# MAGIC %md ## Reference tables

# COMMAND ----------

stores = build("stores", "stores",
    {"store_id": "string", "store_name": "string", "city": "string",
     "latitude": "double", "longitude": "double", "manager_email": "string"},
    keys=["store_id"])

products = build("products", "products",
    {"product_id": "string", "product_name": "string", "category": "string", "date_type": "string",
     "shelf_life_days": "int", "case_size": "int", "unit_cost_eur": "decimal(10,2)",
     "unit_price_eur": "decimal(10,2)", "weight_kg": "double", "donatable": "boolean"},
    keys=["product_id"],
    warn_rules={"unit_price_eur below unit_cost_eur": "unit_price_eur < unit_cost_eur"})

calendar = build("calendar_nl", "calendar",
    {"cal_date": "date", "is_holiday": "boolean", "holiday_name": "string", "store_closed": "boolean"},
    keys=["cal_date"])

promotions = build("promotions", "promotions",
    {"promo_id": "string", "product_id": "string", "store_id": "string",
     "start_date": "date", "end_date": "date", "discount_pct": "int"},
    keys=["promo_id"])

# COMMAND ----------

# MAGIC %md ## Transactions

# COMMAND ----------

# Price checks need each product's list price
list_price = products.select("product_id", F.col("unit_price_eur").alias("_list_price"))

n, good, rejected = typed("sales_daily", {
    "sale_date": "date", "store_id": "string", "product_id": "string", "units_sold": "int",
    "revenue_eur": "decimal(10,2)", "avg_price_eur": "decimal(10,2)", "promo_flag": "boolean"},
    keys=["sale_date", "store_id", "product_id"])
if rejected.count():
    log(rejected, "sales", "REJECT", "missing key or value that cannot be converted")
sales = latest(good, ["sale_date", "store_id", "product_id"]).join(list_price, "product_id", "left")
odd_price = sales.where("units_sold > 0 AND (avg_price_eur < 0.3 * _list_price OR avg_price_eur > 1.5 * _list_price)")
n_warn = odd_price.count()
if n_warn:
    log(odd_price, "sales", "WARN", "avg_price_eur outside 0.3-1.5 x list price")
save(sales.drop("_list_price"), "sales", n, rejected.count(), n_warn)

# COMMAND ----------

shelf = products.select("product_id", "shelf_life_days", "case_size")

n, good, rejected = typed("inventory_snapshot", {
    "snapshot_date": "date", "store_id": "string", "product_id": "string", "lot_id": "string",
    "received_date": "date", "date_type": "string", "expiry_date": "date",
    "expiry_estimated": "boolean", "qty_on_hand": "int"},
    keys=["snapshot_date", "store_id", "lot_id"])
if rejected.count():
    log(rejected, "inventory_lots", "REJECT", "missing key or value that cannot be converted")
lots = (latest(good, ["snapshot_date", "store_id", "lot_id"])
        .join(shelf, "product_id", "left")
        .withColumn("days_to_expiry", F.datediff("expiry_date", "snapshot_date"))
        .withColumn("days_since_received", F.datediff("snapshot_date", "received_date")))
rules = {
    "more shelf life than the product allows": "datediff(expiry_date, received_date) > shelf_life_days + 1",
    "FOOD SAFETY: use-by (TGT) lot past its date still on the shelf": "date_type = 'TGT' AND days_to_expiry < 0 AND qty_on_hand > 0",
    "best-before (THT) lot past its date: check quality": "date_type = 'THT' AND days_to_expiry < 0 AND qty_on_hand > 0",
}
n_warn = 0
for rule, cond in rules.items():
    flagged = lots.where(cond)
    k = flagged.count()
    if k:
        log(flagged, "inventory_lots", "WARN", rule)
        n_warn += k
save(lots.drop("case_size"), "inventory_lots", n, rejected.count(), n_warn)

# COMMAND ----------

n, good, rejected = typed("deliveries", {
    "delivery_date": "date", "store_id": "string", "product_id": "string", "lot_id": "string",
    "qty_received": "int", "date_type": "string", "expiry_date": "date"},
    keys=["store_id", "lot_id"])
if rejected.count():
    log(rejected, "deliveries", "REJECT", "missing key or value that cannot be converted")
deliveries = latest(good, ["store_id", "lot_id"]).join(shelf.select("product_id", "case_size"), "product_id", "left")
not_cases = deliveries.where("qty_received % case_size != 0")
n_warn = not_cases.count()
if n_warn:
    log(not_cases, "deliveries", "WARN", "qty_received is not a whole number of cases")
save(deliveries.drop("case_size"), "deliveries", n, rejected.count(), n_warn)

# COMMAND ----------

build("waste_log", "waste",
    {"waste_date": "date", "store_id": "string", "product_id": "string", "lot_id": "string",
     "qty": "int", "outcome": "string", "reason": "string"},
    keys=["waste_date", "store_id", "lot_id", "reason"],
    warn_rules={"unknown waste reason": "reason NOT IN ('expired', 'damaged', 'quality', 'recall') OR reason IS NULL"})

build("markdowns", "markdowns",
    {"markdown_date": "date", "store_id": "string", "product_id": "string", "lot_id": "string",
     "discount_pct": "int", "units_marked": "int"},
    keys=["markdown_date", "store_id", "lot_id"],
    warn_rules={"markdown with no units": "units_marked <= 0"})

build("weather_daily", "weather_actual",
    {"weather_date": "date", "store_id": "string", "temp_max_c": "double",
     "precipitation_mm": "double", "sunshine_hours": "double"},
    keys=["weather_date", "store_id"],
    warn_rules={
        "temperature outside -25..42 C": "temp_max_c < -25 OR temp_max_c > 42",
        "precipitation outside 0..150 mm": "precipitation_mm < 0 OR precipitation_mm > 150",
        "sunshine outside 0..17 hours": "sunshine_hours < 0 OR sunshine_hours > 17",
    })

build("alert_actions", "alert_actions",
    {"action_id": "string", "alert_id": "string", "store_id": "string", "action": "string",
     "units": "int", "action_at": "timestamp", "donated_before_expiry": "boolean"},
    keys=["action_id"],
    warn_rules={"FOOD SAFETY: donation not before expiry": "action = 'donated' AND NOT donated_before_expiry"})

# COMMAND ----------

# MAGIC %md ## Quarantine and summary

# COMMAND ----------

q_schema = "table_name string, severity string, rule string, record string, _batch string, detected_at timestamp"
q = spark.createDataFrame([], q_schema)
for part in quarantine:
    q = q.unionByName(part)
q.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(t("silver", "quarantine"))

result = spark.createDataFrame(summary, "silver_table string, bronze_rows long, silver_rows long, rejected long, warnings long")
# Keep a history of every Silver build (Power BI data-quality page: rows, rejects and warnings over time)
latest_batch = spark.table(t("bronze", "sales_daily")).agg(F.max("_batch")).first()[0]
(result.withColumn("latest_batch", F.lit(latest_batch)).withColumn("loaded_at", F.current_timestamp())
 .write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(t("silver", "load_log")))
display(result)
display(spark.table(t("silver", "quarantine")).groupBy("table_name", "severity", "rule").count().orderBy("table_name"))