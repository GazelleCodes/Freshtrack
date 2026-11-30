# Databricks notebook source
# MAGIC %md
# MAGIC # FreshTrack - Bronze load
# MAGIC
# MAGIC Reads one landing folder from the volume and appends every file to its Bronze Delta table.
# MAGIC
# MAGIC * **Bronze keeps data exactly as received**: every column stays text. Types, rules and
# MAGIC   cleaning happen in Silver.
# MAGIC * Each row gets 4 extra columns: `_batch` (folder name), `_load_date`, `_source_file`, `_ingested_at`.
# MAGIC * **Idempotent**: loading the same folder twice replaces that batch instead of duplicating it.
# MAGIC
# MAGIC Parameters: `catalog` (freshtrack) and `folder` (`backfill` or `dt=YYYY-MM-DD`).

# COMMAND ----------

dbutils.widgets.text("catalog", "freshtrack")
dbutils.widgets.text("folder", "backfill")
catalog = dbutils.widgets.get("catalog")
folder = dbutils.widgets.get("folder")

TABLES = [
    "sales_daily", "inventory_snapshot", "deliveries", "waste_log", "markdowns",
    "promotions", "weather_daily", "calendar_nl", "stores", "products", "alert_actions",
]
base = f"/Volumes/{catalog}/bronze/landing/{folder}"
print(f"Loading {base} into {catalog}.bronze")

# COMMAND ----------

# The export is only complete when _SUCCESS exists (it is uploaded last)
present = {f.name for f in dbutils.fs.ls(base)}
if "_SUCCESS" not in present:
    raise RuntimeError(f"{base} has no _SUCCESS marker: the upload is not complete")
missing = [t for t in TABLES if f"{t}.csv" not in present]
if missing:
    raise RuntimeError(f"Missing files in {base}: {missing}")

# COMMAND ----------

from pyspark.sql import functions as F

load_date = F.lit(folder[3:]).cast("date") if folder.startswith("dt=") else F.current_date()
results = []

for table in TABLES:
    df = (
        spark.read.option("header", True)          # no type guessing: everything stays text
        .csv(f"{base}/{table}.csv")
        .withColumn("_batch", F.lit(folder))
        .withColumn("_load_date", load_date)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )
    target = f"{catalog}.bronze.{table}"
    if spark.catalog.tableExists(target):
        # remove this batch first: re-running the same folder never creates duplicates,
        # and other batches (e.g. the backfill) are never touched
        spark.sql(f"DELETE FROM {target} WHERE _batch = '{folder}'")
    df.write.format("delta").mode("append").saveAsTable(target)
    rows = spark.table(target).where(F.col("_batch") == folder).count()
    results.append((table, rows))
    print(f"{table:<20} {rows:>9,} rows")

# COMMAND ----------

display(spark.createDataFrame(results, "table string, rows_loaded long"))