# Databricks notebook source
# MAGIC %md
# MAGIC # FreshTrack - Bronze load
# MAGIC
# MAGIC Reads one landing folder from the volume and writes every file to its Bronze Delta table.
# MAGIC
# MAGIC * **Bronze keeps data exactly as received**: every column stays text. Types, rules and
# MAGIC   cleaning happen in Silver.
# MAGIC * Each row gets 4 extra columns: `_batch` (folder name), `_load_date`, `_source_file`, `_ingested_at`.
# MAGIC * **Idempotent and atomic**: loading a folder replaces that batch in ONE transaction
# MAGIC   (Delta `replaceWhere`). If the write fails, the old rows of that batch are still there;
# MAGIC   other batches (e.g. the backfill) are never touched.
# MAGIC
# MAGIC Parameters: `catalog` (freshtrack) and `folder` (`backfill` or `dt=YYYY-MM-DD`).

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "freshtrack")
dbutils.widgets.text("folder", "backfill")
catalog = dbutils.widgets.get("catalog").strip()
folder = dbutils.widgets.get("folder").strip()

# The folder name goes into a filter, so only accept the two valid shapes
if not re.fullmatch(r"backfill|dt=\d{4}-\d{2}-\d{2}", folder):
    raise ValueError(f"folder must be 'backfill' or 'dt=YYYY-MM-DD', got {folder!r}")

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
    writer = df.write.format("delta")
    if spark.catalog.tableExists(target):
        # One transaction: replace only this batch's rows. Re-running never duplicates,
        # a failed run leaves the previous version in place, other batches are untouched.
        writer.mode("overwrite").option("replaceWhere", f"_batch = '{folder}'").saveAsTable(target)
    else:
        writer.mode("append").saveAsTable(target)      # first load ever: create the table
    rows = spark.table(target).where(F.col("_batch") == folder).count()
    results.append((table, rows))
    print(f"{table:<20} {rows:>9,} rows")

# COMMAND ----------

display(spark.createDataFrame(results, "table string, rows_loaded long"))