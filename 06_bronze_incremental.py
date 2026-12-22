# Databricks notebook source
# 06 - Retail360: load each order file only once, and record every attempt
import hashlib, os, uuid
from datetime import datetime
from pyspark.sql import functions as F

FOLDER = "/Volumes/workspace/retail_bronze/landing/retail360/orders"
TARGET = "workspace.retail_bronze.orders360"
AUDIT  = "workspace.retail_bronze.file_audit"
COLUMNS = ["order_id", "customer_id", "product_id", "quantity", "unit_price", "order_date"]
run_id = str(uuid.uuid4())[:8]                      # one id for this whole run

spark.sql(f"""CREATE TABLE IF NOT EXISTS {AUDIT} (
  run_id STRING, file_name STRING, source_system STRING, file_arrival_ts TIMESTAMP,
  processed_ts TIMESTAMP, record_count BIGINT, status STRING, error_message STRING, file_hash STRING)""")

def log(name, arrived, count, status, error, file_hash):
    row = [(run_id, name, "pos_csv", arrived, datetime.now(), count, status, error, file_hash)]
    spark.createDataFrame(row, spark.table(AUDIT).schema).write.mode("append").saveAsTable(AUDIT)

# COMMAND ----------

# what was loaded before? (latest successful fingerprint of each file)
loaded = {r.file_name: r.file_hash for r in
          spark.table(AUDIT).filter("status = 'SUCCESS'").orderBy("processed_ts").collect()}
summary = {}

for name in sorted(os.listdir(FOLDER)):
    path = f"{FOLDER}/{name}"
    with open(path, "rb") as f:
        file_hash = hashlib.md5(f.read()).hexdigest()      # fingerprint of the content
    arrived = datetime.fromtimestamp(os.path.getmtime(path))

    if loaded.get(name) == file_hash:                      # same file, same content
        status = "ALREADY_LOADED"
    elif file_hash in loaded.values():                     # same content, different name
        status = "SKIPPED_DUPLICATE"
        log(name, arrived, 0, status, None, file_hash)
    else:
        try:
            df = spark.read.option("header", True).csv(path)
            if df.columns != COLUMNS:
                raise ValueError(f"unexpected columns: {df.columns}")
            count = df.count()
            if count == 0:
                status = "EMPTY"
            else:
                df = (df.withColumn("_file_name", F.lit(name))
                        .withColumn("_source_file", F.col("_metadata.file_path"))
                        .withColumn("_ingested_at", F.current_timestamp()))
                if spark.catalog.tableExists(TARGET):
                    # remove rows from an earlier or half-finished load of this file
                    spark.sql(f"DELETE FROM {TARGET} WHERE _file_name = '{name}'")
                df.write.mode("append").saveAsTable(TARGET)
                status = "SUCCESS"
                loaded[name] = file_hash
            log(name, arrived, count, status, None, file_hash)
        except Exception as e:
            status = "FAILED"                              # one bad file must not stop the others
            log(name, arrived, 0, status, str(e)[:500], file_hash)
    summary[status] = summary.get(status, 0) + 1

# COMMAND ----------

print("run_id:", run_id)
print("this run:", summary)
print("rows in bronze:", spark.table(TARGET).count())
if summary.get("FAILED"):
    raise Exception("Some files failed. Check the file_audit table.")
