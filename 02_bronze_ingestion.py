# Databricks notebook source
# 02 - Bronze: keep the data as received (CSV + API), only add load metadata
import json, os, urllib.request
from pyspark.sql import functions as F

LANDING = "/Volumes/workspace/retail_bronze/landing"
API_URL = "https://dummyjson.com/products?limit=0"   # limit=0 returns all products

def add_meta(df):
    return (df.withColumn("_source_file", F.col("_metadata.file_path"))   # which file the row came from
              .withColumn("_ingested_at", F.current_timestamp()))         # when we loaded it

def save(df, table):
    # full load: overwrite, so running twice does not double the rows
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)

# COMMAND ----------

# CSV source: no inferSchema, so every column stays a string and bad values survive
for name in ["customers", "orders"]:
    df = spark.read.option("header", True).csv(f"{LANDING}/{name}/")
    save(add_meta(df), f"workspace.retail_bronze.{name}")

# COMMAND ----------

# API source: call -> save raw JSON to landing -> load from that file
try:
    req = urllib.request.Request(API_URL, headers={"User-Agent": "retail-learning-project"})
    with urllib.request.urlopen(req, timeout=20) as r:      # never call an API without a timeout
        payload = json.loads(r.read())
    if not payload.get("products"):
        raise ValueError("API returned no products")
    api_mode = "LIVE"
except Exception as e:
    # Databricks Free Edition limits outbound internet, so we may land here
    print(f"API call failed ({type(e).__name__}: {e}). Using SIMULATED response.")
    cats = ["beauty", "furniture", "groceries", "fragrances"]
    payload = {"products": [{"id": i, "title": f"Sample product {i}",
                             "category": cats[i % 4], "price": float(i * 10)} for i in range(1, 21)]}
    api_mode = "SIMULATED"

os.makedirs(f"{LANDING}/products_api", exist_ok=True)
with open(f"{LANDING}/products_api/products.json", "w") as f:
    json.dump(payload, f)                                   # raw copy lets us replay without the API

raw = spark.read.option("multiLine", True).json(f"{LANDING}/products_api/")
products = (add_meta(raw)
    .select(F.explode("products").alias("p"), "_source_file", "_ingested_at")   # one row per product
    .select("p.id", "p.title", "p.category", "p.price", "_source_file", "_ingested_at")
    .withColumn("_api_mode", F.lit(api_mode)))              # be honest about live vs simulated
save(products, "workspace.retail_bronze.products")

# COMMAND ----------

for t in ["customers", "orders", "products"]:
    print(t, spark.table(f"workspace.retail_bronze.{t}").count())
print("API mode:", api_mode)
