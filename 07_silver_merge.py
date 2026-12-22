# Databricks notebook source
# 07 - Retail360 Silver: clean the big data, remove duplicates, MERGE into Silver
from pyspark.sql import functions as F, Window

FOLDER = "/Volumes/workspace/retail_bronze/landing/retail360/customers"
TARGET = "workspace.retail_silver.orders360"
REJECT = "workspace.retail_silver.rejected_orders360"

def save(df, table):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)

# COMMAND ----------

# Cell 2: load the 5,000 customers (Bronze, then Silver)
raw = (spark.read.option("header", True).csv(FOLDER)
       .withColumn("_source_file", F.col("_metadata.file_path"))
       .withColumn("_ingested_at", F.current_timestamp()))
save(raw, "workspace.retail_bronze.customers360")

customers = (spark.table("workspace.retail_bronze.customers360")
             .filter("customer_id IS NOT NULL")
             .dropDuplicates(["customer_id"]))
save(customers, "workspace.retail_silver.customers360")

# COMMAND ----------

# Cell 3: convert types, look up customer and product, note every failed rule
o = spark.table("workspace.retail_bronze.orders360")
o = (o.withColumn("product_id_t", F.expr("try_cast(product_id AS int)"))
      .withColumn("quantity_t",   F.expr("try_cast(quantity AS int)"))
      .withColumn("price_t",      F.expr("try_cast(unit_price AS decimal(10,2))"))
      .withColumn("date_t",       F.expr("cast(try_to_timestamp(order_date, 'yyyy-MM-dd') AS date)")))

ck = spark.table("workspace.retail_silver.customers360").select("customer_id", F.lit(1).alias("c_ok"))
pk = spark.table("workspace.retail_silver.products").select(F.col("product_id").alias("product_id_t"), F.lit(1).alias("p_ok"))
o = o.join(ck, "customer_id", "left").join(F.broadcast(pk), "product_id_t", "left")

rules = [
    (F.col("order_id").isNull(), "MISSING_ORDER_ID"),
    (F.col("customer_id").isNull(), "MISSING_CUSTOMER_ID"),
    (F.col("customer_id").isNotNull() & F.col("c_ok").isNull(), "UNKNOWN_CUSTOMER"),
    (F.col("p_ok").isNull(), "INVALID_PRODUCT"),
    (F.col("quantity_t").isNull() | (F.col("quantity_t") <= 0), "INVALID_QUANTITY"),
    (F.col("price_t").isNull() | (F.col("price_t") < 0), "INVALID_PRICE"),
    (F.col("date_t").isNull(), "INVALID_DATE"),
]
o = o.withColumn("reject_reason", F.concat_ws(", ", *[F.when(c, F.lit(t)) for c, t in rules]))

# COMMAND ----------

# Cell 4: number repeated order_ids, then split into good and bad
w = Window.partitionBy("order_id", "reject_reason").orderBy(F.col("_ingested_at").desc())
o = o.withColumn("_rn", F.row_number().over(w))
o = o.withColumn("reject_reason",
    F.when((F.col("reject_reason") == "") & (F.col("_rn") > 1), "DUPLICATE_KEY")
     .otherwise(F.col("reject_reason")))

good = o.filter("reject_reason = ''").select(
    "order_id", "customer_id", F.col("product_id_t").alias("product_id"),
    F.col("quantity_t").alias("quantity"), F.col("price_t").alias("unit_price"),
    F.col("date_t").alias("order_date"),
    (F.col("quantity_t") * F.col("price_t")).cast("decimal(12,2)").alias("sales_amount"),
    "_file_name", "_ingested_at")
bad = o.filter("reject_reason <> ''").select(
    "order_id", "customer_id", "product_id", "quantity", "unit_price", "order_date",
    "reject_reason", "_file_name", "_ingested_at")
save(bad, REJECT)

# COMMAND ----------

# Cell 5: MERGE = update the order if it exists, insert it if it does not
if not spark.catalog.tableExists(TARGET):
    good.limit(0).write.saveAsTable(TARGET)          # empty table with the right columns

good.createOrReplaceTempView("new_orders")
result = spark.sql(f"""
    MERGE INTO {TARGET} t
    USING new_orders s
    ON t.order_id = s.order_id
    WHEN MATCHED AND s._ingested_at > t._ingested_at THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
display(result)                                       # rows inserted and updated

# COMMAND ----------

# Cell 6: reconcile, every Bronze row must be good or rejected
b = spark.table("workspace.retail_bronze.orders360").count()
s = spark.table(TARGET).count()
r = spark.table(REJECT).count()
print(f"bronze={b} silver={s} rejected={r}")
display(spark.table(REJECT).groupBy("reject_reason").count().orderBy("reject_reason"))
assert b == s + r, "rows lost or duplicated"
print("ALL CHECKS PASSED")
