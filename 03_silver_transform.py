# Databricks notebook source
# 03 - Silver: fix types, check rules, remove duplicates, keep the rejected rows
from pyspark.sql import functions as F, Window

def bronze(t): return spark.table(f"workspace.retail_bronze.{t}")
def save(df, table):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
def clean(c): return F.when(F.trim(c) == "", None).otherwise(F.trim(c))   # blank -> null

# COMMAND ----------

# Products (from API)
products = (bronze("products")
    .select(F.col("id").cast("int").alias("product_id"), F.col("title").alias("product_name"),
            "category", F.col("price").cast("decimal(10,2)").alias("list_price"))
    .filter("product_id IS NOT NULL")
    .dropDuplicates(["product_id"]))
save(products, "workspace.retail_silver.products")

# COMMAND ----------

def split(df, key, rules):
    """rules = list of (failed_condition, reason). Returns (valid, rejected)."""
    # concat_ws skips nulls, so a row collects every reason it failed
    reason = F.concat_ws(", ", *[F.when(cond, F.lit(text)) for cond, text in rules])
    df = df.withColumn("reject_reason", reason)
    # number the copies of each key among rows that passed the other rules
    w = Window.partitionBy(key, "reject_reason").orderBy(F.col("_ingested_at"))
    df = df.withColumn("_rn", F.row_number().over(w))
    df = df.withColumn("reject_reason",
        F.when((F.col("reject_reason") == "") & (F.col("_rn") > 1), "DUPLICATE_KEY")
         .otherwise(F.col("reject_reason"))).drop("_rn")
    return (df.filter("reject_reason = ''").drop("reject_reason"),
            df.filter("reject_reason <> ''"))

# COMMAND ----------

c = bronze("customers")
for col in ["customer_id", "customer_name", "email", "city"]:
    c = c.withColumn(col, clean(F.col(col)))
good_c, bad_c = split(c, "customer_id", [(F.col("customer_id").isNull(), "MISSING_CUSTOMER_ID")])
save(good_c, "workspace.retail_silver.customers")
save(bad_c, "workspace.retail_silver.rejected_customers")

# COMMAND ----------

o = bronze("orders")
for col in ["order_id", "customer_id", "product_id", "quantity", "unit_price", "order_date"]:
    o = o.withColumn(col, clean(F.col(col)))

# try_* returns null for bad text instead of crashing the whole job
o = (o.withColumn("product_id_t", F.expr("try_cast(product_id AS int)"))
      .withColumn("quantity_t",   F.expr("try_cast(quantity AS int)"))
      .withColumn("price_t",      F.expr("try_cast(unit_price AS decimal(10,2))"))
      .withColumn("date_t",       F.expr("cast(try_to_timestamp(order_date, 'yyyy-MM-dd') AS date)")))

# left joins add a flag; a missing flag means the key is an orphan
ck = spark.table("workspace.retail_silver.customers").select("customer_id", F.lit(1).alias("c_ok"))
pk = spark.table("workspace.retail_silver.products").select(F.col("product_id").alias("product_id_t"), F.lit(1).alias("p_ok"))
o = o.join(ck, "customer_id", "left").join(pk, "product_id_t", "left")

good_o, bad_o = split(o, "order_id", [
    (F.col("order_id").isNull(), "MISSING_ORDER_ID"),
    (F.col("customer_id").isNull(), "MISSING_CUSTOMER_ID"),
    (F.col("customer_id").isNotNull() & F.col("c_ok").isNull(), "UNKNOWN_CUSTOMER"),
    (F.col("p_ok").isNull(), "INVALID_PRODUCT"),
    (F.col("quantity_t").isNull() | (F.col("quantity_t") <= 0), "INVALID_QUANTITY"),
    (F.col("price_t").isNull() | (F.col("price_t") < 0), "INVALID_PRICE"),
    (F.col("date_t").isNull(), "INVALID_DATE"),
])

silver_o = good_o.select("order_id", "customer_id", F.col("product_id_t").alias("product_id"),
    F.col("quantity_t").alias("quantity"), F.col("price_t").alias("unit_price"),
    F.col("date_t").alias("order_date"),
    (F.col("quantity_t") * F.col("price_t")).cast("decimal(12,2)").alias("sales_amount"),
    "_source_file", "_ingested_at")
save(silver_o, "workspace.retail_silver.orders")
# rejected rows keep the ORIGINAL text so someone can investigate
save(bad_o.select("order_id", "customer_id", "product_id", "quantity", "unit_price", "order_date",
                  "reject_reason", "_source_file", "_ingested_at"), "workspace.retail_silver.rejected_orders")

# COMMAND ----------

display(spark.table("workspace.retail_silver.rejected_orders").orderBy("order_id"))
