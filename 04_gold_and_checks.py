# Databricks notebook source
# 04 - Gold: business aggregates, then reconcile the layers
from pyspark.sql import functions as F

orders = spark.table("workspace.retail_silver.orders")
products = spark.table("workspace.retail_silver.products")
def save(df, table):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)

daily = orders.groupBy("order_date").agg(F.count("*").alias("orders"),
    F.sum("quantity").alias("units"), F.sum("sales_amount").alias("revenue"))
save(daily, "workspace.retail_gold.daily_sales")

by_cat = (orders.join(F.broadcast(products), "product_id")        # products is small
    .groupBy("category").agg(F.sum("quantity").alias("units"), F.sum("sales_amount").alias("revenue")))
save(by_cat, "workspace.retail_gold.category_sales")

# COMMAND ----------

def n(t): return spark.table(f"workspace.{t}").count()
def total(t): return spark.table(f"workspace.{t}").agg(F.sum("revenue")).first()[0]

# every Bronze row must be either accepted or rejected
for name in ["orders", "customers"]:
    b, s, r = n(f"retail_bronze.{name}"), n(f"retail_silver.{name}"), n(f"retail_silver.rejected_{name}")
    print(f"{name}: bronze={b} silver={s} rejected={r}")
    assert b == s + r, f"{name}: rows lost or duplicated"

silver_total = spark.table("workspace.retail_silver.orders").agg(F.sum("sales_amount")).first()[0]
print("revenue silver / daily / category:", silver_total,
      total("retail_gold.daily_sales"), total("retail_gold.category_sales"))
assert silver_total == total("retail_gold.daily_sales") == total("retail_gold.category_sales")
print("ALL CHECKS PASSED")

# COMMAND ----------

display(spark.table("workspace.retail_gold.daily_sales").orderBy("order_date"))
