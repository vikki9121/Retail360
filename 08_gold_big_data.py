# Databricks notebook source
# 08 - Retail360 Gold: business summaries from the clean big data
from pyspark.sql import functions as F

orders    = spark.table("workspace.retail_silver.orders360")
products  = spark.table("workspace.retail_silver.products")
customers = spark.table("workspace.retail_silver.customers360")

def save(df, table):
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)

def summarise(df, key):
    return df.groupBy(key).agg(F.count("*").alias("orders"),
                               F.sum("quantity").alias("units"),
                               F.sum("sales_amount").alias("revenue"))

# COMMAND ----------

# Cell 2: sales per day
save(summarise(orders, "order_date"), "workspace.retail_gold.daily_sales360")

# COMMAND ----------

# Cell 3: sales per product category (join orders to products)
with_cat = orders.join(F.broadcast(products.select("product_id", "category")), "product_id", "left")
save(summarise(with_cat, "category"), "workspace.retail_gold.category_sales360")

# COMMAND ----------

# Cell 4: sales per customer city (join orders to customers)
with_city = orders.join(customers.select("customer_id", "city"), "customer_id", "left")
save(summarise(with_city, "city"), "workspace.retail_gold.city_sales360")

# COMMAND ----------

# Cell 5: every Gold table must add up to Silver
def totals(df, count_col):
    return df.agg(count_col, F.sum("revenue" if "revenue" in df.columns else "sales_amount")).first()

expected = totals(orders, F.count("*"))
print(f"silver: orders={expected[0]} revenue={expected[1]}")
for name in ["daily_sales360", "category_sales360", "city_sales360"]:
    got = totals(spark.table(f"workspace.retail_gold.{name}"), F.sum("orders"))
    print(f"{name}: orders={got[0]} revenue={got[1]}")
    assert tuple(got) == tuple(expected), f"{name} does not match Silver"
print("ALL CHECKS PASSED")

# COMMAND ----------

display(spark.table("workspace.retail_gold.city_sales360").orderBy(F.desc("revenue")))
