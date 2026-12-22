# Databricks notebook source
# 09 - Retail360: keep customer history (SCD Type 2)
from pyspark.sql import functions as F

HISTORY = "workspace.retail_silver.customer_history360"
CHANGES = "/Volumes/workspace/retail_bronze/landing/retail360_changes"
CHANGE_DATE = "2026-12-15"
COLS = ["customer_id", "customer_name", "email", "city"]

# COMMAND ----------

# Cell 2: first run only - every customer starts with one current row
if not spark.catalog.tableExists(HISTORY):
    (spark.table("workspace.retail_silver.customers360").select(*COLS)
          .withColumn("valid_from", F.to_date(F.lit("2026-09-01")))
          .withColumn("valid_to", F.lit(None).cast("date"))
          .withColumn("is_current", F.lit(True))
          .write.saveAsTable(HISTORY))
print("history rows:", spark.table(HISTORY).count())

# COMMAND ----------

# Cell 3: SIMULATED change file - 3 customers move city, 1 new customer joins
import os
os.makedirs(CHANGES, exist_ok=True)
old = (spark.table("workspace.retail_silver.customers360")
       .filter("customer_id IN ('C00001', 'C00002', 'C00003')")
       .orderBy("customer_id").select(*COLS).collect())
with open(f"{CHANGES}/customers_changes.csv", "w") as f:
    f.write(",".join(COLS) + "\n")
    for r in old:
        new_city = "Delhi" if r["city"] == "Pune" else "Pune"
        f.write(f"{r['customer_id']},{r['customer_name']},{r['email']},{new_city}\n")
    f.write("C05001,Customer 5001,customer5001@example.com,Chennai\n")

# COMMAND ----------

# Cell 4: compare the file with the current rows
changes = spark.read.option("header", True).csv(f"{CHANGES}/customers_changes.csv")
current = spark.table(HISTORY).filter("is_current")

joined = changes.alias("s").join(current.alias("t"), "customer_id", "left")
is_new = F.col("t.is_current").isNull()
is_changed = F.col("t.is_current") & ~(
    F.col("s.customer_name").eqNullSafe(F.col("t.customer_name"))
    & F.col("s.email").eqNullSafe(F.col("t.email"))
    & F.col("s.city").eqNullSafe(F.col("t.city")))

new_or_changed = joined.filter(is_new | is_changed).select(
    "customer_id", "s.customer_name", "s.email", "s.city", is_new.alias("is_new"))

new_count = new_or_changed.filter("is_new").count()
changed_count = new_or_changed.filter("NOT is_new").count()
print(f"new={new_count} changed={changed_count}")

# COMMAND ----------

# Cell 5: one MERGE closes the old row AND adds the new row
# merge_key filled -> matches the old row (close it); merge_key empty -> never matches (insert)
close_old = new_or_changed.filter("NOT is_new").withColumn("merge_key", F.col("customer_id"))
add_new = new_or_changed.withColumn("merge_key", F.lit(None).cast("string"))
close_old.unionByName(add_new).createOrReplaceTempView("staged_customers")

spark.sql(f"""
MERGE INTO {HISTORY} t
USING staged_customers s
ON t.customer_id = s.merge_key AND t.is_current
WHEN MATCHED THEN UPDATE SET is_current = false, valid_to = DATE'{CHANGE_DATE}'
WHEN NOT MATCHED THEN INSERT (customer_id, customer_name, email, city, valid_from, valid_to, is_current)
  VALUES (s.customer_id, s.customer_name, s.email, s.city, DATE'{CHANGE_DATE}', NULL, true)
""")

# COMMAND ----------

# Cell 6: checks, then look at the history
h = spark.table(HISTORY)
total = h.count()
current_rows = h.filter("is_current").count()
customers_with_current = h.filter("is_current").select("customer_id").distinct().count()
all_customers = h.select("customer_id").distinct().count()
print(f"total={total} current={current_rows} customers={all_customers}")
assert current_rows == customers_with_current == all_customers, "each customer needs exactly one current row"
print("ALL CHECKS PASSED")
display(h.filter("customer_id IN ('C00001', 'C00002', 'C00003', 'C05001')").orderBy("customer_id", "valid_from"))
