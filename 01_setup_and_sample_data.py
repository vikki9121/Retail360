# Databricks notebook source
# 01 - Create schemas, the landing volume and synthetic CSV files (all data is fake)

for s in ["retail_bronze", "retail_silver", "retail_gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS workspace.{s}")        # one schema per medallion layer
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.retail_bronze.landing")  # folder for raw files

# COMMAND ----------

LANDING = "/Volumes/workspace/retail_bronze/landing"

customers = """customer_id,customer_name,email,city
C001,Asha Test,asha@example.com,Chennai
C002,Ravi Test,ravi@example.com,Bengaluru
C003,Meena Test,meena@example.com,Madurai
C004,John Test,john@example.com,Hyderabad
C005,Sara Test,sara@example.com,Pune
C005,Sara Test,sara@example.com,Pune
,No Id Test,noid@example.com,Delhi
"""

# unit_price is the price AT THE TIME OF SALE, not today's catalogue price
orders = """order_id,customer_id,product_id,quantity,unit_price,order_date
O001,C001,1,2,10.00,2026-12-01
O002,C002,2,1,20.00,2026-12-01
O003,C003,3,3,30.00,2026-12-01
O004,C004,4,1,40.00,2026-12-02
O005,C005,5,2,50.00,2026-12-02
O006,C001,6,1,60.00,2026-12-02
O007,C002,7,2,15.00,2026-12-03
O008,C003,8,1,25.00,2026-12-03
O009,C004,9,4,5.00,2026-12-03
O010,C005,10,1,100.00,2026-12-03
O010,C005,10,1,100.00,2026-12-03
O011,,1,1,10.00,2026-12-03
O012,C001,2,1,20.00,2026-13-45
O013,C002,3,-2,30.00,2026-12-03
O014,C003,4,1,abc,2026-12-03
O015,C004,9999,1,10.00,2026-12-03
O016,C999,5,1,50.00,2026-12-03
O017,,1,-2,10.00,2026-12-03
"""

# COMMAND ----------

import os
for name, body in [("customers", customers), ("orders", orders)]:
    os.makedirs(f"{LANDING}/{name}", exist_ok=True)               # one folder per dataset
    with open(f"{LANDING}/{name}/{name}.csv", "w") as f:          # same name, so reruns overwrite
        f.write(body)
print("CSV files written")
