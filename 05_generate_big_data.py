# Databricks notebook source
# 05 - Retail360: generate large synthetic data (all fake)
# customers: 1 file, key = customer_id
# orders:    1 file per day, key = order_id, links to customer_id and product_id
import os, random, shutil
from collections import Counter
from datetime import date, timedelta

BASE = "/Volumes/workspace/retail_bronze/landing/retail360"   # new folder, old files untouched
N_CUSTOMERS, N_DAYS, ORDERS_PER_DAY = 5000, 100, 1000
START = date(2026, 9, 1)
random.seed(360)                      # same seed = same data on every run

shutil.rmtree(BASE, ignore_errors=True)        # start clean, so reruns never pile up
os.makedirs(f"{BASE}/customers")
os.makedirs(f"{BASE}/orders")

# COMMAND ----------

cities = ["Chennai", "Bengaluru", "Madurai", "Hyderabad", "Pune", "Delhi", "Mumbai", "Coimbatore"]
with open(f"{BASE}/customers/customers.csv", "w") as f:
    f.write("customer_id,customer_name,email,city\n")
    for i in range(1, N_CUSTOMERS + 1):
        f.write(f"C{i:05d},Customer {i},customer{i}@example.com,{random.choice(cities)}\n")

# COMMAND ----------

# about 3 in every 100 orders get one planted problem
ERRORS = ["MISSING_CUSTOMER_ID", "UNKNOWN_CUSTOMER", "INVALID_PRODUCT",
          "INVALID_QUANTITY", "INVALID_PRICE", "INVALID_DATE"]
planted = Counter()
order_no = 0

for d in range(N_DAYS):
    day = START + timedelta(days=d)
    rows = []
    for _ in range(ORDERS_PER_DAY):
        order_no += 1
        r = {"order_id": f"O{order_no:07d}",
             "customer_id": f"C{random.randint(1, N_CUSTOMERS):05d}",
             "product_id": str(random.randint(1, 194)),
             "quantity": str(random.randint(1, 5)),
             "unit_price": f"{random.randint(100, 50000) / 100:.2f}",   # price at time of sale
             "order_date": day.isoformat()}
        roll = random.random()
        if roll < 0.03:
            err = random.choice(ERRORS)
            planted[err] += 1
            if err == "MISSING_CUSTOMER_ID": r["customer_id"] = ""
            if err == "UNKNOWN_CUSTOMER":    r["customer_id"] = "C99999"
            if err == "INVALID_PRODUCT":     r["product_id"] = "9999"
            if err == "INVALID_QUANTITY":    r["quantity"] = "-1"
            if err == "INVALID_PRICE":       r["unit_price"] = "abc"
            if err == "INVALID_DATE":        r["order_date"] = "2026-13-45"
        line = ",".join(r.values())
        rows.append(line)
        if 0.03 <= roll < 0.04:          # about 1 in 100 good orders is sent twice
            rows.append(line)
            planted["DUPLICATE_KEY"] += 1
    with open(f"{BASE}/orders/orders_{day:%Y%m%d}.csv", "w") as f:
        f.write("order_id,customer_id,product_id,quantity,unit_price,order_date\n")
        f.write("\n".join(rows) + "\n")

# COMMAND ----------

# the answer sheet: later steps must match these numbers
total_rows = order_no + planted["DUPLICATE_KEY"]
rejected = sum(planted.values())
print("customers:", N_CUSTOMERS)
print("order files:", len(os.listdir(f"{BASE}/orders")))
print("order rows:", total_rows)
print("expected good orders:", total_rows - rejected)
print("expected rejected:", rejected)
for k, v in sorted(planted.items()):
    print(" ", k, v)
