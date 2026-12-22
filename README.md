# Retail360: Retail Data Engineering on Databricks

A personal learning project on Databricks Free Edition (serverless). All customer and order data is synthetic.
It is not a production system.

```
CSV files (customers, daily orders) ─┐
                                     ├─> landing volume ─> Bronze ─> Silver ─> Gold ─> Dashboard
REST API (DummyJSON products) ───────┘                                  └─> rejected rows
```

![Dashboard](screenshots/dashboard.png)
![Job run](screenshots/job.png)

**Stack:** PySpark, Delta Lake, Unity Catalog volumes and schemas, Databricks Jobs, AI/BI Dashboard.

## Notebooks (run in this order)

| Notebook | What it does |
|---|---|
| 01_setup_and_sample_data | Creates schemas, a volume and small sample CSVs with planted errors |
| 02_bronze_ingestion | Loads CSVs as strings and the products API (saves raw JSON first) |
| 03_silver_transform | Cleans, types, validates; keeps rejected rows with reasons |
| 04_gold_and_checks | Daily and category sales, with reconciliation checks |
| 05_generate_big_data | 5,000 customers and 100 daily order files (~101K rows). **Deletes and recreates its folder** |
| 06_bronze_incremental | Loads only new or changed files, using an audit table and file hash |
| 07_silver_merge | Validates, removes duplicate order IDs, MERGE into Silver |
| 08_gold_big_data | Daily, category and city sales; each must match Silver |
| 09_customer_history_scd2 | SCD Type 2 customer history with a Delta MERGE |

Job `retail360_daily`: 06 → 07 → 08.

## Results from my Databricks run

| Item | Value |
|---|---|
| Orders after the extra day file: Bronze / Silver / rejected | 101,983 / 97,998 / 3,985 |
| Revenue in Silver and all three Gold tables | 73,038,159.06 |
| Customer history: total rows / current rows | 5,004 / 5,001 |
| Manual job run | Succeeded in 1m 35s |

Silver (97,998) was printed by the run. Bronze and rejected are calculated from the earlier run plus 1,000 valid orders.

## Data quality rules
Missing order ID, missing or unknown customer, invalid product, quantity not above zero,
invalid or negative price, invalid date, duplicate order ID.

## Status

**Implemented and tested on Databricks**
- CSV and live API ingestion
- Validation with rejected tables and reconciliation
- Incremental file load: new files load once, a rerun skips them
- MERGE inserting new orders
- Gold reconciliation, job run, dashboard
- SCD Type 2, first run

**Implemented, not fully tested**
- Audit statuses for duplicate, empty and failed files (tried locally only)
- MERGE updating an existing order with a newer record
- SCD Type 2 rerun (tried locally with a stand-in for MERGE)
- Daily schedule (created, left paused)
- Downstream tasks stopping when an upstream task fails

**Simulated**
- All source data, the extra day of orders, and the customer changes
- API fallback data if the call fails (not needed in my run)

**Planned**
- Order corrections, deletes and late data
- Schema changes and failure recovery
- API authentication, pagination and retries
- Process only new Bronze rows in Silver
- Use customer history in Gold
- Performance, security and monitoring work; CI

## Known limitations
- If a corrected file removes or invalidates an order, the old row stays in Silver.
- 07 reads all of Bronze on every run.
- Gold city sales use each customer's original city, not the history table.
- Using Delta Lake does not by itself make this pipeline exactly-once.
