 A Lakeflow Jobs file-arrival trigger fires the job** **Retail Medallion Pipeline (Refined)**** on every new file, which runs Bronze → Silver → Gold on ****serverless** **compute. No manual steps.


## 1. Bronze layer — raw + Auto Loader

Refinements:

* Incremental Auto Loader: only NEW files are ingested each run — the checkpoint remembers every file already processed. A fresh run with no new files writes nothing.
* Ingestion timestamp stamped on every row when it arrives (bronze is an append log, not a reload).



```python
from pyspark.sql import functions as F

query = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("header", "true")
    .schema(bronze_schema)  # explicit all-string schema - no inference
    .load(source_path)
    # stamp every row with the moment it was ingested
    .withColumn("ingestion_timestamp", F.current_timestamp())
    .writeStream
    .outputMode("append")  # new files only - never a full reload
    .option("checkpointLocation", checkpoint_path)
    .trigger(availableNow=True)
    .queryName("bronze_auto_loader")
    .toTable(target_table)
)
query.awaitTermination()
```


## 2. Silver layer 
Refinements:

* **Single table with reject_reason** — NULL means valid; rejected rows carry the reason and stay in the same table. No separate rejected table. Consumers filter `WHERE reject_reason IS NULL`.
* Reads from bronze (inherits every bronze change on the next run).
* **Dedup** on `TransactionID`, **casts** raw strings to real types (`int`, `double`).
* **Mixed-format date parsing** with `try_to_date` + `coalesce` — `try_to_date` returns NULL on impossible dates (e.g. `31/02/2026`) instead of crashing.
* `total_amount` computed as quantity × unit price.

```python
silver_df = (bronze_df.dropDuplicates(["TransactionID"])
    .select(
        F.col("TransactionID").alias("transaction_id"),
        F.coalesce(
            F.try_to_date("SaleDate", "yyyy-MM-dd"),
            F.try_to_date("SaleDate", "dd/MM/yyyy"),
            F.try_to_date("SaleDate", "yyyy/MM/dd"),
        ).alias("sale_date"),
        F.col("StoreID").alias("store_id"),
        F.col("ProductID").alias("product_id"),
        F.col("ProductName").alias("product_name"),
        F.col("Quantity").cast("int").alias("quantity_sold"),
        F.col("UnitPrice").cast("double").alias("unit_price"),
        F.col("ingestion_timestamp"),
    )
    .withColumn("total_amount", F.col("quantity_sold") * F.col("unit_price"))
    .withColumn("reject_reason",
        F.when(F.col("sale_date").isNull(), "invalid or missing date")
         .when(F.col("store_id").isNull(), "missing store")
         .when(F.col("product_name").isNull(), "missing product")
         .when(F.col("quantity_sold").isNull(), "missing quantity")
         .when(F.col("quantity_sold") <= 0, "quantity must be > 0")
         .when(F.col("unit_price").isNull(), "missing unit price")
         .when(F.col("unit_price") <= 0, "unit price must be > 0")))
```

## 3. Gold layer — views, not tables

Refinements:

* **Views instead of tables** — only business columns, always fresh (a VIEW stores just its definition; every query reads the latest silver data).
* **One materialized view** — pre-computed monthly revenue so dashboards read the aggregate instantly.

| Object | Type | Columns |
| --- | --- | --- |
| `vw_sales` | VIEW | sale_date, store_id, product_name, quantity_sold, total_amount (valid rows only) |
| `vw_product_revenue` | VIEW | product_name, total_revenue |
| `vw_store_revenue` | VIEW | store_id, total_revenue |
| `mv_monthly_revenue` | MATERIALIZED VIEW | sale_month, monthly_revenue, transactions |

```python
# Base view: business columns only, valid rows only
spark.sql(f"""
    CREATE OR REPLACE VIEW {gold_schema}.vw_sales AS
    SELECT sale_date, store_id, product_name, quantity_sold, total_amount
    FROM {source_silver}
    WHERE reject_reason IS NULL
""")

# Materialized view: monthly revenue, pre-computed
spark.sql(f"""
    CREATE OR REPLACE MATERIALIZED VIEW {gold_schema}.mv_monthly_revenue AS
    SELECT TRUNC(sale_date, 'MM') AS sale_month,
           ROUND(SUM(total_amount), 2) AS monthly_revenue,
           COUNT(*) AS transactions
    FROM {gold_schema}.vw_sales
    GROUP BY TRUNC(sale_date, 'MM')
""")
```

**`mv_monthly_revenue` — current output** (auto-updated by the pipeline, including test files for March and April):

| sale_month | monthly_revenue | transactions |
| --- | --- | --- |
| 2026-01-01 | 471.25 | 10 |
| 2026-02-01 | 599.75 | 9 |
| 2026-03-01 | 271.00 | 6 |
| 2026-04-01 | 192.50 | 4 |

## 4. Orchestration — job + file-arrival trigger

* Job **Retail Medallion Pipeline (Refined)**: tasks `bronze → silver → gold` chained by dependencies, all on serverless compute (no cluster to manage).
* **File-arrival trigger** on `/Volumes/workspace/default/mini-retail-data-pipeline/` — every new file starts a run automatically (single files and bursts; bursts can share one run, which is safe since bronze is incremental and silver/gold rebuild fully).
* Optional trigger knobs: *Minimum time between triggers* (cooldown) and *Wait after last change* (debounce) to batch arrivals into one run.

## 5. Validation results

| Test | Result |
| --- | --- |
| Initial run (bronze/silver/gold) | All SUCCESS, ~85s; bronze 28 → silver 19 valid + 7 rejected; revenue 1071.00 cross-checked |
| 3 dated files dropped | Trigger fired automatically; bronze +6, silver +6 valid, March 271.00 appeared in the MV |
| Single file dropped | Own triggered run; April 33.00/1 txn appeared in the MV |
| Auto Loader: rerun with no new files | 0 rows re-ingested (checkpoint worked) |
| Auto Loader: new file via job trigger | Exactly the new rows appended (35 → 37 → 38); silver/gold updated on their own |

## Screenshots

Actual screenshots must be captured from the UI (the workspace API cannot render images programmatically). Drop the images next to this file with these names to make the references below resolve:

![Bronze Auto Loader ingestion code](screenshots/bronze_autoloader_code.png)

*Where to capture:* Bronze Ingestion Refined → cell 3 (Auto Loader) — shows the incremental ingestion code above.

![Gold layer materialized view](screenshots/gold_mv_monthly_revenue.png)

*Where to capture:* Gold Ingestion Refined → cell 3 output, or run `SELECT * FROM workspace.gold.mv_monthly_revenue` — shows the monthly revenue view (table above).