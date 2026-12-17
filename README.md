# Databricks Learning Projects

Hands-on medallion-architecture exercises built in Databricks.

## Assignment -1: Retail Sales Medallion Pipeline

Bronze (Auto Loader) → Silver (dedup, type casting, `reject_reason`) → Gold (views + materialized view) for a retail sales CSV with built-in data-quality quirks.

- `Bronze/Silver/Gold Ingestion Refined.ipynb` — the refined pipeline
- `Bronze/Silver/Gold ingestion.ipynb` — earlier drafts
- `Pipeline Refinements.md` — refinement notes
- `Retail Medallion Pipeline (Refined).job.json` — chained job definition (bronze → silver → gold) with a file-arrival trigger
- Tables: `workspace.default.retail_*`, `workspace.bronze.bronze_retail_sales_raw`, `workspace.silver.silver_retail_sales`, `workspace.gold.*`

## Assignment-2: Customers Pipeline

Independent customers pipeline (bronze built, silver/gold pending). Features SCD-style upserts and a schema-drift load (`customers_batch3_2026-12-06_drift.csv`) handled with Auto Loader schema evolution (`addNewColumns` + `schemaHints` + `mergeSchema` on write).

- `Bronze layer.ipynb`, `Silver layer.ipynb`, `Gold layer.ipynb`
- `New Job 2026-12-10 15:33:26.job.json` — placeholder job (unconfigured)
- Tables: `workspace.bronze.bronze_customers_raw`, `workspace.silver.silver_customers` (planned), `workspace.gold.*` (planned)

## queries/

Saved validation queries for the Assignment-2 bronze layer (row count, schema, Delta history, drift old-vs-new).

## Retail Sales Medallion Pipeline.ipynb

Original exploratory notebook from Assignment-1.
