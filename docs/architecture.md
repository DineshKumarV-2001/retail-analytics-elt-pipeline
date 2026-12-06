# System Architecture — Retail Analytics ELT Pipeline

## 1. Architectural Pattern: ELT over ETL

This project implements a modern **ELT (Extract, Load, Transform)** architecture rather than legacy ETL:

* **Extract & Load (`dlt` + `PyArrow`):** Raw transactional data is extracted incrementally from PostgreSQL and loaded directly into Snowflake (`RAW`) in compressed Parquet format with minimal transformation.
* **Transform (`dbt` + Snowflake Compute):** All data cleansing, SCD Type 2 history tracking, fan-out-safe joins, and Star Schema modeling execute inside Snowflake using Snowflake's scalable MPP compute (`COMPUTE_WH`).

### Why ELT?
1. **Zero Data Loss & Re-runnability:** Retaining raw records in `RETAIL_ANALYTICS.RAW` allows downstream `dbt` models to be rebuilt or modified at any time without re-querying the production PostgreSQL database.
2. **Warehouse-Native Performance:** Pushing SQL transformations down to Snowflake leverages vectorized execution and micro-partition pruning rather than bottlenecking on a single Python worker's RAM/CPU.

---

## 2. End-to-End Data Flow

```text
[PostgreSQL: ecom_db]
   │  (SQLAlchemy cursor, chunk_size = 5,000 rows, incremental updated_at filter)
   ▼
[dlt Ingestion Engine]
   │  (PyArrow converts batches -> typed .parquet files -> Snowflake internal stage)
   ▼
[Snowflake: RETAIL_ANALYTICS.RAW]
   │  (Bulk COPY INTO + primary-key MERGE upsert + _DLT_PIPELINE_STATE watermark)
   ▼
[Snowflake: RETAIL_ANALYTICS.STAGING]  (dbt Views)
   │  (Column selection, TRIM/LOWER/UPPER standardization, ROUND(..., 2))
   ├──────────────────────────────────────────┐
   ▼                                          ▼
[Snowflake: RETAIL_ANALYTICS.SNAPSHOTS]   [Snowflake: RETAIL_ANALYTICS.INTERMEDIATE]
   │  (dbt SCD Type 2 timestamp strategy)     │  (dbt View: pre-aggregates payments
   │  (SNAP_CUSTOMERS, SNAP_PRODUCTS)         │   to order_id grain -> prevents fan-out)
   └────────────────────┬─────────────────────┘
                        ▼
[Snowflake: RETAIL_ANALYTICS.ANALYTICS]  (dbt Materialized Tables)
   │  (Star Schema: DIM_CUSTOMER, DIM_PRODUCT, DIM_DATE, FACT_ORDERS)
   ▼
[dbt Data Quality Gate]
      (26 automated tests: unique, not_null, and referential integrity relationships)
```

---

## 3. Layer-by-Layer Design Decisions

### Layer 1: Ingestion (`pipeline/postgres_to_snowflake.py` & `.dlt/`)
* **Incremental Watermark Extraction:** Each of the 5 source tables (`customers`, `orders`, `order_items`, `products`, `payments`) tracks `dlt.sources.incremental("updated_at")`. Subsequent runs query only rows where `updated_at >= last_watermark`, minimizing load on the OLTP source database.
* **Idempotent `MERGE` Disposition:** Because inclusive (`>=`) watermark queries re-extract boundary rows, `write_disposition="merge"` on each table's `primary_key` guarantees idempotency—re-running the pipeline never creates duplicate rows.
* **Bounded Memory Streaming:** Configured `backend = "pyarrow"` and `chunk_size = 5000` in `.dlt/config.toml` so records stream in bounded 5,000-row Arrow batches directly to Parquet files rather than materializing full tables in Python memory.
* **Separation of Config & Secrets:** Non-sensitive performance parameters live in `.dlt/config.toml` (version-controlled), while credentials reside exclusively in `.dlt/secrets.toml` (git-ignored).

### Layer 2: Staging (`RETAIL_ANALYTICS.STAGING` — Views)
* **1:1 Source Abstraction:** Five views (`stg_customers`, `stg_orders`, `stg_order_items`, `stg_products`, `stg_payments`) decouple downstream models from raw schema names and strip internal `_dlt_load_id` / `_dlt_id` metadata columns.
* **Lightweight Standardization:** Applies whitespace trimming (`TRIM`), consistent casing (`LOWER` for emails/statuses, `UPPER` for regions), two-decimal financial rounding (`ROUND(..., 2)`), and row-level line totals (`quantity * unit_price`).
* **Zero Storage Overhead:** Materialized as `VIEW`s so every query reflects the latest `RAW` merge immediately without duplicating storage.

### Layer 3: Historical Tracking (`RETAIL_ANALYTICS.SNAPSHOTS` — SCD Type 2)
* **Problem Solved:** `dlt` merges overwrite mutated rows in `RAW`. Without snapshots, updating a customer's region or a product's price would retroactively alter historical reporting.
* **Implementation:** `snap_customers` and `snap_products` use `dbt snapshot` with `strategy='timestamp'` on `updated_at`, generating surrogate keys (`DBT_SCD_ID`) and validity windows (`DBT_VALID_FROM`, `DBT_VALID_TO`).

### Layer 4: Intermediate (`RETAIL_ANALYTICS.INTERMEDIATE` — Views)
* **Preventing Join Fan-Out:** Because an order can have multiple line items (`order_items`) and multiple payment attempts (`payments`), joining all three tables directly would multiply rows and inflate revenue.
* **Grain Alignment:** `int_order_items_enriched` pre-aggregates `stg_payments` to the `order_id` grain inside a CTE before joining to `stg_order_items` and `stg_orders`, preserving an exact `1 row = 1 order_item_id` grain.

### Layer 5: Analytics Mart (`RETAIL_ANALYTICS.ANALYTICS` — Tables)
* **Star Schema Design:** Materialized as physical `TABLE`s for low-latency BI querying:
  * **Dimensions:** `dim_customer` (SCD2), `dim_product` (SCD2), `dim_date` (10-year calendar spine `2020–2029`).
  * **Fact:** `fact_orders` at the `order_item_id` grain.
* **Point-in-Time Historical Joins:** `fact_orders` joins to `dim_customer` and `dim_product` using `order_date` bounded between `valid_from` and `valid_to` (with `LAG(valid_from) IS NULL` fallback for historical orders placed prior to the initial snapshot load), ensuring 100% point-in-time accuracy.

---

## 4. Orchestration & Reliability (`Apache Airflow`)

The Airflow DAG (`retail_analytics_elt_pipeline`) executes 5 isolated `BashOperator` tasks on a `@daily` schedule:

```text
ingest_postgres_to_snowflake >> dbt_run_staging >> dbt_snapshot >> dbt_run_marts >> dbt_test
```

* **Environment Isolation:** `BashOperator` invokes the dedicated virtual environment binaries (`venv/bin/python3` and `venv/bin/dbt`) directly, preventing dependency collisions with Airflow's own packages.
* **Fail-Fast & Retry Resilience:**
  * `load_info.raise_on_failed_jobs()` forces a non-zero exit code if any Snowflake `COPY`/`MERGE` job fails, immediately halting downstream `dbt` tasks.
  * Configured `retries=2` with `retry_delay=timedelta(minutes=2)` and `max_active_runs=1` to recover from transient network blips without overlapping runs.
* **Automated Data Quality Gate:** `dbt_test` runs 26 schema and referential integrity tests (`unique`, `not_null`, `relationships`) at the end of every run to catch data anomalies immediately.

