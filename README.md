# End-to-End Retail Analytics ELT Pipeline

An automated, production-style ELT pipeline that incrementally extracts transactional e-commerce data from **PostgreSQL**, loads compressed Parquet batches into **Snowflake** using **`dlt` (data load tool)**, transforms raw data into a **Star Schema with SCD Type 2 historical tracking** via **`dbt`**, and orchestrates the full workflow with **Apache Airflow**.

---

## Architecture Overview

```text
┌───────────────────┐     dlt (PyArrow/Parquet)      ┌──────────────────────────────────────────────────────────┐
│    PostgreSQL     │ ─────────────────────────────► │                        Snowflake                         │
│     (ecom_db)     │   Incremental Merge (5k/batch) │                    (RETAIL_ANALYTICS)                    │
│                   │                                │                                                          │
│ • customers       │                                │  ┌─────────┐    ┌───────────┐    ┌────────────────────┐  │
│ • orders          │                                │  │   RAW   │───►│  STAGING  │───►│     SNAPSHOTS      │  │
│ • order_items     │                                │  └─────────┘    │  (Views)  │    │    (SCD Type 2)    │  │
│ • products        │                                │                 └─────┬─────┘    └─────────┬──────────┘  │
│ • payments        │                                │                       │                    │             │
└───────────────────┘                                │                       ▼                    ▼             │
                                                     │               ┌──────────────┐    ┌──────────────────┐   │
┌────────────────────────────────────────────────┐   │               │ INTERMEDIATE │───►│    ANALYTICS     │   │
│                Apache Airflow                  │   │               │   (Views)    │    │  (Star Schema)   │   │
│  ingest ─► staging ─► snapshot ─► marts ─► test│   │               └──────────────┘    └──────────────────┘   │
└────────────────────────────────────────────────┘   └──────────────────────────────────────────────────────────┘
```

### Tech Stack
* **Source Database:** PostgreSQL (`ecom_db`)
* **Ingestion (`EL`):** Python, `dlt` (`sql_database` source with `pyarrow` Parquet backend)
* **Cloud Data Warehouse:** Snowflake (`RETAIL_ANALYTICS`)
* **Transformation & Modeling (`T`):** `dbt-snowflake` (Staging, SCD Type 2 Snapshots, Intermediate, Star Schema Marts, Data Tests)
* **Orchestration:** Apache Airflow (`BashOperator` DAG with retries & strict dependency chaining)

---

## Key Engineering Highlights

* **Incremental Watermark Ingestion & Deduplication:** Uses `dlt.sources.incremental("updated_at")` paired with `write_disposition="merge"` on primary keys so only new or modified rows are extracted from PostgreSQL and upserted into Snowflake `RAW`.
* **Memory-Safe Parquet Streaming:** Configured `backend = "pyarrow"` and `chunk_size = 5000` in `.dlt/config.toml` to stream 5,000-row batches directly into typed Parquet files for Snowflake's bulk `COPY INTO` engine without memory spikes.
* **Slowly Changing Dimensions (SCD Type 2):** Implemented `dbt snapshot` (`strategy='timestamp'`) on `customers` and `products` (`SNAP_CUSTOMERS`, `SNAP_PRODUCTS`) to preserve historical attribute changes (e.g., customer region moves or product price updates).
* **Point-in-Time Star Schema Modeling:** Built surrogate-key dimensions (`DIM_CUSTOMER`, `DIM_PRODUCT`, `DIM_DATE`) and `FACT_ORDERS` using `LAG(valid_from)` point-in-time range joins so historical orders always map to the exact dimension version active at the time of purchase.
* **Fan-Out Prevention & Automated Quality Gates:** Pre-aggregated `payments` to the `order_id` grain in `INT_ORDER_ITEMS_ENRICHED` to eliminate join multiplication, and enforced 26 automated `dbt test` checks (`unique`, `not_null`, and `relationships` referential integrity).

---

## Warehouse Schema & Data Model (`RETAIL_ANALYTICS`)

| Layer / Schema | Materialization | Models | Purpose |
| :--- | :--- | :--- | :--- |
| **`RAW`** | Table (`MERGE`) | `CUSTOMERS`, `ORDERS`, `ORDER_ITEMS`, `PRODUCTS`, `PAYMENTS` | Landing zone for incremental `dlt` loads + `_DLT_*` state tables. |
| **`STAGING`** | View | `STG_CUSTOMERS`, `STG_ORDERS`, `STG_ORDER_ITEMS`, `STG_PRODUCTS`, `STG_PAYMENTS` | 1:1 cleaning, trimming, case standardization, and `ROUND(..., 2)` precision. |
| **`SNAPSHOTS`** | Table (SCD2) | `SNAP_CUSTOMERS`, `SNAP_PRODUCTS` | Tracks historical versions with `DBT_SCD_ID`, `DBT_VALID_FROM`, `DBT_VALID_TO`. |
| **`INTERMEDIATE`** | View | `INT_ORDER_ITEMS_ENRICHED` | Joins orders, line items, and order-level aggregated payments without fan-out. |
| **`ANALYTICS`** | Table | `DIM_CUSTOMER`, `DIM_PRODUCT`, `DIM_DATE`, `FACT_ORDERS` | BI-ready Star Schema supporting historical point-in-time reporting. |

---

## Pipeline Execution Screenshots

### 1. Incremental Ingestion (`dlt` Batch Logs)
![Batch Ingestion Logs](docs/screenshots/load_to_snowflake.png)

### 2. Snowflake `RAW` Layer Verification
![Snowflake Raw Verification](docs/screenshots/snowflake_verification_after_load.png)

### 3. End-to-End Apache Airflow Orchestration
![Airflow DAG Graph](docs/screenshots/airflow_dag_success.png)

---

## Project Structure

```text
retail-analytics-elt-pipeline/
├── .dlt/
│   ├── config.toml                   # dlt PyArrow backend, chunk_size=5000 & target schema
│   └── secrets.toml.example          # Template for PostgreSQL & Snowflake credentials
├── airflow/
│   └── dags/
│       └── retail_analytics_elt_dag.py  # End-to-end Airflow DAG (5 sequential tasks)
├── dbt_project/
│   ├── dbt_project.yml               # Schema routing & materialization config
│   ├── profiles.yml.example          # Template for Snowflake dbt connection
│   ├── macros/
│   │   └── generate_schema_name.sql  # Custom schema naming without target prefix
│   ├── models/
│   │   ├── staging/                  # sources.yml, staging.yml & 5 stg_* views
│   │   ├── intermediate/             # int_order_items_enriched.sql
│   │   └── marts/
│   │       ├── dimensions/           # dim_customer.sql, dim_product.sql, dim_date.sql
│   │       ├── facts/                # fact_orders.sql
│   │       └── marts.yml             # 26 uniqueness, not-null & relationship tests
│   └── snapshots/
│       ├── snap_customers.sql        # SCD Type 2 customer history
│       └── snap_products.sql         # SCD Type 2 product history
├── pipeline/
│   ├── __init__.py
│   └── postgres_to_snowflake.py      # Incremental dlt extraction & merge script
├── snowflake/
│   └── retail_analytics_setup.sql    # Database & schema initialization script
├── docs/
│   └── screenshots/                  # Pipeline execution & verification proofs
└── requirements.txt
```

---

## How to Run Locally

### 1. Environment Setup
```bash
git clone https://github.com<your-username>/retail-analytics-elt-pipeline.git
cd retail-analytics-elt-pipeline
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 2. Configure Credentials & Snowflake Warehouse
1. Execute `snowflake/retail_analytics_setup.sql` in Snowflake to create `RETAIL_ANALYTICS` and its schemas.
2. Copy `.dlt/secrets.toml.example` to `.dlt/secrets.toml` and fill in your PostgreSQL and Snowflake credentials.
3. Copy `dbt_project/profiles.yml.example` to `dbt_project/profiles.yml` and enter your Snowflake connection details.

### 3. Run Pipeline Manually or via Airflow
```bash
# Option A: Run step-by-step via CLI
python3 -m pipeline.postgres_to_snowflake
cd dbt_project
dbt run --select staging
dbt snapshot
dbt run --select intermediate marts
dbt test

# Option B: Run automated orchestration via Airflow
export AIRFLOW_HOME=\$(pwd)/airflow
airflow standalone
# Open http://localhost:8080 and trigger `retail_analytics_elt_pipeline`
```

