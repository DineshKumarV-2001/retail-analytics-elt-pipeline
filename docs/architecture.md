
# Retail Analytics ELT Pipeline

## 1. Architecture Overview

```mermaid
flowchart TD
    A["Local PostgreSQL<br/>Existing ecom_db"]
    B["DLT<br/>Incremental Extraction"]
    C["Snowflake<br/>RAW Layer"]
    D["dbt<br/>Staging Models"]
    E["dbt<br/>Intermediate Models"]
    F["dbt Snapshots<br/>SCD Type 2"]
    G["dbt Marts<br/>Dimensions and Facts"]
    H["Analytics"]

    A --> B --> C --> D --> E --> G
    E --> F
    F --> G
    G --> H

    I["Apache Airflow<br/>Orchestration"]
    I -.-> B
    I -.-> D
    I -.-> F
    I -.-> G
</Code>

## 2. Source

Existing local PostgreSQL database.

Tables:
- customers
- products
- orders
- order_items
- payments

Incremental cursor: updated_at

## 3. Ingestion

DLT extracts incremental records and loads
them into Snowflake using primary-key merge.

## 4. Warehouse

Snowflake contains:
- RAW
- STAGING
- INTERMEDIATE
- ANALYTICS

## 5. Transformation

dbt manages SQL transformations,
data tests and historical snapshots.

## 6. Data Modeling

Star schema:
- dim_customer
- dim_product
- dim_date
- fact_order_items
- fact_payments

Customer history uses SCD Type 2.

## 7. Orchestration

Airflow coordinates ingestion,
snapshots, transformations and testing.

## 8. Business Outcomes

- Revenue analytics
- Product performance
- Customer lifetime value
- Customer history
- Payment analytics
