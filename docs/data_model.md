
# Retail Analytics – Data Model

## 1. Source Database

Database: ecom_db
Technology: PostgreSQL

| Table | Primary Key | Incremental Column |
|---|---|---|
| customers | customer_id | updated_at |
| products | product_id | updated_at |
| orders | order_id | updated_at |
| order_items | order_item_id | updated_at |
| payments | payment_id | updated_at |

## 2. Target Warehouse

Technology: Snowflake

### Dimensions

- dim_customer
- dim_product
- dim_date

### Facts

- fact_order_items
- fact_payments

## 3. Modeling Strategy

- Dimensional modeling
- Star schema
- Surrogate keys
- Natural keys
- SCD Type 2 for customer history

## 4. Fact Table Grain

fact_order_items:
One record per order item.

fact_payments:
One record per payment transaction.

## 5. Historical Tracking

Customer changes are tracked using
dbt snapshots and SCD Type 2 logic.

## 6. Data Quality

- Primary key uniqueness
- Foreign key relationships
- Not-null validations
- Accepted values
- Duplicate detection
