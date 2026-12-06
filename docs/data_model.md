# Retail Analytics – Data Model

## 1. Source Database (OLTP)

* **Database:** `ecom_db`
* **Technology:** PostgreSQL
* **Ingestion Strategy:** Incremental watermark extraction via `dlt` (`updated_at`) with primary-key `MERGE` into `RETAIL_ANALYTICS.RAW`.

| Source Table | Primary Key | Incremental Cursor | Description |
| :--- | :--- | :--- | :--- |
| `customers` | `customer_id` | `updated_at` | Customer profile, contact email, and geographic region. |
| `products` | `product_id` | `updated_at` | Product catalog, category, unit price, and active status. |
| `orders` | `order_id` | `updated_at` | Order header, customer reference, order timestamp, status, and region. |
| `order_items` | `order_item_id` | `updated_at` | Individual line items, quantities, and unit prices per order. |
| `payments` | `payment_id` | `updated_at` | Payment transactions, payment methods, amounts, and statuses. |

---

## 2. Target Star Schema (`RETAIL_ANALYTICS.ANALYTICS`)

All analytics models are materialized as physical **`TABLE`s** in Snowflake's `ANALYTICS` schema for low-latency BI querying.

### Star Schema Entity-Relationship Diagram

```text
                    ┌──────────────────────────┐
                    │       DIM_CUSTOMER       │
                    │  (SCD Type 2 Dimension)  │
                    ├──────────────────────────┤
                    │ PK  customer_sk          │
                    │ NK  customer_id          │
                    │     first_name           │
                    │     last_name            │
                    │     full_name            │
                    │     email                │
                    │     region               │
                    │     valid_from           │
                    │     valid_to             │
                    │     is_current           │
                    └────────────┬─────────────┘
                                 │ 1
                                 │
                                 │ *
┌──────────────────────┐    ┌────┴─────────────────────┐    ┌──────────────────────────┐
│       DIM_DATE       │    │       FACT_ORDERS        │    │       DIM_PRODUCT        │
│ (Calendar Dimension) │    │  (Line-Item Fact Table)  │    │  (SCD Type 2 Dimension)  │
├──────────────────────┤  1 ├──────────────────────────┤ *  ├──────────────────────────┤
│ PK  date_key         │────│ PK  order_item_id        │────│ PK  product_sk           │
│     full_date        │    │ FK  customer_sk          │    │ NK  product_id           │
│     year             │    │ FK  product_sk           │    │     product_name         │
│     quarter          │    │ FK  date_key             │    │     category             │
│     month            │    │ DD  order_id             │    │     unit_price           │
│     month_name       │    │     order_date           │    │     is_active            │
│     day_of_month     │    │     order_status         │    │     valid_from           │
│     day_name         │    │     order_region         │    │     valid_to             │
│     is_weekend       │    │     payment_method       │    │     is_current           │
└──────────────────────┘    │     payment_status       │    └──────────────────────────┘
                            │     quantity             │
                            │     unit_price           │
                            │     line_total           │
                            │     order_paid_amount    │
                            └──────────────────────────┘
```

*(PK = Primary Key / Surrogate Key, NK = Natural Key, FK = Foreign Key, DD = Degenerate Dimension)*

---

## 3. Fact & Dimension Definitions

### Fact Table: `FACT_ORDERS`
* **Grain:** **One row per order line item (`order_item_id`)**.
* **Why Line-Item Grain?** Preserves atomic visibility into both **product-level metrics** (units sold, category revenue) and **order-level context** (`order_id` degenerate dimension, order status, and order-level payment status).
* **Fan-Out Protection:** Upstream intermediate model `INT_ORDER_ITEMS_ENRICHED` pre-aggregates `STG_PAYMENTS` to the `order_id` grain before joining to `STG_ORDER_ITEMS`, preventing duplicate row multiplication when orders have multiple payment records.

| Column | Type | Key / Role | Description |
| :--- | :--- | :--- | :--- |
| `order_item_id` | `NUMBER` | Primary Key | Unique identifier for each line item in an order. |
| `order_id` | `NUMBER` | Degenerate Dim | Parent order identifier for order-level grouping (`COUNT(DISTINCT order_id)`). |
| `customer_sk` | `VARCHAR` | Foreign Key | Point-in-time surrogate key referencing `DIM_CUSTOMER.customer_sk`. |
| `product_sk` | `VARCHAR` | Foreign Key | Point-in-time surrogate key referencing `DIM_PRODUCT.product_sk`. |
| `date_key` | `NUMBER` | Foreign Key | Smart integer date key (`YYYYMMDD`) referencing `DIM_DATE.date_key`. |
| `order_date` | `DATE` | Attribute | Calendar date the order was placed. |
| `order_status` | `VARCHAR` | Attribute | Standardized order lifecycle status (e.g., `completed`, `pending`, `cancelled`). |
| `order_region` | `VARCHAR` | Attribute | Geographic region recorded on the order at checkout. |
| `payment_method` | `VARCHAR` | Attribute | Payment instrument used (e.g., `credit_card`, `upi`, `net_banking`). |
| `payment_status` | `VARCHAR` | Attribute | Aggregated payment state (`completed`, `failed`, or `unpaid`). |
| `quantity` | `NUMBER` | Additive Measure | Number of units purchased for this line item. |
| `unit_price` | `NUMBER` | Non-Additive | Historical unit price at the time of order. |
| `line_total` | `NUMBER` | Additive Measure | Total line-item revenue (`ROUND(quantity * unit_price, 2)`). |
| `order_paid_amount` | `NUMBER` | Semi-Additive | Total completed payment amount at the parent `order_id` level. |

---

### Dimension 1: `DIM_CUSTOMER` (SCD Type 2)
* **Source:** `RETAIL_ANALYTICS.SNAPSHOTS.SNAP_CUSTOMERS`
* **Keys:** `customer_sk` (Surrogate Key from `dbt_scd_id`), `customer_id` (Natural Key).
* **Tracked Attributes:** `first_name`, `last_name`, `full_name`, `email`, `region`.
* **Validity Columns:** `valid_from`, `valid_to` (`NULL` for active record), and `is_current` (`BOOLEAN`).

### Dimension 2: `DIM_PRODUCT` (SCD Type 2)
* **Source:** `RETAIL_ANALYTICS.SNAPSHOTS.SNAP_PRODUCTS`
* **Keys:** `product_sk` (Surrogate Key from `dbt_scd_id`), `product_id` (Natural Key).
* **Tracked Attributes:** `product_name`, `category`, `unit_price`, `is_active`.
* **Validity Columns:** `valid_from`, `valid_to` (`NULL` for active record), and `is_current` (`BOOLEAN`).

### Dimension 3: `DIM_DATE` (Calendar Spine)
* **Coverage:** 10-year pre-generated date spine (`2020-01-01` through `2029-12-31`, 3,650 rows).
* **Attributes:** `date_key` (`YYYYMMDD`), `full_date`, `year`, `quarter`, `month`, `month_name`, `day_of_month`, `day_name`, `is_weekend`.

---

## 4. Historical Tracking (SCD Type 2 & Point-in-Time Joins)

1. **Snapshot Capture (`dbt snapshot`):** Both `snap_customers` and `snap_products` use `strategy='timestamp'` on `updated_at`. When a customer changes regions or a product changes price, `dbt` closes the previous record (`dbt_valid_to = updated_at`) and inserts a new active record (`dbt_valid_to = NULL`).
2. **Point-in-Time Fact Resolution (`FACT_ORDERS`):**
   * `FACT_ORDERS` joins to `DIM_CUSTOMER` and `DIM_PRODUCT` on the natural key (`customer_id` / `product_id`) **and** matches `order_date` within `[valid_from, valid_to)`.
   * For historical orders placed prior to a dimension's initial snapshot `valid_from` timestamp, a `LAG(valid_from) IS NULL` boundary condition maps those orders cleanly to the earliest recorded dimension version.

---

## 5. Data Quality & Automated Testing (26 Tests)

Every Airflow run executes `dbt test` across Staging and Mart layers:

| Layer | Test Type | Columns Validated |
| :--- | :--- | :--- |
| **Staging (`5` views)** | `unique` & `not_null` | `customer_id`, `product_id`, `order_id`, `order_item_id`, `payment_id` |
| **Dimensions (`3` tables)** | `unique` & `not_null` | `customer_sk`, `product_sk`, `date_key` |
| **Dimensions (`2` SCD2)** | `not_null` | `customer_id`, `product_id` |
| **Fact (`FACT_ORDERS`)** | `unique` & `not_null` | `order_item_id`, `customer_sk`, `product_sk`, `date_key` |
| **Fact (`FACT_ORDERS`)** | `relationships` (FK Integrity) | `customer_sk -> dim_customer`, `product_sk -> dim_product`, `date_key -> dim_date` |

---

## 6. Sample Analytical Queries

### Revenue & Order Volume by Product Category (Point-in-Time Accurate)
```sql
SELECT
    p.category,
    COUNT(DISTINCT f.order_id) AS total_orders,
    SUM(f.quantity) AS total_units_sold,
    SUM(f.line_total) AS total_revenue
FROM RETAIL_ANALYTICS.ANALYTICS.FACT_ORDERS f
JOIN RETAIL_ANALYTICS.ANALYTICS.DIM_PRODUCT p
    ON f.product_sk = p.product_sk
WHERE f.order_status = 'completed'
GROUP BY p.category
ORDER BY total_revenue DESC;
```

### Weekday vs. Weekend Revenue Performance by Customer Region
```sql
SELECT
    c.region AS customer_region,
    d.is_weekend,
    COUNT(DISTINCT f.order_id) AS orders_count,
    SUM(f.line_total) AS gross_revenue
FROM RETAIL_ANALYTICS.ANALYTICS.FACT_ORDERS f
JOIN RETAIL_ANALYTICS.ANALYTICS.DIM_CUSTOMER c
    ON f.customer_sk = c.customer_sk
JOIN RETAIL_ANALYTICS.ANALYTICS.DIM_DATE d
    ON f.date_key = d.date_key
GROUP BY c.region, d.is_weekend
ORDER BY c.region, d.is_weekend;
```

