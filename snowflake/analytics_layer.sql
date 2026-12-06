USE ROLE ACCOUNTADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE RETAIL_ANALYTICS;
USE SCHEMA ANALYTICS;

-- 1. Product Category Analysis
SELECT
    p.category,
    SUM(f.quantity) AS total_units_sold,
    SUM(f.line_total) AS total_revenue
FROM FACT_ORDERS f
JOIN DIM_PRODUCT p
    ON f.product_sk = p.product_sk
GROUP BY p.category
ORDER BY total_revenue DESC;

-- 2. Top 10 Customers Analysis
SELECT
    c.first_name,
    c.region,
    COUNT(DISTINCT f.order_id) AS total_orders,
    SUM(f.line_total) AS total_spent
FROM FACT_ORDERS f
JOIN DIM_CUSTOMER c
    ON f.customer_sk = c.customer_sk
GROUP BY c.first_name, c.region
ORDER BY total_spent DESC
LIMIT 10;
