WITH customer_dim AS (
    SELECT
        *,
        LAG(valid_from) OVER (PARTITION BY customer_id ORDER BY valid_from) AS prev_valid_from
    FROM {{ ref('dim_customer') }}
),

product_dim AS (
    SELECT
        *,
        LAG(valid_from) OVER (PARTITION BY product_id ORDER BY valid_from) AS prev_valid_from
    FROM {{ ref('dim_product') }}
)

SELECT
    oi.order_item_id,
    oi.order_id,
    c.customer_sk,
    p.product_sk,
    TO_NUMBER(TO_CHAR(oi.order_date::DATE, 'YYYYMMDD')) AS date_key,
    oi.order_date::DATE AS order_date,
    oi.order_status,
    oi.order_region,
    oi.payment_method,
    oi.payment_status,
    oi.quantity,
    oi.unit_price,
    oi.line_total,
    oi.order_paid_amount
FROM {{ ref('int_order_items_enriched') }} oi
LEFT JOIN customer_dim c
    ON oi.customer_id = c.customer_id
    AND (oi.order_date >= c.valid_from OR c.prev_valid_from IS NULL)
    AND (oi.order_date < c.valid_to OR c.valid_to IS NULL)
LEFT JOIN product_dim p
    ON oi.product_id = p.product_id
    AND (oi.order_date >= p.valid_from OR p.prev_valid_from IS NULL)
    AND (oi.order_date < p.valid_to OR p.valid_to IS NULL)

