WITH orders AS (
    SELECT * FROM {{ ref('stg_orders') }}
),

order_items AS (
    SELECT * FROM {{ ref('stg_order_items') }}
),

-- Pre-aggregate payments to order_id grain to prevent fan-out duplication
payments_by_order AS (
    SELECT
        order_id,
        SUM(CASE WHEN payment_status = 'completed' THEN amount ELSE 0 END) AS total_paid_amount,
        MAX(payment_method) AS payment_method,
        MAX(payment_status) AS payment_status
    FROM {{ ref('stg_payments') }}
    GROUP BY order_id
)

SELECT
    oi.order_item_id,
    oi.order_id,
    o.customer_id,
    oi.product_id,
    o.order_date,
    o.status AS order_status,
    o.region AS order_region,
    oi.quantity,
    oi.unit_price,
    oi.line_total,
    COALESCE(p.total_paid_amount, 0) AS order_paid_amount,
    p.payment_method,
    COALESCE(p.payment_status, 'unpaid') AS payment_status,
    oi.created_at,
    oi.updated_at
FROM order_items oi
INNER JOIN orders o
    ON oi.order_id = o.order_id
LEFT JOIN payments_by_order p
    ON oi.order_id = p.order_id
