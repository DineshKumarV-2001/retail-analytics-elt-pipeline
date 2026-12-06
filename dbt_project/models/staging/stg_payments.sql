
SELECT
    payment_id,
    order_id,
    ROUND(amount, 2) AS amount,
    LOWER(TRIM(payment_method)) AS payment_method,
    LOWER(TRIM(status)) AS payment_status,
    created_at,
    updated_at

FROM {{ source('raw', 'payments') }}
