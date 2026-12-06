SELECT
    order_id,
    customer_id,
    order_date,
    LOWER(TRIM(status)) AS status,
    UPPER(TRIM(region)) AS region,
    created_at,
    updated_at
FROM {{ source('raw', 'orders') }}
