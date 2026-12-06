SELECT
    product_id,
    TRIM(product_name) AS product_name,
    TRIM(category) AS category,
    ROUND(unit_price, 2) AS unit_price,
    active AS is_active,
    created_at,
    updated_at
FROM {{ source('raw', 'products') }}
