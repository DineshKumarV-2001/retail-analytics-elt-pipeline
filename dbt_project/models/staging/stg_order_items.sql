SELECT
    order_item_id,
    order_id,
    product_id,
    quantity,
    ROUND(unit_price, 2) AS unit_price,
    ROUND(quantity * unit_price, 2) AS line_total,
    created_at,
    updated_at
FROM {{ source('raw', 'order_items') }}
