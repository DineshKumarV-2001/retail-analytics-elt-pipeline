SELECT
    dbt_scd_id AS product_sk,
    product_id,
    product_name,
    category,
    unit_price,
    is_active,
    dbt_valid_from AS valid_from,
    dbt_valid_to AS valid_to,
    CASE WHEN dbt_valid_to IS NULL THEN TRUE ELSE FALSE END AS is_current
FROM {{ ref('snap_products') }}
