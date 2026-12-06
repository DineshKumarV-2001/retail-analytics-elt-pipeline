SELECT
    dbt_scd_id AS customer_sk,
    customer_id,
    first_name,
    last_name,
    email,
    region,
    dbt_valid_from AS valid_from,
    dbt_valid_to AS valid_to,
    CASE WHEN dbt_valid_to IS NULL THEN TRUE ELSE FALSE END AS is_current
FROM {{ ref('snap_customers') }}
