SELECT
    customer_id,
    TRIM(first_name) AS first_name,
    TRIM(last_name) AS last_name,
    LOWER(TRIM(email)) AS email,
    UPPER(TRIM(region)) AS region,
    created_at,
    updated_at
FROM {{ source('raw', 'customers') }}
