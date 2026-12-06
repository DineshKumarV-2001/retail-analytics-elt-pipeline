{% snapshot snap_products %}

{{
    config(
      target_schema='SNAPSHOTS',
      unique_key='product_id',
      strategy='timestamp',
      updated_at='updated_at',
    )
}}

SELECT
    product_id,
    product_name,
    category,
    unit_price,
    is_active,
    created_at,
    updated_at
FROM {{ ref('stg_products') }}

{% endsnapshot %}
