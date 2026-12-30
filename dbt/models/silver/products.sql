{{ config(unique_key='product_id') }}

SELECT
    CAST(product_id AS INTEGER) AS product_id,
    TRIM(product_name) AS product_name,
    CAST(category_id AS INTEGER) AS category_id,
    CAST(supplier_id AS INTEGER) AS supplier_id,
    CAST(unit_price AS DECIMAL(10, 2)) AS unit_price,
    CAST(stock_quantity AS INTEGER) AS stock_quantity,
    CAST(is_active AS BOOLEAN) AS is_active,
    CAST(created_at AS TIMESTAMPTZ) AS created_at,
    CAST(updated_at AS TIMESTAMPTZ) AS updated_at

FROM {{ source('bronze', 'products') }}

{% if is_incremental() and var('ingestion_timestamp', '*') != '*' %}
    WHERE
        updated_at >= (SELECT max(target.updated_at) FROM {{ this }} AS target)
{% endif %}

{{ deduplicate_if_full_load() }}