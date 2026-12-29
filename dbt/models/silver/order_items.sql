{{
    config(
        materialized='incremental',
        unique_key='order_item_id'
    )
}}

SELECT
    CAST(order_item_id AS INTEGER) AS order_item_id,
    CAST(order_id AS INTEGER) AS order_id,
    CAST(product_id AS INTEGER) AS product_id,
    CAST(quantity AS INTEGER) AS quantity,
    CAST(unit_price AS DECIMAL(10, 2)) AS unit_price,
    CAST(quantity * unit_price AS DECIMAL(10, 2)) AS line_amount,
    CAST(created_at AS TIMESTAMPTZ) AS created_at,
    CAST(updated_at AS TIMESTAMPTZ) AS updated_at

FROM {{ source('bronze', 'order_items') }}

{% if is_incremental() %}
    WHERE
        updated_at >= (SELECT max(target.updated_at) FROM {{ this }} AS target)
{% endif %}
