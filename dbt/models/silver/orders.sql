{{
    config(
        materialized='incremental',
        unique_key='order_id'
    )
}}

SELECT
    CAST(order_id AS INTEGER) AS order_id,
    CAST(customer_id AS INTEGER) AS customer_id,
    CAST(shipping_address_id AS INTEGER) AS shipping_address_id,
    LOWER(TRIM(status)) AS order_status,
    CAST(total_amount AS DECIMAL(10, 2)) AS total_amount,
    CAST(created_at AS TIMESTAMPTZ) AS created_at,
    CAST(updated_at AS TIMESTAMPTZ) AS updated_at
FROM {{ source('bronze', 'orders') }}
