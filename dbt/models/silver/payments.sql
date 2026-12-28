{{
    config(
        materialized='incremental',
        unique_key='payment_id'
    )
}}

SELECT
    CAST(payment_id AS INTEGER) AS payment_id,
    CAST(order_id AS INTEGER) AS order_id,
    LOWER(TRIM(payment_method)) AS payment_method,
    LOWER(TRIM(payment_status)) AS payment_status,
    CAST(amount AS DECIMAL(10, 2)) AS payment_amount,
    CAST(paid_at AS TIMESTAMPTZ) AS paid_at,
    CAST(created_at AS TIMESTAMPTZ) AS created_at,
    CAST(updated_at AS TIMESTAMPTZ) AS updated_at
FROM {{ source('bronze', 'payments') }}
