{{
    config(
        materialized='incremental',
        unique_key='customer_id'
    )
}}

SELECT
    CAST(customer_id AS INTEGER) AS customer_id,
    TRIM(full_name) AS full_name,
    LOWER(TRIM(email)) AS email,
    TRIM(city) AS city,
    TRIM(country) AS country,
    LOWER(TRIM(loyalty_tier)) AS loyalty_tier,
    CAST(created_at AS TIMESTAMPTZ) AS created_at,
    CAST(updated_at AS TIMESTAMPTZ) AS updated_at
FROM {{ source('bronze', 'customers') }}
