{{
    config(
        materialized='incremental',
        unique_key='address_id'
    )
}}

SELECT
    CAST(address_id AS INTEGER) AS address_id,
    CAST(customer_id AS INTEGER) AS customer_id,
    TRIM(street) AS street,
    TRIM(city) AS city,
    TRIM(postal_code) AS postal_code,
    TRIM(country) AS country,
    CAST(is_default AS BOOLEAN) AS is_default,
    CAST(created_at AS TIMESTAMPTZ) AS created_at,
    CAST(updated_at AS TIMESTAMPTZ) AS updated_at
FROM {{ source('bronze', 'customer_addresses') }}
