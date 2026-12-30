{{ config(unique_key='customer_id') }}

SELECT
    CAST(customer_id AS INTEGER) AS customer_id,
    TRIM(full_name) AS full_name,
    lower(TRIM(email)) AS email,
    TRIM(city) AS city,
    TRIM(country) AS country,
    lower(TRIM(loyalty_tier)) AS loyalty_tier,
    CAST(created_at AS TIMESTAMPTZ) AS created_at,
    CAST(updated_at AS TIMESTAMPTZ) AS updated_at

FROM {{ source('bronze', 'customers') }}

{% if is_incremental() and var('ingestion_timestamp', '*') != '*' %}
    WHERE
        updated_at >= (SELECT max(target.updated_at) FROM {{ this }} AS target)
{% endif %}

{{ deduplicate_if_full_load() }}