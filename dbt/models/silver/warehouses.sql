{{ config(unique_key='warehouse_id') }}

SELECT
    CAST(warehouse_id AS INTEGER) AS warehouse_id,
    TRIM(warehouse_name) AS warehouse_name,
    TRIM(city) AS city,
    TRIM(country) AS country,
    CAST(created_at AS TIMESTAMPTZ) AS created_at,
    CAST(updated_at AS TIMESTAMPTZ) AS updated_at

FROM {{ source('bronze', 'warehouses') }}

{% if is_incremental() and var('ingestion_timestamp', '*') != '*' %}
    WHERE
        updated_at >= (SELECT max(target.updated_at) FROM {{ this }} AS target)
{% endif %}

{{ deduplicate_if_full_load() }}