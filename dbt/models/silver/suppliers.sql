{{ config(unique_key='supplier_id') }}

SELECT
    CAST(supplier_id AS INTEGER) AS supplier_id,
    TRIM(supplier_name) AS supplier_name,
    TRIM(country) AS country,
    lower(TRIM(contact_email)) AS contact_email,
    CAST(created_at AS TIMESTAMPTZ) AS created_at,
    CAST(updated_at AS TIMESTAMPTZ) AS updated_at

FROM {{ source('bronze', 'suppliers') }}

{% if is_incremental() and var('ingestion_timestamp', '*') != '*' %}
    WHERE
        updated_at >= (SELECT max(target.updated_at) FROM {{ this }} AS target)
{% endif %}

{{ deduplicate_if_full_load() }}