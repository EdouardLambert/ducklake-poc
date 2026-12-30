{{ config(unique_key='category_id') }}

SELECT
    CAST(category_id AS INTEGER) AS category_id,
    TRIM(category_name) AS category_name,
    TRIM(description) AS description,
    CAST(created_at AS TIMESTAMPTZ) AS created_at,
    CAST(updated_at AS TIMESTAMPTZ) AS updated_at

FROM {{ source('bronze', 'categories') }}

{% if is_incremental() and var('ingestion_timestamp', '*') != '*' %}
    WHERE
        updated_at >= (SELECT max(target.updated_at) FROM {{ this }} AS target)
{% endif %}

{{ deduplicate_if_full_load() }}