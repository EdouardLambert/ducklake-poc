{{ config(unique_key='payment_id') }}

SELECT
    CAST(payment_id AS INTEGER) AS payment_id,
    CAST(order_id AS INTEGER) AS order_id,
    lower(TRIM(payment_method)) AS payment_method,
    lower(TRIM(payment_status)) AS payment_status,
    CAST(amount AS DECIMAL(10, 2)) AS payment_amount,
    CAST(paid_at AS TIMESTAMPTZ) AS paid_at,
    CAST(created_at AS TIMESTAMPTZ) AS created_at,
    CAST(updated_at AS TIMESTAMPTZ) AS updated_at

FROM {{ source('bronze', 'payments') }}

{% if is_incremental() and var('ingestion_timestamp', '*') != '*' %}
    WHERE
        updated_at >= (SELECT max(target.updated_at) FROM {{ this }} AS target)
{% endif %}

{{ deduplicate_if_full_load() }}