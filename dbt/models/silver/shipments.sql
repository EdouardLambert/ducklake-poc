{{ config(unique_key='shipment_id') }}

SELECT
    CAST(shipment_id AS INTEGER) AS shipment_id,
    CAST(order_id AS INTEGER) AS order_id,
    CAST(warehouse_id AS INTEGER) AS warehouse_id,
    TRIM(carrier) AS carrier,
    upper(TRIM(tracking_number)) AS tracking_number,
    lower(TRIM(shipment_status)) AS shipment_status,
    CAST(shipped_at AS TIMESTAMPTZ) AS shipped_at,
    CAST(delivered_at AS TIMESTAMPTZ) AS delivered_at,
    CAST(created_at AS TIMESTAMPTZ) AS created_at,
    CAST(updated_at AS TIMESTAMPTZ) AS updated_at

FROM {{ source('bronze', 'shipments') }}

{% if is_incremental() and var('ingestion_timestamp', '*') != '*' %}
    WHERE
        updated_at >= (SELECT max(target.updated_at) FROM {{ this }} AS target)
{% endif %}

{{ deduplicate_if_full_load() }}