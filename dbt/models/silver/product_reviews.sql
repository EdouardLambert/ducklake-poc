{{
    config(
        materialized='incremental',
        unique_key='review_id'
    )
}}

SELECT
    CAST(review_id AS INTEGER) AS review_id,
    CAST(product_id AS INTEGER) AS product_id,
    CAST(customer_id AS INTEGER) AS customer_id,
    CAST(rating AS INTEGER) AS rating,
    TRIM(comment) AS comment,
    CAST(created_at AS TIMESTAMPTZ) AS created_at,
    CAST(updated_at AS TIMESTAMPTZ) AS updated_at

FROM {{ source('bronze', 'product_reviews') }}

{% if is_incremental() %}
    WHERE
        updated_at >= (SELECT max(target.updated_at) FROM {{ this }} AS target)
{% endif %}
