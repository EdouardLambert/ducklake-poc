WITH review_stats AS (
    SELECT
        product_id,
        COUNT(review_id) AS review_count,
        ROUND(AVG(rating), 2) AS avg_rating
    FROM {{ ref('product_reviews') }}
    GROUP BY product_id
)

SELECT
    p.product_id,
    p.product_name,
    c.category_id,
    c.category_name,
    s.supplier_id,
    s.supplier_name,
    s.country AS supplier_country,
    p.unit_price,
    p.stock_quantity,
    p.is_active,
    COALESCE(r.review_count, 0) AS review_count,
    r.avg_rating,
    p.created_at,
    p.updated_at

FROM {{ ref('products') }} AS p

LEFT JOIN {{ ref('categories') }} AS c
    ON p.category_id = c.category_id

LEFT JOIN {{ ref('suppliers') }} AS s
    ON p.supplier_id = s.supplier_id

LEFT JOIN review_stats AS r
    ON p.product_id = r.product_id
