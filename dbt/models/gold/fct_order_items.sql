SELECT
    oi.order_item_id,
    oi.order_id,
    o.customer_id,
    oi.product_id,
    p.category_id,
    p.supplier_id,
    CAST(o.created_at AS DATE) AS order_date,
    o.order_status,
    oi.quantity,
    oi.unit_price,
    oi.line_amount,
    oi.created_at

FROM {{ ref('order_items') }} AS oi

INNER JOIN {{ ref('orders') }} AS o
    ON oi.order_id = o.order_id

LEFT JOIN {{ ref('products') }} AS p
    ON oi.product_id = p.product_id
