WITH order_quantities AS (
    SELECT
        order_id,
        COUNT(order_item_id) AS distinct_items_count,
        SUM(quantity) AS total_units
    FROM {{ ref('order_items') }}
    GROUP BY order_id
)

SELECT
    o.order_id,
    o.customer_id,
    s.warehouse_id,
    CAST(o.created_at AS DATE) AS order_date,
    o.order_status,
    o.total_amount,
    COALESCE(q.distinct_items_count, 0) AS distinct_items_count,
    COALESCE(q.total_units, 0) AS total_units,
    p.payment_method,
    p.payment_status,
    p.paid_at,
    s.carrier,
    s.shipment_status,
    s.shipped_at,
    s.delivered_at,
    DATE_DIFF('hour', o.created_at, s.shipped_at) AS hours_to_ship,
    DATE_DIFF('day', s.shipped_at, s.delivered_at) AS delivery_days,
    o.created_at,
    o.updated_at

FROM {{ ref('orders') }} AS o

LEFT JOIN order_quantities AS q
    ON o.order_id = q.order_id

LEFT JOIN {{ ref('payments') }} AS p
    ON o.order_id = p.order_id

LEFT JOIN {{ ref('shipments') }} AS s
    ON o.order_id = s.order_id
