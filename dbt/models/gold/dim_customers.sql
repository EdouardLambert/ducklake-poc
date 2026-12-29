WITH default_addresses AS (
    SELECT
        customer_id,
        street AS default_street,
        postal_code AS default_postal_code,
        city AS default_city,
        country AS default_country
    FROM {{ ref('customer_addresses') }}
    WHERE is_default = TRUE
),

customer_orders AS (
    SELECT
        customer_id,
        COUNT(DISTINCT order_id) AS total_orders,
        SUM(total_amount) AS lifetime_value,
        MIN(created_at) AS first_order_at,
        MAX(created_at) AS last_order_at
    FROM {{ ref('orders') }}
    GROUP BY customer_id
)

SELECT
    c.customer_id,
    c.full_name,
    c.email,
    c.loyalty_tier,
    COALESCE(a.default_street, '') AS street,
    COALESCE(a.default_postal_code, '') AS postal_code,
    COALESCE(a.default_city, c.city) AS city,
    COALESCE(a.default_country, c.country) AS country,
    COALESCE(o.total_orders, 0) AS total_orders,
    CAST(COALESCE(o.lifetime_value, 0) AS DECIMAL(12, 2)) AS lifetime_value,
    o.first_order_at,
    o.last_order_at,
    c.created_at AS customer_since

FROM {{ ref('customers') }} AS c

LEFT JOIN default_addresses AS a
    ON c.customer_id = a.customer_id

LEFT JOIN customer_orders AS o
    ON c.customer_id = o.customer_id
