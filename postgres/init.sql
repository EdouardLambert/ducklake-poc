-- ==========================================
-- 1. SCHEMA DEFINITION (11 TABLES)
-- ==========================================

CREATE TABLE public.categories (
    category_id SERIAL PRIMARY KEY,
    category_name VARCHAR(80) NOT NULL UNIQUE,
    description TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE public.suppliers (
    supplier_id SERIAL PRIMARY KEY,
    supplier_name VARCHAR(120) NOT NULL,
    country VARCHAR(60) NOT NULL,
    contact_email VARCHAR(150) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE public.warehouses (
    warehouse_id SERIAL PRIMARY KEY,
    warehouse_name VARCHAR(100) NOT NULL,
    city VARCHAR(80) NOT NULL,
    country VARCHAR(60) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE public.products (
    product_id SERIAL PRIMARY KEY,
    product_name VARCHAR(150) NOT NULL,
    category_id INT NOT NULL REFERENCES public.categories(category_id),
    supplier_id INT NOT NULL REFERENCES public.suppliers(supplier_id),
    unit_price NUMERIC(10, 2) NOT NULL,
    stock_quantity INT NOT NULL DEFAULT 100,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE public.customers (
    customer_id SERIAL PRIMARY KEY,
    full_name VARCHAR(100) NOT NULL,
    email VARCHAR(150) NOT NULL UNIQUE,
    city VARCHAR(80) NOT NULL,
    country VARCHAR(60) NOT NULL DEFAULT 'France',
    loyalty_tier VARCHAR(20) NOT NULL DEFAULT 'bronze',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE public.customer_addresses (
    address_id SERIAL PRIMARY KEY,
    customer_id INT NOT NULL REFERENCES public.customers(customer_id) ON DELETE CASCADE,
    street VARCHAR(150) NOT NULL,
    city VARCHAR(80) NOT NULL,
    postal_code VARCHAR(20) NOT NULL,
    country VARCHAR(60) NOT NULL DEFAULT 'France',
    is_default BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE public.orders (
    order_id SERIAL PRIMARY KEY,
    customer_id INT NOT NULL REFERENCES public.customers(customer_id),
    shipping_address_id INT NOT NULL REFERENCES public.customer_addresses(address_id),
    status VARCHAR(30) NOT NULL DEFAULT 'pending',
    total_amount NUMERIC(10, 2) NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE public.order_items (
    order_item_id SERIAL PRIMARY KEY,
    order_id INT NOT NULL REFERENCES public.orders(order_id) ON DELETE CASCADE,
    product_id INT NOT NULL REFERENCES public.products(product_id),
    quantity INT NOT NULL,
    unit_price NUMERIC(10, 2) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE public.payments (
    payment_id SERIAL PRIMARY KEY,
    order_id INT NOT NULL REFERENCES public.orders(order_id) ON DELETE CASCADE,
    payment_method VARCHAR(30) NOT NULL,
    payment_status VARCHAR(30) NOT NULL,
    amount NUMERIC(10, 2) NOT NULL,
    paid_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE public.shipments (
    shipment_id SERIAL PRIMARY KEY,
    order_id INT NOT NULL REFERENCES public.orders(order_id) ON DELETE CASCADE,
    warehouse_id INT NOT NULL REFERENCES public.warehouses(warehouse_id),
    carrier VARCHAR(50) NOT NULL,
    tracking_number VARCHAR(60) NOT NULL UNIQUE,
    shipment_status VARCHAR(30) NOT NULL,
    shipped_at TIMESTAMPTZ,
    delivered_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE public.product_reviews (
    review_id SERIAL PRIMARY KEY,
    product_id INT NOT NULL REFERENCES public.products(product_id) ON DELETE CASCADE,
    customer_id INT NOT NULL REFERENCES public.customers(customer_id) ON DELETE CASCADE,
    rating INT NOT NULL CHECK (rating BETWEEN 1 AND 5),
    comment TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ==========================================
-- 2. INITIAL SEED DATA
-- ==========================================

-- Categories (8)
INSERT INTO public.categories (category_name, description, created_at, updated_at) VALUES
    ('Hardware', 'Keyboards, mice, and PC components', NOW() - INTERVAL '120 days', NOW() - INTERVAL '120 days'),
    ('Displays', 'Monitors and display arms', NOW() - INTERVAL '120 days', NOW() - INTERVAL '120 days'),
    ('Audio', 'Headphones, microphones, and speakers', NOW() - INTERVAL '120 days', NOW() - INTERVAL '120 days'),
    ('Accessories', 'Cables, docks, and adapters', NOW() - INTERVAL '120 days', NOW() - INTERVAL '120 days'),
    ('Networking', 'Routers, switches, and Wi-Fi gear', NOW() - INTERVAL '120 days', NOW() - INTERVAL '120 days'),
    ('Storage', 'SSDs, NVMe drives, and NAS', NOW() - INTERVAL '120 days', NOW() - INTERVAL '120 days'),
    ('Furniture', 'Desks and ergonomic chairs', NOW() - INTERVAL '120 days', NOW() - INTERVAL '120 days'),
    ('Lighting', 'Desk lamps and monitor light bars', NOW() - INTERVAL '120 days', NOW() - INTERVAL '120 days');

-- Suppliers (10)
INSERT INTO public.suppliers (supplier_name, country, contact_email, created_at, updated_at)
SELECT
    'Supplier ' || i,
    (ARRAY['France', 'Germany', 'Netherlands', 'Italy', 'Spain'])[1 + (i % 5)],
    'contact@supplier' || i || '.example.com',
    NOW() - INTERVAL '120 days',
    NOW() - INTERVAL '120 days'
FROM generate_series(1, 10) AS s(i);

-- Warehouses (5)
INSERT INTO public.warehouses (warehouse_name, city, country, created_at, updated_at) VALUES
    ('WH-North', 'Lille', 'France', NOW() - INTERVAL '120 days', NOW() - INTERVAL '120 days'),
    ('WH-Central', 'Paris', 'France', NOW() - INTERVAL '120 days', NOW() - INTERVAL '120 days'),
    ('WH-East', 'Lyon', 'France', NOW() - INTERVAL '120 days', NOW() - INTERVAL '120 days'),
    ('WH-West', 'Nantes', 'France', NOW() - INTERVAL '120 days', NOW() - INTERVAL '120 days'),
    ('WH-South', 'Marseille', 'France', NOW() - INTERVAL '120 days', NOW() - INTERVAL '120 days');

-- Products (30)
INSERT INTO public.products (product_name, category_id, supplier_id, unit_price, stock_quantity, created_at, updated_at)
SELECT
    'Product ' || i || ' ' || (ARRAY['Pro', 'Air', 'Max', 'Lite', 'Ultra'])[1 + (i % 5)],
    1 + (i % 8),
    1 + (i % 10),
    ROUND((15 + random() * 485)::numeric, 2),
    50 + floor(random() * 200)::int,
    NOW() - INTERVAL '100 days',
    NOW() - INTERVAL '100 days'
FROM generate_series(1, 30) AS s(i);

-- Customers (200)
INSERT INTO public.customers (full_name, email, city, country, loyalty_tier, created_at, updated_at)
SELECT
    (ARRAY['Alice','Bob','Claire','David','Emma','Lucas','Camille','Hugo','Lea','Nathan'])[1 + floor(random() * 10)::int]
    || ' ' ||
    (ARRAY['Martin','Bernard','Dubois','Moreau','Laurent','Petit','Roux','Vincent','Fournier','Morel'])[1 + floor(random() * 10)::int],
    'customer.' || i || '@example.com',
    (ARRAY['Paris','Lyon','Lille','Marseille','Toulouse','Nantes','Bordeaux','Strasbourg','Rennes'])[1 + (i % 9)],
    'France',
    (ARRAY['bronze','silver','gold','platinum'])[1 + floor(random() * 4)::int],
    ts,
    ts
FROM (
    SELECT i, NOW() - (random() * INTERVAL '90 days') AS ts
    FROM generate_series(1, 200) AS s(i)
) sub;

-- Customer Addresses (200 - 1 default address per customer)
INSERT INTO public.customer_addresses (customer_id, street, city, postal_code, country, is_default, created_at, updated_at)
SELECT
    c.customer_id,
    (1 + floor(random() * 150)::int) || ' Rue de la Republique',
    c.city,
    LPAD((10000 + floor(random() * 85000)::int)::text, 5, '0'),
    c.country,
    TRUE,
    c.created_at,
    c.created_at
FROM public.customers c;

-- Orders (1,000)
INSERT INTO public.orders (customer_id, shipping_address_id, status, total_amount, created_at, updated_at)
SELECT
    ca.customer_id,
    ca.address_id,
    (ARRAY['pending','processing','shipped','delivered','delivered','delivered'])[1 + floor(random() * 6)::int],
    0,
    ts,
    ts + (random() * INTERVAL '2 days')
FROM (
    SELECT
        1 + floor(random() * 200)::int AS rand_cust_id,
        NOW() - (random() * INTERVAL '85 days') AS ts
    FROM generate_series(1, 1000)
) gen
JOIN public.customer_addresses ca
    ON ca.customer_id = gen.rand_cust_id AND ca.is_default = TRUE;

-- Order Items (~2,500 rows: 1 to 4 items per order)
INSERT INTO public.order_items (order_id, product_id, quantity, unit_price, created_at, updated_at)
SELECT
    o.order_id,
    p.product_id,
    1 + floor(random() * 4)::int AS qty,
    p.unit_price,
    o.created_at,
    o.created_at
FROM public.orders o
CROSS JOIN LATERAL generate_series(1, 1 + floor(random() * 4)::int) AS item_num
JOIN LATERAL (
    SELECT product_id, unit_price
    FROM public.products
    WHERE product_id = 1 + floor(random() * 30)::int
    LIMIT 1
) p ON TRUE;

-- Recompute orders.total_amount from order_items
UPDATE public.orders o
SET total_amount = totals.sum_amount
FROM (
    SELECT order_id, SUM(quantity * unit_price) AS sum_amount
    FROM public.order_items
    GROUP BY order_id
) totals
WHERE o.order_id = totals.order_id;

-- Payments (1,000 - 1 per order)
INSERT INTO public.payments (order_id, payment_method, payment_status, amount, paid_at, created_at, updated_at)
SELECT
    o.order_id,
    (ARRAY['credit_card','paypal','bank_transfer','apple_pay'])[1 + floor(random() * 4)::int],
    CASE WHEN o.status = 'pending' THEN 'pending' ELSE 'paid' END,
    o.total_amount,
    CASE WHEN o.status = 'pending' THEN NULL ELSE o.created_at + INTERVAL '5 minutes' END,
    o.created_at,
    o.updated_at
FROM public.orders o;

-- Shipments (~750 - for orders that are processing, shipped, or delivered)
INSERT INTO public.shipments (order_id, warehouse_id, carrier, tracking_number, shipment_status, shipped_at, delivered_at, created_at, updated_at)
SELECT
    o.order_id,
    1 + floor(random() * 5)::int,
    (ARRAY['Colissimo','Chronopost','DHL','UPS','Mondial Relay'])[1 + floor(random() * 5)::int],
    'TRK-' || LPAD(o.order_id::text, 8, '0'),
    CASE
        WHEN o.status = 'processing' THEN 'preparing'
        WHEN o.status = 'shipped' THEN 'in_transit'
        ELSE 'delivered'
    END,
    CASE WHEN o.status IN ('shipped', 'delivered') THEN o.created_at + INTERVAL '1 day' ELSE NULL END,
    CASE WHEN o.status = 'delivered' THEN o.created_at + INTERVAL '3 days' ELSE NULL END,
    o.created_at + INTERVAL '2 hours',
    o.updated_at
FROM public.orders o
WHERE o.status IN ('processing', 'shipped', 'delivered');

-- Product Reviews (400)
INSERT INTO public.product_reviews (product_id, customer_id, rating, comment, created_at, updated_at)
SELECT
    1 + floor(random() * 30)::int,
    1 + floor(random() * 200)::int,
    1 + floor(random() * 5)::int,
    (ARRAY['Great product!', 'Good value for money.', 'Average quality.', 'Fast delivery, works as expected.', 'Not satisfied.'])[1 + floor(random() * 5)::int],
    ts,
    ts
FROM (
    SELECT NOW() - (random() * INTERVAL '80 days') AS ts
    FROM generate_series(1, 400)
) sub;

-- ==========================================
-- 3. UPDATED_AT TRIGGERS (ATTACHED AFTER SEED)
-- ==========================================

CREATE OR REPLACE FUNCTION public.set_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DO $$
DECLARE
    tbl TEXT;
BEGIN
    FOREACH tbl IN ARRAY ARRAY[
        'categories', 'suppliers', 'warehouses', 'products',
        'customers', 'customer_addresses', 'orders', 'order_items',
        'payments', 'shipments', 'product_reviews'
    ]
    LOOP
        EXECUTE format(
            'CREATE TRIGGER trg_%I_updated_at BEFORE UPDATE ON public.%I FOR EACH ROW EXECUTE FUNCTION public.set_updated_at();',
            tbl, tbl
        );
    END LOOP;
END $$;