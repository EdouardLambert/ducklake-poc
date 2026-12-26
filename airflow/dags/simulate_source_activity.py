import logging
import random
from datetime import datetime

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

logger = logging.getLogger(__name__)

FIRST_NAMES = [
    "Lucas",
    "Camille",
    "Hugo",
    "Lea",
    "Nathan",
    "Chloe",
    "Tom",
    "Ines",
    "Leo",
    "Manon",
]
LAST_NAMES = [
    "Petit",
    "Roux",
    "Vincent",
    "Fournier",
    "Morel",
    "Girard",
    "Andre",
    "Mercier",
    "Blanc",
    "Guerin",
]
CITIES = [
    "Paris",
    "Lyon",
    "Lille",
    "Marseille",
    "Toulouse",
    "Nantes",
    "Bordeaux",
    "Strasbourg",
    "Rennes",
]
LOYALTY_TIERS = ["bronze", "silver", "gold", "platinum"]
PAYMENT_METHODS = ["credit_card", "paypal", "bank_transfer", "apple_pay"]
CARRIERS = ["Colissimo", "Chronopost", "DHL", "UPS", "Mondial Relay"]
REVIEW_COMMENTS = [
    "Great product!",
    "Good value for money.",
    "Fast delivery, works as expected.",
    "Solid build quality.",
    "Could be better.",
]

STATUS_FLOW = {
    "pending": "processing",
    "processing": "shipped",
    "shipped": "delivered",
}


@dag(
    dag_id="simulate_source_activity",
    start_date=datetime(2026, 1, 1),
    schedule="*/2 * * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["database"],
)
def simulate_source_activity():

    @task
    def generate_batch():
        pg_hook = PostgresHook(postgres_conn_id="postgres_source")

        with pg_hook.get_conn() as conn, conn.cursor() as cursor:
            # 1. Insert 1 to 2 new customers with a default address
            for _ in range(random.randint(1, 2)):
                first = random.choice(FIRST_NAMES)
                last = random.choice(LAST_NAMES)
                full_name = f"{first} {last}"
                email = f"{first.lower()}.{last.lower()}.{random.randint(1000, 999999)}@example.com"
                city = random.choice(CITIES)

                cursor.execute(
                    """
                    INSERT INTO public.customers (full_name, email, city, loyalty_tier)
                    VALUES (%s, %s, %s, %s)
                    RETURNING customer_id;
                    """,
                    (full_name, email, city, random.choice(LOYALTY_TIERS)),
                )
                customer_id = cursor.fetchone()[0]

                cursor.execute(
                    """
                    INSERT INTO public.customer_addresses (customer_id, street, city, postal_code, is_default)
                    VALUES (%s, %s, %s, %s, TRUE);
                    """,
                    (
                        customer_id,
                        f"{random.randint(1, 150)} Rue de la Paix",
                        city,
                        f"{random.randint(10000, 95000)}",
                    ),
                )
                logger.info(f"[INSERT] customer_id={customer_id} + default address")

            # 2. Update 1 random existing customer
            cursor.execute(
                "SELECT customer_id FROM public.customers ORDER BY RANDOM() LIMIT 1;"
            )
            if row := cursor.fetchone():
                new_tier = random.choice(LOYALTY_TIERS)
                cursor.execute(
                    "UPDATE public.customers SET loyalty_tier = %s WHERE customer_id = %s;",
                    (new_tier, row[0]),
                )
                logger.info(f"[UPDATE] customer_id={row[0]} -> loyalty_tier={new_tier}")

            # 3. Insert 2 to 4 new orders with items and a pending payment
            for _ in range(random.randint(2, 4)):
                cursor.execute(
                    """
                    SELECT customer_id, address_id
                    FROM public.customer_addresses
                    WHERE is_default = TRUE
                    ORDER BY RANDOM()
                    LIMIT 1;
                    """
                )
                customer_id, address_id = cursor.fetchone()

                cursor.execute(
                    "SELECT product_id, unit_price FROM public.products ORDER BY RANDOM() LIMIT %s;",
                    (random.randint(1, 3),),
                )
                products = cursor.fetchall()

                cursor.execute(
                    """
                    INSERT INTO public.orders (customer_id, shipping_address_id, status, total_amount)
                    VALUES (%s, %s, 'pending', 0)
                    RETURNING order_id;
                    """,
                    (customer_id, address_id),
                )
                order_id = cursor.fetchone()[0]

                total_amount = 0
                for product_id, unit_price in products:
                    qty = random.randint(1, 4)
                    total_amount += unit_price * qty

                    cursor.execute(
                        """
                        INSERT INTO public.order_items (order_id, product_id, quantity, unit_price)
                        VALUES (%s, %s, %s, %s);
                        """,
                        (order_id, product_id, qty, unit_price),
                    )
                    cursor.execute(
                        """
                        UPDATE public.products
                        SET stock_quantity = GREATEST(stock_quantity - %s, 0)
                        WHERE product_id = %s;
                        """,
                        (qty, product_id),
                    )

                cursor.execute(
                    "UPDATE public.orders SET total_amount = %s WHERE order_id = %s;",
                    (total_amount, order_id),
                )
                cursor.execute(
                    """
                    INSERT INTO public.payments (order_id, payment_method, payment_status, amount)
                    VALUES (%s, %s, 'pending', %s);
                    """,
                    (order_id, random.choice(PAYMENT_METHODS), total_amount),
                )
                logger.info(
                    f"[INSERT] order_id={order_id} (items={len(products)}, total={total_amount})"
                )

            # 4. Advance status on up to 3 orders (syncing payments & shipments)
            cursor.execute(
                """
                SELECT order_id, status
                FROM public.orders
                WHERE status IN ('pending', 'processing', 'shipped')
                ORDER BY RANDOM()
                LIMIT 3;
                """
            )
            for order_id, current_status in cursor.fetchall():
                next_status = STATUS_FLOW[current_status]
                cursor.execute(
                    "UPDATE public.orders SET status = %s WHERE order_id = %s;",
                    (next_status, order_id),
                )

                if next_status == "processing":
                    cursor.execute(
                        "UPDATE public.payments SET payment_status = 'paid', paid_at = NOW() WHERE order_id = %s;",
                        (order_id,),
                    )
                    cursor.execute(
                        "SELECT warehouse_id FROM public.warehouses ORDER BY RANDOM() LIMIT 1;"
                    )
                    warehouse_id = cursor.fetchone()[0]
                    cursor.execute(
                        """
                        INSERT INTO public.shipments (order_id, warehouse_id, carrier, tracking_number, shipment_status)
                        VALUES (%s, %s, %s, %s, 'preparing')
                        ON CONFLICT (tracking_number) DO NOTHING;
                        """,
                        (
                            order_id,
                            warehouse_id,
                            random.choice(CARRIERS),
                            f"TRK-{order_id:08d}",
                        ),
                    )
                elif next_status == "shipped":
                    cursor.execute(
                        """
                        UPDATE public.shipments
                        SET shipment_status = 'in_transit', shipped_at = NOW()
                        WHERE order_id = %s;
                        """,
                        (order_id,),
                    )
                elif next_status == "delivered":
                    cursor.execute(
                        """
                        UPDATE public.shipments
                        SET shipment_status = 'delivered', delivered_at = NOW()
                        WHERE order_id = %s;
                        """,
                        (order_id,),
                    )

                logger.info(
                    f"[UPDATE] order_id={order_id}: {current_status} -> {next_status}"
                )

            # 5. Insert 1 to 2 product reviews
            for _ in range(random.randint(1, 2)):
                cursor.execute(
                    "SELECT product_id FROM public.products ORDER BY RANDOM() LIMIT 1;"
                )
                product_id = cursor.fetchone()[0]
                cursor.execute(
                    "SELECT customer_id FROM public.customers ORDER BY RANDOM() LIMIT 1;"
                )
                customer_id = cursor.fetchone()[0]

                cursor.execute(
                    """
                    INSERT INTO public.product_reviews (product_id, customer_id, rating, comment)
                    VALUES (%s, %s, %s, %s);
                    """,
                    (
                        product_id,
                        customer_id,
                        random.randint(1, 5),
                        random.choice(REVIEW_COMMENTS),
                    ),
                )
                logger.info(
                    f"[INSERT] review for product_id={product_id} by customer_id={customer_id}"
                )

            conn.commit()

    generate_batch()


simulate_source_activity()
