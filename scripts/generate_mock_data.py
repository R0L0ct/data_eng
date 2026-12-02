import os
import random
from datetime import datetime, timedelta

import psycopg2
from faker import Faker
from psycopg2.extras import execute_values

fake = Faker("es_AR")

DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": os.getenv("POSTGRES_PORT", "5432"),
    "database": os.getenv("POSTGRES_DB", "ecommerce_db"),
    "user": os.getenv("POSTGRES_USER", "admin"),
    "password": os.getenv("POSTGRES_PASSWORD", "adminpassword"),
}


def get_connection():
    return psycopg2.connect(**DB_CONFIG)


def generate_customers(n=500):
    customers = []
    for i in range(1, n + 1):
        cust_id = f"CUST-{i:05d}"
        name = fake.name()
        email = fake.email().upper() if random.random() < 0.2 else f"  {fake.email()} "
        city = fake.city()
        province = fake.province()
        created_at = fake.date_time_between(start_date="-2y", end_date="-30d")
        customers.append((cust_id, name, email, city, province, created_at))
    return customers


def generate_products(n=100):
    categories = ["Electrónica", "Hogar", "Indumentaria", "Deportes", "Herramientas"]
    products = []
    for i in range(1, n + 1):
        prod_id = f"PROD-{i:04d}"
        name = f"{fake.word().capitalize()} {fake.word().capitalize()}"
        # Introducimos inconsistencia de mayúsculas/minúsculas en categorías
        category = random.choice(categories)
        if random.random() < 0.15:
            category = category.lower()
        unit_price = round(random.uniform(1500.0, 250000.0), 2)
        products.append((prod_id, name, category, unit_price))
    return products


def generate_orders(customer_ids, product_ids, n=5000, target_date=None):
    statuses = ["DELIVERED", "SHIPPED", "CANCELLED", "delivered", "Returned"]
    orders = []

    # Si se pasa una fecha específica (útil para simular cargas diarias desde Airflow)
    base_date = (
        datetime.strptime(target_date, "%Y-%m-%d") if target_date else datetime.now()
    )

    for i in range(1, n + 1):
        order_id = f"ORD-{base_date.strftime('%Y%m%d')}-{i:06d}"
        cust_id = random.choice(customer_ids)
        prod_id = random.choice(product_ids)
        quantity = random.randint(1, 5)
        status = random.choice(statuses)

        # La orden ocurre en el día objetivo con hora aleatoria
        order_date = base_date.replace(
            hour=random.randint(0, 23),
            minute=random.randint(0, 59),
            second=random.randint(0, 59),
        )

        # Si está entregada, calculamos fecha de entrega; si no, queda NULL
        if status.upper() == "DELIVERED":
            delivery_date = order_date + timedelta(days=random.randint(1, 7))
        else:
            delivery_date = None

        orders.append(
            (order_id, cust_id, prod_id, quantity, status, order_date, delivery_date)
        )
    return orders


def main():
    conn = get_connection()
    cur = conn.cursor()

    try:
        print("Generando e insertando clientes...")
        customers = generate_customers(500)
        execute_values(
            cur,
            """
            INSERT INTO oltp.customers (customer_id, full_name, email, city, province, created_at)
            VALUES %s ON CONFLICT (customer_id) DO NOTHING
            """,
            customers,
        )

        print("Generando e insertando productos...")
        products = generate_products(100)
        execute_values(
            cur,
            """
            INSERT INTO oltp.products (product_id, product_name, category, unit_price)
            VALUES %s ON CONFLICT (product_id) DO NOTHING
            """,
            products,
        )

        print("Generando e insertando órdenes...")
        customer_ids = [c[0] for c in customers]
        product_ids = [p[0] for p in products]

        # Generamos órdenes para los últimos 3 días para probar particionamiento
        for days_ago in range(3):
            date_str = (datetime.now() - timedelta(days=days_ago)).strftime("%Y-%m-%d")
            orders = generate_orders(
                customer_ids, product_ids, n=1000, target_date=date_str
            )
            execute_values(
                cur,
                """
                INSERT INTO oltp.orders (order_id, customer_id, product_id, quantity, order_status, order_date, delivery_date)
                VALUES %s ON CONFLICT (order_id) DO NOTHING
                """,
                orders,
            )
            print(f" -> Insertadas 1000 órdenes para la fecha {date_str}")

        conn.commit()
        print("¡Carga inicial completada con éxito!")

    except Exception as e:
        conn.rollback()
        print(f"Error durante la carga: {e}")
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    main()
