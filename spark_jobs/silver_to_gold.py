import os
import sys
from datetime import datetime

import psycopg2
from pyspark.sql import functions as F

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from config.spark_s3_config import get_spark_session
from scripts.ingest_to_bronze import ensure_bucket_exists, get_s3_client

# Configuración JDBC para PostgreSQL
PG_HOST = os.getenv("POSTGRES_HOST", "localhost")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")
PG_DB = os.getenv("POSTGRES_DB", "ecommerce_db")
PG_USER = os.getenv("POSTGRES_USER", "admin")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "adminpassword")

JDBC_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"
JDBC_PROPERTIES = {
    "user": PG_USER,
    "password": PG_PASSWORD,
    "driver": "org.postgresql.Driver",
}


def run_data_quality_checks(df, table_name, not_null_cols):
    """
    Valida que el DataFrame no esté vacío y que las columnas críticas no tengan nulos.
    Si falla, detiene el pipeline antes de contaminar el Data Warehouse.
    """
    row_count = df.count()
    if row_count == 0:
        raise ValueError(
            f"[Data Quality Error] La tabla {table_name} tiene 0 registros."
        )

    for col_name in not_null_cols:
        null_count = df.filter(F.col(col_name).isNull()).count()
        if null_count > 0:
            raise ValueError(
                f"[Data Quality Error] {table_name}.{col_name} contiene {null_count} valores nulos."
            )
    print(f"[Data Quality Passed] {table_name} ({row_count} filas validadas).")


def delete_existing_dwh_partition(execution_date):
    """
    Garantiza idempotencia en PostgreSQL: borra las órdenes de la fecha a procesar
    antes de insertarlas nuevamente.
    """
    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, database=PG_DB, user=PG_USER, password=PG_PASSWORD
    )
    cur = conn.cursor()
    try:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS dwh.fact_orders (
                order_id VARCHAR(50),
                customer_id VARCHAR(50),
                product_id VARCHAR(50),
                order_date TIMESTAMP,
                order_status VARCHAR(50),
                quantity INT,
                unit_price DOUBLE PRECISION,
                total_amount DOUBLE PRECISION,
                delivery_days INT,
                partition_date DATE
            );
            """)
        cur.execute(
            "DELETE FROM dwh.fact_orders WHERE partition_date = %s;", (execution_date,)
        )
        conn.commit()
    finally:
        cur.close()
        conn.close()


def main(execution_date=None):
    if not execution_date:
        execution_date = datetime.now().strftime("%Y-%m-%d")

    dt = datetime.strptime(execution_date, "%Y-%m-%d")
    partition_path = f"year={dt.year}/month={dt.month:02d}/day={dt.day:02d}"

    print(f"--- Iniciando transformación Silver -> Gold para {execution_date} ---")

    s3_client = get_s3_client()
    ensure_bucket_exists(s3_client, "gold")

    spark = get_spark_session("SilverToGold")

    try:
        # 1. Leer tablas limpias desde Silver (Parquet)
        df_customers = spark.read.parquet(f"s3a://silver/customers/{partition_path}")
        df_products = spark.read.parquet(f"s3a://silver/products/{partition_path}")
        df_orders = spark.read.parquet(f"s3a://silver/orders/{partition_path}")

        # 2. Construir Dimensiones (dim_customers y dim_products)
        dim_customers = df_customers.select(
            "customer_id", "full_name", "email", "city", "province", "created_at"
        )
        dim_products = df_products.select(
            "product_id", "product_name", "category", "unit_price"
        )

        # 3. Construir Tabla de Hechos (fact_orders) cruzando con productos para calcular monto total
        fact_orders = (
            df_orders.alias("o")
            .join(df_products.alias("p"), on="product_id", how="inner")
            .select(
                F.col("o.order_id"),
                F.col("o.customer_id"),
                F.col("o.product_id"),
                F.col("o.order_date"),
                F.col("o.order_status"),
                F.col("o.quantity"),
                F.col("p.unit_price"),
                F.round(F.col("o.quantity") * F.col("p.unit_price"), 2).alias(
                    "total_amount"
                ),
                F.col("o.delivery_days"),
                F.lit(execution_date).cast("date").alias("partition_date"),
            )
        )

        # 4. Ejecutar controles de calidad (Data Quality Gates)
        run_data_quality_checks(
            dim_customers, "dim_customers", ["customer_id", "email"]
        )
        run_data_quality_checks(
            dim_products, "dim_products", ["product_id", "unit_price"]
        )
        run_data_quality_checks(
            fact_orders, "fact_orders", ["order_id", "customer_id", "total_amount"]
        )

        # 5. Guardar en Capa Gold de MinIO (Parquet)
        dim_customers.write.mode("overwrite").parquet("s3a://gold/dim_customers")
        dim_products.write.mode("overwrite").parquet("s3a://gold/dim_products")
        fact_orders.write.mode("overwrite").parquet(
            f"s3a://gold/fact_orders/{partition_path}"
        )

        # 6. Cargar al Data Warehouse en PostgreSQL (Esquema dwh)
        dim_customers.write.jdbc(
            url=JDBC_URL,
            table="dwh.dim_customers",
            mode="overwrite",
            properties=JDBC_PROPERTIES,
        )
        dim_products.write.jdbc(
            url=JDBC_URL,
            table="dwh.dim_products",
            mode="overwrite",
            properties=JDBC_PROPERTIES,
        )

        # Para la tabla de hechos usamos borrado de partición + append (100% idempotente)
        delete_existing_dwh_partition(execution_date)
        fact_orders.write.jdbc(
            url=JDBC_URL,
            table="dwh.fact_orders",
            mode="append",
            properties=JDBC_PROPERTIES,
        )

        print("--- Carga en Capa Gold (MinIO + Postgres DWH) completada con éxito ---")

    finally:
        spark.stop()


if __name__ == "__main__":
    target_date = sys.argv[1] if len(sys.argv) > 1 else None
    main(target_date)
