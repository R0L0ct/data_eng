import os
import sys
from datetime import datetime

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, TimestampType

# Agregamos la raíz del proyecto al path para importar config
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from config.spark_s3_config import get_spark_session
from scripts.ingest_to_bronze import ensure_bucket_exists, get_s3_client


def clean_customers(spark, partition_path):
    input_path = f"s3a://bronze/customers/{partition_path}/customers.jsonl"
    df = spark.read.json(input_path)

    df_clean = (
        df.withColumn("email", F.lower(F.trim(F.col("email"))))
        .withColumn("full_name", F.trim(F.col("full_name")))
        .withColumn("city", F.trim(F.col("city")))
        .withColumn("province", F.trim(F.col("province")))
        .withColumn("created_at", F.to_timestamp(F.col("created_at")))
        .dropDuplicates(["customer_id"])
        .filter(F.col("customer_id").isNotNull())
    )

    output_path = f"s3a://silver/customers/{partition_path}"
    df_clean.write.mode("overwrite").parquet(output_path)
    print(
        f"[Silver - Customers] Procesados {df_clean.count()} registros -> {output_path}"
    )


def clean_products(spark, partition_path):
    input_path = f"s3a://bronze/products/{partition_path}/products.jsonl"
    df = spark.read.json(input_path)

    df_clean = (
        df.withColumn("product_name", F.trim(F.col("product_name")))
        # Estandarizamos categorías (ej: 'electrónica' -> 'Electrónica')
        .withColumn("category", F.initcap(F.trim(F.col("category"))))
        .withColumn("unit_price", F.col("unit_price").cast(DoubleType()))
        .dropDuplicates(["product_id"])
        .filter((F.col("product_id").isNotNull()) & (F.col("unit_price") > 0))
    )

    output_path = f"s3a://silver/products/{partition_path}"
    df_clean.write.mode("overwrite").parquet(output_path)
    print(
        f"[Silver - Products] Procesados {df_clean.count()} registros -> {output_path}"
    )


def clean_orders(spark, partition_path):
    input_path = f"s3a://bronze/orders/{partition_path}/orders.jsonl"
    df = spark.read.json(input_path)

    df_clean = (
        df.withColumn("quantity", F.col("quantity").cast(IntegerType()))
        # Estandarizamos estados a MAYÚSCULAS ('delivered', 'Returned' -> 'DELIVERED', 'RETURNED')
        .withColumn("order_status", F.upper(F.trim(F.col("order_status"))))
        .withColumn("order_date", F.to_timestamp(F.col("order_date")))
        .withColumn("delivery_date", F.to_timestamp(F.col("delivery_date")))
        # Calculamos métrica de negocio: días de demora en la entrega
        .withColumn(
            "delivery_days",
            F.when(
                F.col("delivery_date").isNotNull(),
                F.datediff(F.col("delivery_date"), F.col("order_date")),
            ).otherwise(None),
        )
        .dropDuplicates(["order_id"])
        .filter((F.col("order_id").isNotNull()) & (F.col("quantity") > 0))
    )

    output_path = f"s3a://silver/orders/{partition_path}"
    df_clean.write.mode("overwrite").parquet(output_path)
    print(f"[Silver - Orders] Procesados {df_clean.count()} registros -> {output_path}")


def main(execution_date=None):
    if not execution_date:
        execution_date = datetime.now().strftime("%Y-%m-%d")

    dt = datetime.strptime(execution_date, "%Y-%m-%d")
    partition_path = f"year={dt.year}/month={dt.month:02d}/day={dt.day:02d}"

    print(f"--- Iniciando transformación Bronze -> Silver para {execution_date} ---")

    # Nos aseguramos de que el bucket 'silver' exista en MinIO antes de que Spark escriba
    s3_client = get_s3_client()
    ensure_bucket_exists(s3_client, "silver")

    spark = get_spark_session("BronzeToSilver")

    try:
        clean_customers(spark, partition_path)
        clean_products(spark, partition_path)
        clean_orders(spark, partition_path)
        print("--- Transformación a Silver finalizada con éxito ---")
    finally:
        spark.stop()


if __name__ == "__main__":
    target_date = sys.argv[1] if len(sys.argv) > 1 else None
    main(target_date)
