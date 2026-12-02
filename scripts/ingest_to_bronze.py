import io
import json
import os
from datetime import datetime

import boto3
import psycopg2
from botocore.client import Config
from psycopg2.extras import RealDictCursor

# Configuración de PostgreSQL
DB_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": os.getenv("POSTGRES_PORT", "5432"),
    "database": os.getenv("POSTGRES_DB", "ecommerce_db"),
    "user": os.getenv("POSTGRES_USER", "admin"),
    "password": os.getenv("POSTGRES_PASSWORD", "adminpassword"),
}

# Configuración de MinIO (Compatible con S3)
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9010")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "admin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "password123")
BUCKET_NAME = "bronze"


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def ensure_bucket_exists(s3_client, bucket_name):
    existing_buckets = [b["Name"] for b in s3_client.list_buckets().get("Buckets", [])]
    if bucket_name not in existing_buckets:
        s3_client.create_bucket(Bucket=bucket_name)
        print(f"Bucket '{bucket_name}' creado en MinIO.")


def extract_and_upload_table(
    cur, s3_client, table_name, execution_date, date_column=None
):
    """
    Extrae una tabla de Postgres y la sube a MinIO en formato JSON Lines (.jsonl)
    particionada por fecha de ejecución.
    """
    dt = datetime.strptime(execution_date, "%Y-%m-%d")
    partition_path = f"year={dt.year}/month={dt.month:02d}/day={dt.day:02d}"

    # Si es una tabla transaccional (orders), filtramos por la fecha de ejecución (carga incremental)
    if date_column:
        query = f"""
            SELECT * FROM oltp.{table_name}
            WHERE DATE({date_column}) = '{execution_date}'
        """
    else:
        # Para dimensiones pequeñas (customers, products), hacemos snapshot diario completo
        query = f"SELECT * FROM oltp.{table_name}"

    cur.execute(query)
    rows = cur.fetchall()

    if not rows:
        print(f"[{table_name}] No se encontraron registros para {execution_date}.")
        return

    # Convertimos las filas a formato JSON Lines (cada línea es un objeto JSON válido, ideal para Spark)
    jsonl_buffer = io.StringIO()
    for row in rows:
        # default=str convierte automáticamente objetos datetime y Decimal a texto
        jsonl_buffer.write(json.dumps(dict(row), default=str) + "\n")

    s3_key = f"{table_name}/{partition_path}/{table_name}.jsonl"

    s3_client.put_object(
        Bucket=BUCKET_NAME,
        Key=s3_key,
        Body=jsonl_buffer.getvalue().encode("utf-8"),
    )
    print(f"[{table_name}] Subidos {len(rows)} registros a s3://{BUCKET_NAME}/{s3_key}")


def run_ingestion(execution_date=None):
    if not execution_date:
        execution_date = datetime.now().strftime("%Y-%m-%d")

    print(f"--- Iniciando ingesta a Capa Bronze para fecha: {execution_date} ---")
    s3_client = get_s3_client()
    ensure_bucket_exists(s3_client, BUCKET_NAME)

    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor(cursor_factory=RealDictCursor)

    try:
        # 1. Dimensiones (Snapshot diario)
        extract_and_upload_table(cur, s3_client, "customers", execution_date)
        extract_and_upload_table(cur, s3_client, "products", execution_date)

        # 2. Hechos / Transacciones (Incremental por fecha de orden)
        extract_and_upload_table(
            cur, s3_client, "orders", execution_date, date_column="order_date"
        )

        print("--- Ingesta a Bronze finalizada con éxito ---")
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    # Ejecuta por defecto con la fecha de hoy (o puedes pasarle otra fecha como argumento)
    import sys

    target_date = sys.argv[1] if len(sys.argv) > 1 else None
    run_ingestion(target_date)
