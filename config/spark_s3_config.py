import os

from pyspark.sql import SparkSession


def get_spark_session(app_name="EcommerceMedallionPipeline"):
    """
    Inicializa una SparkSession configurada para conectarse a MinIO (S3)
    y a PostgreSQL mediante JDBC.
    """
    minio_endpoint = os.getenv("MINIO_ENDPOINT", "http://localhost:9010")
    minio_access_key = os.getenv("MINIO_ACCESS_KEY", "admin")
    minio_secret_key = os.getenv("MINIO_SECRET_KEY", "password123")

    # Paquetes Maven necesarios para S3A (MinIO) y PostgreSQL JDBC
    packages = [
        "org.apache.hadoop:hadoop-aws:3.3.4",
        "com.amazonaws:aws-java-sdk-bundle:1.12.262",
        "org.postgresql:postgresql:42.7.1",
    ]

    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.jars.packages", ",".join(packages))
        # Configuración del sistema de archivos S3A apuntando a MinIO
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint)
        .config("spark.hadoop.fs.s3a.access.key", minio_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", minio_secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        # Optimización para sobrescribir solo las particiones afectadas (Idempotencia)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")
    return spark
