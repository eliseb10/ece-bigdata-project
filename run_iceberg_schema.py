import os
import configparser
from pyspark.sql import SparkSession

config = configparser.ConfigParser()
config.read(os.path.expanduser('~/.aws/credentials'))
access_key = config.get('default', 'aws_access_key_id')
secret_key = config.get('default', 'aws_secret_access_key')
session_token = config.get('default', 'aws_session_token')

BUCKET = os.environ["KUBERNETES_NAMESPACE"]
PACKAGES = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0,org.apache.hadoop:hadoop-aws:3.4.2"

spark = (
    SparkSession.builder
    .appName("lab-iceberg-schema")
    .master("local[*]")
    .config("spark.driver.memory", "1g")
    .config("spark.executor.memory", "1g")
    .config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
    .config("spark.hadoop.fs.s3a.access.key", access_key)
    .config("spark.hadoop.fs.s3a.secret.key", secret_key)
    .config("spark.hadoop.fs.s3a.session.token", session_token)
    .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.jars.packages", PACKAGES)
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.lab", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lab.type", "hadoop")
    .config("spark.sql.catalog.lab.warehouse", f"s3a://{BUCKET}/warehouse")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

print("--- 1. Ajout de la colonne source ---")
spark.sql("ALTER TABLE lab.silver.orders ADD COLUMN source STRING")
spark.sql("DESCRIBE lab.silver.orders").show()

print("--- 2. Insertion d'une ligne avec le nouveau schema ---")
spark.sql("""
    INSERT INTO lab.silver.orders
    SELECT order_id, user_id, ordered_at, quantity, product, 'spark'
    FROM lab.silver.orders
    LIMIT 1
""")

print("--- 3. Verification des donnees (anciennes vs nouvelle) ---")
spark.sql("SELECT count(*) AS total_lignes, count(source) AS lignes_avec_source FROM lab.silver.orders").show()
spark.sql("SELECT order_id, product, quantity, source FROM lab.silver.orders WHERE source IS NOT NULL").show(truncate=False)

print("--- 4. Fichiers Parquet composants la table ---")
spark.sql("SELECT file_path, record_count, file_size_in_bytes FROM lab.silver.orders.files").show(truncate=False)

spark.stop()
