import os
import configparser
from pyspark.sql import SparkSession

config = configparser.ConfigParser()
config.read(os.path.expanduser('~/.aws/credentials'))
access_key = config.get('default', 'aws_access_key_id')
secret_key = config.get('default', 'aws_secret_access_key')
session_token = config.get('default', 'aws_session_token')

with open("/home/onyxia/.polaris-credentials.env") as f:
    for line in f:
        if line.startswith("POLARIS_DEV_CREDENTIAL"):
            dev_cred = line.split("=")[1].strip().strip('"')
        elif line.startswith("POLARIS_ANALYST_CREDENTIAL"):
            analyst_cred = line.split("=")[1].strip().strip('"')

BUCKET = os.environ["KUBERNETES_NAMESPACE"]
POLARIS_URI = "http://polaris:8181"
PACKAGES = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0,org.apache.hadoop:hadoop-aws:3.4.2"

print("--- 1. Test avec le profil DEV (droits complets) ---")
spark_dev = (
    SparkSession.builder
    .appName("lab-polaris-dev")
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
    .config("spark.sql.catalog.polaris", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.polaris.type", "rest")
    .config("spark.sql.catalog.polaris.uri", f"{POLARIS_URI}/api/catalog")
    .config("spark.sql.catalog.polaris.warehouse", BUCKET)
    .config("spark.sql.catalog.polaris.credential", dev_cred)
    .config("spark.sql.catalog.polaris.scope", "PRINCIPAL_ROLE:ALL")
    .config("spark.sql.catalog.polaris.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
    .getOrCreate()
)
spark_dev.sparkContext.setLogLevel("ERROR")

print("Namespaces dans Polaris :")
spark_dev.sql("SHOW NAMESPACES IN polaris").show()

print("Tables dans polaris.silver :")
spark_dev.sql("SHOW TABLES IN polaris.silver").show()
spark_dev.stop()

print("\n--- 2. Test avec le profil ANALYST (lecture seule) ---")
spark_analyst = (
    SparkSession.builder
    .appName("lab-polaris-analyst")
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
    .config("spark.sql.catalog.polaris", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.polaris.type", "rest")
    .config("spark.sql.catalog.polaris.uri", f"{POLARIS_URI}/api/catalog")
    .config("spark.sql.catalog.polaris.warehouse", BUCKET)
    .config("spark.sql.catalog.polaris.credential", analyst_cred)
    .config("spark.sql.catalog.polaris.scope", "PRINCIPAL_ROLE:ALL")
    .config("spark.sql.catalog.polaris.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
    .getOrCreate()
)
spark_analyst.sparkContext.setLogLevel("ERROR")

print("Lecture des ventes par produit en tant qu'Analyst :")
spark_analyst.sql("SELECT product, count(*) AS orders FROM polaris.silver.orders GROUP BY product").show()

print("Tentative d'ecriture interdite (INSERT) en tant qu'Analyst :")
try:
    spark_analyst.sql("INSERT INTO polaris.silver.orders SELECT * FROM polaris.silver.orders LIMIT 1")
    print("ALERTE : L'ecriture a reussi (ne devrait pas arriver !)")
except Exception as e:
    print("SUCCES DU TEST DE SECURITE : Polaris a bien bloque l'ecriture pour l'analyste !")

spark_analyst.stop()
