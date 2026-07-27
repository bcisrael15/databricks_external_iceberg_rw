"""Template — Apache Spark → Unity Catalog managed Iceberg (USER auth).

Write to a UC managed Iceberg table from external Apache Spark, authenticating
with a user bearer token, via the Unity Catalog Iceberg REST Catalog.

Prerequisites (one-time, by an admin):
  - Metastore has External Data Access enabled.
  - Your principal has USE CATALOG, USE SCHEMA, EXTERNAL USE SCHEMA on the
    schema, and SELECT/MODIFY (and CREATE TABLE) on the target.

Configure via environment variables:
  DATABRICKS_HOST    workspace host, e.g. dbc-xxxx.cloud.databricks.com
  DATABRICKS_TOKEN   user bearer token (a PAT, or `databricks auth token`)
  UC_CATALOG         Unity Catalog catalog name (this is the IRC "warehouse")
  UC_SCHEMA          schema name
  UC_TABLE           table name

Run (Spark 3.5 / Scala 2.12; pulls Iceberg jars from Maven Central):
  spark-submit \
    --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.2,org.apache.iceberg:iceberg-aws-bundle:1.9.2 \
    spark_user_auth.py
"""
import os
from pyspark.sql import SparkSession

HOST = os.environ["DATABRICKS_HOST"].replace("https://", "").rstrip("/")
TOKEN = os.environ["DATABRICKS_TOKEN"]
CATALOG = os.environ["UC_CATALOG"]
SCHEMA = os.environ["UC_SCHEMA"]
TABLE = os.environ["UC_TABLE"]

# The catalog config is the entire integration: type=rest points Spark at the
# UC Iceberg REST endpoint; every table op below becomes a REST call.
spark = (
    SparkSession.builder.appName("uc-iceberg-write")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.uc", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.uc.type", "rest")
    .config("spark.sql.catalog.uc.uri", f"https://{HOST}/api/2.1/unity-catalog/iceberg-rest")
    .config("spark.sql.catalog.uc.warehouse", CATALOG)
    .config("spark.sql.catalog.uc.token", TOKEN)
    # Ask the catalog to vend temporary S3 credentials for the table's storage:
    .config("spark.sql.catalog.uc.header.X-Iceberg-Access-Delegation", "vended-credentials")
    .getOrCreate()
)

fqn = f"uc.{SCHEMA}.{TABLE}"

# Must be a NATIVE managed Iceberg table (USING iceberg) for external writes.
spark.sql(f"CREATE TABLE IF NOT EXISTS {fqn} (id INT, note STRING) USING iceberg")

# Your normal Spark write path — unchanged from any Spark+Iceberg job.
spark.createDataFrame([(1, "hello from spark")], "id int, note string").writeTo(fqn).append()

spark.sql(f"REFRESH TABLE {fqn}")
spark.table(fqn).orderBy("id").show(truncate=False)
spark.stop()
