"""Template — Apache Spark → Unity Catalog managed Iceberg (SERVICE PRINCIPAL auth).

Same as spark_user_auth.py, but authenticates as a service principal (M2M).
The ONLY difference is how the bearer token is obtained: an OAuth2
client-credentials exchange instead of a user token.

NOTE: `databricks auth token` does NOT work for service principals — it is
user-login (U2M) only. Mint the SP token via the client-credentials grant
(shown below) or the Databricks SDK.

Prerequisites (one-time, by an admin):
  - Metastore has External Data Access enabled.
  - The SERVICE PRINCIPAL has USE CATALOG, USE SCHEMA, EXTERNAL USE SCHEMA on
    the schema, and SELECT/MODIFY (and CREATE TABLE) on the target.

Configure via environment variables:
  DATABRICKS_HOST            workspace host, e.g. dbc-xxxx.cloud.databricks.com
  DATABRICKS_CLIENT_ID       service principal application (client) id
  DATABRICKS_CLIENT_SECRET   service principal OAuth secret
  UC_CATALOG / UC_SCHEMA / UC_TABLE

Run (Spark 3.5 / Scala 2.12):
  spark-submit \
    --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.2,org.apache.iceberg:iceberg-aws-bundle:1.9.2 \
    spark_sp_auth.py
"""
import base64
import json
import os
import urllib.parse
import urllib.request

from pyspark.sql import SparkSession

HOST = os.environ["DATABRICKS_HOST"].replace("https://", "").rstrip("/")
CLIENT_ID = os.environ["DATABRICKS_CLIENT_ID"]
CLIENT_SECRET = os.environ["DATABRICKS_CLIENT_SECRET"]
CATALOG = os.environ["UC_CATALOG"]
SCHEMA = os.environ["UC_SCHEMA"]
TABLE = os.environ["UC_TABLE"]


def mint_sp_token(host: str, client_id: str, client_secret: str) -> str:
    """OAuth2 client-credentials grant -> short-lived (~1h) bearer token."""
    data = urllib.parse.urlencode(
        {"grant_type": "client_credentials", "scope": "all-apis"}
    ).encode()
    req = urllib.request.Request(f"https://{host}/oidc/v1/token", data=data)
    basic = base64.b64encode(f"{client_id}:{client_secret}".encode()).decode()
    req.add_header("Authorization", f"Basic {basic}")
    req.add_header("Content-Type", "application/x-www-form-urlencoded")
    with urllib.request.urlopen(req) as resp:
        return json.load(resp)["access_token"]


TOKEN = mint_sp_token(HOST, CLIENT_ID, CLIENT_SECRET)

# Identical catalog config to the user-auth template — only the token's identity differs.
spark = (
    SparkSession.builder.appName("uc-iceberg-write-sp")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.uc", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.uc.type", "rest")
    .config("spark.sql.catalog.uc.uri", f"https://{HOST}/api/2.1/unity-catalog/iceberg-rest")
    .config("spark.sql.catalog.uc.warehouse", CATALOG)
    .config("spark.sql.catalog.uc.token", TOKEN)
    .config("spark.sql.catalog.uc.header.X-Iceberg-Access-Delegation", "vended-credentials")
    .getOrCreate()
)

fqn = f"uc.{SCHEMA}.{TABLE}"
spark.sql(f"CREATE TABLE IF NOT EXISTS {fqn} (id INT, note STRING) USING iceberg")
spark.createDataFrame([(1, "hello from spark (service principal)")], "id int, note string").writeTo(fqn).append()
spark.sql(f"REFRESH TABLE {fqn}")
spark.table(fqn).orderBy("id").show(truncate=False)
spark.stop()
