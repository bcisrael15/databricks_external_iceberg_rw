"""Template — DuckDB → Unity Catalog managed Iceberg (USER auth).

Write to a UC managed Iceberg table from DuckDB, authenticating with a user
bearer token, via the Unity Catalog Iceberg REST Catalog. No Spark/JVM needed.

Prerequisites (one-time, by an admin):
  - Metastore has External Data Access enabled.
  - Your principal has USE CATALOG, USE SCHEMA, EXTERNAL USE SCHEMA on the
    schema, and SELECT/MODIFY (and CREATE TABLE) on the target.

Configure via environment variables:
  DATABRICKS_HOST    workspace host, e.g. dbc-xxxx.cloud.databricks.com
  DATABRICKS_TOKEN   user bearer token (a PAT, or `databricks auth token`)
  UC_CATALOG         Unity Catalog catalog name (the IRC "warehouse")
  UC_SCHEMA / UC_TABLE

Run:
  pip install duckdb
  python duckdb_user_auth.py
"""
import os
import duckdb

HOST = os.environ["DATABRICKS_HOST"].replace("https://", "").rstrip("/")
TOKEN = os.environ["DATABRICKS_TOKEN"]
CATALOG = os.environ["UC_CATALOG"]
SCHEMA = os.environ["UC_SCHEMA"]
TABLE = os.environ["UC_TABLE"]

con = duckdb.connect()
con.execute("INSTALL iceberg; LOAD iceberg;")
con.execute("INSTALL httpfs;  LOAD httpfs;")   # httpfs is required for S3 access

# ATTACH points DuckDB at the UC Iceberg REST endpoint; the SECRET carries the token.
con.execute(f"CREATE SECRET uc_secret (TYPE ICEBERG, TOKEN '{TOKEN}');")
con.execute(
    f"ATTACH '{CATALOG}' AS uc "
    f"(TYPE ICEBERG, SECRET uc_secret, "
    f"ENDPOINT 'https://{HOST}/api/2.1/unity-catalog/iceberg-rest');"
)

fqn = f"uc.{SCHEMA}.{TABLE}"

# DuckDB-Iceberg has no CREATE OR REPLACE — use DROP + CREATE if you need a reset.
con.execute(f"CREATE TABLE IF NOT EXISTS {fqn} (id INTEGER, note VARCHAR)")

# Your normal DuckDB write — plain SQL.
con.execute(f"INSERT INTO {fqn} VALUES (1, 'hello from duckdb')")

for row in con.execute(f"SELECT id, note FROM {fqn} ORDER BY id").fetchall():
    print(row)
