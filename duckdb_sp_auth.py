"""Template — DuckDB → Unity Catalog managed Iceberg (SERVICE PRINCIPAL auth).

Same as duckdb_user_auth.py, but authenticates as a service principal (M2M).
The only difference is the token source: an OAuth2 client-credentials exchange.

NOTE: `databricks auth token` does NOT work for service principals (U2M only).
Mint the SP token via the client-credentials grant (below) or the Databricks SDK.

Prerequisites (one-time, by an admin):
  - Metastore has External Data Access enabled.
  - The SERVICE PRINCIPAL has USE CATALOG, USE SCHEMA, EXTERNAL USE SCHEMA on
    the schema, and SELECT/MODIFY (and CREATE TABLE) on the target.

Configure via environment variables:
  DATABRICKS_HOST            workspace host, e.g. dbc-xxxx.cloud.databricks.com
  DATABRICKS_CLIENT_ID       service principal application (client) id
  DATABRICKS_CLIENT_SECRET   service principal OAuth secret
  UC_CATALOG / UC_SCHEMA / UC_TABLE

Run:
  pip install duckdb
  python duckdb_sp_auth.py
"""
import base64
import json
import os
import urllib.parse
import urllib.request

import duckdb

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

con = duckdb.connect()
con.execute("INSTALL iceberg; LOAD iceberg;")
con.execute("INSTALL httpfs;  LOAD httpfs;")

# Identical to the user-auth template from here — only the token's identity differs.
con.execute(f"CREATE SECRET uc_secret (TYPE ICEBERG, TOKEN '{TOKEN}');")
con.execute(
    f"ATTACH '{CATALOG}' AS uc "
    f"(TYPE ICEBERG, SECRET uc_secret, "
    f"ENDPOINT 'https://{HOST}/api/2.1/unity-catalog/iceberg-rest');"
)

fqn = f"uc.{SCHEMA}.{TABLE}"
con.execute(f"CREATE TABLE IF NOT EXISTS {fqn} (id INTEGER, note VARCHAR)")
con.execute(f"INSERT INTO {fqn} VALUES (1, 'hello from duckdb (service principal)')")

for row in con.execute(f"SELECT id, note FROM {fqn} ORDER BY id").fetchall():
    print(row)
