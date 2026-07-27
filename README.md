# External Engine → Unity Catalog Managed Iceberg (read/write)

Minimal, copy-paste starting-point code for reading **and writing** a Unity Catalog
**managed Iceberg** table from an **external, non-Databricks engine** over the Unity
Catalog **Iceberg REST Catalog (IRC)** with **credential vending**.

Four templates cover two engines × two auth models. Pick the one that matches your
stack, fill in the environment variables, and adapt the read/write body to your job.

|            | User auth (bearer token)   | Service principal (M2M OAuth)  |
| :--------- | :------------------------- | :----------------------------- |
| **Spark**  | `spark_user_auth.py`       | `spark_sp_auth.py`             |
| **DuckDB** | `duckdb_user_auth.py`      | `duckdb_sp_auth.py`            |

Every template is configured entirely by environment variables — no hardcoded hosts,
catalogs, tables, or secrets.

## How it works (identical across all four)

1. Point an Iceberg REST catalog at `https://<host>/api/2.1/unity-catalog/iceberg-rest`.
2. Authenticate with a **bearer token** (a user token, or a service-principal token).
3. Request **credential vending** (`X-Iceberg-Access-Delegation: vended-credentials`)
   so the engine receives temporary, storage-scoped cloud credentials for the table.
4. Read/write with the engine's normal API — nothing IRC-specific in the data path.

The auth model only changes **how you obtain the token**. Everything downstream — the
catalog config, the IRC calls, the vended credentials — is the same.

```
   ┌──────────────────┐   1. loadTable (Bearer token)      ┌───────────────────────┐
   │  External engine │ ─────────────────────────────────▶ │  UC Iceberg REST       │
   │  (Spark/DuckDB)  │ ◀───────────────────────────────── │  Catalog endpoint      │
   │                  │   2. vended temp storage creds      │  /api/2.1/.../iceberg  │
   └────────┬─────────┘                                     └───────────────────────┘
            │
            │ 3. write Parquet + Iceberg metadata (temp creds)
            ▼
   ┌──────────────────┐        4. read back via UC/SQL      ┌───────────────────────┐
   │  Object storage   │ ◀───────────────────────────────── │  Databricks SQL /      │
   │  (managed table)  │                                     │  any UC client         │
   └──────────────────┘                                     └───────────────────────┘
```

## Prerequisites (one-time, by a metastore / account admin)

- **External Data Access** enabled on the metastore.
- The identity that will read/write (your user, or the service principal) granted:
  - `USE CATALOG` on the catalog,
  - `USE SCHEMA` **and** `EXTERNAL USE SCHEMA` on the schema,
  - `SELECT` / `MODIFY` on the target table (plus `CREATE TABLE` on the schema if the
    job creates tables).
- The target is a **native managed Iceberg** table, created `USING ICEBERG`.
  See the trap below.

```sql
-- Example admin grants (run in Databricks SQL).
GRANT USE CATALOG           ON CATALOG <catalog>          TO `<principal>`;
GRANT USE SCHEMA            ON SCHEMA  <catalog>.<schema> TO `<principal>`;
GRANT EXTERNAL USE SCHEMA   ON SCHEMA  <catalog>.<schema> TO `<principal>`;
GRANT CREATE TABLE          ON SCHEMA  <catalog>.<schema> TO `<principal>`;  -- if creating tables
```

`<principal>` is your user email (user auth) or the service principal's application id
(SP auth).

## Configure

Copy `.env.example` to `.env`, fill in the values, and load it before running:

```bash
cp .env.example .env
$EDITOR .env
set -a; source .env; set +a
```

The variables, grouped by which templates use them:

Common to all four templates:

```bash
export DATABRICKS_HOST=<workspace-host>   # e.g. dbc-xxxx.cloud.databricks.com (no scheme)
export UC_CATALOG=<catalog>               # this value IS the IRC "warehouse"
export UC_SCHEMA=<schema>
export UC_TABLE=<table>
```

**User auth** (`*_user_auth.py`) adds a user bearer token:

```bash
# A personal access token, or a user OAuth token from the CLI:
export DATABRICKS_TOKEN=$(databricks auth token -p <profile> | jq -r .access_token)
```

**Service-principal auth** (`*_sp_auth.py`) adds the SP's OAuth client credentials —
the template performs the client-credentials exchange itself:

```bash
export DATABRICKS_CLIENT_ID=<service-principal-application-id>
export DATABRICKS_CLIENT_SECRET=<service-principal-oauth-secret>
```

## Run

```bash
# --- DuckDB (no JVM needed) ---
pip install -r requirements.txt
python duckdb_user_auth.py        # or: python duckdb_sp_auth.py

# --- Spark (3.5 / Scala 2.12; jars pulled from Maven Central) ---
spark-submit \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.2,org.apache.iceberg:iceberg-aws-bundle:1.9.2 \
  spark_user_auth.py              # or: spark_sp_auth.py
```

## Traps worth knowing (read before you debug)

1. **`USING ICEBERG` vs Delta + UniForm — the API label lies.** External *writes*
   require a **native managed Iceberg** table created `USING ICEBERG`. A Delta table
   with UniForm (`delta.universalFormat.enabledFormats=iceberg`) is **read-only** over
   IRC — and, confusingly, `data_source_format` reports `DELTA` for *both*. The reliable
   signal is whether the table was created `USING ICEBERG`.

2. **Iceberg v3 required for `UPDATE` / `DELETE`.** Merge-on-read (DuckDB, and generally)
   needs table format-version 3; v2 rejects deletes with
   `delete files not supported with format version < 3`. Plain `INSERT`/append works at v2.

3. **External Spark-over-IRC cannot create a v3 table.** `TBLPROPERTIES('format-version'='3')`
   is rejected by the REST `createTable`. If you need `UPDATE`/`DELETE`, **pre-create the
   v3 table in Databricks SQL**, then read/write it from the external engine:
   ```sql
   CREATE TABLE <catalog>.<schema>.<table> (id INT, note STRING)
     USING ICEBERG TBLPROPERTIES ('format-version' = '3');
   ```

4. **`databricks auth token` does NOT work for service principals.** That command is
   user-login (U2M) only. For an SP, mint the token via the **OAuth2 client-credentials
   grant** — which is exactly what the `*_sp_auth.py` templates do inline (no SDK
   required). The downstream config is otherwise identical to user auth.

5. **Spark jars:** `iceberg-aws-bundle` is required (not just `iceberg-spark-runtime`) —
   it's what lets Spark use the vended cloud credentials. Match the
   `iceberg-spark-runtime-3.5_2.12` version to your Spark/Scala build. (On non-AWS
   storage, swap in the matching Iceberg cloud bundle.)

6. **DuckDB specifics:** load `httpfs` alongside `iceberg`; DuckDB-Iceberg has no
   `CREATE OR REPLACE` (use `DROP` + `CREATE`); `UPDATE`/`DELETE` require a v3 table
   (see #2).

7. **Read-after-write staleness (Spark):** a read in the same session right after a write
   can show a stale snapshot — issue `REFRESH TABLE` first (the templates do).

## Secret handling (service principal)

The `client_secret` is long-lived; the token it mints is short-lived (~1h). Protect the
**secret** in one place and let only the short-lived token flow downstream:

- Keep the secret in a secret store (e.g. a cloud secret manager) or a restricted config
  file — **never** in code or version control.
- Fetch the secret at runtime, do the client-credentials exchange, inject only the token
  into the engine.
- Avoid passing the token where it lands in logs (e.g. a visible `--conf` on the process
  line / Spark UI); prefer an env var or a permissions-restricted properties file.
- Rotate on your own schedule — SPs support multiple secrets (create new → update store →
  delete old).

## Files

| File | Engine | Auth |
| :-- | :-- | :-- |
| `spark_user_auth.py`  | Apache Spark | user bearer token |
| `spark_sp_auth.py`    | Apache Spark | service principal (M2M OAuth) |
| `duckdb_user_auth.py` | DuckDB       | user bearer token |
| `duckdb_sp_auth.py`   | DuckDB       | service principal (M2M OAuth) |
| `.env.example`        | — | Template for the environment variables (copy to `.env`) |
| `requirements.txt`    | — | Python deps for the DuckDB templates |
