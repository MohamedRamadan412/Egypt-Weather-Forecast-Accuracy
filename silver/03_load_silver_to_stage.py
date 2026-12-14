#!/usr/bin/env python
# coding: utf-8

# ## From ADLS to Stage
# 
# 
# 

# In[4]:


"""
load_stage_synapse.py
---------------------
Silver (Parquet files in ADLS Gen2)  ->  Synapse DEDICATED SQL POOL, schema weather_stage (the Stage layer).
Run it as a Synapse notebook cell (Spark pool), after weather_transform.py.

    silver/dim_governorate/dim_governorate.parquet  ->  weather_stage.stg_governorate
    silver/fact_forecast/fact_forecast.parquet      ->  weather_stage.stg_forecast
    silver/fact_actual/fact_actual.parquet          ->  weather_stage.stg_actual

It does NOT create tables (they already exist): it only checks them and fills them.

How each table is loaded
    1. the Parquet columns are compared with the table columns - same names in the SAME ORDER
       (COPY INTO without a column list maps by position). A mismatch stops the load BEFORE anything is touched.
    2. TRUNCATE TABLE            (Synapse does not allow TRUNCATE inside a transaction, so it is its own step)
    3. COPY INTO ... FILE_TYPE='PARQUET'   - the dedicated pool itself reads the file from ADLS (fast, bulk)
    4. SELECT COUNT_BIG(*) must equal the number of rows in the Parquet file, otherwise the load FAILS
    5. one row per table in weather_stage.etl_load_log (OK / FAILED + message)
Known limit: steps 2-3 are not atomic. If COPY fails after the TRUNCATE the table stays EMPTY until the next
successful run (the error message says so). That is acceptable for a staging layer, which is rebuilt every run.

Security
    * No password in the code. It is read from Azure Key Vault (--keyvault / --secret, notebook only) or from the
      environment variable SYNAPSE_SQL_PASSWORD.
    * COPY reads the storage with the workspace Managed Identity: give that identity the role
      "Storage Blob Data Reader" on the storage account. (Fallback: environment variable ADLS_STORAGE_KEY.)
    * The SQL user needs: ADMINISTER DATABASE BULK OPERATIONS, and SELECT/INSERT/ALTER on the 3 stg tables,
      SELECT/INSERT on etl_load_log (see synapse_stage_setup.sql). ALTER is what TRUNCATE requires.

Usage (as a notebook cell, arguments can be set with sys.argv before running)
    import sys; sys.argv += ["--user", "loader_user", "--dry-run"]      # checks only, nothing is changed
    (no extra arguments)                                                # the real load
"""

import argparse
import io
import os
import re
import time
import uuid
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd

from azure.core.credentials import AccessToken
from azure.core.exceptions import ResourceNotFoundError
from azure.identity import DefaultAzureCredential
from azure.storage.filedatalake import DataLakeServiceClient


SERVER = "synw-wetherdata-depi.sql.azuresynapse.net"      # dedicated SQL endpoint (NOT the -ondemand one)
DATABASE = "Weather"                                       # the dedicated pool
SCHEMA = "weather_stage"
LOG_TABLE = "etl_load_log"
LOADS = [   # (table, Parquet path inside the container) - loaded in this order
    ("stg_governorate", "silver/dim_governorate/dim_governorate.parquet"),
    ("stg_forecast",    "silver/fact_forecast/fact_forecast.parquet"),
    ("stg_actual",      "silver/fact_actual/fact_actual.parquet"),
]
IDENT = re.compile(r"^[A-Za-z0-9_]+$")

# --------------------------------------------------------------------------
# Authentication + storage (same tested code as weather_transform.py)
# --------------------------------------------------------------------------
def _notebook_storage_token():
    """Ask the Synapse / Fabric notebook runtime for a token for Azure Storage.

    DefaultAzureCredential cannot find an identity inside a Spark notebook (that was the
    ClientAuthenticationError), but the notebook runtime can hand out a Storage token for
    the identity the notebook is running as.
    """
    getters, errors = [], []
    try:
        import notebookutils
        getters.append(("notebookutils", notebookutils.credentials.getToken))
    except Exception as exc:
        errors.append(f"notebookutils unavailable: {exc!r}")
    try:
        from notebookutils import mssparkutils
        getters.append(("mssparkutils", mssparkutils.credentials.getToken))
    except Exception as exc:
        errors.append(f"mssparkutils unavailable: {exc!r}")

    for label, getter in getters:
        for audience in ("storage", "Storage"):   # Fabric uses 'storage', Synapse 'Storage'
            try:
                token = getter(audience)
                if token:
                    return token
            except Exception as exc:
                errors.append(f"{label}.credentials.getToken('{audience}') failed: {exc!r}")
    raise RuntimeError("No Storage token from the notebook runtime:\n  " + "\n  ".join(errors))


class NotebookTokenCredential:
    """Minimal Azure SDK credential backed by the notebook runtime's Storage token."""

    def get_token(self, *scopes, **kwargs):
        # Short validity so the SDK asks again often; fetching a token is cheap.
        return AccessToken(_notebook_storage_token(), int(time.time()) + 900)


def get_credential():
    """Notebook identity when running inside Synapse/Fabric, DefaultAzureCredential elsewhere
    (your laptop with `az login`, a service principal in environment variables, ...)."""
    try:
        _notebook_storage_token()
        print("Auth: using the notebook's identity (notebookutils)")
        return NotebookTokenCredential()
    except Exception as exc:
        print("Auth: no notebook token, falling back to DefaultAzureCredential")
        print(f"      reason: {exc}")
        return DefaultAzureCredential()


def create_adls_clients(storage_account, container):
    """Create ADLS Gen2 clients."""
    if not storage_account:
        raise RuntimeError(
            "Missing storage account. Set AZURE_STORAGE_ACCOUNT or use --storage-account."
        )
    if not container:
        raise RuntimeError(
            "Missing container. Set ADLS_CONTAINER or use --container."
        )

    account_url = f"https://{storage_account}.dfs.core.windows.net"
    service_client = DataLakeServiceClient(
        account_url=account_url,
        credential=get_credential()
    )
    file_system_client = service_client.get_file_system_client(container)

    # Create the container only if it is really missing (so an existing container
    # does not require permission to create containers).
    try:
        file_system_client.get_file_system_properties()
    except ResourceNotFoundError:
        file_system_client.create_file_system()
        print(f"Created ADLS container: {container}")

    return service_client, file_system_client

class LocalStorage:
    def __init__(self, root):
        self.root = Path(root)

    def list_files(self, prefix):
        base = self.root / prefix
        if not base.exists():
            return []
        return sorted(p.relative_to(self.root).as_posix() for p in base.rglob("*") if p.is_file())

    def read(self, path):
        return (self.root / path).read_bytes()

    def write(self, path, data):
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)


class AdlsStorage:
    def __init__(self, file_system_client, base=""):
        self.fs = file_system_client
        self.base = base.strip("/")

    def _full(self, path):
        return f"{self.base}/{path}" if self.base else path

    def list_files(self, prefix):
        try:
            names = [p.name for p in self.fs.get_paths(path=self._full(prefix), recursive=True)
                     if not p.is_directory]
        except ResourceNotFoundError:
            return []
        cut = len(self.base) + 1 if self.base else 0
        return sorted(n[cut:] for n in names)

    def read(self, path):
        return self.fs.get_file_client(self._full(path)).download_file().readall()

    def write(self, path, data):
        self.fs.get_file_client(self._full(path)).upload_data(data, overwrite=True)   # Silver/Gold are rebuilt


def read_parquet(storage, path):
    return pd.read_parquet(io.BytesIO(storage.read(path)))


# --------------------------------------------------------------------------
# SQL access: JDBC driver that ships with Synapse Spark, through py4j
# --------------------------------------------------------------------------
class JdbcConnection:
    """query() returns a list of tuples; execute() runs one statement (autocommit)."""

    def __init__(self, server, database, user, password):
        from pyspark.sql import SparkSession
        jvm = SparkSession.builder.getOrCreate()._sc._gateway.jvm
        jvm.Class.forName("com.microsoft.sqlserver.jdbc.SQLServerDriver")
        url = (f"jdbc:sqlserver://{server}:1433;database={database};encrypt=true;"
               "trustServerCertificate=false;loginTimeout=30")
        self._conn = jvm.java.sql.DriverManager.getConnection(url, user, password)

    def query(self, sql):
        stmt = self._conn.createStatement()
        try:
            rs = stmt.executeQuery(sql)
            n = rs.getMetaData().getColumnCount()
            rows = []
            while rs.next():
                rows.append(tuple(rs.getObject(i) for i in range(1, n + 1)))
            return rows
        finally:
            stmt.close()

    def execute(self, sql):
        stmt = self._conn.createStatement()
        try:
            stmt.execute(sql)
        finally:
            stmt.close()

    def close(self):
        self._conn.close()


def get_password(args):
    if args.keyvault:
        import notebookutils                                   # exists only inside a Synapse / Fabric notebook
        return notebookutils.credentials.getSecret(args.keyvault, args.secret)
    pw = os.getenv("SYNAPSE_SQL_PASSWORD")
    if pw:
        return pw
    raise RuntimeError("No SQL password: set the SYNAPSE_SQL_PASSWORD environment variable "
                       "(or use --keyvault / --secret). The password is never taken from the code.")


def connect_sql(args, password):
    return JdbcConnection(args.server, args.database, args.user, password)


def build_storage(args):
    account = args.storage_account or os.getenv("AZURE_STORAGE_ACCOUNT") or "adlsprojectdepiwether"
    container = args.container or os.getenv("ADLS_CONTAINER") or "weather-data"
    service_client, fs = create_adls_clients(account, container)
    storage = AdlsStorage(fs, args.azure_dir)
    storage.service_client, storage.account, storage.container = service_client, account, container
    return storage


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------
def lit(value):
    """T-SQL unicode string literal (quotes doubled)."""
    return "N'" + str(value).replace("'", "''") + "'"


def storage_url(account, container, azure_dir, path):
    root = azure_dir.strip("/")
    return f"https://{account}.dfs.core.windows.net/{container}/" + (f"{root}/" if root else "") + path


def copy_sql(table, url, storage_key=None):
    if storage_key:
        credential = f"IDENTITY = 'Storage Account Key', SECRET = '{storage_key}'"
    else:
        credential = "IDENTITY = 'Managed Identity'"
    return (f"COPY INTO {SCHEMA}.{table} FROM '{url}' "
            f"WITH (FILE_TYPE = 'PARQUET', CREDENTIAL = ({credential}))")


def error_text(exc):
    """Readable message from a py4j / JDBC exception."""
    java = getattr(exc, "java_exception", None)
    text = java.getMessage() if java is not None and hasattr(java, "getMessage") else str(exc)
    return " ".join(str(text).split())[:600]


def hint_for(message):
    low = message.lower()
    if any(k in low for k in ("403", "authorizationpermissionmismatch", "access is denied", "operating system error code 5",
                              "not authorized", "cannot bulk load", "could not be opened")):
        return ("HINT: the dedicated pool cannot read the storage. Give the workspace managed identity the role "
                "'Storage Blob Data Reader' on the storage account (Access control (IAM)), then run again.")
    if "administer database bulk operations" in low or "permission was denied" in low or "permission denied" in low:
        return ("HINT: the SQL user lacks a permission. It needs ADMINISTER DATABASE BULK OPERATIONS, and "
                "SELECT/INSERT/ALTER on the stg tables (see synapse_stage_setup.sql).")
    if "paused" in low or "is not currently available" in low:
        return "HINT: the dedicated SQL pool is paused - resume it in the portal."
    return ""


def table_columns(db, table):
    rows = db.query("SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS "
                    f"WHERE TABLE_SCHEMA = '{SCHEMA}' AND TABLE_NAME = '{table}' ORDER BY ORDINAL_POSITION")
    return [r[0] for r in rows]


def check_columns(db, table, df):
    actual = table_columns(db, table)
    if not actual:
        raise RuntimeError(f"table {SCHEMA}.{table} does not exist (or the user cannot see it)")
    expected = list(df.columns)
    if actual != expected:
        raise RuntimeError(
            f"columns of {SCHEMA}.{table} do not match the Parquet file (names AND order must match, because COPY maps "
            f"by position). Table: {actual}. Parquet: {expected}.")


def write_log(db, run_id, table, rows, status, message, started):
    now = datetime.utcnow().replace(microsecond=0)
    db.execute(f"INSERT INTO {SCHEMA}.{LOG_TABLE} (pipeline_run_id, table_name, rows_loaded, status, message, "
               f"started_at, finished_at) VALUES ({lit(run_id)}, {lit(table)}, {'NULL' if rows is None else int(rows)}, "
               f"'{status}', {lit(message[:900]) if message else 'NULL'}, '{started:%Y-%m-%d %H:%M:%S}', "
               f"'{now:%Y-%m-%d %H:%M:%S}')")


def safe_log(db, *args):
    try:
        write_log(db, *args)
    except Exception as exc:                           # a broken log must not hide the real result
        print(f"  WARNING: could not write to {SCHEMA}.{LOG_TABLE}: {error_text(exc)}")


def load_table(db, table, df, url, run_id, storage_key):
    label, started, emptied = f"{SCHEMA}.{table}", datetime.utcnow().replace(microsecond=0), False
    try:
        check_columns(db, table, df)
        db.execute(f"TRUNCATE TABLE {label}")
        emptied = True
        if len(df):                                    # COPY of an empty file is pointless (and can fail)
            db.execute(copy_sql(table, url, storage_key))
        found = int(db.query(f"SELECT COUNT_BIG(*) FROM {label}")[0][0])
        if found != len(df):
            raise RuntimeError(f"row count mismatch after COPY: Parquet has {len(df)} rows, the table has {found}")
    except Exception as exc:
        message = error_text(exc)
        hint = hint_for(message)
        state = ("the table was EMPTIED by the TRUNCATE and is empty until the next successful run"
                 if emptied else "nothing was changed in the table")
        safe_log(db, run_id, table, None, "FAILED", f"{message} | {state}", started)
        print(f"  FAILED {label}: {message}\n         {state}" + (f"\n         {hint}" if hint else ""))
        raise RuntimeError(f"Load of {label} failed: {message} ({state}). {hint}".strip()) from exc
    safe_log(db, run_id, table, len(df), "OK", None, started)
    print(f"  OK     {label:34s} {len(df):>8d} rows")
    return len(df)


# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="Silver Parquet (ADLS Gen2) -> Synapse dedicated pool, weather_stage.")
    parser.add_argument("--server", default=SERVER, help=f"dedicated SQL endpoint (default {SERVER})")
    parser.add_argument("--database", default=DATABASE, help=f"dedicated pool name (default {DATABASE})")
    parser.add_argument("--user", default=os.getenv("SYNAPSE_SQL_USER"), help="SQL login (or env SYNAPSE_SQL_USER)")
    parser.add_argument("--keyvault", help="Azure Key Vault name that holds the SQL password (notebook only)")
    parser.add_argument("--secret", help="secret name inside --keyvault")
    parser.add_argument("--only", choices=[t for t, _ in LOADS], help="load only this table")
    parser.add_argument("--run-id", help="pipeline run id written to etl_load_log (default: random)")
    parser.add_argument("--storage-account", default=None, help="ADLS Gen2 account (or AZURE_STORAGE_ACCOUNT)")
    parser.add_argument("--container", default=None, help="container (or ADLS_CONTAINER)")
    parser.add_argument("--azure-dir", default="", help="optional root directory inside the container")
    parser.add_argument("--dry-run", action="store_true",
                        help="read the Parquet files and check the table columns; TRUNCATE/COPY are NOT run")
    # parse_known_args: inside a Synapse notebook sys.argv holds the kernel's own arguments.
    args, _unknown = parser.parse_known_args()

    for name in (args.database, SCHEMA):
        if not IDENT.match(name):
            raise ValueError("Database and schema names may contain only letters, digits and underscore.")
    if not args.user:
        raise ValueError("--user is required (or set SYNAPSE_SQL_USER).")
    loads = [x for x in LOADS if args.only in (None, x[0])]
    storage_key = os.getenv("ADLS_STORAGE_KEY") or None
    run_id = args.run_id or uuid.uuid4().hex[:12]
    t0 = time.time()

    storage = build_storage(args)
    db = None
    try:
        frames = []
        for table, path in loads:                           # read everything first: fail early
            try:
                frames.append((table, path, read_parquet(storage, path)))
            except Exception as exc:
                raise RuntimeError(f"Cannot read {path} ({type(exc).__name__}: {exc}). "
                                   "Did weather_transform.py run successfully?") from exc
        print(f"Parquet read: {len(frames)} files, {sum(len(f[2]) for f in frames)} rows")

        db = connect_sql(args, get_password(args))
        print(f"Connected to {args.server} / {args.database} as {args.user}   (run id {run_id})")
        if args.dry_run:
            for table, path, df in frames:
                check_columns(db, table, df)
                print(f"  {SCHEMA}.{table:20s} columns match the Parquet ({len(df.columns)}), {len(df)} rows ready")
            print("Dry run: nothing was truncated or loaded.")
            return

        total = 0
        for table, path, df in frames:
            url = storage_url(getattr(storage, "account", "?"), getattr(storage, "container", "?"), args.azure_dir, path)
            total += load_table(db, table, df, url, run_id, storage_key)
        print(f"\nDone: {len(frames)} tables, {total} rows in {time.time() - t0:.1f}s")
    finally:
        if db is not None:
            db.close()
        if getattr(storage, "service_client", None) is not None:
            storage.service_client.close()


if __name__ == "__main__":
    main()

