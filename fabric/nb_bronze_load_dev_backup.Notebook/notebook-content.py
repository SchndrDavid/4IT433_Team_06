# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "jupyter",
# META     "jupyter_kernel_name": "python3.12"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "37d2ab88-f02c-4e21-84a3-019961a3b0c4",
# META       "default_lakehouse_name": "lh_team_06",
# META       "default_lakehouse_workspace_id": "0c5245c3-d2f1-4431-a687-63f45cb1b5fc",
# META       "known_lakehouses": [
# META         {
# META           "id": "37d2ab88-f02c-4e21-84a3-019961a3b0c4"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Bronze Load – interní datové zdroje
# 
# Notebook zajišťuje načítání interních datových zdrojů
# do Bronze vrstvy Lakehouse lh_team_06.
# 
# ## Datové zdroje
# 
# - Fabric SQL – jednorázové plné načtení (již dokončeno).
# - Azure SQL – plné počáteční a následné inkrementální načítání.
# 
# ## Principy
# 
# - Append-only Bronze vrstva.
# - Zachování původní struktury zdrojových dat.
# - Technická metadata: _source, _ingested_at, _run_id.
# - Ochrana proti opakovanému načtení dat.
# - Logování a monitoring jednotlivých běhů.
# - Zpracování změn zdrojového schématu.
# 
# Technologie: Python, PyODBC, Polars, DuckDB, Delta Lake.
# Bez použití Apache Spark.

# CELL ********************

import os
import struct
import pyodbc
import duckdb
import polars as pl
import notebookutils

from datetime import datetime, timezone
from uuid import uuid4
from deltalake import DeltaTable, write_deltalake

con = duckdb.connect()
con.execute("INSTALL delta")
con.execute("LOAD delta")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# Lakehouse
workspace_id = "0c5245c3-d2f1-4431-a687-63f45cb1b5fc"
lakehouse_id = "37d2ab88-f02c-4e21-84a3-019961a3b0c4"

schema_path = "/lakehouse/default/Tables/dbo"

onelake_path = (
    f"abfss://{workspace_id}@onelake.dfs.fabric.microsoft.com/"
    f"{lakehouse_id}"
)

storage_options = {
    "bearer_token": notebookutils.credentials.getToken("storage"),
    "use_fabric_endpoint": "true"
}

# Azure SQL
server = "sqlsrv4it433.database.windows.net"
database = "sqdb4it433"
source_schema = "src"

tables = [
    "TICKET_SALE",
    "APP_USER",
    "APP_SESSION",
    "APP_EVENT",
    "APP_CAMPAIGN",
    "APP_STORE_REVIEW"
]

# Konfigurace běhu
run_id = str(uuid4())
ingested_at = datetime.now(timezone.utc)

# Bezpečnostní nastavení
dry_run = True

print("Run ID:", run_id)
print("Source:", database)
print("Tables:", len(tables))
print("Dry run:", dry_run)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

for table in tables:
    bronze_table = f"bronze_{table.lower()}"
    table_path = f"{schema_path}/{bronze_table}"

    if os.path.isdir(table_path):
        print(f"{bronze_table}: EXISTS")
    else:
        print(f"{bronze_table}: NOT FOUND")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

def connect_sql():
    token = notebookutils.credentials.getToken(
        "https://database.windows.net/"
    )

    token_bytes = token.encode("utf-16-le")
    token_struct = struct.pack("<I", len(token_bytes)) + token_bytes

    connection_string = (
        "Driver={ODBC Driver 18 for SQL Server};"
        f"Server={server};"
        f"Database={database};"
        "Encrypt=yes;"
        "TrustServerCertificate=no;"
    )

    return pyodbc.connect(
        connection_string,
        attrs_before={1256: token_struct},
        timeout=30
    )


sql_conn = connect_sql()
cursor = sql_conn.cursor()

cursor.execute("SELECT DB_NAME()")

print("Connected successfully.")
print("Database:", cursor.fetchone()[0])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

cursor.execute("""
    SELECT
        TABLE_NAME,
        COLUMN_NAME,
        DATA_TYPE,
        IS_NULLABLE
    FROM INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_SCHEMA = ?
    ORDER BY TABLE_NAME, ORDINAL_POSITION
""", source_schema)

rows = cursor.fetchall()

source_columns = pl.DataFrame(
    [tuple(row) for row in rows],
    schema=[
        "table_name",
        "column_name",
        "data_type",
        "is_nullable"
    ],
    orient="row"
)

for table in tables:
    print(f"\n--- {table} ---")

    table_columns = source_columns.filter(
        pl.col("table_name") == table
    )

    print(table_columns)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

for table in tables:
    columns = (
        source_columns
        .filter(pl.col("table_name") == table)
        .get_column("column_name")
        .to_list()
    )

    print(f"{table}: {', '.join(columns)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

table_config = {
    "TICKET_SALE": {
        "key": "TICKET_SALE_SK",
        "watermark": ["UPDATED_AT", "CREATED_AT"]
    },
    "APP_USER": {
        "key": "APP_USER_ID",
        "watermark": ["REGISTERED_AT"]
    },
    "APP_SESSION": {
        "key": "SESSION_ID",
        "watermark": ["SESSION_END", "SESSION_START"]
    },
    "APP_EVENT": {
        "key": "EVENT_ID",
        "watermark": ["EVENT_TIMESTAMP"]
    },
    "APP_CAMPAIGN": {
        "key": "CAMPAIGN_ID",
        "watermark": ["START_AT"]
    },
    "APP_STORE_REVIEW": {
        "key": "REVIEW_ID",
        "watermark": ["REVIEW_DATE"]
    }
}

for table, config in table_config.items():
    print(
        f"{table}: "
        f"Key = {config['key']} | "
        f"Watermark = {config['watermark']}"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

for table, config in table_config.items():
    columns = config["watermark"]

    select_columns = ", ".join(
        f"[{column}]" for column in columns
    )

    query = f"""
        SELECT TOP (5) {select_columns}
        FROM [{source_schema}].[{table}]
    """

    cursor.execute(query)
    rows = cursor.fetchall()

    print(f"\n--- {table} ---")
    print("Columns:", ", ".join(columns))

    for row in rows:
        print(tuple(row))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

def watermark_expression(table):
    columns = table_config[table]["watermark"]

    expressions = [
        f"TRY_CONVERT(datetime2, [{column}], 120)"
        for column in columns
    ]

    if len(expressions) == 1:
        return expressions[0]

    return f"GREATEST({', '.join(expressions)})"


for table in tables:
    print(f"{table}: {watermark_expression(table)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

state_table = "ops_ingestion_state"
log_table = "ops_ingestion_log"

state_path = f"{schema_path}/{state_table}"
log_path = f"{schema_path}/{log_table}"

state_uri = f"{onelake_path}/Tables/dbo/{state_table}"
log_uri = f"{onelake_path}/Tables/dbo/{log_table}"

print("State table:", state_table)
print("State exists:", os.path.isdir(state_path))

print("Log table:", log_table)
print("Log exists:", os.path.isdir(log_path))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

state_schema = {
    "source": pl.String,
    "table_name": pl.String,
    "last_watermark": pl.Datetime("us"),
    "last_success_at": pl.Datetime("us", "UTC"),
    "last_run_id": pl.String,
    "last_rows_loaded": pl.Int64,
    "full_load_completed": pl.Boolean
}

log_schema = {
    "run_id": pl.String,
    "source": pl.String,
    "table_name": pl.String,
    "load_type": pl.String,
    "started_at": pl.Datetime("us", "UTC"),
    "finished_at": pl.Datetime("us", "UTC"),
    "rows_read": pl.Int64,
    "rows_written": pl.Int64,
    "watermark_before": pl.Datetime("us"),
    "watermark_after": pl.Datetime("us"),
    "status": pl.String,
    "error_message": pl.String
}

state_df = pl.DataFrame(schema=state_schema)
log_df = pl.DataFrame(schema=log_schema)

print("State schema:", state_df.schema)
print("Log schema:", log_df.schema)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

def initialize_ops_table(table_name, uri, df):
    if DeltaTable.is_deltatable(
        uri,
        storage_options=storage_options
    ):
        print(f"{table_name}: ALREADY EXISTS")
    else:
        write_deltalake(
            uri,
            df.to_arrow(),
            mode="error",
            storage_options=storage_options
        )

        print(f"{table_name}: CREATED")


initialize_ops_table(state_table, state_uri, state_df)
initialize_ops_table(log_table, log_uri, log_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

fabric_tables = {
    "CESTUJICI": 61964,
    "REVIZOR": 300,
    "PREPRAVNI_KONTROLA": 5000,
    "POHLEDAVKA": 5000,
    "PLATBA": 4582,
    "COLLECTION_VYMAHANI": 976,
    "CLAIM_REKLAMACE_POKUTY": 450,
    "REFUND": 147,
    "PODNET_CESTUJICIHO": 809
}

fabric_state = pl.DataFrame(
    [
        {
            "source": "Fabric SQL / SQL_4IT433",
            "table_name": table,
            "last_watermark": None,
            "last_success_at": None,
            "last_run_id": "legacy_fabric_sql_1794227693387",
            "last_rows_loaded": count,
            "full_load_completed": True
        }
        for table, count in fabric_tables.items()
    ],
    schema=state_schema
)

DeltaTable(
    state_uri,
    storage_options=storage_options
).merge(
    source=fabric_state.to_arrow(),
    predicate=(
        "target.source = source.source AND "
        "target.table_name = source.table_name"
    ),
    source_alias="source",
    target_alias="target"
).when_not_matched_insert_all().execute()

print("Fabric SQL state initialized.")
print("Tables:", fabric_state.height)
print("Total rows:", sum(fabric_tables.values()))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

azure_source = "Azure SQL / sqdb4it433"

azure_state = pl.DataFrame(
    [
        {
            "source": azure_source,
            "table_name": table,
            "last_watermark": None,
            "last_success_at": None,
            "last_run_id": None,
            "last_rows_loaded": 0,
            "full_load_completed": False
        }
        for table in tables
    ],
    schema=state_schema
)

DeltaTable(
    state_uri,
    storage_options=storage_options
).merge(
    source=azure_state.to_arrow(),
    predicate=(
        "target.source = source.source AND "
        "target.table_name = source.table_name"
    ),
    source_alias="source",
    target_alias="target"
).when_not_matched_insert_all().execute()

print("Azure SQL state initialized.")
print("Tables:", azure_state.height)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

def get_ingestion_state(table):
    current_state = pl.from_arrow(
        DeltaTable(
            state_uri,
            storage_options=storage_options
        ).to_pyarrow_table()
    )

    result = current_state.filter(
        (pl.col("source") == azure_source) &
        (pl.col("table_name") == table)
    )

    if result.height != 1:
        raise ValueError(
            f"Invalid ingestion state for {table}"
        )

    return result.row(0, named=True)


for table in tables:
    state = get_ingestion_state(table)

    load_type = (
        "INCREMENTAL"
        if state["full_load_completed"]
        else "FULL"
    )

    print(
        f"{table}: {load_type} | "
        f"Watermark: {state['last_watermark']}"
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

def build_load_query(table, state):
    source_table = f"[{source_schema}].[{table}]"
    expression = watermark_expression(table)

    if not state["full_load_completed"]:
        query = f"SELECT * FROM {source_table}"
        params = ()
        load_type = "FULL"

    else:
        last_watermark = state["last_watermark"]

        if last_watermark is None:
            raise ValueError(
                f"Missing watermark for {table}"
            )

        query = f"""
            SELECT *
            FROM {source_table}
            WHERE {expression} >= ?
               OR {expression} IS NULL
        """

        params = (last_watermark,)
        load_type = "INCREMENTAL"

    return query, params, load_type


for table in tables:
    state = get_ingestion_state(table)
    query, params, load_type = build_load_query(table, state)

    print(f"\n--- {table} ---")
    print("Load type:", load_type)
    print("Query:", query.strip())
    print("Parameters:", params)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

batch_size = 50000


def read_source_batches(table, query, params=()):
    batch_cursor = sql_conn.cursor()

    try:
        batch_cursor.execute(query, *params)

        columns = [
            column[0]
            for column in batch_cursor.description
        ]

        source_schema_types = get_source_schema(table)

        batch_schema = {
            column: source_schema_types[column]
            for column in columns
        }

        while True:
            rows = batch_cursor.fetchmany(batch_size)

            if not rows:
                break

            df = pl.DataFrame(
                [tuple(row) for row in rows],
                schema=batch_schema,
                orient="row"
            )

            yield df

    finally:
        batch_cursor.close()


print("Batch reader initialized.")
print("Batch size:", batch_size)
print("Explicit schema: enabled")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

def add_bronze_metadata(df):
    return df.with_columns(
        pl.lit(azure_source).alias("_source"),
        pl.lit(ingested_at)
          .cast(pl.Datetime("us", "UTC"))
          .alias("_ingested_at"),
        pl.lit(run_id).alias("_run_id")
    )


# Test na syntetických datech
test_df = pl.DataFrame({
    "TEST_ID": ["1", "2"]
})

test_bronze = add_bronze_metadata(test_df)

print(test_bronze)
print("\nSchema:", test_bronze.schema)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

for table in tables:
    print(f"\n--- {table} ---")

    types = (
        source_columns
        .filter(pl.col("table_name") == table)
        .group_by("data_type")
        .len()
        .sort("data_type")
    )

    print(types)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

def get_source_schema(table):
    metadata = source_columns.filter(
        pl.col("table_name") == table
    )

    if metadata.is_empty():
        raise ValueError(f"Missing schema for {table}")

    schema = {}

    for row in metadata.iter_rows(named=True):
        if row["data_type"].lower() != "nvarchar":
            raise ValueError(
                f"Unsupported data type: {row['data_type']}"
            )

        schema[row["column_name"]] = pl.String

    return schema


for table in tables:
    schema = get_source_schema(table)
    print(f"{table}: {len(schema)} columns | String")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

def get_bronze_target(table):
    if table not in tables:
        raise ValueError(f"Unknown Azure SQL table: {table}")

    target_name = f"bronze_{table.lower()}"
    target_uri = f"{onelake_path}/Tables/dbo/{target_name}"

    return target_name, target_uri


for table in tables:
    target_name, target_uri = get_bronze_target(table)

    print(f"{table} -> {target_name}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

import hashlib
import json


def calculate_row_hashes(df):
    columns = sorted(
        column for column in df.columns
        if column not in [
            "_source",
            "_ingested_at",
            "_run_id"
        ]
    )

    hashes = []

    for row in df.select(columns).iter_rows():
        payload = json.dumps(
            dict(zip(columns, row)),
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":")
        )

        row_hash = hashlib.sha256(
            payload.encode("utf-8")
        ).hexdigest()

        hashes.append(row_hash)

    return pl.Series("_row_hash", hashes, dtype=pl.String)


# Test na syntetických datech
test_records = pl.DataFrame({
    "ID": ["1", "1", "1", "2"],
    "STATUS": ["PAID", "PAID", "REFUNDED", "PAID"]
})

test_hashes = calculate_row_hashes(test_records)

print(test_records.with_columns(test_hashes))

print(
    "Identical records:",
    test_hashes[0] == test_hashes[1]
)

print(
    "Updated record:",
    test_hashes[0] != test_hashes[2]
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

def write_bronze_batch(table, df):
    target_name, target_uri = get_bronze_target(table)

    if df.is_empty():
        return 0

    if dry_run:
        print(
            f"[DRY RUN] {target_name}: "
            f"{df.height} rows"
        )
        return 0

    write_deltalake(
        target_uri,
        df.to_arrow(),
        mode="append",
        schema_mode="merge",
        storage_options=storage_options
    )

    return df.height


# Test v režimu dry run
assert dry_run is True

rows_written = write_bronze_batch(
    "APP_EVENT",
    test_bronze
)

print("Rows written:", rows_written)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

def calculate_batch_watermark(table, df):
    columns = table_config[table]["watermark"]

    expressions = [
        pl.coalesce(
            pl.col(column).str.to_datetime(
                format=fmt,
                strict=False
            )
            for fmt in [
                "%Y-%m-%d %H:%M:%S",
                "%Y-%m-%d %H:%M",
                "%Y-%m-%d"
            ]
        )
        for column in columns
    ]

    return df.select(
        pl.max_horizontal(*expressions).max()
    ).item()


# Test na syntetických datech
test_watermark_df = pl.DataFrame({
    "CREATED_AT": [
        "2026-01-01 10:00:00",
        "2026-01-02 12:00:00",
        "2026-01-03 14:00:00"
    ],
    "UPDATED_AT": [
        "2026-01-04 15:00:00",
        None,
        "2026-01-03 16:00:00"
    ]
})

test_watermark = calculate_batch_watermark(
    "TICKET_SALE",
    test_watermark_df
)

print("Batch watermark:", test_watermark)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

def update_ingestion_state(table, watermark, rows_written):
    current_state = get_ingestion_state(table)
    previous_watermark = current_state["last_watermark"]

    valid_watermarks = [
        value
        for value in [previous_watermark, watermark]
        if value is not None
    ]

    final_watermark = (
        max(valid_watermarks)
        if valid_watermarks
        else None
    )

    new_state = pl.DataFrame(
        [{
            "source": azure_source,
            "table_name": table,
            "last_watermark": final_watermark,
            "last_success_at": datetime.now(timezone.utc),
            "last_run_id": run_id,
            "last_rows_loaded": rows_written,
            "full_load_completed": True
        }],
        schema=state_schema
    )

    if dry_run:
        print(
            f"[DRY RUN] State update: {table} | "
            f"Watermark: {final_watermark} | "
            f"Rows: {rows_written}"
        )
        return

    DeltaTable(
        state_uri,
        storage_options=storage_options
    ).merge(
        source=new_state.to_arrow(),
        predicate=(
            "target.source = source.source AND "
            "target.table_name = source.table_name"
        ),
        source_alias="source",
        target_alias="target"
    ).when_matched_update_all().when_not_matched_insert_all().execute()


# Test v režimu dry run
assert dry_run is True

update_ingestion_state(
    "TICKET_SALE",
    test_watermark,
    100
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

def log_ingestion(
    table,
    load_type,
    started_at,
    rows_read,
    rows_written,
    watermark_before,
    watermark_after,
    status,
    error_message=None
):
    log_entry = pl.DataFrame(
        [{
            "run_id": run_id,
            "source": azure_source,
            "table_name": table,
            "load_type": load_type,
            "started_at": started_at,
            "finished_at": datetime.now(timezone.utc),
            "rows_read": rows_read,
            "rows_written": rows_written,
            "watermark_before": watermark_before,
            "watermark_after": watermark_after,
            "status": status,
            "error_message": error_message
        }],
        schema=log_schema
    )

    if dry_run:
        print(
            f"[DRY RUN] Log: {table} | "
            f"{load_type} | {status} | "
            f"Read: {rows_read} | "
            f"Written: {rows_written}"
        )
        return

    write_deltalake(
        log_uri,
        log_entry.to_arrow(),
        mode="append",
        storage_options=storage_options
    )


# Test v režimu dry run
assert dry_run is True

log_ingestion(
    table="TICKET_SALE",
    load_type="FULL",
    started_at=ingested_at,
    rows_read=100,
    rows_written=0,
    watermark_before=None,
    watermark_after=None,
    status="DRY_RUN"
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

import time

max_attempts = 3
retry_delay = 10


def execute_with_retry(operation, *args, **kwargs):
    for attempt in range(1, max_attempts + 1):
        try:
            return operation(*args, **kwargs)

        except (pyodbc.OperationalError, ConnectionError, TimeoutError) as error:
            print(
                f"Attempt {attempt}/{max_attempts} failed: "
                f"{error}"
            )

            if attempt == max_attempts:
                raise

            wait_time = retry_delay * (2 ** (attempt - 1))

            print(f"Retrying in {wait_time} seconds...")
            time.sleep(wait_time)


# Test bez přístupu ke zdroji
result = execute_with_retry(lambda: "SUCCESS")

print("Retry mechanism initialized.")
print("Max attempts:", max_attempts)
print("Initial retry delay:", retry_delay)
print("Test result:", result)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

import deltalake
import inspect

print("Delta Lake version:", deltalake.__version__)

print("\nWrite function parameters:")
print(inspect.signature(write_deltalake))

print("\nCommitProperties available:",
      hasattr(deltalake, "CommitProperties"))

print("Transaction available:",
      hasattr(deltalake, "Transaction"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

from deltalake import CommitProperties, Transaction
import pyarrow as pa

print("CommitProperties:")
print(inspect.signature(CommitProperties))

print("\nTransaction:")
print(inspect.signature(Transaction))

print("\nTransaction version support:")
print(hasattr(DeltaTable, "transaction_version"))

print("\nPyArrow version:")
print(pa.__version__)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

import tempfile

with tempfile.TemporaryDirectory() as temp_dir:
    test_path = os.path.join(temp_dir, "delta_test")

    arrow_schema = pa.schema([
        ("ID", pa.string()),
        ("STATUS", pa.string())
    ])

    batches = [
        pa.record_batch(
            [["1", "2"], ["PAID", "PAID"]],
            schema=arrow_schema
        ),
        pa.record_batch(
            [["3", "4"], ["REFUNDED", "PAID"]],
            schema=arrow_schema
        )
    ]

    reader = pa.RecordBatchReader.from_batches(
        arrow_schema,
        iter(batches)
    )

    commit_properties = CommitProperties(
        app_transactions=[
            Transaction("test_ingestion", 1)
        ]
    )

    write_deltalake(
        test_path,
        reader,
        mode="append",
        commit_properties=commit_properties
    )

    test_delta = DeltaTable(test_path)

    print("Rows:", test_delta.to_pyarrow_table().num_rows)
    print("Delta version:", test_delta.version())
    print(
        "Transaction version:",
        test_delta.transaction_version("test_ingestion")
    )

print("Temporary test completed.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

def is_transaction_committed(uri, app_id, version, options=None):
    if not DeltaTable.is_deltatable(
        uri,
        storage_options=options
    ):
        return False

    delta = DeltaTable(
        uri,
        storage_options=options
    )

    committed_version = delta.transaction_version(app_id)

    return (
        committed_version is not None
        and committed_version >= version
    )


# Lokální test
with tempfile.TemporaryDirectory() as temp_dir:
    test_path = os.path.join(temp_dir, "delta_test")

    app_id = "test_ingestion"
    transaction_version = 1

    test_data = pa.table({
        "ID": ["1", "2"]
    })

    for attempt in range(1, 3):
        if is_transaction_committed(
            test_path,
            app_id,
            transaction_version
        ):
            print(f"Attempt {attempt}: SKIPPED")

        else:
            write_deltalake(
                test_path,
                test_data,
                mode="append",
                commit_properties=CommitProperties(
                    app_transactions=[
                        Transaction(
                            app_id,
                            transaction_version
                        )
                    ]
                )
            )

            print(f"Attempt {attempt}: COMMITTED")

    print(
        "Total rows:",
        DeltaTable(test_path).to_pyarrow_table().num_rows
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

def get_transaction_identity(table, state):
    payload = {
        "source": azure_source,
        "table": table,
        "previous_run_id": state["last_run_id"],
        "previous_watermark": str(state["last_watermark"]),
        "full_load_completed": state["full_load_completed"]
    }

    serialized = json.dumps(
        payload,
        sort_keys=True
    )

    transaction_hash = hashlib.sha256(
        serialized.encode("utf-8")
    ).hexdigest()

    app_id = f"bronze_{table.lower()}_{transaction_hash}"

    return app_id, 1


for table in tables:
    state = get_ingestion_state(table)

    app_id, version = get_transaction_identity(table, state)

    print(f"{table}:")
    print(f"  Transaction ID: {app_id}")
    print(f"  Version: {version}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
