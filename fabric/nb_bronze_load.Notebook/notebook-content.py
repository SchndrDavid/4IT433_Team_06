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

# # Bronze Load – Internal Data Sources
# 
# This notebook manages data ingestion from Azure SQL
# into the Bronze layer of the Lakehouse.
# 
# - Initial full load and subsequent incremental loads
# - Watermark-based ingestion
# - Append-only Delta tables
# - Technical ingestion metadata
# - Ingestion state, logging and retry mechanism
# - Schema drift handling
# 
# Fabric SQL data has already been loaded and validated.
# No further queries to the Fabric SQL source are performed.

# CELL ********************

import os
import struct
import time
import hashlib
import json
import pyodbc
import duckdb
import polars as pl
import pyarrow as pa
import notebookutils

from datetime import datetime, timezone
from uuid import uuid4
from deltalake import (
    DeltaTable,
    write_deltalake,
    CommitProperties,
    Transaction
)

# Lakehouse
workspace_id = "0c5245c3-d2f1-4431-a687-63f45cb1b5fc"
lakehouse_id = "37d2ab88-f02c-4e21-84a3-019961a3b0c4"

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
azure_source = "Azure SQL / sqdb4it433"

# Operational tables
state_uri = f"{onelake_path}/Tables/dbo/ops_ingestion_state"
log_uri = f"{onelake_path}/Tables/dbo/ops_ingestion_log"

# Execution settings
run_id = str(uuid4())
ingested_at = datetime.now(timezone.utc)

batch_size = 50000
max_attempts = 3
retry_delay = 10

dry_run = True

# DuckDB
con = duckdb.connect()
con.execute("INSTALL delta")
con.execute("LOAD delta")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# Source Configuration

config_uri = f"{onelake_path}/Tables/dbo/ops_ingestion_config"

config_df = pl.DataFrame({
    "source": [azure_source] * 6,
    "source_schema": [source_schema] * 6,
    "table_name": [
        "TICKET_SALE",
        "APP_USER",
        "APP_SESSION",
        "APP_EVENT",
        "APP_CAMPAIGN",
        "APP_STORE_REVIEW"
    ],
    "key_column": [
        "TICKET_SALE_SK",
        "APP_USER_ID",
        "SESSION_ID",
        "EVENT_ID",
        "CAMPAIGN_ID",
        "REVIEW_ID"
    ],
    "watermark_columns": [
        "UPDATED_AT,CREATED_AT",
        "REGISTERED_AT",
        "SESSION_END,SESSION_START",
        "EVENT_TIMESTAMP",
        "START_AT",
        "REVIEW_DATE"
    ],
    "enabled": [True] * 6
})

# Initialize configuration table only if missing
if not DeltaTable.is_deltatable(
    config_uri,
    storage_options=storage_options
):
    write_deltalake(
        config_uri,
        config_df.to_arrow(),
        mode="error",
        storage_options=storage_options
    )

    print("Configuration table created.")

else:
    print("Configuration table already exists.")

# Read configuration from Lakehouse
config_df = pl.from_arrow(
    DeltaTable(
        config_uri,
        storage_options=storage_options
    ).to_pyarrow_table()
)

# Build runtime configuration
active_config = config_df.filter(
    (pl.col("source") == azure_source) &
    (pl.col("enabled") == True)
)

table_config = {
    row["table_name"]: {
        "key": row["key_column"],
        "watermark": row["watermark_columns"].split(",")
    }
    for row in active_config.iter_rows(named=True)
}

tables = list(table_config.keys())

print(config_df)
print(f"\nActive tables: {len(tables)}")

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

    token_bytes = token.encode("UTF-16-LE")
    token_struct = struct.pack("<I", len(token_bytes)) + token_bytes

    return pyodbc.connect(
        "DRIVER={ODBC Driver 18 for SQL Server};"
        f"SERVER={server};"
        f"DATABASE={database};"
        "Encrypt=yes;"
        "TrustServerCertificate=no;",
        attrs_before={1256: token_struct},
        timeout=30
    )


def execute_with_retry(operation, *args, **kwargs):

    for attempt in range(1, max_attempts + 1):

        try:
            return operation(*args, **kwargs)

        except (
            pyodbc.OperationalError,
            ConnectionError,
            TimeoutError
        ) as error:

            print(
                f"Attempt {attempt}/{max_attempts} "
                f"failed: {error}"
            )

            if attempt == max_attempts:
                print("Maximum retry attempts reached.")
                raise

            delay = retry_delay * 2 ** (attempt - 1)

            print(f"Retrying in {delay} seconds...")
            time.sleep(delay)


def get_ingestion_state(table):
    df = pl.from_arrow(
        DeltaTable(
            state_uri,
            storage_options=storage_options
        ).to_pyarrow_table()
    )

    result = df.filter(
        (pl.col("source") == azure_source) &
        (pl.col("table_name") == table)
    )

    if result.height != 1:
        raise ValueError(f"Invalid ingestion state: {table}")

    return result.row(0, named=True)


def get_bronze_target(table):
    name = f"bronze_{table.lower()}"
    return name, f"{onelake_path}/Tables/dbo/{name}"


def get_transaction_identity(table, state):
    payload = {
        "source": azure_source,
        "table": table,
        "previous_run_id": state["last_run_id"],
        "previous_watermark": str(state["last_watermark"]),
        "full_load_completed": state["full_load_completed"]
    }

    digest = hashlib.sha256(
        json.dumps(payload, sort_keys=True).encode("utf-8")
    ).hexdigest()

    return f"bronze_{table.lower()}_{digest}", 1


def is_transaction_committed(uri, app_id, version):
    if not DeltaTable.is_deltatable(
        uri, storage_options=storage_options
    ):
        return False

    delta = DeltaTable(uri, storage_options=storage_options)
    committed = delta.transaction_version(app_id)

    return committed is not None and committed >= version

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


def build_load_query(table, state, date_from=None, date_to=None):
    source = f"[{source_schema}].[{table}]"
    expression = watermark_expression(table)

    # Partial initial load
    if date_from is not None or date_to is not None:

        if date_from is None or date_to is None:
            raise ValueError("Both date boundaries are required")

        if date_from >= date_to:
            raise ValueError("Invalid date range")

        if state["full_load_completed"]:
            raise ValueError("Initial load already completed")

        query = f"""
            SELECT *
            FROM {source}
            WHERE {expression} >= ?
        """

        return query, (date_from, date_to), "PARTIAL"

    # Full initial load
    if not state["full_load_completed"]:
        return f"SELECT * FROM {source}", (), "FULL"

    # Incremental load
    watermark = state["last_watermark"]

    if watermark is None:
        raise ValueError(f"Missing watermark: {table}")

    query = f"""
        SELECT *
        FROM {source}
        WHERE {expression} >= ?
           OR {expression} IS NULL
    """

    return query, (watermark,), "INCREMENTAL"

def read_source_batches(connection, query, params=()):
    cursor = connection.cursor()

    try:
        cursor.execute(query, *params)

        columns = [
            column[0]
            for column in cursor.description
        ]

        if any(column[1] is not str for column in cursor.description):
            raise TypeError("Unexpected source data type")

        schema = {
            column: pl.String
            for column in columns
        }

        while True:
            rows = cursor.fetchmany(batch_size)

            if not rows:
                break

            yield pl.DataFrame(
                [tuple(row) for row in rows],
                schema=schema,
                orient="row"
            )

    finally:
        cursor.close()


def add_bronze_metadata(df):
    return df.with_columns(
        pl.lit(azure_source).alias("_source"),
        pl.lit(ingested_at)
          .cast(pl.Datetime("us", "UTC"))
          .alias("_ingested_at"),
        pl.lit(run_id).alias("_run_id")
    )


def calculate_batch_watermark(table, df):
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
        for column in table_config[table]["watermark"]
    ]

    return df.select(
        pl.max_horizontal(*expressions).max()
    ).item()


def calculate_row_hashes(df):
    columns = sorted(
        column for column in df.columns
        if column not in [
            "_source",
            "_ingested_at",
            "_run_id"
        ]
    )

    hashes = [
        hashlib.sha256(
            json.dumps(
                dict(zip(columns, row)),
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":")
            ).encode("utf-8")
        ).hexdigest()
        for row in df.select(columns).iter_rows()
    ]

    return pl.Series("_row_hash", hashes, dtype=pl.String)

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


def update_ingestion_state(
    table,
    watermark,
    rows_written,
    completed_run_id,
    full_load_completed=True
):
    state = get_ingestion_state(table)

    watermarks = [
        value
        for value in [
            state["last_watermark"],
            watermark
        ]
        if value is not None
    ]

    df = pl.DataFrame(
        [{
            "source": azure_source,
            "table_name": table,
            "last_watermark": max(watermarks) if watermarks else None,
            "last_success_at": datetime.now(timezone.utc),
            "last_run_id": completed_run_id,
            "last_rows_loaded": rows_written,
            "full_load_completed": (
                state["full_load_completed"]
                or full_load_completed
            )
        }],
        schema=state_schema
    )

    if dry_run:
        return

    DeltaTable(
        state_uri,
        storage_options=storage_options
    ).merge(
        source=df.to_arrow(),
        predicate=(
            "target.source = source.source "
            "AND target.table_name = source.table_name"
        ),
        source_alias="source",
        target_alias="target"
    ).when_matched_update_all() \
     .when_not_matched_insert_all() \
     .execute()


def log_ingestion(
    table, load_type, started_at,
    rows_read, rows_written,
    watermark_before, watermark_after,
    status, error_message=None,
    completed_run_id=None
):
    df = pl.DataFrame(
        [{
            "run_id": completed_run_id or run_id,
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
        return

    write_deltalake(
        log_uri,
        df.to_arrow(),
        mode="append",
        storage_options=storage_options
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# Safety settings
allow_full_load = False
allow_incremental_load = False

selected_tables = tables.copy()


def ingest_table(table):
    started_at = datetime.now(timezone.utc)

    state = get_ingestion_state(table)
    target_name, target_uri = get_bronze_target(table)

    query, params, load_type = build_load_query(table, state)

    watermark_before = state["last_watermark"]
    watermark_after = watermark_before

    rows_read = 0
    rows_written = 0

    print(f"\n--- {table} ---")
    print("Load type:", load_type)
    print("Target:", target_name)

    if dry_run:
        print("[DRY RUN] No source query executed.")
        return

    app_id, transaction_version = get_transaction_identity(
        table, state
    )

    # Prevent duplicate writes after an interrupted run
    if is_transaction_committed(
        target_uri, app_id, transaction_version
    ):
        raise RuntimeError(
            f"{table}: Previous commit exists. "
            "Ingestion state recovery required."
        )

    # Prevent repeated successful loads on the same UTC day
    last_success = state["last_success_at"]

    if last_success and last_success.date() == started_at.date():
        print("SKIPPED: Already loaded today.")
        return

    # Load authorization
    if load_type == "FULL" and not allow_full_load:
        print("SKIPPED: Full load not authorized.")
        return

    if load_type == "INCREMENTAL" and not allow_incremental_load:
        print("SKIPPED: Incremental load not authorized.")
        return

    # Validate target state
    target_exists = DeltaTable.is_deltatable(
        target_uri,
        storage_options=storage_options
    )

    if load_type == "FULL" and target_exists:
        raise RuntimeError(
            f"{table}: Target already exists. "
            "Manual verification required."
        )

    if load_type == "INCREMENTAL" and not target_exists:
        raise RuntimeError(
            f"{table}: Bronze target does not exist."
        )

    connection = None

    try:
        connection = execute_with_retry(connect_sql)

        def arrow_batches():
            nonlocal rows_read, watermark_after

            for df in read_source_batches(
                connection, query, params
            ):
                rows_read += df.height

                batch_watermark = calculate_batch_watermark(
                    table, df
                )

                if batch_watermark is not None:
                    if (
                        watermark_after is None
                        or batch_watermark > watermark_after
                    ):
                        watermark_after = batch_watermark

                bronze_df = add_bronze_metadata(df)

                print(f"Rows read: {rows_read:,}")

                yield from bronze_df.to_arrow().to_batches()

        batches = arrow_batches()
        first_batch = next(batches, None)

        # Handle empty incremental loads
        if first_batch is None:

            if load_type == "FULL":
                raise ValueError(
                    f"{table}: No source rows returned."
                )

            update_ingestion_state(
                table,
                watermark_before,
                0,
                run_id,
                full_load_completed=True
            )

            log_ingestion(
                table, load_type, started_at,
                0, 0,
                watermark_before, watermark_before,
                "SUCCESS"
            )

            print("SUCCESS: No new records.")
            return

        from itertools import chain

        reader = pa.RecordBatchReader.from_batches(
            first_batch.schema,
            chain([first_batch], batches)
        )

        # Append-only Bronze write
        write_deltalake(
            target_uri,
            reader,
            mode="append",
            schema_mode="merge",
            storage_options=storage_options,
            commit_properties=CommitProperties(
                custom_metadata={
                    "ingestion_run_id": run_id,
                    "source_table": table,
                    "load_type": load_type,
                    "ingestion_transaction_id": app_id
                },
                app_transactions=[
                    Transaction(app_id, transaction_version)
                ]
            )
        )

        rows_written = rows_read

        # Update ingestion state
        update_ingestion_state(
            table,
            watermark_after,
            rows_written,
            run_id,
            full_load_completed=True
        )

        # Record successful execution
        log_ingestion(
            table, load_type, started_at,
            rows_read, rows_written,
            watermark_before, watermark_after,
            "SUCCESS"
        )

        print(f"SUCCESS: {rows_written:,} rows written.")
        print("Watermark:", watermark_after)

    except Exception as error:

        log_ingestion(
            table, load_type, started_at,
            rows_read, rows_written,
            watermark_before, watermark_after,
            "FAILED", str(error)
        )

        print(f"FAILED: {error}")
        raise

    finally:
        if connection is not None:
            connection.close()


# Execute ingestion
for table in selected_tables:
    ingest_table(table)

print("\nIngestion execution finished.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

print("=== INGESTION STATE ===")

current_state = pl.from_arrow(
    DeltaTable(
        state_uri,
        storage_options=storage_options
    ).to_pyarrow_table()
)

print(
    current_state.select([
        "source",
        "table_name",
        "full_load_completed",
        "last_rows_loaded",
        "last_watermark"
    ])
)

print("\n=== BRONZE VALIDATION ===")

required_metadata = {
    "_source",
    "_ingested_at",
    "_run_id"
}

logs = pl.from_arrow(
    DeltaTable(
        log_uri,
        storage_options=storage_options
    ).to_pyarrow_table()
)

validation_results = []

for table in tables:

    target_name, target_uri = get_bronze_target(table)
    state = get_ingestion_state(table)

    exists = DeltaTable.is_deltatable(
        target_uri,
        storage_options=storage_options
    )

    result = {
        "table": target_name,
        "total_rows": None,
        "last_run_rows": None,
        "expected_rows": state["last_rows_loaded"],
        "metadata_valid": None,
        "log_valid": None,
        "status": "NOT LOADED"
    }

    if not exists:
        if state["full_load_completed"] or state["last_run_id"]:
            result["status"] = "FAIL"

        validation_results.append(result)
        continue

    try:
        local_path = (
            f"/lakehouse/default/Tables/dbo/{target_name}"
        )

        relation = con.from_query(
            "SELECT * FROM delta_scan(?)",
            params=[local_path]
        )

        metadata_exists = required_metadata.issubset(
            set(relation.columns)
        )

        if not metadata_exists:
            result["metadata_valid"] = False
            result["status"] = "FAIL"
            validation_results.append(result)
            continue

        total_rows, last_run_rows, invalid_metadata = con.execute(
            """
            SELECT
                COUNT(*),
                COUNT(*) FILTER (
                    WHERE _run_id = ?
                ),
                COUNT(*) FILTER (
                    WHERE _source IS NULL
                       OR _source <> ?
                       OR _ingested_at IS NULL
                       OR _run_id IS NULL
                       OR TRIM(_run_id) = ''
                )
            FROM delta_scan(?)
            """,
            [
                state["last_run_id"],
                azure_source,
                local_path
            ]
        ).fetchone()

        matching_logs = logs.filter(
            (pl.col("source") == azure_source) &
            (pl.col("table_name") == table) &
            (pl.col("run_id") == state["last_run_id"]) &
            (pl.col("status") == "SUCCESS") &
            (pl.col("rows_written") == last_run_rows)
        )

        metadata_valid = invalid_metadata == 0
        log_valid = matching_logs.height == 1

        validation_passed = (
            metadata_valid
            and log_valid
            and last_run_rows == state["last_rows_loaded"]
        )

        result.update({
            "total_rows": total_rows,
            "last_run_rows": last_run_rows,
            "metadata_valid": metadata_valid,
            "log_valid": log_valid,
            "status": (
                "PASS" if validation_passed else "FAIL"
            )
        })

    except Exception as error:
        result["status"] = "ERROR"
        print(f"{target_name}: {error}")

    validation_results.append(result)

validation_df = pl.DataFrame(validation_results)

print(validation_df)

print("\n=== INGESTION LOG ===")

print(
    logs.sort(
        "finished_at",
        descending=True
    ).head(10)
)

print("\nValidation finished.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
