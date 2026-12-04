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

# # nb_bronze_check – validace Bronze vrstvy
# 
# Kontrola integrity Bronze tabulek bez opětovného
# přístupu ke zdrojové databázi Fabric SQL.
# 
# Kontrolované oblasti:
# - počet řádků vůči původnímu načtení (legacy)
# - zachování původního schématu
# - přítomnost povinných technických metadat
# - úplnost technických metadat
# - shoda času načtení
# 
# Výsledky kontrol jsou ukládány do ops_bronze_validation.
# 
# Technologie: Python, DuckDB, Polars, Delta Lake.
# Bez použití Apache Spark.

# PARAMETERS CELL ********************

import os
import duckdb
import polars as pl
import notebookutils

from datetime import datetime, timezone
from uuid import uuid4
from deltalake import write_deltalake

con = duckdb.connect()
con.execute("INSTALL delta")
con.execute("LOAD delta")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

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

tables = [
    "bronze_cestujici",
    "bronze_revizor",
    "bronze_prepravni_kontrola",
    "bronze_pohledavka",
    "bronze_platba",
    "bronze_collection_vymahani",
    "bronze_claim_reklamace_pokuty",
    "bronze_refund",
    "bronze_podnet_cestujiciho"
]

required_metadata = [
    "_source",
    "_ingested_at",
    "_run_id"
]

check_run_id = str(uuid4())
checked_at = datetime.now(timezone.utc)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

def validate_table(table):

    legacy_path = os.path.join(
        schema_path, f"legacy_{table}"
    )

    bronze_path = os.path.join(
        schema_path, table
    )

    # Načtení referenční a aktuální tabulky
    df_legacy = con.execute(
        "SELECT * FROM delta_scan(?)",
        [legacy_path]
    ).pl()

    df_bronze = con.execute(
        "SELECT * FROM delta_scan(?)",
        [bronze_path]
    ).pl()

    # Kontrola počtu řádků
    count_match = df_legacy.height == df_bronze.height

    # Kontrola původního schématu
    schema_match = all(
        df_bronze.schema.get(col) == dtype
        for col, dtype in df_legacy.schema.items()
    )

    # Kontrola existence metadat
    metadata_present = all(
        col in df_bronze.columns
        for col in required_metadata
    )

    # Kontrola úplnosti metadat
    metadata_complete = metadata_present and all(
        df_bronze[col].null_count() == 0
        for col in required_metadata
    )

    # Kontrola původního času načtení
    timestamp_match = (
        metadata_present
        and "_loaded_at" in df_bronze.columns
        and df_bronze["_loaded_at"].equals(
            df_bronze["_ingested_at"]
        )
    )

    passed = all([
        count_match,
        schema_match,
        metadata_present,
        metadata_complete,
        timestamp_match
    ])

    return {
        "table": table,
        "legacy_rows": df_legacy.height,
        "bronze_rows": df_bronze.height,
        "count_match": count_match,
        "schema_match": schema_match,
        "metadata_present": metadata_present,
        "metadata_complete": metadata_complete,
        "timestamp_match": timestamp_match,
        "passed": passed,
        "check_run_id": check_run_id,
        "checked_at": checked_at
    }

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

results = []

for table in tables:

    result = validate_table(table)
    results.append(result)

    status = "PASS" if result["passed"] else "FAIL"

    print(
        f"{table}: {status} | "
        f"Legacy: {result['legacy_rows']} | "
        f"Bronze: {result['bronze_rows']}"
    )

validation_report = pl.DataFrame(results)

print(validation_report)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

target_path = (
    f"{onelake_path}/Tables/dbo/ops_bronze_validation"
)

write_deltalake(
    target_path,
    validation_report.to_arrow(),
    mode="append",
    storage_options=storage_options
)

print("\nValidation summary:")
print("Tables:", validation_report.height)
print("Total rows:", validation_report["bronze_rows"].sum())
print("Passed:", validation_report["passed"].sum())
print("All verified:", validation_report["passed"].all())

print("\n| Table | Legacy rows | Bronze rows | Status |")
print("| --- | ---: | ---: | --- |")

for result in results:

    status = "PASS" if result["passed"] else "FAIL"

    print(
        f"| {result['table']} | "
        f"{result['legacy_rows']} | "
        f"{result['bronze_rows']} | "
        f"{status} |"
    )

if not validation_report["passed"].all():
    raise RuntimeError("Bronze validation failed.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
