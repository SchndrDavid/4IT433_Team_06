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

# # nb_bronze_metadata – Bronze metadata migration
# 
# Jednorázová migrace původních Bronze tabulek do podoby
# s požadovanými technickými metadaty.
# 
# Doplněná metadata:
# - _source – identifikace zdrojového systému
# - _ingested_at – původní čas načtení dat
# - _run_id – rekonstruovaný identifikátor historického běhu
# 
# Původní tabulky jsou zachovány s prefixem legacy_.
# 
# Technologie: Python, DuckDB, Polars, Delta Lake.
# Bez použití Apache Spark a bez opětovného přístupu
# ke zdrojové SQL databázi.

# CELL ********************

import os
import duckdb
import polars as pl
import notebookutils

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

source = "Fabric SQL / SQL_4IT433"
legacy_run_id = "legacy_fabric_sql_1794227693387"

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

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

def prepare_metadata(table):

    # Načtení původní Bronze tabulky
    path = os.path.join(schema_path, f"legacy_{table}")

    df = con.execute(
        "SELECT * FROM delta_scan(?)",
        [path]
    ).pl()

    # Doplnění technických metadat
    df_updated = df.with_columns(
        pl.lit(source).alias("_source"),
        pl.col("_loaded_at").alias("_ingested_at"),
        pl.lit(legacy_run_id).alias("_run_id")
    )

    # Kontrola zachování původních dat
    assert df_updated.height == df.height
    assert df_updated.select(df.columns).equals(df)

    return df_updated

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

migration_results = []

for table in tables:

    df_updated = prepare_metadata(table)

    target_path = f"{onelake_path}/Tables/dbo/{table}"

    # Vytvoření tabulky pouze v případě, že neexistuje
    if not DeltaTable.is_deltatable(
        target_path,
        storage_options=storage_options
    ):
        write_deltalake(
            target_path,
            df_updated.to_arrow(),
            mode="error",
            storage_options=storage_options
        )

        status = "CREATED"

    else:
        status = "ALREADY EXISTS"

    # Kontrola výsledné tabulky
    df_verified = pl.read_delta(
        target_path,
        storage_options=storage_options
    )

    assert df_verified.schema == df_updated.schema

    assert df_verified.sort(df_updated.columns).equals(
        df_updated.sort(df_updated.columns)
    )

    migration_results.append({
        "table": table,
        "rows": df_verified.height,
        "columns": len(df_verified.columns),
        "status": status,
        "verified": True
    })

    print(f"{table}: {status} | VERIFIED")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

migration_report = pl.DataFrame(migration_results)

print(migration_report)

print("\nMigration summary:")
print("Tables:", migration_report.height)
print("Total rows:", migration_report["rows"].sum())
print("All verified:", migration_report["verified"].all())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
