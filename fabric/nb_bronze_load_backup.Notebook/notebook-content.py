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

# # nb_bronze_load – SQL_4IT433 → Bronze
# 
# Načte všechny tabulky ze zdrojové databáze `SQL_4IT433` (schéma `dbo`) do lakehouse jako `bronze_<tabulka>`.
# 
# * **Bronze = přesná kopie zdroje**: názvy sloupců, typy i hodnoty beze změny, navíc jen sloupec `_loaded_at` (čas načtení, UTC).
# * **Bez duplicit při opakovaném běhu**: každá tabulka se zapisuje v režimu `overwrite`, tj. při dalším spuštění se celá nahradí aktuálním stavem zdroje.
# * Default lakehouse notebooku: `lh_team_06`.

# PARAMETERS CELL ********************

# Parametry – sdílená zdrojová DB SQL_4IT433 (ověř v SQL_4IT433 → Settings → Connection strings)
server = "wosfckz7iqdejdfedecwu6neiq-rn6ftjrgxlbufhaldgmeqjfm2q.database.fabric.microsoft.com"
database = "SQL_4IT433-efca03d8-ca80-4f51-83bd-7b3baed3c015"

tables = ["CESTUJICI", "REVIZOR", "PREPRAVNI_KONTROLA", "POHLEDAVKA", "PLATBA",
          "COLLECTION_VYMAHANI", "CLAIM_REKLAMACE_POKUTY", "REFUND", "PODNET_CESTUJICIHO"]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

from pyspark.sql import functions as F

# Přihlášení tokenem identity, která notebook spouští – žádné heslo v kódu
token = notebookutils.credentials.getToken("https://database.windows.net/")
jdbc_url = f"jdbc:sqlserver://{server}:1433;database={database};encrypt=true;trustServerCertificate=false"


def read_source(table: str):
    """Načte celou tabulku dbo.<table> ze zdrojové databáze SQL_4IT433."""
    return (spark.read.format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", f"dbo.{table}")
            .option("accessToken", token)
            .load())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

load_ts = F.current_timestamp()  # stejný okamžik pro celý běh

for table in tables:
    df = read_source(table).withColumn("_loaded_at", load_ts)
    (df.write.mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(f"bronze_{table.lower()}"))
    print(f"{table:<25} -> bronze_{table.lower()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

import importlib.util

libraries = [
    "pyodbc",
    "sqlalchemy",
    "polars",
    "deltalake",
    "duckdb",
    "notebookutils"
]

for library in libraries:
    available = importlib.util.find_spec(library) is not None
    print(f"{library}: {'AVAILABLE' if available else 'NOT AVAILABLE'}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

import pyodbc

print("Available ODBC drivers:")

for driver in pyodbc.drivers():
    print(driver)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

import pyodbc
import struct
import notebookutils

# Získání Microsoft Entra ID tokenu
token = notebookutils.credentials.getToken(
    "https://database.windows.net/"
)

token_bytes = token.encode("utf-16-le")
token_struct = struct.pack("<I", len(token_bytes)) + token_bytes

# Parametry připojení
connection_string = (
    "Driver={ODBC Driver 18 for SQL Server};"
    f"Server={server},1433;"
    f"Database={database};"
    "Encrypt=yes;"
    "TrustServerCertificate=no;"
)

# Připojení ke zdrojové databázi
sql_conn = pyodbc.connect(
    connection_string,
    attrs_before={1256: token_struct},
    timeout=30
)

# Ověření připojení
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

print("Server:", server)
print("Database:", repr(database))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

cursor = sql_conn.cursor()

cursor.execute("""
    SELECT COUNT(*)
    FROM dbo.CESTUJICI
""")

print("Source rows:", cursor.fetchone()[0])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

for table in tables:
    cursor.execute(f"SELECT COUNT(*) FROM dbo.[{table}]")
    count = cursor.fetchone()[0]

    print(f"{table}: {count}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
