# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "jupyter",
# META     "jupyter_kernel_name": "python3.12"
# META   }
# META }

# MARKDOWN ********************

# # nb_bronze_sources
#
# Vzor tabulky `meta.sources` (Bronze standard, kap. 6): jeden řádek na zdrojovou tabulku nebo soubor.
# Tabulku používá Bronze i Silver, Silver z ní čte časovou zónu zdroje.
#
# Seznam zdrojů je v kódu níže. Tým ho upraví podle toho, co opravdu načítá, a notebook spustí ručně
# po každé změně. Notebook tabulku vždy celou přepíše, `meta.sources` je nastavení, ne Bronze data.
#
# - Hodnoty `None` s poznámkou `doplňte` tým vyplní sám, guilda je neověřila.
# - `tz_verified` navíc ke kap. 6 potřebuje Silver (`standards/silver.md`, kap. 3).
# - Tokeny, hesla ani připojovací řetězce sem nepatří.

# CELL ********************

import pyarrow as pa
from deltalake import write_deltalake

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# PARAMETERS CELL ********************

lakehouse = "lh_team_06"  # lakehouse týmu

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

%run nb_common

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

common = globals()["common"]  # funkce z nb_common (%run výše), přes globals() kvůli lintu (ruff F821)

SOURCES_SCHEMA = pa.schema([
    ("source_id", pa.string()),
    ("source", pa.string()),
    ("source_object", pa.string()),
    ("target_table", pa.string()),
    ("load_type", pa.string()),  # once | twice | snapshot
    ("key_columns", pa.string()),  # oddělené čárkou
    ("source_timezone", pa.string()),
    ("tz_verified", pa.bool_()),
    ("raw_path", pa.string()),  # jen soubory a API
    ("license_url", pa.string()),  # jen externí zdroje
])


def source_row(source: str, entity: str, source_object: str | None, target_table: str, load_type: str,
               key_columns: str | None = None, source_timezone: str | None = None, tz_verified: bool = False,
               license_url: str | None = None) -> dict:
    external = source not in {"fabric_sql", "azure_sql"}
    return {
        "source_id": f"{source}.{entity}",
        "source": source,
        "source_object": source_object,
        "target_table": target_table,
        "load_type": load_type,
        "key_columns": key_columns,
        "source_timezone": source_timezone,
        "tz_verified": tz_verified,
        "raw_path": f"Files/raw/{source}/" if external else None,
        "license_url": license_url,
    }


FABRIC_SQL = ["CESTUJICI", "REVIZOR", "PREPRAVNI_KONTROLA", "POHLEDAVKA", "PLATBA", "COLLECTION_VYMAHANI",
              "CLAIM_REKLAMACE_POKUTY", "REFUND", "PODNET_CESTUJICIHO"]
AZURE_SQL = ["TICKET_SALE", "APP_USER", "APP_SESSION", "APP_EVENT", "APP_CAMPAIGN", "APP_STORE_REVIEW"]
KEYS = {
    "CESTUJICI": "PERSON_SK", "REVIZOR": "INSPECTOR_SK", "PREPRAVNI_KONTROLA": "INSPECTION_CASE_SK",
    "POHLEDAVKA": "RECEIVABLE_SK", "PLATBA": "PAYMENT_SK", "COLLECTION_VYMAHANI": "COLLECTION_ACTION_SK",
    "CLAIM_REKLAMACE_POKUTY": "CLAIM_SK", "REFUND": "REFUND_SK", "PODNET_CESTUJICIHO": "SUBMISSION_SK",
    "TICKET_SALE": "TICKET_SALE_ID", "APP_USER": "APP_USER_ID", "APP_SESSION": "SESSION_ID",
    "APP_EVENT": "EVENT_ID", "APP_CAMPAIGN": "CAMPAIGN_ID", "APP_STORE_REVIEW": "REVIEW_ID",
}
PID_LICENSE = "https://pid.cz/o-systemu/opendata/"

rows = [
    # Fabric SQL: zóna Europe/Prague ověřená profilováním (Bronze kap. 5)
    *[source_row("fabric_sql", t.lower(), f"dbo.{t}", f"bronze.{t.lower()}", "once", KEYS.get(t),
                 "Europe/Prague", True) for t in FABRIC_SQL],
    # Azure SQL: zóna je k ověření (Bronze kap. 5). Europe/Prague je předpoklad, tz_verified zůstává False.
    *[source_row("azure_sql", t.lower(), f"src.{t}", f"bronze.{t.lower()}", "twice", KEYS.get(t),
                 "Europe/Prague", False) for t in AZURE_SQL],
    # GTFS, PID, svátky, ČSÚ a hranice MČ jsou místní data bez okamžiků. Zóna se přesto vyplňuje (Bronze kap. 6),
    # tz_verified zůstává False.
    *[source_row("gtfs", entity, "https://data.pid.cz/PID_GTFS.zip", f"bronze.gtfs_{entity}", "snapshot", keys,
                 "Europe/Prague", license_url=PID_LICENSE)
      for entity, keys in [("agency", "agency_id"), ("routes", "route_id"), ("route_sub_agencies", None),
                           ("stops", "stop_id")]],
    source_row("pid", "stops", "https://data.pid.cz/stops/json/stops.json", "bronze.pid_stops", "snapshot", source_timezone="Europe/Prague",
               license_url=PID_LICENSE),
    source_row("openmeteo", "hourly", "https://archive-api.open-meteo.com/v1/archive", "bronze.openmeteo_hourly",
               "once", "time", "UTC", True, "https://open-meteo.com/en/licence"),
    source_row("nager", "holidays", "https://date.nager.at/api/v3/PublicHolidays/<rok>/CZ", "bronze.nager_holidays",
               "once", source_timezone="Europe/Prague",
               license_url="https://github.com/nager/Nager.Date/blob/main/LICENSE"),
    source_row("csu", "accommodation", "https://data.csu.gov.cz/opendata/sady/CRU02M/distribuce/csv",
               "bronze.csu_accommodation", "once",
               source_timezone="Europe/Prague",
               license_url="https://csu.gov.cz/podminky_pro_vyuzivani_a_dalsi_zverejnovani_statistickych_udaju_csu"),
    source_row("praha", "districts",
               "https://mp.iprpraha.cz/arcgis/rest/services/Hosted/MAP_CUR_MAP_MESTSKECASTI_P/FeatureServer/0",
               "bronze.praha_districts", "once",
               source_timezone="Europe/Prague",
               license_url="https://opendata.praha.eu"),
]

common.use_lakehouse(lakehouse)
write_deltalake(common.table_uri("meta.sources"), pa.Table.from_pylist(rows, schema=SOURCES_SCHEMA),
                mode="overwrite", schema_mode="overwrite", storage_options=common.storage_options())
print(f"meta.sources: {len(rows)} zdrojů")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
