# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "jupyter",
# META     "jupyter_kernel_name": "python3.12"
# META   }
# META }

# MARKDOWN ********************

# # nb_ingest_gtfs
#
# Jízdní řády PID (GTFS, ZIP): `bronze.gtfs_agency`, `bronze.gtfs_routes`, `bronze.gtfs_route_sub_agencies`,
# `bronze.gtfs_stops`, se `_snapshot_date`. Ostatní soubory (`stop_times`, `trips`, `calendar`) se nenačítají,
# ZIP zůstává ve `Files/raw/gtfs/<YYYY-MM-DD>/`. Hodnoty CSV jako text beze změny.
#
# **Kdy:** 2× (před a po 13. 12.), vždy ve stejný den jako seznam zastávek PID. Pipeline `pl_bronze_snimky`.
#
# Načítá ho `nb_bronze_load` spolu s ostatními zdroji pipeline v jednom běhu (jedna relace, šetření kapacity).
# Jde spustit i samostatně. Logika ingestu je v `nb_common` (`ingest_files`, `ingest_api`), tady je jen zdroj.
#
# Žádné smyčky s čekáním. Po práci zastavte session.

# PARAMETERS CELL ********************

lakehouse = "lh_team_06"  # lakehouse týmu
run_id = ""  # @pipeline().RunId, při ručním spuštění prázdné = nové uuid4
run_date = ""  # datum běhu YYYY-MM-DD v UTC, prázdné = dnes; u snímků je to i _snapshot_date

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

GTFS_URL = "https://data.pid.cz/PID_GTFS.zip"
GTFS_FILES = {  # soubor v ZIPu -> cílová tabulka
    "agency.txt": "bronze.gtfs_agency",
    "routes.txt": "bronze.gtfs_routes",
    "route_sub_agencies.txt": "bronze.gtfs_route_sub_agencies",
    "stops.txt": "bronze.gtfs_stops",
}


def load_gtfs(run) -> list:
    return common.ingest_files(run, "gtfs", GTFS_URL, GTFS_FILES, snapshot=True)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# Samostatné spuštění. Když notebook načte nb_bronze_load, buňka nic nedělá (běh řídí nb_bronze_load).
if not globals().get("BRONZE_LOAD"):
    common.use_lakehouse(lakehouse)
    common.finish(load_gtfs(common.start_run(run_id, run_date)))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
