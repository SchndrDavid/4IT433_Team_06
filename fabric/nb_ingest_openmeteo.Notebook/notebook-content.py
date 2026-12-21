# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "jupyter",
# META     "jupyter_kernel_name": "python3.12"
# META   }
# META }

# MARKDOWN ********************

# # nb_ingest_openmeteo
#
# Hodinové počasí pro Prahu z historického archivu Open-Meteo za 1. 1. – 1. 8. 2026 do `bronze.openmeteo_hourly`.
# Parametr `timezone` se vynechává, časy pak přijdou v UTC. Pole `hourly` se rozbalí na řádky (Bronze kap. 5).
# Ke každému řádku se přidá `latitude` a `longitude` z odpovědi, Silver je má v klíči.
#
# **Kdy:** 1×. Pipeline `pl_bronze_jednorazove`.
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

HOURLY = [
    "temperature_2m", "apparent_temperature", "precipitation", "rain", "snowfall",
    "snow_depth", "weather_code", "wind_speed_10m", "is_day",
]
OPEN_METEO_URL = "https://archive-api.open-meteo.com"
ARCHIVE_URL = (
    f"{OPEN_METEO_URL}/v1/archive?latitude=50.088&longitude=14.4208"
    f"&start_date=2026-01-01&end_date=2026-08-01&hourly={','.join(HOURLY)}"
)


def load_openmeteo(run) -> list:
    return common.ingest_api(run, "openmeteo", "bronze.openmeteo_hourly", {ARCHIVE_URL: "archive.json"},
                             json_path="hourly", root_fields=("latitude", "longitude"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# Samostatné spuštění. Když notebook načte nb_bronze_load, buňka nic nedělá (běh řídí nb_bronze_load).
if not globals().get("BRONZE_LOAD"):
    common.use_lakehouse(lakehouse)
    common.finish(load_openmeteo(common.start_run(run_id, run_date)))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
