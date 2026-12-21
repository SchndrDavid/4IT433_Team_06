# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "jupyter",
# META     "jupyter_kernel_name": "python3.12"
# META   }
# META }

# MARKDOWN ********************

# # nb_ingest_pid
#
# Seznam zastávek PID (zastávky, uzly, pásma, souřadnice) do `bronze.pid_stops`, se `_snapshot_date`.
# Silver používá nejnovější úplný snímek, starší zůstává v Bronze. Vnořené objekty (`stops`) zůstávají jako struktura.
#
# **Kdy:** 2×, vždy ve stejný den jako GTFS. Pipeline `pl_bronze_snimky`.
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

STOPS_URL = "https://data.pid.cz/stops/json/stops.json"


def load_pid(run) -> list:
    return common.ingest_api(run, "pid", "bronze.pid_stops", {STOPS_URL: "stops.json"}, json_path="stopGroups",
                             snapshot=True)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# Samostatné spuštění. Když notebook načte nb_bronze_load, buňka nic nedělá (běh řídí nb_bronze_load).
if not globals().get("BRONZE_LOAD"):
    common.use_lakehouse(lakehouse)
    common.finish(load_pid(common.start_run(run_id, run_date)))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
