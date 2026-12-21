# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "jupyter",
# META     "jupyter_kernel_name": "python3.12"
# META   }
# META }

# MARKDOWN ********************

# # nb_ingest_praha
#
# Hranice městských částí Prahy (GeoJSON z opendata.praha.eu) do `bronze.praha_districts`. Jeden řádek na městskou
# část, `properties` a `geometry` zůstávají jako struktura (geometrie s různou hloubkou jako text JSON).
#
# **Kdy:** 1×. Pipeline `pl_bronze_jednorazove`.
#
# **Před prvním spuštěním doplňte `DISTRICTS_URL`** (odkaz na GeoJSON z opendata.praha.eu). S prázdnou adresou se tabulka
# zapíše do `meta.run_log` jako `FAILED` a nic se nenačte.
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

DISTRICTS_URL = ""  # doplňte: URL souboru GeoJSON s hranicemi městských částí


def load_praha(run) -> list:
    return common.ingest_api(run, "praha", "bronze.praha_districts", {DISTRICTS_URL: "mestske_casti.geojson"},
                             json_path="features")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# Samostatné spuštění. Když notebook načte nb_bronze_load, buňka nic nedělá (běh řídí nb_bronze_load).
if not globals().get("BRONZE_LOAD"):
    common.use_lakehouse(lakehouse)
    common.finish(load_praha(common.start_run(run_id, run_date)))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
