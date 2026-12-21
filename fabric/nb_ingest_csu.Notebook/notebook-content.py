# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "jupyter",
# META     "jupyter_kernel_name": "python3.12"
# META   }
# META }

# MARKDOWN ********************

# # nb_ingest_csu
#
# Návštěvnost hromadných ubytovacích zařízení po měsících (ČSÚ, CSV) do `bronze.csu_accommodation`. Bronze ukládá
# všechna území, Prahu vybírá až Silver.
#
# **Kdy:** 1×. Pipeline `pl_bronze_jednorazove`.
#
# Zdroj je sada ČSÚ CRU02M (návštěvnost hromadných ubytovacích zařízení, měsíční časové řady od roku 2012, všechna
# území): CSV v UTF-8 s čárkou.
#
# Soubor má sloupce `Rezidence` (název země) a `REZIDENCE` (kód země). Po převodu na malá písmena by se jmenovaly
# stejně a Delta nerozlišuje velikost písmen, proto se kód ukládá jako `rezidence_id` (`CSV_COLUMNS`).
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

CSU_URL = ""  # TODO: doplňte: URL souboru CSV z otevřených dat ČSÚ.
              # Na stránce https://csu.gov.cz/produkty/cru_cr
              # stačí vybrat Otevřená data->Měsíční časové řady->Data(csv)
CSV_DELIMITER = ","
CSV_ENCODING = "utf-8-sig"
CSV_COLUMNS = {"REZIDENCE": "rezidence_id"}  # název ve zdroji -> název v Bronze


def load_csu(run) -> list:
    return common.ingest_files(run, "csu", CSU_URL, {"": "bronze.csu_accommodation"},
                               encoding=CSV_ENCODING, delimiter=CSV_DELIMITER, columns=CSV_COLUMNS)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# Samostatné spuštění. Když notebook načte nb_bronze_load, buňka nic nedělá (běh řídí nb_bronze_load).
if not globals().get("BRONZE_LOAD"):
    common.use_lakehouse(lakehouse)
    common.finish(load_csu(common.start_run(run_id, run_date)))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
