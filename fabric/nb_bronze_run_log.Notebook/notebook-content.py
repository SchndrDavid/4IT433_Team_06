# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "jupyter",
# META     "jupyter_kernel_name": "python3.12"
# META   }
# META }

# MARKDOWN ********************

# # nb_bronze_run_log
#
# Zápis běhu Copy jobu do `meta.run_log` (Bronze standard, kap. 6). Fabric SQL a Azure SQL se načítají Copy jobem,
# který log sám nezapíše. Po každém běhu Copy jobu tým spustí tento notebook ručně a hodnoty opíše z historie běhů
# Copy jobu (*Run history*). Ke zdroji se notebook nepřipojuje.
#
# Za každou tabulku z parametru `rows_source` zapíše jeden řádek:
#
# | Sloupec | Odkud |
# | --- | --- |
# | `rows_source` | *Rows read* z výsledku Copy jobu (parametr `rows_source`) |
# | `rows_written` | počet řádků v `bronze.<tabulka>` s `_run_id` = ID běhu Copy jobu |
# | `watermark_to` | nejvyšší hodnota sloupce z `watermark_columns` v řádcích běhu, jen velké tabulky Azure SQL |
# | `status` | `FAILED`, když Copy job selhal; jinak `SUCCESS`, při rozdílu počtů `WARNING` |
#
# Sloupec pro `watermark_to` se hledá bez ohledu na velikost písmen (Copy job ukládá názvy velkými písmeny).
# Když watermark spočítat nejde (sloupec v tabulce není), úspěšný Copy job nedostane `FAILED`: řádek má stav
# `WARNING`, prázdné `watermark_to` a v logu typ chyby. Notebook doběhne a tabulky vypíše na konci.
#
# Když zápis logu skončí `FAILED` a příčinu opravíte, spusťte notebook znovu se stejným `run_id` **i `started_at`**.
# Silver pak bere tabulku jako dokončenou, původní řádek v logu zůstane.
#
# `_run_id` v Bronze je audit sloupec Copy jobu „Copy job run ID“, `run_id` musí být tato hodnota.

# CELL ********************

import json
from datetime import datetime, timezone

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# PARAMETERS CELL ********************

lakehouse = "lh_team_06"  # lakehouse týmu
run_id = ""  # Copy job run ID z historie běhů (= _run_id v Bronze)
source = "azure_sql"  # fabric_sql | azure_sql
started_at = ""  # začátek běhu Copy jobu, ISO 8601 v UTC, např. 2026-12-08T05:10:00Z
finished_at = ""  # konec běhu Copy jobu, ISO 8601 v UTC
copy_status = "SUCCESS"  # SUCCESS | FAILED podle historie běhů Copy jobu
rows_source = "{}"  # JSON {"TICKET_SALE": 1004213, "APP_USER": 5120}: Rows read pro každou tabulku
watermark_columns = "{}"  # JSON {"TICKET_SALE": "UPDATED_AT"}: jen velké tabulky Azure SQL (kap. 2.1)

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


def utc(text: str) -> datetime:
    value = datetime.fromisoformat(text)
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


if not (run_id and started_at and finished_at):
    raise ValueError("Vyplňte run_id, started_at a finished_at z historie běhů Copy jobu.")
if source not in {"fabric_sql", "azure_sql"} or copy_status not in {"SUCCESS", "FAILED"}:
    raise ValueError("source je fabric_sql nebo azure_sql, copy_status je SUCCESS nebo FAILED.")
counts = json.loads(rows_source)
marks = {table.lower(): column for table, column in json.loads(watermark_columns).items()}
if not counts:
    raise ValueError("Vyplňte rows_source: počet načtených řádků pro každou tabulku běhu.")

common.use_lakehouse(lakehouse)
failed, no_watermark = [], []
for table, count in counts.items():
    target = f"bronze.{table.lower()}"
    log = {"run_id": run_id, "source_id": f"{source}.{table.lower()}", "target_table": target,
           "started_at": utc(started_at), "finished_at": utc(finished_at), "status": "FAILED",
           "rows_source": int(count)}
    try:
        log["rows_written"] = common.count_run_rows(target, run_id)
        if copy_status == "SUCCESS":
            log["status"] = common.count_status(log["rows_source"], log["rows_written"])
    except Exception as e:
        log["error_message"] = common.safe_error(e)
        common.print_error(e, target)
        failed.append(target)
    else:
        if table.lower() in marks:
            try:
                log["watermark_to"] = common.run_max(target, run_id, marks[table.lower()])
            except Exception as e:
                # Copy job doběhl a počty jsou spočítané. Chybí jen watermark, proto WARNING, ne FAILED.
                if log["status"] == "SUCCESS":
                    log["status"] = "WARNING"
                log["error_message"] = f"watermark_to: {common.safe_error(e)}"
                common.print_error(e, f"{target}, sloupec pro watermark_to")
                no_watermark.append(target)
    finally:
        common.log_run(**log)
    print(f"{target}: {log['status']}, v Bronze {log.get('rows_written')} z {log['rows_source']} řádků, "
          f"watermark_to {log.get('watermark_to')}")

if no_watermark:
    print(f"POZOR: watermark_to se nepodařilo spočítat pro {no_watermark}. Zkontrolujte watermark_columns.")
if failed:
    raise RuntimeError(f"Log se nepodařilo dopočítat pro {len(failed)} tabulek, viz výstup výše.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
