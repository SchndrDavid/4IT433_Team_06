# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "jupyter",
# META     "jupyter_kernel_name": "python3.12"
# META   }
# META }

# MARKDOWN ********************

# # nb_ingest_azure_sql
#
# Azure SQL `sqdb4it433` (schéma `src`) notebookem do `bronze.<tabulka malými>`. Alternativa ke Copy jobu
# (Bronze kap. 2, volba týmu). **Po tabulkách:** v `source_tables` jen tabulky, které chcete načíst. Čte po dávkách.
#
# **Kdy:** 2× (Bronze kap. 2.1). Velké tabulky (APP_EVENT, TICKET_SALE) jen v přiděleném termínu, po částech a každou
# část jen jednou. Pipeline `pl_bronze_azure_sql` nebo ručně.
#
# **Po částech podle času:** `time_column` (např. `UPDATED_AT`), `time_from` (včetně) a `time_to` (bez), např. po měsících.
# Čas se ve zdroji převádí přes `TRY_CONVERT(datetime2, …)`, protože v Azure SQL je uložený jako text (`nvarchar`).
# `watermark_to` se počítá z `time_column` jako datum. 2. načtení: `time_from` = `watermark_to` mínus 3 dny, `time_to` prázdné.
#
# **Před prvním načtením velké tabulky** spusťte s `time_check = "true"`. Nic nenačte, jen vypíše, kolik řádků má čas
# prázdný nebo v jiném formátu. Takové řádky by se do žádné části nedostaly. Pokud nějaké jsou, načtěte je jednou zvlášť
# s prázdným `time_column` a `sql_where = TRY_CONVERT(datetime2, [UPDATED_AT]) IS NULL`.
#
# Logika je v `nb_common` (`ingest_sql`). Žádné smyčky s čekáním. Po práci zastavte session.

# PARAMETERS CELL ********************

lakehouse = "lh_team_06"  # lakehouse týmu
run_id = ""  # @pipeline().RunId, při ručním spuštění prázdné = nové uuid4
run_date = ""  # datum běhu YYYY-MM-DD v UTC, prázdné = dnes; u snímků je to i _snapshot_date
sql_server = "sqlsrv4it433.database.windows.net"
sql_database = "sqdb4it433"
sql_schema = "src"
source_tables = ""  # tabulky oddělené čárkou, např. TICKET_SALE nebo APP_USER,APP_SESSION,APP_CAMPAIGN,APP_STORE_REVIEW
time_column = ""  # volitelně sloupec s časem pro načtení po částech a watermark_to, např. UPDATED_AT
time_from = ""  # od (včetně), např. 2026-01-01
time_to = ""  # do (bez), např. 2026-02-01; prázdné = bez horní hranice
time_check = "false"  # true = jen kontrola time_column ve zdroji, nic se nenačte
sql_where = ""  # volitelně další podmínka v SQL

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

tables = [t.strip() for t in source_tables.split(",") if t.strip()]
if not tables:
    raise ValueError("Chybí parametr source_tables.")

if time_check.strip().lower() == "true":  # jen kontrola času ve zdroji, nic se nezapisuje
    if not time_column:
        raise ValueError("Pro kontrolu vyplňte time_column.")
    conn = common.sql_connection(sql_server, sql_database)
    for table in tables:
        c = common.check_time_column(conn, sql_schema, table, time_column)
        print(f"{table}.{time_column}: řádků {c['rows']}, bez času {c['null']}, jiný formát {c['bad_format']}, "
              f"rozsah {c['min']} až {c['max']}")
        if c["null"] or c["bad_format"]:
            print(f"  Pozor: {c['null'] + c['bad_format']} řádků se po částech nenačte, načtěte je zvlášť "
                  f"(sql_where: TRY_CONVERT(datetime2, [{time_column}]) IS NULL, prázdné time_column).")
else:
    common.use_lakehouse(lakehouse)
    run = common.start_run(run_id, run_date)
    print(f"run_id: {run[0]}")
    common.finish(common.ingest_sql(run, "azure_sql", sql_server, sql_database, sql_schema, tables, sql_where,
                                    time_column, time_from, time_to))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
