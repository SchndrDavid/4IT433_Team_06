# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "jupyter",
# META     "jupyter_kernel_name": "python3.12"
# META   }
# META }

# MARKDOWN ********************

# # nb_bronze_migrace
# Převod Fabric SQL, které tým už načetl v jiném tvaru (`dbo.bronze_*`, sloupec `_loaded_at`), do `bronze.<tabulka>`
# podle Bronze standardu, kap. 2.3. Zdroj se znovu nečte. Spouští se **jednou**, ručně.
# Pro každou starou tabulku:
# 1. **Záloha:** uloží ji beze změny jako Parquet do `Files/raw/fabric_sql/<YYYY-MM-DD původního načtení>/<tabulka>.parquet`.
# 2. **Převod:** zapíše `bronze.<tabulka>`: data beze změny, `_source = fabric_sql`, `_ingested_at` = původní `_loaded_at`
#    jako text ISO 8601 v UTC, `_run_id` = ID tohoto běhu. Sloupec `_loaded_at` v nové tabulce není.
#    Cílovou tabulku s jiným obsahem nepřepíše, převod té tabulky selže.
# 3. **Kontrola:** porovná počet řádků staré a nové tabulky a zapíše výsledek do `meta.run_log`.
# 4. **Úklid:** staré tabulky smaže, **jen když kontrola prošla u všech tabulek** a `drop_old_tables = True`.
#    Záloha ve `Files` zůstává.
# **Opakování po chybě:** opravte příčinu a notebook spusťte znovu. Tabulky, které už dřívější běh převedl celé
# (stejný počet řádků, jedno `_run_id`), se přeskočí a počítají se jako hotové. Prázdná cílová tabulka (po smazání
# řádků podle `_run_id`) se naplní znovu.


# CELL ********************

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from deltalake import DeltaTable, QueryBuilder

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# PARAMETERS CELL ********************

lakehouse = "lh_team_06"  # lakehouse týmu
run_id = ""  # prázdné = nové uuid4
old_folder = "Tables/dbo"  # složka se starými tabulkami v lakehouse
old_prefix = "legacy_bronze_"  # dbo.legacy_bronze_cestujici -> bronze.cestujici; dbo.bronze_* už technické sloupce mají
loaded_at_timezone = "UTC"  # zóna starého _loaded_at, pokud je uložený bez zóny
drop_old_tables = False  # tým 06: nemazat, dokud nb_silver čte z dbo.bronze_*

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

SOURCE = "fabric_sql"

common.use_lakehouse(lakehouse)
run_id, started_at, _ = common.start_run(run_id)
old_root = f"{common.lakehouse_path()}/{old_folder}"
old_tables = sorted(f.name for f in notebookutils.fs.ls(old_root) if f.isDir and f.name.startswith(old_prefix))
if not old_tables:
    raise ValueError(f"Ve {old_folder} není žádná tabulka s prefixem {old_prefix}.")


def loaded_at_utc(column: pa.ChunkedArray) -> pa.ChunkedArray:
    """Starý _loaded_at jako timestamp v UTC.

    Text ISO 8601 s offsetem (nebo Z) se převede podle offsetu. Text bez zóny a timestamp bez zóny se berou
    jako čas v loaded_at_timezone. Text, kde má offset jen část hodnot, skončí chybou.
    """
    if pa.types.is_string(column.type) or pa.types.is_large_string(column.type):
        try:
            column = column.cast(pa.timestamp("ns", tz="UTC"))  # všechny hodnoty s offsetem
        except pa.ArrowInvalid:
            column = column.cast(pa.timestamp("ns"))  # všechny hodnoty bez zóny
    if not pa.types.is_timestamp(column.type):
        raise TypeError("_loaded_at není timestamp ani text ISO 8601.")
    if column.type.tz is None:
        column = pc.assume_timezone(column, loaded_at_timezone)
    return column.cast(pa.timestamp("us", tz="UTC"), safe=False)  # zlomky pod mikrosekundu se oříznou


def to_parquet(tbl: pa.Table) -> bytes:
    sink = pa.BufferOutputStream()
    pq.write_table(tbl, sink)
    return sink.getvalue().to_pybytes()


statuses = []
for old_name in old_tables:
    table = old_name.removeprefix(old_prefix).lower()
    target = f"bronze.{table}"
    log = {"run_id": run_id, "source_id": f"{SOURCE}.{table}", "target_table": target,
           "started_at": started_at, "status": "FAILED", "schema_changed": False}
    done = False  # tabulku už celou převedl dřívější běh
    try:
        # Původní tabulky používají deletionVectors, které to_pyarrow_table() v deltalake 1.5.0 nepodporuje.
        dt = DeltaTable(f"{old_root}/{old_name}", storage_options=common.storage_options())
        qb = QueryBuilder().register("legacy_table", dt)
        old = pa.table(qb.execute("SELECT * FROM legacy_table").read_all())
        log["rows_source"] = old.num_rows
        existing = common.open_table(target)
        if existing is not None:
            migrated = existing.to_pyarrow_dataset().to_table(columns=["_run_id"]).column(0)
            done = 0 < len(migrated) == old.num_rows and len(pc.unique(migrated)) == 1
            if done:
                print(f"{old_folder}/{old_name} -> {target}: už převedeno dřívějším během, {len(migrated)} řádků")
                continue
            if len(migrated):
                raise FileExistsError("Cílová tabulka už existuje s jiným obsahem, převod ji nepřepíše.")
        loaded_at = loaded_at_utc(old.column("_loaded_at"))

        # 1. Záloha beze změny, složka podle data původního načtení
        first = pc.min(loaded_at).as_py()
        day = (first or started_at).date().isoformat()
        log["raw_file_path"] = f"Files/raw/{SOURCE}/{day}/{table}.parquet"
        common.save_file(to_parquet(old), log["raw_file_path"])

        # 2. Převod: data beze změny, technické sloupce podle Bronze kap. 4
        new = old.select([c for c in old.column_names if c != "_loaded_at"])
        new = new.rename_columns(common.bronze_columns(new.column_names))
        n = new.num_rows
        new = new.append_column("_source", pa.array([SOURCE] * n, pa.string()))
        new = new.append_column("_ingested_at", pc.strftime(loaded_at, format="%Y-%m-%dT%H:%M:%S+00:00"))
        new = new.append_column("_run_id", pa.array([run_id] * n, pa.string()))
        common.append_table(target, new)

        # 3. Kontrola počtů
        log["rows_written"] = common.count_run_rows(target, run_id)
        log["status"] = common.count_status(log["rows_source"], log["rows_written"])
    except Exception as e:
        log["error_message"] = common.safe_error(e)
        common.print_error(e, target)
    finally:
        if not done:
            common.log_run(**log)
        statuses.append("SUCCESS" if done else log["status"])
    print(f"{old_folder}/{old_name} -> {target}: {log['status']}, {log.get('rows_written')} z {log.get('rows_source')}")

# 4. Úklid jen po úspěšné kontrole všech tabulek
if any(status != "SUCCESS" for status in statuses):
    raise RuntimeError("Převod neprošel kontrolou u všech tabulek, staré tabulky zůstávají. Viz meta.run_log.")
if drop_old_tables:
    for old_name in old_tables:
        notebookutils.fs.rm(f"{old_root}/{old_name}", True)
    print(f"Smazáno {len(old_tables)} starých tabulek z {old_folder}. Záloha zůstává ve Files/raw/{SOURCE}/.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
