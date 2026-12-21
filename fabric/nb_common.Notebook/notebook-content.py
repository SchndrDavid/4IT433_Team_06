# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "jupyter",
# META     "jupyter_kernel_name": "python3.12"
# META   }
# META }

# MARKDOWN ********************

# # nb_common
#
# Sdílené funkce pro Bronze a Silver. Čistý Python bez Sparku. Notebook se nespouští sám, volající notebook
# ho vloží příkazem `%run nb_common` v samostatné buňce hned za buňkou parametrů a pak si funkce převezme:
#
# ```python
# common = globals()["common"]  # funkce z nb_common, přes globals() kvůli lintu (ruff F821)
# common.use_lakehouse(lakehouse)
# ```
#
# Buňka s `%run nb_common` smí obsahovat jen tento jeden řádek: žádný další kód, komentář ani jiný magic příkaz.
# Jinak Fabric skončí chybou `MagicUsageError: %run cannot run with other code or magic commands`.
# Řádek `common = globals()["common"]` proto patří až do další buňky.
#
# | Část | Funkce |
# | --- | --- |
# | Společné | `use_lakehouse`, `start_run`, `log_run`, `count_status`, `safe_error`, `print_error` |
# | Bronze | `fetch_raw`, `save_file`, `write_bronze`, `csv_to_table`, `json_to_table`, `columns_to_rows`, `count_run_rows`, `run_max` |
# | Bronze ingest | `ingest_files` (CSV, ZIP s CSV), `ingest_api` (JSON, GeoJSON), `ingest_sql` (Fabric SQL, Azure SQL po dávkách), `ingest_table`, `finish` |
# | Bronze SQL | `sql_connection`, `read_sql`, `time_filter`, `check_time_column` |
# | Silver: čtení a časy | `read_bronze` (s `check_bronze_runs`), `input_run_ids`, `source_timezone`, `to_utc`, `keep_raw`, `flag_time`, `local_date_hour`, `clean_text`, `to_bool`, `flag_bool` |
# | Silver: klíče | `hmac_key`, `pseudonymize` (HMAC), `surrogate_key` (SHA-256), `row_hash` (hash obsahu), `key_part` |
# | Silver: DQ | `register_dq_rules`, `apply_dq`, `add_flag`, `flag_duplicate_key`, `flag_orphan`, `flag_hist`, `check_volume` |
# | Silver: zápis | `latest_per_key`, `build_hist` (SCD2), `write_silver`, `get_watermark`, `set_watermark` |
#
# Text výjimky se nikam nezapisuje ani nevypisuje, může obsahovat osobní údaj nebo token. Do `meta.run_log` jde jen
# výstup `safe_error()`: typ chyby, u HTTP stavový kód, u databáze SQLSTATE a funkce, kde chyba vznikla.
# `print_error()` vypíše do výstupu buňky totéž a řádky tracebacku bez textu výjimky. Notebook pak chybu vyhodí
# jako `raise RuntimeError(common.safe_error(e)) from None`, aby původní text nevypsal ani Fabric.

# CELL ********************

import csv
import hashlib
import hmac
import io
import json
import re
import traceback
import struct
import uuid
import zipfile
from datetime import date, datetime, time, timezone
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from urllib.parse import unquote, urlsplit

import polars as pl
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import requests
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import TableNotFoundError

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ## Společné: lakehouse, běh, log a chyby

# CELL ********************

SCHEMAS = {"bronze", "silver", "meta"}
_lakehouse_path = ""


def use_lakehouse(name: str) -> None:
    """Nastaví lakehouse, do kterého se čte a zapisuje. Volá se jednou hned po %run nb_common."""
    global _lakehouse_path
    _lakehouse_path = notebookutils.lakehouse.getWithProperties(name)["properties"]["abfsPath"]


def lakehouse_path() -> str:
    if not _lakehouse_path:
        raise RuntimeError("Nejdřív zavolejte use_lakehouse(lakehouse).")
    return _lakehouse_path


def storage_options() -> dict:
    """Token pro OneLake. Získává se při každém volání, aby dlouhý běh nepoužil prošlý token."""
    return {"bearer_token": notebookutils.credentials.getToken("storage"), "use_fabric_endpoint": "true"}


def table_uri(table: str) -> str:
    """'bronze.gtfs_routes' -> abfss://.../Tables/bronze/gtfs_routes. Jiná schémata než bronze, silver, meta odmítne."""
    schema, _, name = table.partition(".")
    if schema not in SCHEMAS or not re.fullmatch(r"[a-z0-9_]+", name):
        raise ValueError(f"Neplatný název tabulky {table!r}, čekám bronze|silver|meta.<název>.")
    return f"{lakehouse_path()}/Tables/{schema}/{name}"


def open_table(table: str) -> DeltaTable | None:
    """Delta tabulka, nebo None, když ještě neexistuje."""
    try:
        return DeltaTable(table_uri(table), storage_options=storage_options())
    except TableNotFoundError:
        return None


def column_names(table: str) -> list[str]:
    dt = open_table(table)
    return [] if dt is None else [field.name for field in dt.schema().fields]


def append_table(table: str, data: pa.Table) -> None:
    """Jen přidání řádků. Nový sloupec se do tabulky přidá (schema_mode merge)."""
    write_deltalake(table_uri(table), data, mode="append", schema_mode="merge", storage_options=storage_options())


def start_run(run_id: str = "", run_date: str = "") -> tuple[str, datetime, date]:
    """Vrátí (run_id, začátek běhu v UTC, datum běhu).

    run_id přichází z pipeline (@pipeline().RunId), při ručním spuštění je prázdné a vznikne nové uuid4.
    Začátek běhu je _ingested_at pro všechny tabulky běhu (Bronze kap. 4).
    """
    started_at = datetime.now(timezone.utc)
    return run_id or str(uuid.uuid4()), started_at, date.fromisoformat(run_date) if run_date else started_at.date()


# meta.run_log podle Bronze standardu, kap. 6. Jeden řádek na cílovou tabulku a běh, stejně pro Bronze i Silver.
# Silver navíc vyplní input_run_ids, Bronze ho nechává prázdný. Sloupec se do existující tabulky přidá při zápisu.
RUN_LOG_SCHEMA = pa.schema([
    ("run_id", pa.string()),
    ("source_id", pa.string()),
    ("target_table", pa.string()),
    ("started_at", pa.timestamp("us", tz="UTC")),
    ("finished_at", pa.timestamp("us", tz="UTC")),
    ("status", pa.string()),
    ("rows_source", pa.int64()),
    ("rows_written", pa.int64()),
    ("schema_changed", pa.bool_()),
    ("raw_file_path", pa.string()),
    ("watermark_to", pa.string()),
    ("error_message", pa.string()),
    ("input_run_ids", pa.string()),  # jen Silver: ID použitých dávek Bronze oddělená ; (Silver V2 kap. 2.3)
])
RUN_STATUSES = {"SUCCESS", "WARNING", "FAILED"}


def count_status(rows_source: int, rows_written: int) -> str:
    """SUCCESS, když počty sedí, jinak WARNING (Bronze kap. 6)."""
    return "SUCCESS" if rows_source == rows_written else "WARNING"


def log_run(run_id: str, source_id: str, target_table: str, started_at: datetime, status: str,
            rows_source: int | None = None, rows_written: int | None = None, schema_changed: bool | None = None,
            raw_file_path: str | None = None, watermark_to: str | None = None,
            error_message: str | None = None, finished_at: datetime | None = None,
            input_run_ids: str | None = None) -> None:
    """Zapíše jeden řádek do meta.run_log. Volá se ve finally, aby se zapsal i neúspěšný běh.

    error_message je jen výstup safe_error(), nikdy text výjimky. input_run_ids vyplňuje Silver z input_run_ids().
    """
    if status not in RUN_STATUSES:
        raise ValueError(f"Neznámý stav {status!r}, povolené jsou {sorted(RUN_STATUSES)}.")
    row = {
        "run_id": run_id,
        "source_id": source_id,
        "target_table": target_table,
        "started_at": started_at,
        "finished_at": finished_at or datetime.now(timezone.utc),
        "status": status,
        "rows_source": rows_source,
        "rows_written": rows_written,
        "schema_changed": schema_changed,
        "raw_file_path": raw_file_path,
        "watermark_to": watermark_to,
        "error_message": error_message,
        "input_run_ids": input_run_ids,
    }
    append_table("meta.run_log", pa.Table.from_pylist([row], schema=RUN_LOG_SCHEMA))


def safe_error(e: BaseException) -> str:
    """Text chyby pro meta.run_log: typ chyby, bezpečný kód a funkce, kde chyba vznikla.

    Text výjimky se nezapisuje nikdy. Zpráva z HTTP klienta může obsahovat URL s tokenem,
    zpráva z ovladače databáze nebo z převodu typů hodnotu z řádku, tedy i osobní údaj.
    """
    parts = [type(e).__name__]
    if isinstance(e, DQStop):  # text sestavuje apply_dq a check_volume jen z kódů pravidel a názvu tabulky
        parts.append(str(e))
    status = getattr(getattr(e, "response", None), "status_code", None)
    if isinstance(status, int):
        parts.append(f"http_status={status}")
    sqlstate = e.args[0] if e.args else None  # pyodbc dává SQLSTATE jako první argument
    if type(e).__module__ == "pyodbc" and isinstance(sqlstate, str) and re.fullmatch(r"[0-9A-Z]{5}", sqlstate):
        parts.append(f"sqlstate={sqlstate}")
    tb = e.__traceback__
    while tb is not None and tb.tb_next is not None:
        tb = tb.tb_next
    if tb is not None:
        parts.append(f"v {tb.tb_frame.f_code.co_name}")
    return " ".join(parts)


def print_error(e: BaseException, target: str) -> None:
    """Vypíše do výstupu buňky, kde chyba vznikla: safe_error(e) a řádky tracebacku. Text výjimky nevypisuje.

    Zpráva výjimky může citovat hodnotu z řádku (osobní údaj) nebo URL s tokenem a do výstupu buňky nepatří
    (governance kap. 2, pravidlo 8). U zřetězené výjimky se stejně vypíše i její příčina.
    Notebook pak chybu vyhazuje jako RuntimeError(safe_error(e)) from None, aby text nevypsal ani Fabric.
    """
    print(f"CHYBA při zpracování {target}:")
    seen = set()
    while e is not None and id(e) not in seen:
        seen.add(id(e))
        print(f"{safe_error(e)}\n{''.join(traceback.format_tb(e.__traceback__))}", end="")
        e = e.__cause__ or e.__context__
        if e is not None:
            print("Příčina:")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ## Bronze: surové soubory a zápis
#
# Bronze data neopravuje ani nepřevádí (Bronze kap. 1 a 5). Názvy sloupců jen malými písmeny, znaky, které Delta
# nepovolí, se nahradí podtržítkem. Vnořené objekty JSON zůstávají jako struktura. Zápis je jen append.

# CELL ********************

DELTA_FORBIDDEN = re.compile(r"[ ,;{}()\n\t=]")


def save_file(content: bytes, relative_path: str) -> bool:
    """Uloží soubor do lakehouse (např. Files/raw/...). Existující soubor nepřepíše.

    Soubor se nahraje pod dočasným názvem a pak přesune, aby na cílové cestě nikdy nebyl napůl zapsaný.
    Vrátí True, když soubor zapsal, False, když už existoval.
    """
    fs = notebookutils.fs
    path = f"{lakehouse_path()}/{relative_path}"
    if fs.exists(path):
        return False
    folder = path.rsplit("/", 1)[0]
    fs.mkdirs(folder)
    staged = f"{folder}/.tmp-{uuid.uuid4().hex}"
    with TemporaryDirectory() as temp_dir:
        local = Path(temp_dir) / "file"
        local.write_bytes(content)
        try:
            if not fs.cp(local.as_uri(), staged):
                raise OSError("Soubor se nepodařilo nahrát do OneLake.")
            if fs.mv(staged, path, False, False):
                return True
        finally:
            if fs.exists(staged):
                fs.rm(staged)
    if not fs.exists(path):
        raise OSError("Soubor se nepodařilo uložit na cílovou cestu.")
    return False


def read_file(relative_path: str) -> bytes:
    with TemporaryDirectory() as temp_dir:
        local = Path(temp_dir) / "file"
        if not notebookutils.fs.cp(f"{lakehouse_path()}/{relative_path}", local.as_uri()):
            raise OSError("Soubor se nepodařilo načíst z OneLake.")
        return local.read_bytes()


def download(url: str, headers: dict | None = None, secrets: dict | None = None, key_vault_url: str = "") -> bytes:
    """Stáhne URL. headers = veřejné hlavičky, secrets = {hlavička: název tajemství v Key Vault}.

    Tajné hlavičky se posílají jen přes HTTPS a bez přesměrování, aby neodešly na jinou adresu.
    """
    headers = dict(headers or {})
    if secrets:
        if urlsplit(url).scheme != "https" or urlsplit(key_vault_url).scheme != "https":
            raise ValueError("Tajné hlavičky jen přes HTTPS a s HTTPS adresou Key Vault v key_vault_url.")
        for name, secret_name in secrets.items():
            headers[name] = notebookutils.credentials.getSecret(key_vault_url, secret_name)
    response = requests.get(url, headers=headers, timeout=300, allow_redirects=not secrets)
    if secrets and response.is_redirect:
        raise ValueError("S tajnou hlavičkou použijte cílové URL bez přesměrování.")
    response.raise_for_status()
    return response.content


def fetch_raw(url: str, source: str, run_date: date, filename: str = "", **download_options) -> tuple[bytes, str]:
    """Surový soubor nebo odpověď API pro daný den. Vrátí (obsah, cesta pro raw_file_path).

    Ukládá se beze změny do Files/raw/<zdroj>/<YYYY-MM-DD>/<původní_název> (Bronze kap. 3).
    Když soubor pro daný den už existuje, znovu se nestahuje (Bronze kap. 7).
    """
    filename = filename or unquote(urlsplit(url).path.rstrip("/").rsplit("/", 1)[-1])
    if not filename or filename in {".", ".."} or "/" in filename or "\\" in filename:
        raise ValueError("Z URL nejde určit název souboru, zadejte filename.")
    relative_path = f"Files/raw/{source}/{run_date.isoformat()}/{filename}"
    if notebookutils.fs.exists(f"{lakehouse_path()}/{relative_path}"):
        return read_file(relative_path), relative_path
    content = download(url, **download_options)
    if not save_file(content, relative_path):  # mezitím ho uložil jiný běh
        content = read_file(relative_path)
    return content, relative_path


def csv_to_table(content: bytes, encoding: str = "utf-8-sig", delimiter: str = ",") -> pa.Table:
    """CSV beze změny hodnot: všechny sloupce jako text, prázdná hodnota zůstává prázdným textem."""
    reader = csv.reader(io.StringIO(content.decode(encoding), newline=""), delimiter=delimiter)
    header = next(reader)
    rows = [row for row in reader if row]
    if any(len(row) != len(header) for row in rows):
        raise ValueError("Řádek CSV má jiný počet hodnot než hlavička.")
    arrays = [pa.array([row[i] for row in rows], pa.string()) for i in range(len(header))]
    return pa.Table.from_arrays(arrays, names=header)


def json_to_table(records: list[dict]) -> pa.Table:
    """Záznamy JSON tak, jak přišly: vnořené objekty jako struktura, seznamy jako seznam (Bronze kap. 5).

    Sloupec, který má v různých záznamech různé typy, se uloží jako text JSON, aby se hodnota neztratila.
    """
    names = list(dict.fromkeys(key for record in records for key in record))
    arrays = []
    for name in names:
        values = [record.get(name) for record in records]
        try:
            arrays.append(pa.array(values))
        except (pa.ArrowInvalid, pa.ArrowTypeError):
            arrays.append(pa.array([None if v is None else json.dumps(v, ensure_ascii=False) for v in values]))
    return pa.Table.from_arrays(arrays, names=names)


def columns_to_rows(columns: dict[str, list]) -> list[dict]:
    """Objekt jednoduchých polí stejné délky (např. hourly z Open-Meteo) na řádky. Bronze kap. 5 to povoluje."""
    names = list(columns)
    return [dict(zip(names, values, strict=True)) for values in zip(*columns.values(), strict=True)]


def bronze_columns(names: list[str]) -> list[str]:
    """Názvy sloupců ze zdroje jen malými písmeny (Bronze kap. 3).

    Znaky, které Delta nepovolí (mezera, čárka, závorka...), se nahradí podtržítkem. Tým to uvede v README.
    """
    result = [DELTA_FORBIDDEN.sub("_", str(name).strip().lower()) for name in names]
    duplicates = sorted({name for name in result if result.count(name) > 1})
    if duplicates:
        raise ValueError(f"Po převodu na malá písmena se opakují sloupce {duplicates}.")
    return result


def _null_columns_as_text(tbl: pa.Table) -> pa.Table:
    """Sloupec, který je v celém načtení prázdný, nemá typ. Delta ho neumí uložit, proto se uloží jako text."""
    for i, field in enumerate(tbl.schema):
        if pa.types.is_null(field.type):
            tbl = tbl.set_column(i, field.name, tbl.column(i).cast(pa.string()))
    return tbl


def count_run_rows(table: str, run_id: str) -> int:
    """Počet řádků tabulky s daným _run_id (rows_written podle Bronze kap. 6)."""
    dt = open_table(table)
    return 0 if dt is None else dt.to_pyarrow_dataset().count_rows(filter=ds.field("_run_id") == run_id)


def find_column(table: str, column: str) -> str:
    """Skutečný název sloupce v tabulce bez ohledu na velikost písmen. Copy job ukládá názvy velkými písmeny."""
    names = column_names(table)
    if column in names:
        return column
    matches = [name for name in names if name.lower() == column.lower()]
    if len(matches) != 1:
        raise KeyError(f"Tabulka {table} nemá právě jeden sloupec {column}.")
    return matches[0]


def run_max(table: str, run_id: str, column: str) -> str | None:
    """Nejvyšší hodnota sloupce v řádcích s daným _run_id, jako text (watermark_to, Bronze kap. 2.1).

    Sloupec se hledá bez ohledu na velikost písmen. Když v tabulce není, skončí chybou KeyError.
    """
    dt = open_table(table)
    if dt is None:
        return None
    column = find_column(table, column)
    values = dt.to_pyarrow_dataset().to_table(columns=[column], filter=ds.field("_run_id") == run_id).column(0)
    if pa.types.is_string(values.type) or pa.types.is_large_string(values.type):
        parsed = _max_time_text(values)  # čas uložený ve zdroji jako text: maximum jako datum, ne jako řetězec
        if parsed is not None:
            return parsed.isoformat(sep=" ")
    top = pc.max(values).as_py()
    if isinstance(top, datetime):
        top = top.replace(tzinfo=None).isoformat(sep=" ")  # čas zdroje beze změny, bez štítku UTC z Delta
    return None if top is None else str(top)


def _max_time_text(values) -> datetime | None:
    """Nejvyšší čas z textových hodnot ve formátu ISO (2026-01-15 17:00, 2026-01-15T17:00:00).
    Hodnoty v jiném formátu se přeskočí. None, když žádná hodnota není čas."""
    top = None
    for value in pc.unique(values).to_pylist():
        try:
            parsed = datetime.fromisoformat(value).replace(tzinfo=None) if value else None
        except ValueError:
            continue
        if parsed is not None and (top is None or parsed > top):
            top = parsed
    return top


def write_bronze(df, target_table: str, source: str, run_id: str, ingested_at: datetime,
                 snapshot_date: date | None = None) -> tuple[int, bool]:
    """Přidá technické sloupce a zapíše řádky do Bronze jen přidáním (append).

    df je pyarrow Table nebo polars DataFrame. snapshot_date jen u GTFS a seznamu zastávek PID (Bronze kap. 4).
    Vrátí (rows_written, schema_changed): počet řádků v Bronze s tímto _run_id a jestli zdroj přinesl nový sloupec.
    """
    if not target_table.startswith("bronze."):
        raise ValueError("write_bronze zapisuje jen do schématu bronze.")
    tbl = df.to_arrow() if hasattr(df, "to_arrow") else df
    tbl = _null_columns_as_text(tbl.rename_columns(bronze_columns(tbl.column_names)))
    n = tbl.num_rows
    tbl = tbl.append_column("_source", pa.array([source] * n, pa.string()))
    # Text ISO 8601 v UTC, stejně jako audit sloupec Copy jobu (Bronze kap. 4).
    ingested_text = ingested_at.astimezone(timezone.utc).isoformat()
    tbl = tbl.append_column("_ingested_at", pa.array([ingested_text] * n, pa.string()))
    tbl = tbl.append_column("_run_id", pa.array([run_id] * n, pa.string()))
    if snapshot_date is not None:
        tbl = tbl.append_column("_snapshot_date", pa.array([snapshot_date] * n, pa.date32()))

    existing = open_table(target_table)
    schema_changed = False
    if existing is not None:
        fields = {field.name: str(field.type).lower() for field in existing.schema().fields}
        if "timestamp" in fields.get("_ingested_at", ""):
            raise ValueError("Sloupec _ingested_at je v tabulce timestamp. Před appendem ho převeďte na text ISO 8601.")
        schema_changed = bool(set(tbl.column_names) - fields.keys())
    append_table(target_table, tbl)
    return count_run_rows(target_table, run_id), schema_changed

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ## Bronze: ingest podle typu zdroje
#
# Jedno volání načte celý zdroj: stáhne nebo přečte data, zapíše je přes `write_bronze` a za každou cílovou tabulku
# zapíše řádek do `meta.run_log` (i při chybě). Notebook zdroje `nb_ingest_<zdroj>` pak obsahuje jen URL a nastavení.
# `run` je výsledek `start_run()`: `(run_id, začátek běhu, datum běhu)`. Funkce vrací seznam stavů tabulek,
# `finish(stavy)` skončí chybou, když některá tabulka selhala.

# CELL ********************

def ingest_table(read, source: str, source_object: str, target_table: str, run: tuple,
                 snapshot: bool = False, watermark_column: str = "") -> str:
    """Načte jednu cílovou tabulku. read() vrací (pyarrow Table, raw_file_path nebo None).
    Zapíše řádek do meta.run_log, při úspěchu i při chybě. Vrátí SUCCESS, WARNING nebo FAILED."""
    run_id, ingested_at, run_date = run
    log = {"run_id": run_id, "source_id": f"{source}.{source_object}", "target_table": target_table,
           "started_at": datetime.now(timezone.utc), "status": "FAILED"}
    try:
        tbl, log["raw_file_path"] = read()
        log["rows_source"] = tbl.num_rows
        log["rows_written"], log["schema_changed"] = write_bronze(
            tbl, target_table, source, run_id, ingested_at, snapshot_date=run_date if snapshot else None)
        log["status"] = count_status(log["rows_source"], log["rows_written"])
        if watermark_column:
            try:
                log["watermark_to"] = run_max(target_table, run_id, watermark_column)
            except Exception as e:  # data jsou zapsaná: ne FAILED (opakování by je zdvojilo), jen WARNING
                log["status"], log["error_message"] = "WARNING", safe_error(e)
                print_error(e, f"{target_table} (watermark_to)")
    except Exception as e:
        log["error_message"] = safe_error(e)
        print_error(e, target_table)
    finally:
        log_run(**log)
    print(f"{log['status']:7} | {target_table:35} | zdroj: {log.get('rows_source')} | zapsáno: {log.get('rows_written')}")
    return log["status"]


def finish(statuses: list) -> None:
    """Skončí chybou, když některá tabulka selhala, aby ji pipeline označila jako Failed."""
    if not statuses:
        raise ValueError("Nic k načtení: vyplňte zdroje nebo tabulky.")
    failed = statuses.count("FAILED")
    if failed:
        raise RuntimeError(f"Selhalo {failed} z {len(statuses)} tabulek, viz meta.run_log.")


def _text_if_null_type(tbl: pa.Table) -> pa.Table:
    """Sloupec, jehož struktura obsahuje typ null (pole, které je ve všech záznamech prázdné), Delta neuloží.
    Takový sloupec se uloží jako text JSON, hodnoty zůstanou beze změny."""
    for i, field in enumerate(tbl.schema):
        if "null" in str(field.type) and not pa.types.is_null(field.type):
            values = [None if v is None else json.dumps(v, ensure_ascii=False, default=str)
                      for v in tbl.column(i).to_pylist()]
            tbl = tbl.set_column(i, field.name, pa.array(values, pa.string()))
    return tbl


def ingest_files(run: tuple, source: str, url: str, members: dict, snapshot: bool = False,
                 encoding: str = "utf-8-sig", delimiter: str = ",", columns: dict | None = None,
                 **download_options) -> list:
    """CSV nebo ZIP s CSV. members = {soubor ve ZIPu: cílová tabulka}, u samotného CSV {"": cílová tabulka}.
    Soubor se stáhne jednou do Files/raw/<zdroj>/<YYYY-MM-DD>/.
    columns = {název ve zdroji: název v Bronze} jen pro sloupce, které by se po převodu na malá písmena
    jmenovaly stejně (Delta nerozlišuje velikost písmen)."""
    statuses, cache = [], {}

    def raw() -> tuple:
        if "raw" not in cache:
            if not url:
                raise ValueError(f"Chybí URL pro {source}, doplňte ji v notebooku zdroje.")
            cache["raw"] = fetch_raw(url, source, run[2], **download_options)
        return cache["raw"]

    for member, target in members.items():
        def read(m: str = member) -> tuple:
            content, path = raw()
            if m:
                with zipfile.ZipFile(io.BytesIO(content)) as archive:
                    content = archive.read(m)
            tbl = csv_to_table(content, encoding, delimiter)
            if columns:
                tbl = tbl.rename_columns([columns.get(name, name) for name in tbl.column_names])
            return tbl, path

        name = member.rsplit(".", 1)[0] if member else target.split(".", 1)[1].removeprefix(f"{source}_")
        statuses.append(ingest_table(read, source, name, target, run, snapshot))
    return statuses


def ingest_api(run: tuple, source: str, target_table: str, urls: dict, json_path: str = "",
               snapshot: bool = False, root_fields: tuple = (), **download_options) -> list:
    """JSON nebo GeoJSON z jedné či víc URL do jedné tabulky. urls = {URL: název raw souboru}, aby se dvě
    odpovědi se stejným koncem URL (Nager.Date 2026 a 2027) nepřepsaly. json_path = klíče k záznamům
    oddělené tečkou (stopGroups, features, hourly). Sloupcový tvar (Open-Meteo hourly) se převede na řádky.
    root_fields = pole z kořene odpovědi, která se přidají ke každému záznamu (Open-Meteo latitude, longitude)."""
    def read() -> tuple:
        if not urls or not all(urls):
            raise ValueError(f"Chybí URL pro {target_table}, doplňte ji v notebooku zdroje.")
        records, paths = [], []
        for url, filename in urls.items():
            content, path = fetch_raw(url, source, run[2], filename=filename, **download_options)
            data = json.loads(content)
            root = {name: data[name] for name in root_fields}
            for key in [k for k in json_path.split(".") if k]:
                data = data[key]
            if isinstance(data, dict) and data and all(isinstance(v, list) for v in data.values()):
                data = columns_to_rows(data)
            records += [record | root for record in ([data] if isinstance(data, dict) else data)]
            paths.append(path)
        return _text_if_null_type(json_to_table(records)), " ".join(paths)

    name = target_table.split(".", 1)[1].removeprefix(f"{source}_")
    return [ingest_table(read, source, name, target_table, run, snapshot)]


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ## Bronze: SQL zdroje notebookem
#
# Standard Bronze (kap. 2) nechává volbu na týmu: Copy job (log přes `nb_bronze_run_log`) nebo notebook.
# Notebook čte po dávkách přes `pyodbc` s tokenem Entra, žádné heslo v kódu. Velké tabulky po částech podle času
# (`time_filter`). Čas se ve zdroji převádí přes `TRY_CONVERT(datetime2, …)`, protože v Azure SQL bývá uložený
# jako text (`nvarchar`) a obyčejné porovnání by porovnávalo řetězce.

# CELL ********************

SQL_TYPES = {int: pa.int64(), float: pa.float64(), str: pa.string(), bool: pa.bool_(), bytes: pa.binary(),
             date: pa.date32()}


def sql_connection(server: str, database: str):
    """Přihlášení tokenem přihlášeného uživatele nebo identity pipeline, žádné heslo v kódu."""
    import pyodbc

    if not (server and database):
        raise ValueError("Chybí parametr sql_server nebo sql_database.")
    token = notebookutils.credentials.getToken("https://database.windows.net/").encode("utf-16-le")
    token_struct = struct.pack(f"<I{len(token)}s", len(token), token)
    return pyodbc.connect(
        f"Driver={{ODBC Driver 18 for SQL Server}};Server={server},1433;Database={database};"
        "Encrypt=yes;TrustServerCertificate=no;",
        attrs_before={1256: token_struct},  # 1256 = SQL_COPT_SS_ACCESS_TOKEN
    )


def _sql_column(values: list, description: tuple) -> pa.Array:
    """Typ podle sloupce ve zdroji, stejný pro všechny dávky."""
    py_type, precision, scale = description[1], description[4], description[5]
    try:
        if py_type is time:  # Delta nemá typ TIME
            return pa.array([None if v is None else v.isoformat() for v in values], pa.string())
        if py_type is datetime:  # čas beze změny (Bronze kap. 4), SQL endpoint neumí timestamp bez zóny
            return pa.array(values, pa.timestamp("us", tz="UTC"))
        if py_type is Decimal and precision and precision <= 38:
            return pa.array(values, pa.decimal128(precision, scale or 0))
        if py_type in SQL_TYPES:
            return pa.array(values, SQL_TYPES[py_type])
    except (pa.ArrowInvalid, pa.ArrowTypeError, OverflowError):
        pass
    return pa.array([None if v is None else str(v) for v in values], pa.string())


def _sql_name(name: str) -> str:
    if not re.fullmatch(r"\w+", name or ""):
        raise ValueError(f"Neplatný název {name!r}.")
    return f"[{name}]"


def read_sql(conn, schema: str, table: str, where: str = "", batch_size: int = 100_000) -> pa.Table:
    """Jedna tabulka ze zdroje po dávkách, aby se nedržela v paměti jako objekty Pythonu."""
    query = f"SELECT * FROM {_sql_name(schema)}.{_sql_name(table)}" + (f" WHERE {where}" if where else "")
    cursor = conn.cursor()
    cursor.execute(query)
    desc = cursor.description
    parts = []
    while rows := cursor.fetchmany(batch_size):
        columns = list(zip(*rows, strict=True))
        parts.append(pa.table({d[0]: _sql_column(list(c), d) for d, c in zip(desc, columns, strict=True)}))
    if not parts:
        return pa.table({d[0]: _sql_column([], d) for d in desc})
    return pa.concat_tables(parts)


def time_filter(column: str, start: str = "", end: str = "") -> str:
    """Podmínka pro část tabulky: start <= čas < end (prázdný end = bez horní hranice), přes TRY_CONVERT,
    takže funguje i pro čas uložený jako text. start a end ve formátu RRRR-MM-DD nebo RRRR-MM-DD HH:MM."""
    if not column:
        return ""
    col = f"TRY_CONVERT(datetime2, {_sql_name(column)})"
    parts = []
    for value, op in ((start, ">="), (end, "<")):
        if value:
            try:
                datetime.fromisoformat(value)
            except ValueError:
                raise ValueError(f"time_from a time_to ve formátu RRRR-MM-DD nebo RRRR-MM-DD HH:MM, ne {value!r}.") from None
            parts.append(f"{col} {op} '{value}'")
    if not parts:
        raise ValueError("U time_column vyplňte time_from nebo time_to.")
    return " AND ".join(parts)


def check_time_column(conn, schema: str, table: str, column: str) -> dict:
    """Kolik řádků by se při načítání po částech nenačetlo: čas je prázdný nebo není ve formátu RRRR-MM-DD…
    (nebo ho SQL nepřevede na datum). Čte jen počty, ne data."""
    col = _sql_name(column)
    cursor = conn.cursor()
    cursor.execute(
        f"SELECT COUNT(*), "
        f"SUM(CASE WHEN {col} IS NULL THEN 1 ELSE 0 END), "
        f"SUM(CASE WHEN {col} IS NOT NULL AND (CAST({col} AS nvarchar(50)) NOT LIKE "
        f"'[12][0-9][0-9][0-9]-[01][0-9]-[0-3][0-9]%' OR TRY_CONVERT(datetime2, {col}) IS NULL) THEN 1 ELSE 0 END), "
        f"MIN(TRY_CONVERT(datetime2, {col})), MAX(TRY_CONVERT(datetime2, {col})) "
        f"FROM {_sql_name(schema)}.{_sql_name(table)}"
    )
    total, nulls, bad, first, last = cursor.fetchone()
    return {"rows": total, "null": nulls or 0, "bad_format": bad or 0, "min": first, "max": last}


def ingest_sql(run: tuple, source: str, server: str, database: str, schema: str, tables: list, where: str = "",
               time_column: str = "", time_from: str = "", time_to: str = "", watermark_column: str = "") -> list:
    """Vybrané tabulky z Fabric SQL nebo Azure SQL do bronze.<tabulka malými>, každá po dávkách.
    Část tabulky podle času: time_column, time_from (včetně), time_to (bez). where je volitelná další podmínka.
    watermark_to se počítá z watermark_column, jinak z time_column."""
    conditions = [c for c in (time_filter(time_column, time_from, time_to), where) if c]
    condition = " AND ".join(f"({c})" for c in conditions)
    conn = {}
    statuses = []
    for table in tables:
        name = table.lower()

        def read(t: str = table) -> tuple:
            if "conn" not in conn:
                conn["conn"] = sql_connection(server, database)
            return read_sql(conn["conn"], schema, t, condition), None

        statuses.append(ingest_table(read, source, name, f"bronze.{name}", run,
                                     watermark_column=watermark_column or time_column))
    return statuses


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ## Silver: čtení z Bronze, časy, klíče, pseudonymizace, DQ, SCD2 a zápis
#
# Kostra podle standardu Silver V2 guildy Silver (kapitoly v závorkách), `standards/silver.md` a
# `standards/governance.md`. Silver čte jen dokončené dávky Bronze, převádí čas jen jednou (zóna zdroje je
# v `meta.sources`), DQ kontroluje původní hodnoty před pseudonymizací a zapisuje přes MERGE nebo celým
# znovusestavením.
#
# Postup v notebooku tabulky:
#
# 1. `register_dq_rules` zapíše pravidla tabulky do `meta.dq_rule`, `read_bronze` načte Bronze a ověří běhy.
# 2. `clean_text`, `flag_bool`, `flag_time`, `to_utc` a `keep_raw` vyčistí hodnoty a převedou časy.
# 3. `apply_dq` nad původními hodnotami: výrazy z `meta.dq_rule` a příznaky z `flag_*`, reakce a karanténa.
# 4. `pseudonymize` a `surrogate_key` vytvoří klíče, osobní sloupce se odstraní podle klasifikace.
# 5. `latest_per_key` (nebo `build_hist` u tabulek `_hist`), `flag_orphan`, `flag_hist`, `check_volume` a druhé
#    `apply_dq(..., expressions=False)` pro nálezy z těchto kontrol.
# 6. `write_silver` a `log_run(..., input_run_ids=...)`.

# CELL ********************

TRUE_VALUES = ["A", "Y", "1", "TRUE"]
FALSE_VALUES = ["N", "0", "FALSE"]
HMAC_KEY_MIN_BYTES = 32  # governance kap. 2, pravidlo 6: klíč alespoň 256 bitů
KEY_FORMAT = "v1"  # V2 kap. 4.2 a 7.2. Změna formátu znamená přepočet všech klíčů a vazeb z Bronze.
LOCAL_TZ = "Europe/Prague"  # V2 kap. 3.1: místní datum a hodina pro analýzy po dnech a hodinách
DONE_RUN_STATUSES = ["SUCCESS", "WARNING"]
FLAG_PREFIX = "__dq_"  # příznak nálezu pravidla, __dq_<rule_id>. Do Silver se nezapisuje.
ROW_HASH = "__row_hash"
RULE_ID = re.compile(r"[a-z][a-z0-9_]*")
OPEN_END = datetime(9999, 12, 31, tzinfo=timezone.utc)  # jen pro porovnání otevřených intervalů


class DQStop(RuntimeError):
    """Pravidlo s reakcí stop zastavilo zápis tabulky. Text obsahuje jen kódy pravidel a název tabulky."""


def ingested_at_utc(column: str = "_ingested_at", dtype: pl.DataType = pl.String) -> pl.Expr:
    """_ingested_at z Bronze na timestamp v UTC. dtype je typ sloupce ve schématu tabulky.

    Text ISO 8601 (notebook i Copy job): oddělovač T nebo mezera, s offsetem, se Z i bez zóny.
    Hodnota bez zóny se bere jako UTC. Timestamp se převezme: se zónou se převede do UTC, bez zóny je to UTC.
    Text, který nejde převést, dá null. read_bronze to kontroluje a skončí chybou.
    """
    value = pl.col(column)
    if isinstance(dtype, pl.Datetime) or dtype == pl.Datetime:
        zone = getattr(dtype, "time_zone", None)
        utc = value.dt.convert_time_zone("UTC") if zone else value.dt.replace_time_zone("UTC")
        return utc.dt.cast_time_unit("us").alias(column)
    if dtype != pl.String:
        raise TypeError(f"Sloupec {column} má typ {dtype}, čekám text ISO 8601 nebo timestamp.")
    text = value.str.strip_chars().str.replace(r"^(\d{4}-\d{2}-\d{2}) ", "${1}T").str.replace(r"Z$", "+00:00")
    base = ("%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S")
    aware = [text.str.to_datetime(f + offset, time_unit="us", strict=False).dt.convert_time_zone("UTC")
             for offset in ("%:z", "%z") for f in base]
    naive = [text.str.to_datetime(f, time_unit="us", strict=False).dt.replace_time_zone("UTC") for f in base]
    return pl.coalesce(*aware, *naive).alias(column)


def check_bronze_runs(table: str, run_ids: list[str]) -> None:
    """Silver zpracuje jen dávky Bronze z dokončených běhů (V2 kap. 1.3).

    Každé _run_id ve čtených řádcích musí mít v meta.run_log řádek pro tuto tabulku se stavem SUCCESS nebo
    WARNING. Řádek FAILED dávku vyřadí, dokud ho neopraví pozdější zápis logu se stejným started_at a stavem
    SUCCESS nebo WARNING (nb_bronze_run_log spuštěný znovu). Jiné started_at je jiná část tabulky ve stejném běhu
    a její FAILED platí dál. Běh, který ještě běží, v logu není (log se zapisuje na konci). Řádky běhu FAILED se
    před opakováním z Bronze mažou (Bronze kap. 4). U Copy jobu zapíše řádek nb_bronze_run_log.
    """
    if not run_ids:
        return
    dt = open_table("meta.run_log")
    done, failed = set(), set()
    if dt is not None:
        log = pl.from_arrow(dt.to_pyarrow_dataset().to_table(
            columns=["run_id", "started_at", "status"], filter=ds.field("target_table") == table))
        parts = log.group_by("run_id", "started_at").agg(pl.col("status").is_in(DONE_RUN_STATUSES).any().alias("done"))
        done = set(parts.filter(pl.col("done"))["run_id"].to_list())
        failed = set(parts.filter(~pl.col("done"))["run_id"].to_list())
    bad = sorted(set(run_ids) - (done - failed))
    if bad:
        raise ValueError(f"{table}: {len(bad)} dávek Bronze nemá v meta.run_log dokončený běh (SUCCESS nebo "
                         f"WARNING), např. {bad[:3]}. Počkejte na doběhnutí Bronze, zapište log Copy jobu přes "
                         "nb_bronze_run_log, nebo smažte řádky neúspěšného běhu (Bronze kap. 4).")


def input_run_ids(*frames: pl.DataFrame) -> str | None:
    """ID dávek Bronze (_run_id) ve vstupech, seřazená a oddělená ; pro meta.run_log.input_run_ids (V2 kap. 2.3).

    Předejte všechny vstupy běhu, nejen hlavní, ještě před odstraněním sloupce _run_id.
    """
    ids = sorted({run for df in frames if "_run_id" in df.columns
                  for run in df["_run_id"].drop_nulls().unique().to_list()})
    return ";".join(ids) or None


def read_bronze(table: str, since: datetime | None = None) -> pl.DataFrame:
    """Bronze tabulka jako polars DataFrame: názvy sloupců malými písmeny, _ingested_at jako timestamp v UTC.

    _ingested_at se převádí podle typu ve schématu (text i timestamp, viz ingested_at_utc). Když některá
    vyplněná hodnota převést nejde, čtení skončí chybou, aby Silver nedostal null a filtr since nic nezahodil.
    since je watermark z get_watermark(): čtou se jen řádky s _ingested_at >= since. Řádky z hranice se tak
    načtou znovu, latest_per_key z nich nechá jeden řádek na klíč.
    Načtené dávky musí mít dokončený běh v meta.run_log (check_bronze_runs), jinak čtení skončí chybou.
    """
    names = column_names(table)
    if not names:
        raise ValueError(f"Tabulka {table} neexistuje.")
    lf = pl.scan_delta(table_uri(table), storage_options=storage_options())
    lf = lf.rename({name: name.lower() for name in names if name != name.lower()})
    schema = lf.collect_schema()
    dtype = schema.get("_ingested_at")
    if dtype is None or "_run_id" not in schema:
        raise ValueError(f"Tabulka {table} nemá sloupce _ingested_at a _run_id.")
    converted = ingested_at_utc(dtype=dtype)
    if dtype == pl.String:
        failed = lf.select((pl.col("_ingested_at").is_not_null() & converted.is_null()).sum()).collect().item()
        if failed:
            raise ValueError(f"Tabulka {table}: {failed} hodnot _ingested_at není text ISO 8601 "
                             "(např. 2026-12-08T05:10:00+00:00), převod na timestamp by dal null.")
    lf = lf.with_columns(converted)
    if since is not None:
        lf = lf.filter(pl.col("_ingested_at") >= since)
    df = lf.collect()
    check_bronze_runs(table, df["_run_id"].drop_nulls().unique().to_list())
    return df


def source_timezone(source: str) -> tuple[str, bool]:
    """(zóna zdroje, je ověřená) z meta.sources. V kódu notebooku zóna napevno není (silver.md)."""
    sources = pl.read_delta(table_uri("meta.sources"), storage_options=storage_options())
    rows = sources.filter(pl.col("source") == source).select("source_timezone", "tz_verified").unique()
    if rows.height != 1 or rows["source_timezone"][0] is None:
        raise ValueError(f"meta.sources nemá pro zdroj {source} právě jednu časovou zónu.")
    return rows["source_timezone"][0], bool(rows["tz_verified"][0])


def add_flag(df: pl.DataFrame, rule_id: str, mask: pl.Expr) -> pl.DataFrame:
    """Označí řádky s nálezem pravidla rule_id (mask je pravdivá u vadného řádku). Reakci provede apply_dq.

    Stejné pravidlo nad víc sloupci se sloučí (nebo). Pravidlo musí být v meta.dq_rule pro cílovou tabulku.
    """
    if not RULE_ID.fullmatch(rule_id):
        raise ValueError(f"Kód pravidla {rule_id!r} není snake_case.")
    name = FLAG_PREFIX + rule_id
    mask = mask.fill_null(False)
    if name in df.columns:
        mask = pl.col(name) | mask
    return df.with_columns(mask.alias(name))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### Silver: časy a typy

# CELL ********************

TIME_FORMATS = ("%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M")


def local_time(column: str, dtype: pl.DataType) -> pl.Expr:
    """Čas zdroje bez zóny, tak jak je ve zdroji.

    Text (Azure SQL má časy v nvarchar): RRRR-MM-DD HH:MM[:SS[.ffffff]], oddělovač mezera nebo T. Jiný formát
    dá null, na který patří flag_time(..., invalid_rule=...). Timestamp, který Bronze uložil se štítkem UTC,
    i když je to místní čas zdroje (Bronze kap. 4), se vezme beze změny hodnoty.
    """
    value = pl.col(column)
    if dtype == pl.String:
        text = value.str.strip_chars().str.replace(r"^(\d{4}-\d{2}-\d{2}) ", "${1}T")
        return pl.coalesce([text.str.to_datetime(f, time_unit="us", strict=False) for f in TIME_FORMATS])
    if isinstance(dtype, pl.Datetime) or dtype == pl.Datetime:
        value = value.dt.replace_time_zone(None) if getattr(dtype, "time_zone", None) else value
        return value.dt.cast_time_unit("us")
    raise TypeError(f"Sloupec {column} má typ {dtype}, čekám text nebo timestamp.")


def to_utc(column: str, tz: str, dtype: pl.DataType = pl.Datetime, alias: str = "") -> pl.Expr:
    """Místní čas zdroje (text i timestamp, viz local_time) na timestamp v UTC. dtype je typ sloupce v df.

    Neexistující čas při přechodu na letní čas je null, dvojznačný čas při přechodu na zimní čas se vezme jako
    první výskyt. Obojí předem označí flag_time (V2 kap. 3.3). alias je název výsledku, okamžik v UTC má příponu
    _at. Původní hodnotu u neověřené zóny zachovejte přes keep_raw (V2 kap. 3.2).
    """
    local = local_time(column, dtype).dt.replace_time_zone(tz, ambiguous="earliest", non_existent="null")
    return local.dt.convert_time_zone("UTC").alias(alias or column)


def keep_raw(column: str, dtype: pl.DataType) -> pl.Expr:
    """Původní čas zdroje jako text <sloupec>_raw (RRRR-MM-DD HH:MM:SS.ffffff, bez zóny).

    V2 kap. 3.2: u zdroje s neověřenou zónou (Azure SQL, tz_verified = false) se původní hodnota zachová,
    aby šel výsledek po ověření zóny přepočítat. Volá se před to_utc, které sloupec přepíše.
    """
    if dtype == pl.String:
        return pl.col(column).alias(f"{column}_raw")
    return local_time(column, dtype).dt.to_string("%Y-%m-%d %H:%M:%S%.6f").alias(f"{column}_raw")


def flag_time(df: pl.DataFrame, column: str, tz: str, invalid_rule: str = "") -> pl.DataFrame:
    """Příznaky DQ k času zdroje, volá se před to_utc nad původním sloupcem (V2 kap. 3.3).

    dst_nonexistent_hour: čas, který při přechodu na letní čas neexistuje (to_utc dá null).
    dst_repeated_hour: čas, který při přechodu na zimní čas nastane dvakrát (to_utc vezme první výskyt).
    invalid_rule: kód pravidla pro vyplněný čas, který nejde přečíst (text v jiném formátu). Bez něj se nekontroluje.
    """
    dtype = df.schema[column]
    local = local_time(column, dtype)
    earliest = local.dt.replace_time_zone(tz, ambiguous="earliest", non_existent="null")
    latest = local.dt.replace_time_zone(tz, ambiguous="latest", non_existent="null")
    df = add_flag(df, "dst_nonexistent_hour", local.is_not_null() & earliest.is_null())
    df = add_flag(df, "dst_repeated_hour", earliest != latest)
    if invalid_rule:
        df = add_flag(df, invalid_rule, pl.col(column).is_not_null() & local.is_null())
    return df


def local_date_hour(column: str) -> list[pl.Expr]:
    """<událost>_local_date a <událost>_local_hour z okamžiku <událost>_at v UTC, v Europe/Prague (V2 kap. 3.1)."""
    event = column.removesuffix("_at")
    local = pl.col(column).dt.convert_time_zone(LOCAL_TZ)
    return [local.dt.date().alias(f"{event}_local_date"), local.dt.hour().cast(pl.Int32).alias(f"{event}_local_hour")]


def clean_text(column: str) -> pl.Expr:
    """Text bez mezer na okrajích, prázdný řetězec je null (V2 kap. 3.1)."""
    value = pl.col(column).str.strip_chars()
    return pl.when(value == "").then(None).otherwise(value).alias(column)


def _bool_text(column: str) -> pl.Expr:
    return pl.col(column).cast(pl.String).str.strip_chars().str.to_uppercase()


def to_bool(column: str) -> pl.Expr:
    """A, Y, 1, true -> true; N, 0, false -> false; jinak null (V2 kap. 3.1). Na null patří flag_bool."""
    value = _bool_text(column)
    return pl.when(value.is_in(TRUE_VALUES)).then(True).when(value.is_in(FALSE_VALUES)).then(False).alias(column)


def flag_bool(df: pl.DataFrame, column: str, rule_id: str = "bool_unknown") -> pl.DataFrame:
    """Příznak bool_unknown: vyplněná hodnota, kterou to_bool nepřevede. Volá se před to_bool."""
    value = _bool_text(column)
    return add_flag(df, rule_id, (value != "") & ~value.is_in(TRUE_VALUES + FALSE_VALUES))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### Silver: klíče, pseudonymizace a hash obsahu

# CELL ********************

def key_part(value, integer: bool = False) -> str | None:
    """Jedna složka klíče nebo vstup HMAC jako text podle V2 kap. 4.2 a 7.2. None = chybí (key_incomplete).

    Celé číslo: desetinný zápis bez úvodních nul, s integer=True i z textu ("00123" -> "123"). Text: jen ořez
    mezer na okrajích (str.strip), velikost písmen beze změny. Datum RRRR-MM-DD, okamžik v UTC
    RRRR-MM-DDTHH:MM:SS.ffffffZ, částka (Decimal) s měřítkem podle typu sloupce. Neplatné celé číslo dá None.
    """
    if value is None:
        return None
    if isinstance(value, bool) or isinstance(value, float):
        raise TypeError("Do klíče nepatří bool ani float, převeďte hodnotu na int, Decimal nebo text.")
    if integer or isinstance(value, int):
        text = str(value).strip()
        return str(int(text)) if re.fullmatch(r"[+-]?\d+", text) else None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise ValueError("Okamžik v klíči musí být v UTC (timestamp se zónou).")
        return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return format(value, "f")
    return str(value).strip() or None


def key_message(domain: str, value) -> bytes:
    """Zpráva pro HMAC a SHA-256 v UTF-8 bez BOM (V2 kap. 4.2 a 7.2), např. ["v1","passenger","12345"]."""
    return json.dumps([KEY_FORMAT, domain, value], ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def hmac_key(key_vault_url: str, secret_name: str) -> bytes:
    """HMAC klíč z Key Vault pod identitou běhu. Klíč nevypisujte, neukládejte a nevracejte z notebooku.

    Prázdné nebo krátké tajemství odmítne: governance chce klíč alespoň 256 bitů, tedy 32 bajtů.
    """
    if not (key_vault_url and secret_name):
        raise ValueError("Chybí key_vault_url nebo název tajemství s HMAC klíčem.")
    key = notebookutils.credentials.getSecret(key_vault_url, secret_name).encode("utf-8")
    if len(key) < HMAC_KEY_MIN_BYTES:
        raise ValueError(f"HMAC klíč v Key Vault je kratší než {HMAC_KEY_MIN_BYTES} bajtů (256 bitů).")
    return key


def pseudonymize(column: str, domain: str, key: bytes, alias: str, integer: bool = False) -> pl.Expr:
    """HMAC-SHA256 pseudonym podle V2 kap. 7.2: 64 malých hexadecimálních znaků.

    Zpráva je key_message(domain, key_part(hodnota)). domain (passenger, app_user...) odděluje identity
    (governance, metoda hash). integer=True pro celočíselné ID (PERSON_SK), i když je v Bronze jako text.
    Chybějící nebo neplatná hodnota dá null, na který patří pravidlo key_incomplete.
    """
    def digest(value) -> str | None:
        text = key_part(value, integer)
        return None if text is None else hmac.new(key, key_message(domain, text), hashlib.sha256).hexdigest()

    return pl.col(column).map_elements(digest, return_dtype=pl.String, skip_nulls=True).alias(alias)

def surrogate_key(columns: list[str], domain: str, alias: str, integer: tuple = ()) -> pl.Expr:
    """Deterministický technický klíč SHA-256 (V2 kap. 4.2), např. ["v1","ticket_sale",["TS_123"]].

    columns jsou složky business klíče v pořadí podle katalogu, integer názvy celočíselných složek.
    Zápis i všechny vazby musí použít stejné columns a domain. Chybějící složka dá null (key_incomplete).
    """
    def digest(row: dict) -> str | None:
        parts = [key_part(row[c], c in integer) for c in columns]
        return None if None in parts else hashlib.sha256(key_message(domain, parts)).hexdigest()

    return pl.struct(columns).map_elements(digest, return_dtype=pl.String).alias(alias)


def _hash_value(value):
    if isinstance(value, datetime):
        return key_part(value) if value.tzinfo else value.isoformat()
    if isinstance(value, (date, time)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, bytes):
        return value.hex()
    raise TypeError(f"Typ {type(value).__name__} nejde zahrnout do hashe obsahu.")


def business_columns(df: pl.DataFrame) -> list[str]:
    """Sloupce pro hash obsahu: všechny kromě technických (začínají _), seřazené podle názvu (V2 kap. 4.2)."""
    return sorted(c for c in df.columns if not c.startswith("_"))


def row_hash(columns: list[str], alias: str = ROW_HASH) -> pl.Expr:
    """Hash obsahu řádku SHA-256 (V2 kap. 4.2) k detekci změn a k rozhodnutí shody při deduplikaci.

    Počítá se po čištění a pseudonymizaci nad business_columns(df): dvojice [sloupec, hodnota] seřazené podle
    názvu sloupce, prázdná hodnota jako explicitní null. Technické časy, ID běhů a DQ příznaky se vynechávají.
    """
    def digest(row: dict) -> str:
        pairs = [[c, row[c]] for c in columns]
        text = json.dumps(pairs, ensure_ascii=False, separators=(",", ":"), sort_keys=True, default=_hash_value)
        return hashlib.sha256(text.encode("utf-8")).hexdigest()

    return pl.struct(columns).map_elements(digest, return_dtype=pl.String).alias(alias)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### Silver: deduplikace a SCD2

# CELL ********************

def latest_per_key(df: pl.DataFrame, keys: list[str], version_column: str = "", status_column: str = "",
                   status_order: list | None = None) -> pl.DataFrame:
    """Jeden řádek na klíč podle V2 kap. 4.3. Volá se po čištění a pseudonymizaci, rozhoduje i hash obsahu.

    Shodné řádky (stejný klíč i hash obsahu) se sloučí bez nálezu. Mezi rozdílnými řádky vyhrává v tomto pořadí:
    1. nejnovější doložený čas verze (version_column, např. updated_at; prázdný = bez tohoto kritéria),
    2. nejnovější _ingested_at,
    3. pozdější stav podle status_order (seznam hodnot status_column od nejranějšího stavu), když ho tabulka má,
    4. lexikograficky nejmenší hash obsahu.
    Když mezi rozdílnými řádky rozhodlo kritérium 3 nebo 4, vítěz dostane příznak dup_tiebreak (zpracuje
    apply_dq). Řádky s chybějícím klíčem se neslučují, patří na ně pravidlo pk_missing.
    """
    times = [c for c in (version_column, "_ingested_at") if c]
    missing = [c for c in keys + times + [status_column] if c and c not in df.columns]
    if missing:
        raise ValueError(f"latest_per_key: chybí sloupce {missing}.")
    has_key = pl.all_horizontal([pl.col(k).is_not_null() for k in keys])
    rows = df.filter(has_key).with_columns(row_hash(business_columns(df)))
    ranks = []
    if status_column:
        order = {value: i for i, value in enumerate(status_order or [])}
        rows = rows.with_columns(pl.col(status_column).replace_strict(order, default=None, return_dtype=pl.Int64)
                                 .alias("__status_rank"))
        ranks = ["__status_rank"]
    # Rozdílné řádky se shodou v kritériích 1 a 2: rozhodne pomocné kritérium (dup_tiebreak).
    tied = pl.all_horizontal([pl.col(c).eq_missing(pl.col(c).max().over(keys)) for c in times])
    rows = rows.with_columns(pl.when(tied).then(pl.col(ROW_HASH)).alias("__tied_hash"))
    rivals = pl.col("__tied_hash").drop_nulls().n_unique().over(keys)
    order_by = keys + times + ranks + [ROW_HASH]
    descending = [False] * len(keys) + [True] * (len(times) + len(ranks)) + [False]
    winners = (rows.with_columns((rivals > 1).alias("__tie"))
               .sort(order_by, descending=descending, nulls_last=True)
               .unique(subset=keys, keep="first", maintain_order=True))
    winners = add_flag(winners, "dup_tiebreak", pl.col("__tie")).drop(["__tie", "__tied_hash", ROW_HASH, *ranks])
    return pl.concat([winners, df.filter(~has_key)], how="diagonal_relaxed")


def build_hist(df: pl.DataFrame, target_table: str, ids: list[str], closed_at: datetime | None = None) -> pl.DataFrame:
    """Celá tabulka SCD2 po přidání nových pozorování (V2 kap. 6.1). Zapisuje se write_silver(..., overwrite=True).

    df jsou pozorování po čištění, DQ a pseudonymizaci se sloupcem _valid_from (timestamp v UTC: čas doložené
    změny, u snímku jeho okamžik), jeden řádek na identitu (ids) a _valid_from. Interval je [_valid_from, _valid_to),
    otevřená verze má _valid_to = NULL a _is_current = true. Nová verze vznikne jen při změně hashe obsahu
    (governance, pravidlo 8), takže opakované zpracování téhož vstupu tabulku nezmění. Při stejném _valid_from
    vyhraje nové pozorování.
    closed_at: okamžik úplného snímku, ze kterého df pochází. Identita, která v něm chybí, se k němu uzavře.
    Bez úplného snímku nechte None, zaniklou entitu lze uzavřít jen podle úplného novějšího snímku (V2 kap. 6.2).
    Výsledek zkontrolujte flag_hist a apply_dq.
    """
    keys = ids + ["_valid_from"]
    if df.select(keys).is_duplicated().any():
        raise ValueError(f"build_hist: víc pozorování na {keys}, nejdřív latest_per_key(df, {keys}).")
    stamp = df.schema["_valid_from"]
    new = df.drop([c for c in ("_valid_to", "_is_current") if c in df.columns])
    events = [new.with_columns(row_hash(business_columns(new)), pl.lit(False).alias("__end"), pl.lit(1).alias("__new"))]
    existing = open_table(target_table)
    old = pl.from_arrow(existing.to_pyarrow_table()) if existing is not None else None
    if old is not None and old.height:
        old = old.sort(keys).with_columns(pl.col("_valid_from").shift(-1).over(ids).alias("__next"))
        # Uzavřená verze, po které nenavazuje další: identita zanikla, zachová se konec intervalu.
        ends = old.filter(pl.col("_valid_to").is_not_null() & ~pl.col("__next").eq_missing(pl.col("_valid_to")))
        versions = old.drop("_valid_to", "_is_current", "__next")
        events += [versions.with_columns(row_hash(business_columns(versions)), pl.lit(False).alias("__end"),
                                         pl.lit(0).alias("__new")),
                   ends.select(ids + [pl.col("_valid_to").alias("_valid_from")])
                   .with_columns(pl.lit(True).alias("__end"), pl.lit(0).alias("__new"))]
        if closed_at is not None:
            gone = old.select(ids).unique().join(new.select(ids).unique(), on=ids, how="anti")
            events.append(gone.with_columns(pl.lit(closed_at).cast(stamp).alias("_valid_from"),
                                            pl.lit(True).alias("__end"), pl.lit(1).alias("__new")))
    events = (pl.concat(events, how="diagonal_relaxed")
              .sort(keys + ["__new"], descending=[False] * len(keys) + [True])
              .unique(subset=keys, keep="first", maintain_order=True))
    prev_end = pl.col("__end").shift(1).over(ids)
    changed = prev_end.is_null() | prev_end | ~pl.col(ROW_HASH).eq_missing(pl.col(ROW_HASH).shift(1).over(ids))
    keep = pl.when(pl.col("__end")).then(prev_end.is_not_null() & ~prev_end.fill_null(True)).otherwise(changed)
    hist = (events.filter(keep)
            .with_columns(pl.col("_valid_from").shift(-1).over(ids).alias("_valid_to"))
            .filter(~pl.col("__end"))
            .with_columns(pl.col("_valid_to").is_null().alias("_is_current")))
    return hist.drop(ROW_HASH, "__end", "__new")


def flag_hist(df: pl.DataFrame, ids: list[str]) -> pl.DataFrame:
    """Kontroly SCD2 pro každou identitu (V2 kap. 6.1 a 11.2), výsledek zpracuje apply_dq.

    hist_overlap: verze se překrývají. hist_multiple_current: víc otevřených verzí (ty se zároveň překrývají).
    hist_nonpositive_interval: uzavřený interval nemá kladnou délku. hist_current_flag_mismatch: _is_current
    neodpovídá _valid_to IS NULL. Všechna čtyři pravidla musí mít tabulka v meta.dq_rule.
    """
    end = pl.col("_valid_to").fill_null(pl.lit(OPEN_END).cast(df.schema["_valid_to"]))
    df = df.sort(ids + ["_valid_from"])
    overlap_prev = end.cum_max().shift(1).over(ids) > pl.col("_valid_from")
    overlap_next = end > pl.col("_valid_from").shift(-1).over(ids)
    df = add_flag(df, "hist_overlap", overlap_prev | overlap_next)
    df = add_flag(df, "hist_multiple_current",
                  pl.col("_valid_to").is_null() & (pl.col("_valid_to").is_null().sum().over(ids) > 1))
    df = add_flag(df, "hist_nonpositive_interval", pl.col("_valid_to") <= pl.col("_valid_from"))
    return add_flag(df, "hist_current_flag_mismatch", ~pl.col("_is_current").eq_missing(pl.col("_valid_to").is_null()))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### Silver: kontroly kvality a karanténa

# CELL ********************

def flag_duplicate_key(df: pl.DataFrame, keys: list[str], rule_id: str = "key_not_unique") -> pl.DataFrame:
    """Unikátnost klíče (V2 kap. 5.1): označí všechny řádky klíče, který je v df víckrát."""
    has_key = pl.all_horizontal([pl.col(k).is_not_null() for k in keys])
    return add_flag(df, rule_id, has_key & (pl.len().over(keys) > 1))


def flag_orphan(df: pl.DataFrame, columns: list[str], ref_table: str, ref_columns: list[str] | None = None,
                rule_id: str = "orphan_fk") -> pl.DataFrame:
    """Vyplněná vazba bez cíle v ref_table (orphan_fk, V2 kap. 5.2), s rule_id="ref_unknown" kód mimo číselník.

    Vazba na složený klíč používá všechny části (V2 kap. 2.2). Vazba přes pseudonym se kontroluje až po
    pseudonymizaci, proti tabulce Silver.
    """
    ref_columns = ref_columns or columns
    ref = (pl.scan_delta(table_uri(ref_table), storage_options=storage_options()).select(ref_columns).unique()
           .collect().rename(dict(zip(ref_columns, columns, strict=True))).with_columns(pl.lit(True).alias("__found")))
    filled = pl.all_horizontal([pl.col(c).is_not_null() for c in columns])
    df = df.join(ref, on=columns, how="left")
    return add_flag(df, rule_id, filled & pl.col("__found").is_null()).drop("__found")


# meta.dq_rule (V2 kap. 5.1 a 5.3): kód, cílová tabulka, podmínka, závažnost, reakce a odpovědná doména.
DQ_RULE_SCHEMA = pa.schema([
    ("rule_id", pa.string()),
    ("target_table", pa.string()),
    ("column_name", pa.string()),
    ("description", pa.string()),
    ("severity", pa.string()),
    ("action", pa.string()),
    ("owner_domain", pa.string()),
    ("expression", pa.string()),
    ("is_active", pa.bool_()),
])
# Reakce podle V2 kap. 5.2. warning: řádek zůstane s kódem v _dq_issues. set_null: hodnota column_name je NULL
# a varování. quarantine: řádek do silver.quarantine_<tabulka>. stop: zápis tabulky se zastaví (DQStop).
DQ_ACTIONS = ("warning", "set_null", "quarantine", "stop")
DQ_RESULTS_SCHEMA = pa.schema([
    ("run_id", pa.string()),
    ("rule_id", pa.string()),
    ("target_table", pa.string()),
    ("action", pa.string()),
    ("rows_checked", pa.int64()),
    ("rows_failed", pa.int64()),
    ("evaluated_at", pa.timestamp("us", tz="UTC")),
])
# meta.dq_issue: běh × pravidlo × zdrojová tabulka × klíč řádku × verze, s odkazem na dávku nebo karanténu (Q14).
DQ_ISSUE_SCHEMA = pa.schema([
    ("run_id", pa.string()),
    ("rule_id", pa.string()),
    ("target_table", pa.string()),
    ("source_table", pa.string()),
    ("row_key", pa.string()),
    ("row_version", pa.string()),
    ("source_run_id", pa.string()),
    ("action", pa.string()),
    ("quarantine_table", pa.string()),
    ("affected_amount", pa.decimal128(18, 2)),
    ("evaluated_at", pa.timestamp("us", tz="UTC")),
])


def register_dq_rules(rules: list[dict]) -> None:
    """Zapíše pravidla tabulky do meta.dq_rule, existující (rule_id, target_table) aktualizuje, nová vloží (MERGE).

    Notebook tabulky tak drží svá pravidla v Gitu a registr odpovídá kódu. Každé pravidlo má rule_id
    (snake_case), target_table, description, severity, action z DQ_ACTIONS a owner_domain (V2 kap. 5.1),
    u set_null i column_name. expression je SQL podmínka pravdivá u vadného řádku. Bez ní pravidlo vyhodnocuje
    funkce v kódu (flag_*, latest_per_key, check_volume). Bez změny se do tabulky nezapisuje.
    """
    rows = []
    for rule in rules:
        row = {field.name: None for field in DQ_RULE_SCHEMA} | {"is_active": True} | rule
        empty = [f for f in ("rule_id", "target_table", "description", "severity", "action", "owner_domain")
                 if not row[f]]
        if empty or not RULE_ID.fullmatch(row["rule_id"]) or row["action"] not in DQ_ACTIONS:
            raise ValueError(f"Pravidlo {row['rule_id']!r}: chybí {empty} nebo neplatný kód či reakce {DQ_ACTIONS}.")
        if row["action"] == "set_null" and not row["column_name"]:
            raise ValueError(f"Pravidlo {row['rule_id']!r} s reakcí set_null potřebuje column_name.")
        rows.append(row)
    keys = ["rule_id", "target_table"]
    new = pl.from_arrow(pa.Table.from_pylist(rows, schema=DQ_RULE_SCHEMA))
    if new.select(keys).is_duplicated().any():
        raise ValueError("register_dq_rules: pravidlo je v seznamu víckrát pro stejnou tabulku.")
    dt = open_table("meta.dq_rule")
    if dt is not None:
        old = pl.from_arrow(dt.to_pyarrow_table())
        current = old.join(new.select(keys), on=keys, how="semi")
        if set(new.columns) <= set(old.columns) and current.select(new.columns).sort(keys).equals(new.sort(keys)):
            return
        if set(new.columns) <= set(old.columns):
            # MERGE místo přepisu celé tabulky: paralelní Silver notebooky si pravidla navzájem nepřepíší.
            predicate = " AND ".join(f"t.{k} = s.{k}" for k in keys)
            (dt.merge(new.to_arrow(), predicate, source_alias="s", target_alias="t")
               .when_matched_update_all().when_not_matched_insert_all().execute())
            return
        # Jednorázová migrace schématu staršího registru (bez action nebo owner_domain): MERGE nové sloupce nepřidá.
        new = pl.concat([old.join(new.select(keys), on=keys, how="anti"), new], how="diagonal_relaxed")
    write_deltalake(table_uri("meta.dq_rule"), new.sort(keys).to_arrow(), mode="overwrite", schema_mode="overwrite",
                    storage_options=storage_options())


def load_dq_rules(target_table: str) -> dict[str, dict]:
    """Aktivní pravidla z meta.dq_rule pro cílovou tabulku, podle rule_id.

    Starší registr bez sloupce action: reakce se vezme ze severity (warning, quarantine), jako ve standards/silver.md.
    """
    dt = open_table("meta.dq_rule")
    if dt is None:
        return {}
    rules = pl.from_arrow(dt.to_pyarrow_table())
    rules = rules.filter((pl.col("target_table") == target_table) & pl.col("is_active")).to_dicts()
    for rule in rules:
        rule["action"] = rule.get("action") or rule.get("severity")
        if rule["action"] not in DQ_ACTIONS:
            raise ValueError(f"Pravidlo {rule['rule_id']} pro {target_table} má neznámou reakci {rule['action']!r}.")
    return {rule["rule_id"]: rule for rule in rules}


def _text(column: str, dtype: pl.DataType) -> pl.Expr:
    """Hodnota jako text pro meta.dq_issue a karanténu, okamžik v UTC jako ISO 8601."""
    if isinstance(dtype, pl.Datetime) and getattr(dtype, "time_zone", None):
        return pl.col(column).dt.convert_time_zone("UTC").dt.to_string("%Y-%m-%dT%H:%M:%S%.6fZ")
    return pl.col(column).cast(pl.String)


def _issue_rows(found: pl.DataFrame, rule: dict, run_id: str, target_table: str, source_table: str,
                quarantine_table: str, amount: pl.Expr, evaluated_at: datetime) -> pl.DataFrame:
    flag = FLAG_PREFIX + rule["rule_id"]
    return found.filter(pl.col(flag)).select(
        pl.lit(run_id).alias("run_id"),
        pl.lit(rule["rule_id"]).alias("rule_id"),
        pl.lit(target_table).alias("target_table"),
        pl.lit(source_table or None, pl.String).alias("source_table"),
        pl.col("__row_key").alias("row_key"),
        pl.col("__row_version").alias("row_version"),
        pl.col("__source_run_id").alias("source_run_id"),
        pl.lit(rule["action"]).alias("action"),
        pl.when(pl.col("__quarantined")).then(pl.lit(quarantine_table)).alias("quarantine_table"),
        amount.alias("affected_amount"),
        pl.lit(evaluated_at).alias("evaluated_at"),
    )


def _write_dq(results: list[dict], issues: list[pl.DataFrame]) -> None:
    if results:
        append_table("meta.dq_results", pa.Table.from_pylist(results, schema=DQ_RESULTS_SCHEMA))
    issues = [i for i in issues if i.height]
    if issues:
        append_table("meta.dq_issue", pl.concat(issues).to_arrow().cast(DQ_ISSUE_SCHEMA))


def apply_dq(df: pl.DataFrame, target_table: str, run_id: str, row_key: pl.Expr | list[str],
             source_table: str = "", version_column: str = "_ingested_at", amount_column: str = "",
             expressions: bool = True) -> tuple[pl.DataFrame, int]:
    """Vyhodnotí pravidla tabulky z meta.dq_rule a provede jejich reakci (V2 kap. 5).

    Nálezy jsou příznaky __dq_<rule_id>: z výrazu pravidla (expression, nad původními hodnotami, tedy před
    pseudonymizací, governance pravidlo 1) a z kontrol přes víc řádků nebo tabulek, které notebook přidá předem
    (flag_time, flag_bool, flag_duplicate_key, flag_orphan, flag_hist, latest_per_key). expressions=False
    zpracuje jen tyto příznaky, pro druhé volání po pseudonymizaci. Příznak bez aktivního pravidla je chyba.
    Reakce podle DQ_ACTIONS: kód warning a set_null se přidá do _dq_issues (oddělené ;, null = bez nálezu).
    Pravidlo stop s nálezem zapíše výsledky a skončí chybou DQStop, do Silver ani karantény se nic nezapíše.

    Zapíše meta.dq_results (běh × tabulka × pravidlo) a meta.dq_issue (nález na řádku, otázka 14) a vyřazené
    řádky do silver.quarantine_<tabulka> s verzí, během, důvodem a odkazem na zdrojovou dávku (V2 kap. 5.4).
    row_key je identita řádku v meta.dq_issue a v karanténě: sloupce klíče, nebo výraz. meta.* smí obsahovat jen
    povolené technické klíče: místo osobního ID předejte pseudonym, např. pseudonymize("person_sk", ...).
    version_column je verze řádku (výchozí _ingested_at dávky Bronze), amount_column částka pro dopad v Q14.
    Vrátí (řádky pro Silver bez příznaků, počet řádků v karanténě).
    """
    rules = load_dq_rules(target_table)
    if expressions:
        for rule in rules.values():
            if rule.get("expression"):
                df = add_flag(df, rule["rule_id"], pl.sql_expr(rule["expression"]))
    flags = [c for c in df.columns if c.startswith(FLAG_PREFIX)]
    unknown = sorted(c.removeprefix(FLAG_PREFIX) for c in flags if c.removeprefix(FLAG_PREFIX) not in rules)
    if unknown:
        raise ValueError(f"Pravidla {unknown} nejsou aktivní v meta.dq_rule pro {target_table}, viz register_dq_rules.")
    if "_dq_issues" not in df.columns:
        df = df.with_columns(pl.lit(None, pl.String).alias("_dq_issues"))
    if not flags:
        return df, 0
    df = df.with_columns([pl.col(c).fill_null(False) for c in flags])
    applied = {flag: rules[flag.removeprefix(FLAG_PREFIX)] for flag in flags}

    def flagged(action: str) -> list[str]:
        return [flag for flag, rule in applied.items() if rule["action"] == action]

    evaluated_at = datetime.now(timezone.utc)
    quarantine_table = f"silver.quarantine_{target_table.partition('.')[2]}"
    quarantined = pl.any_horizontal(flagged("quarantine")) if flagged("quarantine") else pl.lit(False)
    key = row_key if isinstance(row_key, pl.Expr) else pl.concat_str(
        [pl.col(k).cast(pl.String) for k in row_key], separator="|")
    version = _text(version_column, df.schema[version_column]) if version_column in df.columns else pl.lit(None)
    source_run = pl.col("_run_id") if "_run_id" in df.columns else pl.lit(None, pl.String)
    amount = pl.col(amount_column) if amount_column else pl.lit(None)
    data_columns = [c for c in df.columns if not c.startswith(FLAG_PREFIX)]
    found = df.filter(pl.any_horizontal(flags)).with_columns(
        key.cast(pl.String).alias("__row_key"), version.cast(pl.String).alias("__row_version"),
        source_run.cast(pl.String).alias("__source_run_id"), quarantined.alias("__quarantined"))

    results = [{"run_id": run_id, "rule_id": rule["rule_id"], "target_table": target_table, "action": rule["action"],
                "rows_checked": df.height, "rows_failed": int(df[flag].sum()), "evaluated_at": evaluated_at}
               for flag, rule in applied.items()]
    issues = [_issue_rows(found, rule, run_id, target_table, source_table, quarantine_table,
                          amount.cast(pl.Decimal(18, 2)), evaluated_at) for rule in applied.values()]
    stopped = sorted(applied[flag]["rule_id"] for flag in flagged("stop") if df[flag].any())
    _write_dq(results, issues)
    if stopped:
        raise DQStop(f"Pravidla {stopped} zastavila zápis {target_table}, viz meta.dq_results.")

    removed = found.filter(pl.col("__quarantined"))
    if removed.height:
        codes = [pl.when(pl.col(flag)).then(pl.lit(applied[flag]["rule_id"])) for flag in flagged("quarantine")]
        reasons = [pl.when(pl.col(flag)).then(pl.lit(applied[flag]["description"])) for flag in flagged("quarantine")]
        append_table(quarantine_table, removed.select(
            pl.col("__row_key").alias("row_key"),
            pl.col("__row_version").alias("row_version"),
            pl.concat_str(codes, separator=";", ignore_nulls=True).alias("rule_id"),
            pl.lit(run_id).alias("run_id"),
            pl.concat_str(reasons, separator="; ", ignore_nulls=True).alias("reason"),
            pl.lit(source_table or None, pl.String).alias("source_table"),
            pl.col("__source_run_id").alias("source_run_id"),
            pl.struct(data_columns).struct.json_encode().alias("row_content"),
            pl.lit(evaluated_at).alias("quarantined_at"),
        ).to_arrow())

    for flag in flagged("set_null"):
        column = applied[flag]["column_name"]
        df = df.with_columns(pl.when(pl.col(flag)).then(None).otherwise(pl.col(column)).alias(column))
    codes = [pl.when(pl.col(flag)).then(pl.lit(applied[flag]["rule_id"])) for flag in flagged("warning") + flagged("set_null")]
    issues_text = pl.concat_str([pl.col("_dq_issues"), *codes], separator=";", ignore_nulls=True)
    df = df.with_columns(pl.when(issues_text == "").then(None).otherwise(issues_text).alias("_dq_issues"))
    clean = df.filter(~quarantined)
    return clean.drop(flags), df.height - clean.height


def check_volume(df: pl.DataFrame, target_table: str, run_id: str, expected_min: int,
                 expected_max: int | None = None, rule_id: str = "volume_anomaly") -> None:
    """Objem dávky (V2 kap. 5.2): počet řádků k zápisu mimo [expected_min, expected_max] je nález rule_id.

    Práh musí vycházet z očekávané dávky (počet ve zdroji, předchozí běh). Pravidlo musí být v meta.dq_rule,
    s reakcí stop zapíše výsledek a skončí chybou DQStop, takže se tabulka nezapíše a běh skončí FAILED.
    """
    rule = load_dq_rules(target_table).get(rule_id)
    if rule is None:
        raise ValueError(f"Pravidlo {rule_id} není aktivní v meta.dq_rule pro {target_table}, viz register_dq_rules.")
    failed = df.height < expected_min or (expected_max is not None and df.height > expected_max)
    evaluated_at = datetime.now(timezone.utc)
    result = {"run_id": run_id, "rule_id": rule_id, "target_table": target_table, "action": rule["action"],
              "rows_checked": df.height, "rows_failed": df.height if failed else 0, "evaluated_at": evaluated_at}
    issue = pl.DataFrame([{**{f.name: None for f in DQ_ISSUE_SCHEMA}, "run_id": run_id, "rule_id": rule_id,
                           "target_table": target_table, "action": rule["action"], "evaluated_at": evaluated_at}])
    _write_dq([result], [issue] if failed else [])
    if failed and rule["action"] == "stop":
        raise DQStop(f"Pravidlo {rule_id} zastavilo zápis {target_table}: {df.height} řádků mimo očekávaný rozsah.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ### Silver: zápis a watermark

# CELL ********************

def write_silver(df: pl.DataFrame, target_table: str, keys: list[str] | None = None, overwrite: bool = False,
                 version_column: str = "") -> int:
    """Zápis do Silver. S keys MERGE podle klíče tabulky, s overwrite=True nebo bez keys náhrada celé tabulky.

    Klíč musí být vyplněný a unikátní (V2 kap. 4.3 a 5.1), jinak zápis skončí chybou: deduplikaci dělá
    latest_per_key, chybějící klíč patří do karantény. Příznaky __dq_ zpracuje předem apply_dq.
    MERGE přepíše existující řádek jen novější verzí: podle version_column a pak _ingested_at, takže pozdě
    načtená starší verze novější nepřepíše. Náhrada celé tabulky (overwrite) je pro tabulky z Fabric SQL,
    které se sestaví celé znovu z Bronze, a pro tabulky _hist z build_hist.
    Opakované spuštění se stejnými vstupy dá stejný výsledek. Vrátí počet zapsaných řádků.
    """
    if not target_table.startswith("silver."):
        raise ValueError("write_silver zapisuje jen do schématu silver.")
    internal = [c for c in df.columns if c.startswith("__")]
    if internal:
        raise ValueError(f"Sloupce {internal} do Silver nepatří, příznaky DQ zpracujte přes apply_dq.")
    if keys:
        incomplete = df.filter(pl.any_horizontal([pl.col(k).is_null() for k in keys])).height
        duplicated = int(df.select(keys).is_duplicated().sum())
        if incomplete or duplicated:
            raise ValueError(f"{target_table}: {incomplete} řádků bez klíče a {duplicated} s opakovaným klíčem "
                             f"{keys}. Použijte pravidlo pk_missing a latest_per_key.")
    data = df.to_arrow()
    existing = open_table(target_table)
    if keys and not overwrite and existing is not None:
        predicate = " AND ".join(f"t.{k} = s.{k}" for k in keys)
        newer = None
        if "_ingested_at" in df.columns:
            newer = "s._ingested_at >= t._ingested_at"
            if version_column:
                v = version_column
                newer = (f"(s.{v} > t.{v}) OR (t.{v} IS NULL AND s.{v} IS NOT NULL) OR "
                         f"((s.{v} = t.{v} OR (s.{v} IS NULL AND t.{v} IS NULL)) AND {newer})")
        (existing.merge(data, predicate, source_alias="s", target_alias="t")
            .when_matched_update_all(predicate=newer).when_not_matched_insert_all().execute())
    else:
        write_deltalake(table_uri(target_table), data, mode="overwrite", schema_mode="overwrite",
                        storage_options=storage_options())
    return df.height


WATERMARK_SCHEMA = pa.schema([
    ("target_table", pa.string()),
    ("watermark", pa.timestamp("us", tz="UTC")),
    ("run_id", pa.string()),
    ("updated_at", pa.timestamp("us", tz="UTC")),
])


def get_watermark(target_table: str) -> datetime | None:
    """Poslední zpracované _ingested_at pro cílovou tabulku z meta.watermarks, nebo None (první běh)."""
    dt = open_table("meta.watermarks")
    if dt is None:
        return None
    values = dt.to_pyarrow_dataset().to_table(columns=["watermark"], filter=ds.field("target_table") == target_table)
    return pc.max(values.column(0)).as_py()


def set_watermark(target_table: str, watermark: datetime | None, run_id: str) -> None:
    """Zapíše nový watermark po úspěšném zápisu do Silver. Bez nových řádků (None) nic nezapíše."""
    if watermark is None:
        return
    row = {"target_table": target_table, "watermark": watermark, "run_id": run_id,
           "updated_at": datetime.now(timezone.utc)}
    append_table("meta.watermarks", pa.Table.from_pylist([row], schema=WATERMARK_SCHEMA))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ## Export
#
# Volající notebook si funkce převezme jedním řádkem `common = globals()["common"]`.

# CELL ********************

common = SimpleNamespace(
    # společné
    use_lakehouse=use_lakehouse, lakehouse_path=lakehouse_path, storage_options=storage_options,
    table_uri=table_uri, open_table=open_table, column_names=column_names, append_table=append_table,
    start_run=start_run, log_run=log_run, count_status=count_status, safe_error=safe_error, print_error=print_error,
    # Bronze
    save_file=save_file, read_file=read_file, download=download, fetch_raw=fetch_raw,
    csv_to_table=csv_to_table, json_to_table=json_to_table, columns_to_rows=columns_to_rows,
    bronze_columns=bronze_columns, count_run_rows=count_run_rows, find_column=find_column, run_max=run_max,
    write_bronze=write_bronze,
    # Bronze ingest a SQL
    ingest_table=ingest_table, ingest_files=ingest_files, ingest_api=ingest_api, ingest_sql=ingest_sql, finish=finish,
    sql_connection=sql_connection, read_sql=read_sql, time_filter=time_filter, check_time_column=check_time_column,
    # Silver: čtení a časy
    DQStop=DQStop, ingested_at_utc=ingested_at_utc, check_bronze_runs=check_bronze_runs,
    input_run_ids=input_run_ids, read_bronze=read_bronze, source_timezone=source_timezone,
    local_time=local_time, to_utc=to_utc, keep_raw=keep_raw, flag_time=flag_time, local_date_hour=local_date_hour,
    clean_text=clean_text, to_bool=to_bool, flag_bool=flag_bool,
    # Silver: klíče a pseudonymizace
    key_part=key_part, key_message=key_message, hmac_key=hmac_key, pseudonymize=pseudonymize,
    surrogate_key=surrogate_key, business_columns=business_columns, row_hash=row_hash,
    # Silver: deduplikace, SCD2, DQ a zápis
    latest_per_key=latest_per_key, build_hist=build_hist, add_flag=add_flag, flag_hist=flag_hist,
    flag_duplicate_key=flag_duplicate_key, flag_orphan=flag_orphan, register_dq_rules=register_dq_rules,
    load_dq_rules=load_dq_rules, apply_dq=apply_dq, check_volume=check_volume, write_silver=write_silver,
    get_watermark=get_watermark, set_watermark=set_watermark,
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
