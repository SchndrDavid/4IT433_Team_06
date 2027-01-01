# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "jupyter",
# META     "jupyter_kernel_name": "python3.12"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "37d2ab88-f02c-4e21-84a3-019961a3b0c4",
# META       "default_lakehouse_name": "lh_team_06",
# META       "default_lakehouse_workspace_id": "0c5245c3-d2f1-4431-a687-63f45cb1b5fc",
# META       "known_lakehouses": [
# META         {
# META           "id": "37d2ab88-f02c-4e21-84a3-019961a3b0c4"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # nb_silver_ticket_sale
#
# Prodeje jízdenek z `bronze.ticket_sale` (standard Silver, kap. 4.3, 4.4 a 11.4). Vzniknou dvě tabulky:
#
# - `silver.ticket_sale`: jeden řádek na `ticket_sale_id`. Stejný prodej bývá v Bronze víckrát, buď jako úplná kopie, nebo
#   znovu zapsaný s novým `ticket_sale_sk` a časy `created_at` a `updated_at`. Zůstane verze s nejnovějším `updated_at`, při shodě
#   s nejnovějším načtením. První pozorovaný čas zápisu je zvlášť ve `first_created_at`, počítá se z něj `record_delay_minutes`.
# - `silver.ticket_sale_status_observation`: jeden stav na prodej a dávku (`batch_id` = `_run_id` z Bronze). Aktuální stav prodeje
#   má `is_latest = true`. Stav v `silver.ticket_sale` podle standardu není, připojuje se odtud.
#
# Postup: čištění textu a převod typů, převod času ze zóny v `meta.sources` do UTC, kódy z `silver.ref_*`, linka ze
# `silver.ref_line`, pravidla DQ, deduplikace a zápis. Testovací prodeje (`TS_TEST_`) a řádky bez času prodeje jdou do
# `silver.quarantine_ticket_sale`. Pravidlo `sale_price_unusual` se zatím nevyhodnocuje, chybí k němu potvrzený rozsah cen.
#
# Zóna Azure SQL není ověřená: původní časy jsou v `*_raw` a `_tz_verified` je `false` (kap. 3.2).
#
# Obě tabulky se sestaví celé znovu ze všech dávek Bronze, protože `first_created_at` potřebuje i nejstarší dávku. Opakované
# spuštění dá stejný výsledek. Nejdřív musí proběhnout `nb_silver_ciselniky`.

# PARAMETERS CELL ********************

lakehouse = "lh_team_06"  # lakehouse týmu
run_id = ""  # @pipeline().RunId, při ručním spuštění prázdné = nové uuid4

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

import polars as pl

common = globals()["common"]  # funkce z nb_common (%run výše), přes globals() kvůli lintu (ruff F821)

SOURCE, SOURCE_TABLE = "azure_sql", "bronze.ticket_sale"
SALE, STATUS = "silver.ticket_sale", "silver.ticket_sale_status_observation"
TEST_ID = "UPPER(TRIM(ticket_sale_id)) LIKE 'TS_TEST_%' OR UPPER(TRIM(ticket_sale_id)) LIKE 'TM_TEST_%'"
EMPTY_ID = "ticket_sale_id IS NULL OR TRIM(ticket_sale_id) = ''"


def rule(target: str, rule_id: str, description: str, severity: str, action: str, domain: str = "SG",
         column: str | None = None, expression: str | None = None) -> dict:
    return {"rule_id": rule_id, "target_table": target, "column_name": column, "description": description,
            "severity": severity, "action": action, "owner_domain": domain, "expression": expression}


def shared_rules(target: str) -> list[dict]:
    return [
        rule(target, "pk_missing", "Klíč tabulky je NULL nebo prázdný.", "quarantine", "quarantine", "SG",
             "ticket_sale_id", EMPTY_ID),
        rule(target, "dup_tiebreak", "Mezi rozdílnými řádky se stejným klíčem rozhodlo pomocné kritérium.",
             "warning", "warning"),
        rule(target, "ref_unknown", "Hodnota není v příslušném číselníku silver.ref_*.", "warning", "warning"),
        rule(target, "volume_anomaly", "Počet řádků dávky je mimo očekávaný rozsah.", "block", "stop"),
    ]


# Stejné znění jako v nb_dq_register, tady jen pravidla, která tento notebook vyhodnocuje.
RULES = [
    *shared_rules(SALE),
    rule(SALE, "required_null", "Povinný sloupec podle katalogu je NULL.", "quarantine", "quarantine"),
    rule(SALE, "type_cast_failed", "Povinnou hodnotu nelze převést na cílový typ.", "quarantine", "quarantine"),
    rule(SALE, "type_cast_optional", "Nepovinnou hodnotu nelze převést na cílový typ.", "warning", "warning"),
    rule(SALE, "orphan_fk", "Cizí klíč odkazuje na neexistující nadřazený záznam.", "warning", "warning"),
    rule(SALE, "future_timestamp", "Okamžik události je pozdější než _ingested_at dávky.", "warning", "warning"),
    rule(SALE, "dst_nonexistent_hour", "Místní čas spadá do neexistující hodiny při změně času.", "warning", "warning"),
    rule(SALE, "dst_repeated_hour", "Místní čas spadá do opakované hodiny při změně času.", "warning", "warning"),
    rule(SALE, "test_record", "Testovací záznam (TS_TEST_ nebo TM_TEST_).", "quarantine", "quarantine", "S2",
         "ticket_sale_id", TEST_ID),
    rule(SALE, "validity_minutes_invalid", "validity_minutes chybí nebo je <= 0.", "warning", "warning", "S2",
         "validity_minutes"),
    rule(SALE, "record_delay_negative", "První pozorované created_at je dřív než čas prodeje.", "warning", "warning",
         "S2", "created_at"),
    rule(SALE, "record_delay_extreme", "Zpoždění záznamu je delší než 30 dní (k ověření).", "warning", "warning", "S2",
         "created_at"),
    *shared_rules(STATUS),
    rule(STATUS, "status_observation_duplicate", "Pro jeden prodej a dávku existuje víc stavů.", "block", "stop", "S2",
         "transaction_status"),
    rule(STATUS, "status_regression", "Stav v pozdější dávce se vrací z konečného stavu na úspěšný.", "warning",
         "warning", "S2", "transaction_status"),
]

TIMES = ["sale_timestamp", "created_at", "updated_at"]
NUMBERS = {"validity_minutes": pl.Int32, "price_amount": pl.Decimal(18, 2), "net_revenue_amount": pl.Decimal(18, 2)}
CODES = {"channel": "silver.ref_sales_channel", "ticket_type": "silver.ref_ticket_type",
         "payment_method": "silver.ref_payment_method"}


def read_silver(table: str, columns: list[str]) -> pl.DataFrame:
    return pl.scan_delta(common.table_uri(table), storage_options=common.storage_options()).select(columns).collect()


def map_code(df: pl.DataFrame, column: str, ref_table: str) -> pl.DataFrame:
    """Hodnota ze zdroje -> kód číselníku podle source_values. Původní zůstane v <sloupec>_raw, neznámá dá NULL."""
    ref = read_silver(ref_table, ["code", "source_values"])
    mapping = {value.upper(): code for code, values in ref.iter_rows() for value in values.split(";")}
    code = pl.col(column).str.to_uppercase().replace_strict(mapping, default=None, return_dtype=pl.String)
    df = df.with_columns(pl.col(column).alias(f"{column}_raw"), code.alias(column))
    return common.add_flag(df, "ref_unknown", pl.col(f"{column}_raw").is_not_null() & pl.col(column).is_null())


def add_line(df: pl.DataFrame) -> pl.DataFrame:
    """Linka bez úvodních nul. Druh dopravy v prodejích chybí, doplní se jen při jediné shodě čísla (V2 kap. 9.4)."""
    lines = read_silver("silver.ref_line", ["line_code", "transport_mode"]).filter(pl.len().over("line_code") == 1)
    df = df.with_columns(pl.col("line_id").str.replace(r"^0+([0-9]+)$", "${1}").alias("line_code"))
    df = df.join(lines, on="line_code", how="left")
    return common.add_flag(df, "orphan_fk", pl.col("line_code").is_not_null() & pl.col("transport_mode").is_null())


def deduplicate(df: pl.DataFrame, keys: list[str], **options) -> pl.DataFrame:
    """latest_per_key jen nad klíči, které se opakují. Ostatní řádky hash obsahu nepotřebují (šetření kapacity)."""
    repeated = pl.len().over(keys) > 1
    return pl.concat([df.filter(~repeated), common.latest_per_key(df.filter(repeated), keys, **options)],
                     how="diagonal_relaxed")


def findings(df: pl.DataFrame, target: str) -> None:
    """Vypíše počty nálezů podle pravidel, jen kódy a počty."""
    flags = [c for c in df.columns if c.startswith("__dq_")]
    counts = df.select([pl.col(c).fill_null(False).sum() for c in flags]).row(0, named=True) if flags else {}
    found = {c.removeprefix("__dq_"): n for c, n in counts.items() if n}
    print(f"   {target}: nálezy {found or 'žádné'}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

def prepare(df: pl.DataFrame) -> pl.DataFrame:
    """Čištění, typy, čas a kódy. Řádky zůstávají všechny, nálezy jsou zatím jen příznaky."""
    df = df.with_columns([common.clean_text(c) for c, t in df.schema.items() if t == pl.String and not c.startswith("_")])
    df = common.add_flag(df, "required_null", pl.col("sale_timestamp").is_null())
    for column, dtype in NUMBERS.items():
        value = pl.col(column).cast(dtype, strict=False)
        df = common.add_flag(df, "type_cast_optional", pl.col(column).is_not_null() & value.is_null())
        df = df.with_columns(value.alias(column))
    df = common.add_flag(df, "validity_minutes_invalid", pl.col("validity_minutes").fill_null(0) <= 0)

    tz, tz_verified = common.source_timezone(SOURCE)
    for column in TIMES:
        df = common.flag_time(df, column, tz, "type_cast_failed" if column == "sale_timestamp" else "type_cast_optional")
    df = df.with_columns([common.keep_raw(c, df.schema[c]) for c in TIMES])
    df = df.with_columns([common.to_utc(c, tz, df.schema[c]) for c in TIMES]).rename({"sale_timestamp": "sale_at"})
    df = df.with_columns(*common.local_date_hour("sale_at"), pl.lit(tz_verified).alias("_tz_verified"))
    df = common.add_flag(df, "future_timestamp", pl.col("sale_at") > pl.col("_ingested_at"))

    for column, ref_table in CODES.items():
        df = map_code(df, column, ref_table)
    df = add_line(df)
    has_stop = pl.col("stop_id").is_not_null()
    return df.with_columns(  # složený klíč do silver.map_internal_stop_to_pid_node (V2 kap. 9.2)
        pl.when(has_stop).then(pl.lit("stop_id")).alias("stop_key_type"),
        pl.col("stop_id").alias("stop_key"),
        pl.when(has_stop).then(pl.lit("bez_upresneni")).alias("stop_context"))


def build_sale(df: pl.DataFrame, log: dict) -> None:
    """Jeden řádek na prodej. Stav se sem nepřenáší, je v tabulce pozorování."""
    df = df.with_columns(pl.col("created_at").min().over("ticket_sale_id").alias("first_created_at"))
    keep = ["ticket_sale_id", "ticket_sale_sk", "sale_at", "sale_local_date", "sale_local_hour", "channel", "ticket_type",
            "passenger_category", "validity_minutes", "price_amount", "net_revenue_amount", "currency", "payment_method",
            "device_id", "line_code", "transport_mode", "stop_key_type", "stop_key", "stop_context", "first_created_at",
            "updated_at", "channel_raw", "ticket_type_raw", "payment_method_raw", "sale_timestamp_raw", "created_at_raw",
            "updated_at_raw", "_tz_verified", "_dq_issues", "_source", "_run_id", "_ingested_at"]
    df = deduplicate(df.select(keep), ["ticket_sale_id"], version_column="updated_at")
    delay = (pl.col("first_created_at") - pl.col("sale_at")).dt.total_minutes()
    df = common.add_flag(df, "record_delay_negative", pl.col("first_created_at") < pl.col("sale_at"))
    df = common.add_flag(df, "record_delay_extreme", delay > 30 * 24 * 60)
    df = df.with_columns(pl.when(pl.col("first_created_at") >= pl.col("sale_at")).then(delay).alias("record_delay_minutes"))
    findings(df, SALE)
    df, _ = common.apply_dq(df, SALE, log["run_id"], ["ticket_sale_id"], SOURCE_TABLE, amount_column="price_amount",
                            expressions=False)
    log["rows_written"] = common.write_silver(df, SALE, keys=["ticket_sale_id"], overwrite=True)
    log["status"] = "SUCCESS"


def build_status(df: pl.DataFrame, log: dict) -> None:
    """Jeden stav na prodej a dávku, poslední pozorovaný stav prodeje má is_latest."""
    keys = ["ticket_sale_id", "batch_id"]
    df = df.select("ticket_sale_id", pl.col("_run_id").alias("batch_id"), "transaction_status",
                   pl.col("_ingested_at").alias("observed_at"), "updated_at", "updated_at_raw", "_tz_verified", "_source",
                   "_run_id", "_ingested_at")
    df = map_code(df, "transaction_status", "silver.ref_sale_status")
    order = read_silver("silver.ref_sale_status", ["code", "sort_order"]).sort("sort_order")["code"].to_list()
    expected = df.select(keys).n_unique()
    df = deduplicate(df, keys, version_column="updated_at", status_column="transaction_status", status_order=order)
    df = common.flag_duplicate_key(df, keys, rule_id="status_observation_duplicate")
    df = df.sort("ticket_sale_id", "updated_at", "observed_at", "batch_id", nulls_last=False)
    previous = pl.col("transaction_status").shift(1).over("ticket_sale_id")
    df = common.add_flag(df, "status_regression", previous.is_in(["CANCELLED", "REFUNDED"])
                         & (pl.col("transaction_status") == "SUCCESS"))
    df = df.with_columns(pl.col("ticket_sale_id").shift(-1).ne_missing(pl.col("ticket_sale_id")).alias("is_latest"))
    findings(df, STATUS)
    common.check_volume(df, STATUS, log["run_id"], expected_min=expected, expected_max=expected)
    df, _ = common.apply_dq(df, STATUS, log["run_id"], keys, SOURCE_TABLE, expressions=False)
    log["rows_written"] = common.write_silver(df, STATUS, keys=keys, overwrite=True)
    log["status"] = "SUCCESS"
    current = df.filter("is_latest").group_by("transaction_status").len().sort("len", descending=True)
    print(f"   aktuální stavy prodejů: {dict(current.iter_rows())}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

common.use_lakehouse(lakehouse)
run_id, started_at, _ = common.start_run(run_id)
logs = {target: {"run_id": run_id, "source_id": SOURCE_TABLE, "target_table": target, "started_at": started_at,
                 "status": "FAILED"} for target in (SALE, STATUS)}
current_table = SALE
try:
    common.register_dq_rules(RULES)
    sales = common.read_bronze(SOURCE_TABLE)  # ověří i dokončení běhů Bronze v meta.run_log
    for log in logs.values():
        log["rows_source"], log["input_run_ids"] = sales.height, common.input_run_ids(sales)
    sales = prepare(sales)
    findings(sales, f"{SOURCE_TABLE} před deduplikací")
    row_key = pl.coalesce("ticket_sale_id", pl.format("missing:{}", pl.col("ticket_sale_sk")))
    sales, quarantined = common.apply_dq(sales, SALE, run_id, row_key, SOURCE_TABLE, amount_column="price_amount")
    unique_sales = sales["ticket_sale_id"].n_unique()
    # Po karanténě musí zůstat většina dávky a deduplikace nesmí ztratit žádný prodej.
    common.check_volume(sales, SALE, run_id, expected_min=int(0.99 * logs[SALE]["rows_source"]))
    build_sale(sales, logs[SALE])
    if logs[SALE]["rows_written"] != unique_sales:
        raise ValueError("Počet prodejů v Silver neodpovídá počtu různých ticket_sale_id v Bronze.")
    current_table = STATUS
    build_status(sales, logs[STATUS])
    for target, log in logs.items():
        print(f"SUCCESS | {target:40} | z Bronze: {log['rows_source']} | zapsáno: {log['rows_written']}")
    print(f"   karanténa: {quarantined} řádků | sloučené opakované řádky: {sales.height - unique_sales}")
except Exception as e:
    failed = logs[current_table]
    failed["status"], failed["error_message"] = "FAILED", common.safe_error(e)
    common.print_error(e, current_table)
    raise RuntimeError(common.safe_error(e)) from None
finally:
    for log in logs.values():
        common.log_run(**log)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

