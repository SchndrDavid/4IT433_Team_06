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

# # nb_silver_ciselniky
#
# Šestnáct core číselníků `silver.ref_*` (standard Silver, kap. 4.5 a 10) z Bronze.
#
# - Kódy a popisy jsou v kódu níže (`REFS`). Zdrojové varianty zápisu (`card`, `Karta`) se převedou na jeden kód.
#   Porovnává se text bez okrajových mezer a bez ohledu na velikost písmen, výjimky jsou v `aliases`.
# - `source_values` jsou hodnoty ze zdroje, které patří ke kódu, oddělené středníkem. Ostatní Silver notebooky podle nich
#   převádějí: rozdělí sloupec podle středníku, rozbalí na řádky a připojí přes oříznutou zdrojovou hodnotu.
# - Hodnota, která v číselníku není, se vypíše. V cílové tabulce je pak `NULL` a pravidlo `ref_unknown`.
# - `silver.ref_line` má klíč `line_code` + `transport_mode`, číslo linky je bez úvodních nul (kap. 9.4).
#
# Každý běh sestaví číselníky celé znovu, opakované spuštění dá stejný výsledek. Spouští se před ostatními Silver notebooky.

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

# Číselník -> zdroje (první je hlavní), kódy v pořadí [(kód, popis, skupina)] a výjimky {hodnota velkými písmeny: kód}.
REFS = {
    "silver.ref_payment_method": {
        "sources": [("bronze.platba", "payment_method"), ("bronze.ticket_sale", "payment_method")],
        "codes": [
            ("CARD", "Platební karta", "bezhotovostní"),
            ("CASH", "Hotovost", "hotovost"),
            ("BANK_TRANSFER", "Bankovní převod", "bezhotovostní"),
            ("MOBILE_WALLET", "Mobilní peněženka", "bezhotovostní"),
            ("MOBILE_BILLING", "Platba přes účet mobilního operátora", "bezhotovostní"),
        ],
        # Mobil: v TICKET_SALE jen na prodejních místech, kde se MOBILE_BILLING (jen SMS) nevyskytuje.
        "aliases": {"KARTA": "CARD", "HOTOVOST": "CASH", "MOBIL": "MOBILE_WALLET"},
    },
    "silver.ref_payment_channel": {
        "sources": [("bronze.platba", "payment_channel")],
        "codes": [
            ("ON_SITE", "Na místě při kontrole", None),
            ("ONLINE", "Online platba", None),
            ("BANK_TRANSFER", "Bankovní převod", None),
            ("CASH_DESK", "Pokladna", None),
        ],
    },
    "silver.ref_payment_status": {
        "sources": [("bronze.platba", "payment_status")],
        "codes": [
            ("SUCCESS", "Úspěšná úhrada", "úspěšná"),
            ("FAILED", "Neúspěšný pokus o úhradu", "neúspěšná"),
        ],
    },
    "silver.ref_receivable_status": {
        "sources": [("bronze.pohledavka", "status")],
        "codes": [
            ("OPEN", "Otevřená", "otevřená"),
            ("PARTIALLY_PAID", "Částečně uhrazená", "otevřená"),
            ("OVERDUE", "Po splatnosti", "otevřená"),
            ("COLLECTION", "Ve vymáhání", "otevřená"),
            ("PAID", "Uhrazená", "uhrazená"),
            ("CANCELLED", "Zrušená", "zrušená"),
        ],
    },
    "silver.ref_refund_status": {
        "sources": [("bronze.refund", "refund_status")],
        "codes": [
            ("REQUESTED", "Požadovaná vratka", "probíhající"),
            ("PROCESSING", "Vratka se zpracovává", "probíhající"),
            ("COMPLETED", "Dokončená vratka", "dokončená"),
            ("FAILED", "Neúspěšná vratka", "neúspěšná"),
        ],
    },
    "silver.ref_claim_reason": {
        "sources": [("bronze.claim_reklamace_pokuty", "claim_reason")],
        "codes": [
            ("VALID_TICKET", "Cestující měl platnou jízdenku", None),
            ("VALID_SEASON_TICKET", "Cestující měl platný předplatní kupon", None),
            ("TICKET_VALIDATION_DISPUTE", "Spor o označení nebo aktivaci jízdenky", None),
            ("WRONG_SURCHARGE", "Chybná výše přirážky", None),
            ("PAYMENT_ALREADY_MADE", "Přirážka už byla zaplacená", None),
            ("IDENTITY_ERROR", "Chyba v totožnosti cestujícího", None),
            ("TECHNICAL_ISSUE", "Technický problém", None),
            ("OTHER", "Jiný důvod", None),
        ],
    },
    "silver.ref_claim_resolution": {
        "sources": [("bronze.claim_reklamace_pokuty", "resolution")],
        "codes": [
            ("ACCEPTED", "Plně uznaná", "plné uznání"),
            ("PARTIALLY_ACCEPTED", "Částečně uznaná", "částečné uznání"),
            ("REJECTED", "Zamítnutá", "ostatní"),
            ("WITHDRAWN", "Vzatá zpět", "ostatní"),
        ],
    },
    "silver.ref_claim_status": {
        "sources": [("bronze.claim_reklamace_pokuty", "claim_status")],
        "codes": [
            ("OPEN", "Podaná", "probíhající"),
            ("IN_REVIEW", "V posuzování", "probíhající"),
            ("RESOLVED", "Vyřízená", "ukončená"),
            ("CANCELLED", "Zrušená", "ukončená"),
        ],
    },
    "silver.ref_collection_action_type": {
        "sources": [("bronze.collection_vymahani", "action_type")],
        "codes": [  # pořadí = pořadí kroků vymáhání
            ("REMINDER", "Upomínka", None),
            ("LEGAL_HANDOVER", "Předání právníkovi", None),
            ("COURT_PROCEEDING", "Soudní řízení", None),
            ("ENFORCEMENT", "Exekuce", None),
        ],
    },
    "silver.ref_collection_action_status": {
        "sources": [("bronze.collection_vymahani", "status")],
        "codes": [
            ("OPEN", "Probíhající krok", None),
            ("COMPLETED", "Dokončený krok", None),
        ],
    },
    "silver.ref_sale_status": {
        "sources": [("bronze.ticket_sale", "transaction_status")],
        "codes": [  # pořadí = pořadí stavů pro deduplikaci prodejů
            ("SUCCESS", "Úspěšný prodej", "úspěšný"),
            ("CANCELLED", "Stornovaný prodej", "storno"),
            ("REFUNDED", "Vrácený prodej", "vrácení"),
        ],
    },
    "silver.ref_sales_channel": {
        "sources": [("bronze.ticket_sale", "channel")],
        "codes": [
            ("MOBILE_APP", "Mobilní aplikace", None),
            ("SMS", "SMS jízdenka", None),
            ("TICKET_MACHINE", "Jízdenkový automat", None),
            ("VEHICLE_TERMINAL", "Terminál ve vozidle", None),
            ("SALES_POINT", "Prodejní místo", None),
        ],
    },
    "silver.ref_ticket_type": {
        "sources": [("bronze.ticket_sale", "ticket_type")],
        "codes": [
            ("30_MIN", "Jízdenka na 30 minut", None),
            ("90_MIN", "Jízdenka na 90 minut", None),
            ("24_HOUR", "Jízdenka na 24 hodin", None),
            ("72_HOUR", "Jízdenka na 72 hodin", None),
        ],
        # Doložené v datech: každý typ má v TICKET_SALE jedinou hodnotu VALIDITY_MINUTES.
        "attribute": ("validity_minutes", {"30_MIN": 30, "90_MIN": 90, "24_HOUR": 1440, "72_HOUR": 4320}),
    },
    "silver.ref_app_event_type": {
        "sources": [("bronze.app_event", "event_name")],
        "codes": [
            ("VIEW_PRICES", "Zobrazení ceníku", "ostatní"),
            ("VIEW_OFFER", "Zobrazení nabídky", "ostatní"),
            ("TICKET_SELECTED", "Výběr jízdenky", "nákup"),
            ("PAYMENT_STARTED", "Zahájení platby", "nákup"),
            ("PAYMENT_FAILED", "Neúspěšná platba", "nákup"),
            ("PURCHASE_COMPLETED", "Dokončení nákupu", "nákup"),
            ("TICKET_ACTIVATED", "Aktivace jízdenky", "aktivace"),
            ("REFUND_REQUESTED", "Žádost o vrácení peněz", "ostatní"),
            ("SEARCH_CONNECTION", "Vyhledání spojení", "ostatní"),
            ("VIEW_DEPARTURES", "Zobrazení odjezdů", "ostatní"),
            ("VIEW_DISRUPTIONS", "Zobrazení mimořádností", "ostatní"),
            ("VIEW_APP_UPDATE", "Zobrazení aktualizace aplikace", "ostatní"),
            ("APP_CRASH", "Pád aplikace", "ostatní"),
        ],
    },
    "silver.ref_transport_mode": {
        "sources": [("bronze.prepravni_kontrola", "transport_mode"), ("bronze.podnet_cestujiciho", "transport_mode"),
                    ("bronze.gtfs_routes", "route_type")],
        "codes": [
            ("METRO", "Metro", None),
            ("TRAM", "Tramvaj", None),
            ("BUS", "Autobus", None),
            ("TROLLEYBUS", "Trolejbus", None),
            ("TRAIN", "Vlak", None),
            ("FUNICULAR", "Lanová dráha", None),
            ("FERRY", "Přívoz", None),
        ],
        "aliases": {"TRAMVAJ": "TRAM", "AUTOBUS": "BUS", "TROLEJBUS": "TROLLEYBUS", "0": "TRAM", "1": "METRO",
                    "2": "TRAIN", "3": "BUS", "4": "FERRY", "7": "FUNICULAR", "11": "TROLLEYBUS"},
        "attribute": ("gtfs_route_type", {"TRAM": 0, "METRO": 1, "TRAIN": 2, "BUS": 3, "FERRY": 4, "FUNICULAR": 7,
                                          "TROLLEYBUS": 11}),
    },
}
TECHNICAL = ["_source", "_run_id", "_ingested_at"]


def rules(target: str, key: str) -> list[dict]:
    """Pravidla číselníku podle registru (V2 kap. 11.2), stejné znění jako v nb_dq_register."""
    shared = {"target_table": target, "owner_domain": "SG"}
    return [shared | rule for rule in (
        {"rule_id": "pk_missing", "column_name": key, "description": "Kód číselníku je NULL nebo prázdný.",
         "severity": "quarantine", "action": "quarantine"},
        {"rule_id": "ref_code_duplicate", "column_name": key, "description": "Kód číselníku není unikátní.",
         "severity": "block", "action": "stop"},
        {"rule_id": "ref_description_missing", "column_name": "description",
         "description": "Kód číselníku nemá popis.", "severity": "warning", "action": "warning"},
    )]


def read_values(table: str, columns: dict[str, pl.Expr]) -> pl.DataFrame:
    """Různé hodnoty sloupců a jejich počty (n) po dávkách Bronze. Čte jen potřebné sloupce, ne celou tabulku."""
    lf = pl.scan_delta(common.table_uri(table), storage_options=common.storage_options())
    dtype = lf.collect_schema()["_ingested_at"]
    lf = lf.with_columns(common.ingested_at_utc(dtype=dtype))
    values = [expr.cast(pl.String).str.strip_chars().replace("", None).alias(name) for name, expr in columns.items()]
    df = lf.select(*values, *TECHNICAL).group_by([*columns, *TECHNICAL]).agg(pl.len().alias("n")).collect()
    common.check_bronze_runs(table, df["_run_id"].drop_nulls().unique().to_list())
    return df


def to_code(column: str, ref: dict) -> pl.Expr:
    """Hodnota ze zdroje -> kód číselníku, neznámá -> NULL."""
    mapping = {code: code for code, *_ in ref["codes"]} | ref.get("aliases", {})
    return pl.col(column).str.to_uppercase().replace_strict(mapping, default=None, return_dtype=pl.String)


def write_ref(df: pl.DataFrame, target: str, keys: list[str], main: pl.DataFrame, log: dict) -> None:
    """Doplní původ z poslední dávky hlavního zdroje (V2 kap. 2.3), ověří pravidla a zapíše celou tabulku."""
    common.register_dq_rules(rules(target, keys[0]))
    origin = main.sort("_ingested_at", "_run_id", descending=True).select(TECHNICAL).row(0, named=True)
    df = df.with_columns(pl.lit(origin["_source"]).alias("_source"), pl.lit(origin["_run_id"]).alias("_run_id"),
                         pl.lit(origin["_ingested_at"]).cast(pl.Datetime("us", "UTC")).alias("_ingested_at"))
    df = common.add_flag(df, "pk_missing", pl.any_horizontal([pl.col(k).is_null() for k in keys]))
    df = common.add_flag(df, "ref_description_missing", pl.col("description").is_null())
    df = common.flag_duplicate_key(df, keys, rule_id="ref_code_duplicate")
    df, _ = common.apply_dq(df, target, log["run_id"], row_key=keys, expressions=False)
    log["rows_written"] = common.write_silver(df, target, keys=keys, overwrite=True)
    log["status"] = "SUCCESS"


def build_ref(target: str, log: dict) -> None:
    """Jeden číselník s klíčem code."""
    ref = REFS[target]
    found = [read_values(table, {"value": pl.col(column)}) for table, column in ref["sources"]]
    log["input_run_ids"] = common.input_run_ids(*found)
    values = pl.concat(found).filter(pl.col("value").is_not_null()).with_columns(to_code("value", ref).alias("code"))
    log["rows_source"] = int(values["n"].sum())
    used = values.filter(pl.col("code").is_not_null()).group_by("code").agg(pl.col("value").unique())
    used = dict(used.iter_rows())
    rows = [{"code": code, "description": description, "category": category, "sort_order": order,
             "source_values": ";".join(sorted({code, *used.get(code, [])}))}
            for order, (code, description, category) in enumerate(ref["codes"], start=1)]
    df = pl.DataFrame(rows, schema={"code": pl.String, "description": pl.String, "category": pl.String,
                                    "sort_order": pl.Int32, "source_values": pl.String})
    if "attribute" in ref:
        name, mapping = ref["attribute"]
        df = df.with_columns(pl.col("code").replace_strict(mapping, default=None, return_dtype=pl.Int32).alias(name))
    write_ref(df, target, ["code"], found[0], log)
    unknown = values.filter(pl.col("code").is_null()).group_by("value").agg(pl.col("n").sum()).sort("value")
    print(f"SUCCESS | {target:36} | kódů: {log['rows_written']:>4}"
          + "".join(f" | neznámá hodnota '{value}': {n}" for value, n in unknown.iter_rows()))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

def line_code(column: str) -> pl.Expr:
    """Normalizované číslo linky: číselná linka bez úvodních nul (V2 kap. 9.4), ostatní beze změny."""
    return pl.col(column).str.replace(r"^0+([0-9]+)$", "${1}").alias("line_code")


def read_pid_lines() -> pl.DataFrame:
    """Linky z nejnovějšího snímku seznamu zastávek PID. Jsou vnořené: uzel -> nástupiště -> linky."""
    lf = pl.scan_delta(common.table_uri("bronze.pid_stops"), storage_options=common.storage_options())
    lf = lf.filter(pl.col("_snapshot_date") == pl.col("_snapshot_date").max())
    lf = lf.select(pl.col("stops").list.eval(pl.element().struct.field("lines")).alias("lines"), *TECHNICAL)
    lf = lf.explode("lines").explode("lines")
    df = lf.select(pl.col("lines").struct.field("name").alias("line"), pl.col("lines").struct.field("type").alias("mode"),
                   *TECHNICAL).unique().collect()
    common.check_bronze_runs("bronze.pid_stops", df["_run_id"].drop_nulls().unique().to_list())
    return df.filter(pl.col("line").is_not_null())


def build_ref_line(target: str, log: dict) -> None:
    """Linky z kontrol, podnětů, GTFS a seznamu PID. Jeden řádek na číslo linky a druh dopravy."""
    modes = REFS["silver.ref_transport_mode"]
    inspections = read_values("bronze.prepravni_kontrola", {"line": pl.col("line_id"), "mode": pl.col("transport_mode")})
    submissions = read_values("bronze.podnet_cestujiciho", {"line": pl.col("line_id"), "mode": pl.col("transport_mode")})
    routes = read_values("bronze.gtfs_routes", {"line": pl.col("route_short_name"), "mode": pl.col("route_type"),
                                                "route_id": pl.col("route_id")})
    pid = read_pid_lines()
    log["input_run_ids"] = common.input_run_ids(inspections, submissions, routes, pid)

    parts = []
    for origin, df in [("internal", inspections), ("internal", submissions), ("gtfs", routes), ("pid", pid)]:
        route_id = pl.col("route_id") if "route_id" in df.columns else pl.lit(None, pl.String).alias("route_id")
        parts.append(df.filter(pl.col("line").is_not_null()).select(
            line_code("line"), to_code("mode", modes).alias("transport_mode"), pl.col("line").alias("source_value"),
            route_id, pl.lit(origin).alias("origin")))
    lines = pl.concat(parts)
    log["rows_source"] = lines.height
    no_mode = lines.filter(pl.col("transport_mode").is_null())["line_code"].unique().sort().to_list()
    names = {code: description for code, description, _ in modes["codes"]}
    df = (lines.filter(pl.col("transport_mode").is_not_null()).group_by("line_code", "transport_mode").agg(
              pl.col("source_value").unique().sort().str.join(";").alias("source_values"),
              (pl.col("origin") == "internal").any().alias("is_internal"),
              (pl.col("origin") == "gtfs").any().alias("is_in_gtfs"),
              (pl.col("origin") == "pid").any().alias("is_in_pid"),
              pl.col("route_id").drop_nulls().n_unique().cast(pl.Int32).alias("gtfs_route_count"))
          .with_columns(pl.concat_str(pl.col("transport_mode").replace_strict(names), pl.lit(" "), pl.col("line_code"))
                        .alias("description"))
          .select("line_code", "transport_mode", "description", "source_values", "is_internal", "is_in_gtfs",
                  "is_in_pid", "gtfs_route_count").sort("transport_mode", "line_code"))
    write_ref(df, target, ["line_code", "transport_mode"], routes, log)

    # Prodeje nemají druh dopravy, linku k nim lze přiřadit jen při jediné shodě čísla (V2 kap. 9.4).
    sales = read_values("bronze.ticket_sale", {"line": pl.col("line_id")}).filter(pl.col("line").is_not_null())
    per_code = df.group_by("line_code").agg(pl.len().alias("modes"))
    sales = sales.select(line_code("line")).unique().join(per_code, on="line_code", how="left")
    print(f"SUCCESS | {target:36} | linek: {log['rows_written']} | bez druhu dopravy: {no_mode}")
    print(f"   interní linky mimo GTFS: {df.filter(pl.col('is_internal') & ~pl.col('is_in_gtfs'))['description'].to_list()}")
    print(f"   víc linek GTFS na jeden kód: {df.filter(pl.col('gtfs_route_count') > 1)['description'].to_list()}")
    print(f"   linky z prodejů: {sales.height} | nenalezené: {sales.filter(pl.col('modes').is_null())['line_code'].to_list()}"
          f" | víc druhů dopravy: {sales.filter(pl.col('modes') > 1)['line_code'].to_list()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

common.use_lakehouse(lakehouse)
run_id, _, _ = common.start_run(run_id)
statuses = []
for target in [*REFS, "silver.ref_line"]:
    _, started_at, _ = common.start_run(run_id)
    log = {"run_id": run_id, "source_id": "bronze", "target_table": target, "started_at": started_at, "status": "FAILED"}
    try:
        build_ref_line(target, log) if target == "silver.ref_line" else build_ref(target, log)
    except Exception as e:
        log["status"], log["error_message"] = "FAILED", common.safe_error(e)
        common.print_error(e, target)
    finally:
        common.log_run(**log)
    statuses.append(log["status"])
print(f"Hotovo: {statuses.count('SUCCESS')} z {len(statuses)} číselníků.")
common.finish(statuses)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

