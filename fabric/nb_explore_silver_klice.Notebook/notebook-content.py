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

# # nb_explore_silver_klice
#
# Průzkum před Silver (standard Silver, kap. 4): unikátnost klíčů v Bronze a kódy pro číselníky `silver.ref_*`.
# Notebook jen čte, nic nezapisuje. Vypisuje počty a kódy, žádné osobní údaje.

# CELL ********************

lakehouse = "lh_team_06"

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

common = globals()["common"]
common.use_lakehouse(lakehouse)

TECHNICAL = {"_source", "_ingested_at", "_run_id", "_snapshot_date"}

# Tabulka -> kandidáti na klíč. Technické ID (_sk) i business ID (_id) musí být unikátní.
KEYS = {
    "bronze.cestujici": ["person_sk", "person_crm_id"],
    "bronze.revizor": ["inspector_sk", "badge_no"],
    "bronze.prepravni_kontrola": ["inspection_case_sk", "case_id"],
    "bronze.pohledavka": ["receivable_sk", "receivable_id", "inspection_case_sk"],
    "bronze.platba": ["payment_sk", "payment_id"],
    "bronze.collection_vymahani": ["collection_action_sk", "collection_action_id"],
    "bronze.claim_reklamace_pokuty": ["claim_sk", "claim_id"],
    "bronze.refund": ["refund_sk", "refund_id"],
    "bronze.podnet_cestujiciho": ["submission_sk", "submission_id"],
    "bronze.ticket_sale": ["ticket_sale_sk", "ticket_sale_id"],
    "bronze.app_user": ["app_user_id"],
    "bronze.app_session": ["session_id"],
    "bronze.app_event": ["event_id"],
    "bronze.app_campaign": ["campaign_id"],
    "bronze.app_store_review": ["review_id"],
    "bronze.gtfs_routes": ["route_id", "route_short_name"],
    "bronze.gtfs_stops": ["stop_id"],
}


def scan(table: str) -> pl.LazyFrame:
    lf = pl.scan_delta(common.table_uri(table), storage_options=common.storage_options())
    names = lf.collect_schema().names()
    return lf.rename({n: n.lower() for n in names if n != n.lower()})


def key_report(table: str, key: str) -> None:
    lf = scan(table)
    value = pl.col(key).cast(pl.String).str.strip_chars()
    content = [c for c in lf.collect_schema().names() if c not in TECHNICAL]
    groups = lf.select(value.alias("k"), pl.struct(content).hash().alias("h")).filter(
        pl.col("k").is_not_null() & (pl.col("k") != "")
    ).group_by("k").agg(pl.len().alias("n"), pl.col("h").n_unique().alias("versions"))
    stats = groups.select(
        pl.col("n").sum().alias("filled"),
        pl.len().alias("unique"),
        (pl.col("n") > 1).sum().alias("repeated"),
        ((pl.col("n") > 1) & (pl.col("versions") > 1)).sum().alias("different"),
    ).collect().row(0, named=True)
    rows = lf.select(pl.len()).collect().item()
    status = "OK   " if stats["repeated"] == 0 and stats["filled"] == rows else "POZOR"
    print(f"[{status}] {table:31} {key:21} | řádků: {rows:>8} | prázdných: {rows - stats['filled']:>6} | "
          f"unikátních: {stats['unique']:>8} | opakovaných klíčů: {stats['repeated']:>6} | "
          f"z toho s různým obsahem: {stats['different']:>6}")


print("=== 1. KLÍČE ===")
for table, keys in KEYS.items():
    for key in keys:
        try:
            key_report(table, key)
        except Exception as e:
            common.print_error(e, f"{table}.{key}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# Číselník (core) -> zdrojové sloupce. Hodnota se vypisuje v uvozovkách, aby byly vidět mezery a velikost písmen.
CODES = {
    "ref_payment_method": [("bronze.platba", "payment_method"), ("bronze.ticket_sale", "payment_method"),
                           ("bronze.refund", "refund_method")],
    "ref_payment_channel": [("bronze.platba", "payment_channel")],
    "ref_payment_status": [("bronze.platba", "payment_status")],
    "ref_receivable_status": [("bronze.pohledavka", "status")],
    "ref_refund_status": [("bronze.refund", "refund_status")],
    "ref_claim_reason": [("bronze.claim_reklamace_pokuty", "claim_reason")],
    "ref_claim_resolution": [("bronze.claim_reklamace_pokuty", "resolution")],
    "ref_claim_status": [("bronze.claim_reklamace_pokuty", "claim_status")],
    "ref_collection_action_type": [("bronze.collection_vymahani", "action_type")],
    "ref_collection_action_status": [("bronze.collection_vymahani", "status")],
    "ref_sale_status": [("bronze.ticket_sale", "transaction_status")],
    "ref_sales_channel": [("bronze.ticket_sale", "channel")],
    "ref_ticket_type": [("bronze.ticket_sale", "ticket_type"), ("bronze.app_event", "ticket_type")],
    "ref_app_event_type": [("bronze.app_event", "event_name")],
    "ref_transport_mode": [("bronze.prepravni_kontrola", "transport_mode"),
                           ("bronze.podnet_cestujiciho", "transport_mode"), ("bronze.gtfs_routes", "route_type")],
}
MAX_VALUES = 60


def counts(lf: pl.LazyFrame, columns: list[str]) -> pl.DataFrame:
    return lf.group_by(columns).agg(pl.len().alias("n")).sort("n", *columns, descending=[True] + [False] * len(columns),
                                                              nulls_last=True).collect()


def show(title: str, df: pl.DataFrame) -> None:
    print(f"\n{title} ({df.height} různých)")
    for *values, n in df.head(MAX_VALUES).iter_rows():
        print("   " + " | ".join("NULL" if v is None else f"'{v}'" for v in values) + f" : {n}")
    if df.height > MAX_VALUES:
        print(f"   ... a dalších {df.height - MAX_VALUES}")


print("=== 2. KÓDY PRO ČÍSELNÍKY ===")
for ref, sources in CODES.items():
    print(f"\n--- silver.{ref} ---")
    for table, column in sources:
        try:
            show(f"{table}.{column}", counts(scan(table), [column]))
        except Exception as e:
            common.print_error(e, f"{table}.{column}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

print("=== 3. KOMBINACE A LINKY ===")
COMBINATIONS = [
    ("bronze.collection_vymahani", ["action_type", "status"]),
    ("bronze.claim_reklamace_pokuty", ["claim_status", "resolution"]),
    ("bronze.ticket_sale", ["ticket_type", "validity_minutes"]),
    ("bronze.ticket_sale", ["currency"]),
]
for table, columns in COMBINATIONS:
    try:
        show(f"{table}: {' x '.join(columns)}", counts(scan(table), columns))
    except Exception as e:
        common.print_error(e, table)

# silver.ref_line: tvary čísla linky ve zdrojích (číslice nahrazené znakem 9) a pokrytí v GTFS
LINES = [("bronze.prepravni_kontrola", "line_id"), ("bronze.ticket_sale", "line_id"),
         ("bronze.podnet_cestujiciho", "line_id"), ("bronze.gtfs_routes", "route_short_name")]
try:
    gtfs = scan("bronze.gtfs_routes").select(pl.col("route_short_name").str.strip_chars().alias("line")).unique()
    for table, column in LINES:
        line = pl.col(column).cast(pl.String)
        show(f"{table}.{column}: tvary", counts(scan(table).select(line.str.replace_all(r"\d", "9")), [column]).head(25))
        values = scan(table).select(line.str.strip_chars().alias("line")).drop_nulls().unique()
        missing = values.join(gtfs, on="line", how="anti").collect()["line"].sort().to_list()
        total = values.select(pl.len()).collect().item()
        print(f"   linek: {total}, z toho chybí v GTFS: {len(missing)} {missing[:40]}")
    show("bronze.prepravni_kontrola: linky podle druhu dopravy",
         counts(scan("bronze.prepravni_kontrola").select("transport_mode", "line_id").unique(), ["transport_mode"]))
    repeated = (scan("bronze.gtfs_routes").group_by("route_short_name", "route_type").agg(pl.len().alias("n"))
                .filter(pl.col("n") > 1).sort("route_short_name").collect())
    print(f"\nGTFS: stejné číslo i druh dopravy u více route_id: {repeated.height} "
          f"{[tuple(r) for r in repeated.head(20).iter_rows()]}")
    modes = (scan("bronze.pid_stops").select("stops").explode("stops").unnest("stops").select("lines")
             .explode("lines").unnest("lines").select("type", "name").unique())
    show("bronze.pid_stops: linky podle typu", counts(modes, ["type"]))
except Exception as e:
    common.print_error(e, "ref_line")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

print("=== 4. PRODEJE: PODKLAD PRO DEDUPLIKACI ===")
try:
    sales = scan("bronze.ticket_sale")
    show("způsob platby x kanál", counts(sales.select("payment_method", "channel"), ["payment_method", "channel"]))
    content = [c for c in sales.collect_schema().names() if c not in TECHNICAL]
    differing = (sales.select(content).unique().filter(pl.len().over("ticket_sale_id") > 1)
                 .sort("ticket_sale_id", "updated_at").collect())
    ids = differing.group_by("ticket_sale_id").agg(pl.len().alias("versions"), *[
        (pl.col(c).n_unique() > 1).alias(c) for c in content if c != "ticket_sale_id"])
    print(f"\nprodejů s různým obsahem: {ids.height}, verzí na prodej: {sorted(ids['versions'].unique().to_list())}")
    for column in [c for c in ids.columns if c not in ("ticket_sale_id", "versions")]:
        if ids[column].sum():
            print(f"   liší se {column:22}: {ids[column].sum()} prodejů")
    show("posloupnost stavů podle updated_at", differing.group_by("ticket_sale_id", maintain_order=True).agg(
        pl.col("transaction_status").fill_null("NULL").str.join(" -> ").alias("statuses"))
        .group_by("statuses").agg(pl.len().alias("n")).sort("n", descending=True))
    print("\nukázka 3 prodejů:")
    for row in differing.head(6).select("ticket_sale_sk", "ticket_sale_id", "transaction_status", "sale_timestamp",
                                        "created_at", "updated_at").iter_rows():
        print("  ", row)
    show("tvar času (číslice jako 9)", counts(sales.select(pl.col("updated_at").str.replace_all(r"[0-9]", "9")),
                                              ["updated_at"]))
    show("tvar ticket_sale_id", counts(sales.select(pl.col("ticket_sale_id").str.replace_all(r"[0-9]+", "9")),
                                       ["ticket_sale_id"]))
    empty = sales.filter(pl.col("updated_at").is_null()).select("ticket_sale_sk", "ticket_sale_id").collect()
    print(f"\nřádek bez updated_at: {empty.rows()[:5]}")
except Exception as e:
    common.print_error(e, "bronze.ticket_sale")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

