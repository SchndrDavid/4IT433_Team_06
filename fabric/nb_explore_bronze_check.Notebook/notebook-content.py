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

EXPECTED_BRONZE = {
    "core_s1": [
        "bronze.cestujici",
        "bronze.prepravni_kontrola",
        "bronze.pohledavka",
        "bronze.platba",
        "bronze.collection_vymahani",
        "bronze.claim_reklamace_pokuty",
        "bronze.refund",
    ],
    "core_s2": [
        "bronze.ticket_sale",
        "bronze.app_user",
        "bronze.app_session",
        "bronze.app_event",
    ],
    "core_s3": [
        "bronze.gtfs_routes",
        "bronze.gtfs_stops",
        "bronze.pid_stops",
    ],
    "optional": [
        "bronze.revizor",
        "bronze.podnet_cestujiciho",
        "bronze.app_campaign",
        "bronze.app_store_review",
        "bronze.gtfs_agency",
        "bronze.gtfs_route_sub_agencies",
        "bronze.openmeteo_hourly",
        "bronze.nager_holidays",
        "bronze.csu_accommodation",
        "bronze.praha_districts",
    ],
}

print("=== 1. KONTROLA POŽADAVKŮ NA BRONZE (Silver V2 kap. 14) ===")
existing_tables = []

for group, tables in EXPECTED_BRONZE.items():
    print(f"\n--- {group.upper()} ---")
    for table in tables:
        names = common.column_names(table)
        if not names:
            print(f"[CHYBÍ] {table}")
            continue
        existing_tables.append(table)
        try:
            lf = pl.scan_delta(
                common.table_uri(table), storage_options=common.storage_options()
            )
            lf = lf.rename({n: n.lower() for n in names if n != n.lower()})
            schema = lf.collect_schema()

            req_tech = ["_source", "_ingested_at", "_run_id"]
            missing_tech = [c for c in req_tech if c not in schema]
            if missing_tech:
                print(f"[WARN] {table:32} | chybí technické sloupce: {missing_tech}")
                continue

            ing_dtype = schema["_ingested_at"]
            bad_iso = 0
            if ing_dtype == pl.String:
                conv = common.ingested_at_utc(dtype=ing_dtype)
                bad_iso = (
                    lf.select(
                        (pl.col("_ingested_at").is_not_null() & conv.is_null()).sum()
                    )
                    .collect()
                    .item()
                )

            stats = lf.select(
                pl.len().alias("rows"),
                pl.col("_run_id").n_unique().alias("n_runs"),
                pl.col("_run_id").is_null().sum().alias("null_runs"),
            ).collect()
            rows = stats["rows"][0]
            n_runs = stats["n_runs"][0]
            null_runs = stats["null_runs"][0]

            run_ids = (
                lf.select(pl.col("_run_id").drop_nulls().unique())
                .collect()["_run_id"]
                .to_list()
            )
            run_log_ok = "OK"
            try:
                common.check_bronze_runs(table, run_ids)
            except Exception as e:
                run_log_ok = f"CHYBA ({common.safe_error(e)})"

            snapshot_ok = (
                "OK"
                if ("gtfs_" not in table and "pid_" not in table)
                or "_snapshot_date" in schema
                else "CHYBÍ _snapshot_date"
            )
            status = (
                "OK"
                if bad_iso == 0
                and null_runs == 0
                and run_log_ok == "OK"
                and snapshot_ok == "OK"
                else "WARN"
            )
            print(
                f"[{status:4}] {table:32} | řádků: {rows:>9} | dávek: {n_runs} | "
                f"_ingested_at: {ing_dtype} (bad_iso={bad_iso}) | run_log: {run_log_ok}"
                + (f" | {snapshot_ok}" if snapshot_ok != "OK" else "")
            )
        except Exception as e:
            common.print_error(e, table)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

sources_df = pl.read_delta(
    common.table_uri("meta.sources"), storage_options=common.storage_options()
)
print("=== 2. KONTROLA meta.sources (chybějící URL nebo neověřená zóna) ===")
with pl.Config(tbl_rows=50, tbl_cols=10, fmt_str_lengths=60):
    print(
        sources_df.filter(
            pl.col("source_object").is_null() | ~pl.col("tz_verified")
        ).select("source_id", "target_table", "source_object", "source_timezone", "tz_verified")
    )

print("\n=== 3. SCHÉMATA EXISTUJÍCÍCH BRONZE TABULEK (pro registr DQ) ===")
for table in existing_tables:
    lf = pl.scan_delta(
        common.table_uri(table), storage_options=common.storage_options()
    )
    schema = lf.collect_schema()
    cols = ", ".join(f"{k}:{v}" for k, v in schema.items())
    print(f"\n{table}:\n  {cols}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
