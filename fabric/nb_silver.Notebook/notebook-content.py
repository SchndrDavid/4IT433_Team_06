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

# # nb_silver – Bronze → Silver
# 
# Z každé tabulky `bronze_*` vytvoří `silver_*`. Celý Silver se při každém běhu přepočítá z Bronze (opakovaný běh = stejný výsledek).
# 
# Společné kroky pro všechny tabulky:
# 1. **Názvy sloupců** – malá písmena a podtržítka (`PERSON_SK` → `person_sk`).
# 2. **Texty** – oříznuté mezery, vícenásobné mezery → jedna, prázdný text → `NULL`.
# 3. **Duplicity** – úplně stejné řádky se odstraní; pokud má jeden klíč víc řádků, zůstane ten s nejnovějším `created_at`.
# 4. **Typy** – data jako `date`, časy jako `timestamp`, částky `decimal(10,2)`, příznaky `Y`/`N` → `boolean`, datum + čas → jeden sloupec `*_at`.
# 5. **Kvalita dat** – každé pravidlo má závažnost:
#    * **WARN** – řádek zůstává, kód pravidla je ve sloupci `dq_flags`,
#    * **ERROR** – nesmyslný řádek jde do `silver_dq_quarantine` a v Silver tabulce není.
# 6. **Osobní údaje** – jména, adresy, data narození, čísla dokladů, e-maily a volné texty se do Silver nepřenášejí.
# 
# Výstupy: `silver_<tabulka>`, `silver_dq_quarantine`, `ops_dq_result` (počty porušení pravidel).


# CELL ********************


import re
import duckdb
import polars as pl
import notebookutils

from deltalake import write_deltalake
from datetime import datetime, timezone

workspace_id = "0c5245c3-d2f1-4431-a687-63f45cb1b5fc"
lakehouse_id = "37d2ab88-f02c-4e21-84a3-019961a3b0c4"

onelake_path = (
    f"abfss://{workspace_id}@onelake.dfs.fabric.microsoft.com/"
    f"{lakehouse_id}"
)

storage_options = {
    "bearer_token": notebookutils.credentials.getToken("storage"),
    "use_fabric_endpoint": "true"
}

con = duckdb.connect()
con.execute("INSTALL delta")
con.execute("LOAD delta")

summary, dq_results, quarantines = [], [], []


def snake(name: str) -> str:
    """Převede názvy sloupců na snake_case."""
    prefix = "_" if name.startswith("_") else ""
    return prefix + re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")


def read_bronze(table: str):
    """Načte Bronze tabulku a vyčistí textové hodnoty."""
    path = f"/lakehouse/default/Tables/dbo/bronze_{table}"

    df = con.execute(
        "SELECT * FROM delta_scan(?)", [path]
    ).pl()

    df = df.rename({c: snake(c) for c in df.columns})

    for column, dtype in df.schema.items():
        if dtype == pl.String:
            cleaned = (
                pl.col(column)
                .str.strip_chars()
                .str.replace_all(r"\s+", " ")
            )

            df = df.with_columns(
                pl.when(cleaned == "")
                .then(None)
                .otherwise(cleaned)
                .alias(column)
            )

    return df


def dedup(table: str, df, key: str):
    """Odstraní úplné duplicity a ponechá jeden řádek na klíč."""
    rows_bronze = df.height

    metadata = {
        "_loaded_at",
        "_source",
        "_ingested_at",
        "_run_id"
    }

    data_columns = [
        c for c in df.columns if c not in metadata
    ]

    df = df.unique(
        subset=data_columns,
        keep="first",
        maintain_order=True
    )

    rows_exact = df.height

    order_col = (
        "created_at"
        if "created_at" in df.columns
        else "_loaded_at"
    )

    df = (
        df.sort(order_col, descending=True, nulls_last=True)
        .unique(subset=[key], keep="first", maintain_order=True)
    )

    rows_unique = df.height

    summary.append({
        "table": table,
        "bronze": rows_bronze,
        "exact_duplicates": rows_bronze - rows_exact,
        "key_duplicates": rows_exact - rows_unique
    })

    return df


def yes_no(column: str):
    return (
        pl.when(pl.col(column).str.to_uppercase() == "Y")
        .then(True)
        .when(pl.col(column).str.to_uppercase() == "N")
        .then(False)
        .otherwise(None)
    )


def combine_date_time(date_col: str, time_col: str):
    return pl.concat_str(
        [
            pl.col(date_col).dt.strftime("%Y-%m-%d"),
            pl.col(time_col).dt.strftime("%H:%M:%S")
        ],
        separator=" "
    ).str.to_datetime(
        format="%Y-%m-%d %H:%M:%S",
        strict=False,
        time_zone="UTC"
    )


TRANSPORT_MODES = {
    "METRO": ["metro"],
    "TRAM": ["tramvaj", "tram"],
    "BUS": ["autobus", "bus"],
    "TROLLEYBUS": ["trolejbus", "trolleybus"],
    "TRAIN": ["vlak", "train"],
    "FUNICULAR": ["lanovka", "funicular"],
    "FERRY": ["přívoz", "privoz", "ferry"]
}


def unify_transport_mode(column: str):
    mapping = {
        variant: code
        for code, variants in TRANSPORT_MODES.items()
        for variant in variants
    }

    return (
        pl.col(column)
        .str.to_lowercase()
        .replace_strict(
            mapping,
            default=None,
            return_dtype=pl.String
        )
    )


def lookup(
    df,
    column: str,
    ref_df,
    ref_column: str,
    alias: str,
    extra: dict | None = None
):
    """Left join na referenční tabulku."""
    ref_key = f"__{alias}_key"
    exists_col = f"__{alias}_exists"

    selected = [
        pl.col(ref_column).alias(ref_key)
    ]

    selected += [
        pl.col(src).alias(dst)
        for dst, src in (extra or {}).items()
    ]

    ref = (
        ref_df.select(selected)
        .unique(subset=[ref_key], keep="first")
        .with_columns(pl.lit(True).alias(exists_col))
    )

    df = df.join(
        ref,
        left_on=column,
        right_on=ref_key,
        how="left"
    )

    return df.with_columns(
        pl.col(exists_col).fill_null(False)
    )


def write_silver(table: str, df):
    """Zapíše Delta tabulku do Lakehouse."""

    uri = f"{onelake_path}/Tables/dbo/{table}"

    write_deltalake(
        uri,
        df.to_arrow(),
        mode="overwrite",
        schema_mode="overwrite",
        storage_options=storage_options
    )


def finish(
    table: str,
    df,
    key: str,
    keep: list[str],
    warn: dict | None = None,
    error: dict | None = None
):
    """Vyhodnotí DQ pravidla, Silver a karanténu."""
    warn = warn or {}
    error = error or {}

    rules = {
        **{r: (c, "WARN") for r, c in warn.items()},
        **{r: (c, "ERROR") for r, c in error.items()}
    }

    for rule, (condition, _) in rules.items():
        df = df.with_columns(
            condition.fill_null(False).alias(f"__{rule}")
        )

    def flags(names):
        if not names:
            return pl.lit([], dtype=pl.List(pl.String))

        return pl.concat_list([
            pl.when(pl.col(f"__{r}"))
            .then(pl.lit(r))
            .otherwise(pl.lit(None, dtype=pl.String))
            for r in names
        ]).list.drop_nulls()

    df = df.with_columns(
        flags(list(warn)).alias("dq_flags"),
        flags(list(error)).alias("__errors")
    )

    counts = {
        rule: int(df[f"__{rule}"].sum() or 0)
        for rule in rules
    }

    silver = (
        df.filter(pl.col("__errors").list.len() == 0)
        .select(*keep, "dq_flags")
    )

    write_silver(f"silver_{table}", silver)

    quarantine = (
        df.filter(pl.col("__errors").list.len() > 0)
        .select(
            pl.lit(table).alias("table_name"),
            pl.col(key).cast(pl.String).alias("record_key"),
            pl.col("__errors").alias("dq_errors"),
            pl.struct(keep).struct.json_encode().alias("record")
        )
    )

    quarantines.append(quarantine)

    entry = next(
        s for s in summary if s["table"] == table
    )

    entry.update({
        "silver": silver.height,
        "quarantine": quarantine.height
    })

    dq_results.extend(
        (table, rule, severity, counts[rule])
        for rule, (_, severity) in rules.items()
    )

    print(f"silver_{table:<28} {silver.height:>7} řádků")


print("Silver helper functions initialized.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ## Načtení a deduplikace všech tabulek

# CELL ********************

person = dedup("cestujici", read_bronze("cestujici"), "person_sk")
inspector = dedup("revizor", read_bronze("revizor"), "inspector_sk")
inspection = dedup("prepravni_kontrola", read_bronze("prepravni_kontrola"), "inspection_case_sk")
receivable = dedup("pohledavka", read_bronze("pohledavka"), "receivable_sk")
payment = dedup("platba", read_bronze("platba"), "payment_sk")
collection = dedup("collection_vymahani", read_bronze("collection_vymahani"), "collection_action_sk")
claim = dedup("claim_reklamace_pokuty", read_bronze("claim_reklamace_pokuty"), "claim_sk")
refund = dedup("refund", read_bronze("refund"), "refund_sk")
submission = dedup("podnet_cestujiciho", read_bronze("podnet_cestujiciho"), "submission_sk")

# Odvozené sloupce, které potřebují i jiné tabulky
inspection = (
    inspection
    .rename({"person_id": "person_sk"})
    .with_columns(
        combine_date_time("inspection_date", "inspection_time")
        .alias("inspection_at")
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ## silver_cestujici
# Osobní údaje (jméno, datum narození, adresa, CRM ID, číslo dokladu) se nepřenášejí. Zůstává klíč `person_sk`,
# státní příslušnost, typ dokladu, obec bydliště (z adresy) a rok narození (NULL, pokud je datum nepravděpodobné).

# CELL ********************

from datetime import date

birth_implausible = (pl.col("person_birthdate") < pl.lit(date(1920, 1, 1))) | (pl.col("person_birthdate") > pl.col("_loaded_at").cast(pl.Date))

df = person.with_columns(
    pl.col("person_registration").alias("nationality"),
    pl.col("person_address").str.extract(r"\d{3} ?\d{2} (.+)$", 1).alias("residence_city"),
    pl.when(~birth_implausible).then(pl.col("person_birthdate").dt.year()).otherwise(None).alias("birth_year")
)

finish("cestujici", df, "person_sk",
    keep=["person_sk", "nationality", "document_type", "residence_city", "birth_year", "created_at", "_loaded_at"],
    warn={
        "P01_NAME_MISSING": pl.col("person_full_name").is_null() | pl.col("person_firstname").is_null() | pl.col("person_surname").is_null(),
        "P02_BIRTHDATE_IMPLAUSIBLE": birth_implausible,
        "P03_BIRTHDATE_MISSING": pl.col("person_birthdate").is_null(),
        "P04_NATIONALITY_MISSING": pl.col("person_registration").is_null(),
        "P05_DOCUMENT_MISSING": pl.col("document_type").is_null(),
    }
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ## silver_revizor
# Osobní číslo zaměstnance se nepřenáší. `valid_to = NULL` znamená, že revizor je stále platný.

# CELL ********************

df = inspector.with_columns(yes_no("is_current").alias("is_current"))

finish("revizor", df, "inspector_sk",
       keep=["inspector_sk", "badge_no", "valid_from", "valid_to", "organisational_unit", "employment_status",
             "is_current", "_loaded_at"],
       warn={
           "R01_VALID_TO_BEFORE_FROM": pl.col("valid_to") < pl.col("valid_from"),
           "R02_CURRENT_INCONSISTENT": (pl.col("is_current") & pl.col("valid_to").is_not_null())
                                       | (~pl.col("is_current") & pl.col("valid_to").is_null()),
       })

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ## silver_prepravni_kontrola
# Datum + čas kontroly → `inspection_at`, `inspection_hour`. Druh dopravy sjednocený (`transport_mode`), původní
# hodnota v `transport_mode_src`. `person_id` přejmenováno na `person_sk` (stejný klíč jako v `silver_cestujici`).

# CELL ********************

df = inspection.with_columns(
    pl.col("inspection_at").dt.hour().alias("inspection_hour"),
    pl.col("transport_mode").alias("transport_mode_src"),
    unify_transport_mode("transport_mode").alias("transport_mode"),
    yes_no("identification_provided").alias("identification_provided"),
    yes_no("police_assistance").alias("police_assistance"),
    yes_no("paid_on_site").alias("paid_on_site"))
df = lookup(df, "inspector_sk", inspector, "inspector_sk", "insp",
            {"__insp_from": "valid_from", "__insp_to": "valid_to"})
df = lookup(df, "person_sk", person, "person_sk", "person")

finish("prepravni_kontrola", df, "inspection_case_sk",
       keep=["inspection_case_sk", "case_id", "zoppk_number", "inspection_date", "inspection_at", "inspection_hour",
             "inspector_sk", "person_sk", "transport_mode", "transport_mode_src", "line_id", "station_stop_name",
             "identification_provided", "police_assistance", "paid_on_site", "case_status", "created_at",
             "_loaded_at"],
       warn={
           "K01_UNKNOWN_INSPECTOR": pl.col("inspector_sk").is_not_null() & ~pl.col("__insp_exists"),
           "K02_INSPECTOR_NOT_VALID": pl.col("__insp_exists") & (
               (pl.col("inspection_date") < pl.col("__insp_from"))
               | (pl.col("__insp_to").is_not_null() & (pl.col("inspection_date") > pl.col("__insp_to")))),
           "K03_UNKNOWN_PERSON": pl.col("person_sk").is_not_null() & ~pl.col("__person_exists"),
           "K04_UNKNOWN_TRANSPORT_MODE": pl.col("transport_mode_src").is_not_null() & pl.col("transport_mode").is_null(),
           "K05_ZOPPK_INCONSISTENT": (pl.col("paid_on_site") & pl.col("zoppk_number").is_not_null())
                                     | (~pl.col("paid_on_site") & pl.col("zoppk_number").is_null()),
           "K06_CREATED_BEFORE_INSPECTION": pl.col("created_at") < pl.col("inspection_at"),
           "K07_INSPECTION_AT_MISSING": pl.col("inspection_at").is_null(),
       },
       error={
           "K90_INSPECTION_IN_FUTURE": pl.col("inspection_at") > pl.col("_loaded_at"),
       })

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ## silver_pohledavka
# Doplněno `paid_success_amount` = součet úspěšných plateb.

# CELL ********************

paid = (payment.filter(pl.col("payment_status") == "SUCCESS")
        .group_by("receivable_sk").agg(pl.col("payment_amount").sum().alias("__paid")))
df = (receivable.join(paid, on="receivable_sk", how="left")
      .with_columns(pl.col("__paid").fill_null(0).cast(pl.Decimal(12, 2)).alias("paid_success_amount")))
df = lookup(df, "inspection_case_sk", inspection, "inspection_case_sk", "case")
amounts = ["surcharge_original", "surcharge_due", "outstanding_amount"]

finish("pohledavka", df, "receivable_sk",
       keep=["receivable_sk", "receivable_id", "inspection_case_sk", "surcharge_original", "surcharge_due",
             "outstanding_amount", "paid_success_amount", "issue_date", "discount_deadline", "due_date", "status",
             "created_at", "_loaded_at"],
       warn={
           "H01_UNKNOWN_INSPECTION": pl.col("inspection_case_sk").is_not_null() & ~pl.col("__case_exists"),
           "H02_DATES_ORDER": (pl.col("discount_deadline") < pl.col("issue_date"))
                              | (pl.col("due_date") < pl.col("issue_date")),
           "H03_DUE_GT_ORIGINAL": pl.col("surcharge_due") > pl.col("surcharge_original"),
           "H04_OUTSTANDING_GT_DUE": pl.col("outstanding_amount") > pl.col("surcharge_due"),
           "H05_PAID_BUT_OUTSTANDING": (pl.col("status") == "PAID") & (pl.col("outstanding_amount") != 0),
           "H06_PAID_BUT_UNDERPAID": (pl.col("status") == "PAID")
                                     & (pl.col("paid_success_amount") < pl.col("surcharge_due")),
       },
       error={
           "H90_NEGATIVE_AMOUNT": pl.any_horizontal(*[(pl.col(a) < 0) for a in amounts]),
       })

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ## silver_platba

# CELL ********************

df = lookup(payment, "receivable_sk", receivable, "receivable_sk", "rec")

finish("platba", df, "payment_sk",
       keep=["payment_sk", "payment_id", "receivable_sk", "payment_timestamp", "payment_amount", "payment_method",
             "payment_channel", "variable_symbol", "payment_status", "transaction_reference", "created_at",
             "_loaded_at"],
       warn={
           "M01_UNKNOWN_RECEIVABLE": pl.col("receivable_sk").is_not_null() & ~pl.col("__rec_exists"),
           "M02_CREATED_BEFORE_PAYMENT": pl.col("created_at") < pl.col("payment_timestamp"),
       },
       error={
           "M90_PAYMENT_IN_FUTURE": (pl.col("payment_timestamp") > pl.col("_loaded_at"))
                                    | (pl.col("created_at") > pl.col("_loaded_at")),
           "M91_NON_POSITIVE_AMOUNT": pl.col("payment_amount") <= 0,
       })

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ## silver_collection_vymahani
# Doplněno pořadí kroku `action_step` (1 upomínka → 2 předání → 3 soud → 4 exekuce).

# CELL ********************

df = collection.with_columns(
    pl.when(pl.col("action_type") == "REMINDER").then(1)
      .when(pl.col("action_type") == "LEGAL_HANDOVER").then(2)
      .when(pl.col("action_type") == "COURT_PROCEEDING").then(3)
      .when(pl.col("action_type") == "ENFORCEMENT").then(4)
      .otherwise(None).alias("action_step"))
df = lookup(df, "receivable_sk", receivable, "receivable_sk", "rec")

finish("collection_vymahani", df, "collection_action_sk",
       keep=["collection_action_sk", "collection_action_id", "receivable_sk", "action_type", "action_step",
             "action_date", "amount_at_action", "additional_cost", "external_party_id", "reference_no", "status",
             "created_at", "_loaded_at"],
       warn={
           "C01_UNKNOWN_RECEIVABLE": pl.col("receivable_sk").is_not_null() & ~pl.col("__rec_exists"),
           "C02_UNKNOWN_ACTION_TYPE": pl.col("action_type").is_not_null() & pl.col("action_step").is_null(),
           "C03_NEGATIVE_COST": pl.col("additional_cost") < 0,
       },
       error={
           "C90_ACTION_IN_FUTURE": pl.col("action_date") > pl.col("_loaded_at").cast(pl.Date),
       })

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ## silver_claim_reklamace_pokuty
# Časy s artefaktem `.999` ms se zaokrouhlí dolů na celé sekundy. Doplněna doba vyřízení `resolution_days`.

# CELL ********************

df = claim
for column in ["submitted_at", "resolved_at", "created_at"]:
    df = df.with_columns(pl.col(column).dt.truncate("1s"))
df = df.with_columns((pl.col("resolved_at").cast(pl.Date) - pl.col("submitted_at").cast(pl.Date))
                     .dt.total_days().cast(pl.Int32).alias("resolution_days"))
df = lookup(df, "inspection_case_sk", inspection, "inspection_case_sk", "case", {"__case_at": "inspection_at"})

finish("claim_reklamace_pokuty", df, "claim_sk",
       keep=["claim_sk", "claim_id", "inspection_case_sk", "submitted_at", "submission_channel", "claim_reason",
             "claim_status", "resolved_at", "resolution", "resolution_days", "surcharge_before", "surcharge_after",
             "refund_amount", "created_at", "_loaded_at"],
       warn={
           "L01_UNKNOWN_INSPECTION": pl.col("inspection_case_sk").is_not_null() & ~pl.col("__case_exists"),
           "L02_SUBMITTED_BEFORE_INSPECTION": pl.col("submitted_at") < pl.col("__case_at"),
           "L03_STATUS_INCONSISTENT": ((pl.col("claim_status") == "RESOLVED") & pl.col("resolved_at").is_null())
                                      | (pl.col("claim_status").is_in(["OPEN", "IN_REVIEW"])
                                         & pl.col("resolved_at").is_not_null()),
           "L04_SURCHARGE_INCREASED": pl.col("surcharge_after") > pl.col("surcharge_before"),
       },
       error={
           "L90_RESOLVED_IN_FUTURE": pl.col("resolved_at") > pl.col("_loaded_at"),
           "L91_RESOLVED_BEFORE_SUBMITTED": pl.col("resolved_at") < pl.col("submitted_at"),
       })

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ## silver_refund

# CELL ********************

df = lookup(refund, "claim_sk", claim, "claim_sk", "claim")
df = lookup(df, "payment_sk", payment, "payment_sk", "pay", {"__pay_amount": "payment_amount"})

finish("refund", df, "refund_sk",
       keep=["refund_sk", "refund_id", "claim_sk", "payment_sk", "refund_amount", "refund_method", "refund_status",
             "refund_timestamp", "transaction_reference", "created_at", "_loaded_at"],
       warn={
           "F01_UNKNOWN_CLAIM": pl.col("claim_sk").is_not_null() & ~pl.col("__claim_exists"),
           "F02_UNKNOWN_PAYMENT": pl.col("payment_sk").is_not_null() & ~pl.col("__pay_exists"),
           "F03_REFUND_GT_PAYMENT": pl.col("refund_amount") > pl.col("__pay_amount"),
           "F04_REFUNDED_BEFORE_REQUEST": pl.col("refund_timestamp") < pl.col("created_at"),
       },
       error={
           "F90_REFUND_IN_FUTURE": pl.col("refund_timestamp") > pl.col("_loaded_at"),
           "F91_NON_POSITIVE_AMOUNT": pl.col("refund_amount") <= 0,
       })

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ## silver_podnet_cestujiciho
# Jméno, příjmení, e-mail a text podnětu se nepřenášejí. Datum + čas incidentu → `incident_at`.
# Druh dopravy sjednocený stejně jako u kontrol. `line_id` je normalizované číslo linky, `line_reported` / `stop_reported`
# jsou původní texty od cestujícího.

# CELL ********************

df = submission.with_columns(
    combine_date_time("incident_date", "incident_time").alias("incident_at"),
    pl.col("transport_mode").alias("transport_mode_src"),
    unify_transport_mode("transport_mode").alias("transport_mode"))

finish("podnet_cestujiciho", df, "submission_sk",
       keep=["submission_sk", "submission_id", "submission_type", "submitted_at", "submission_channel",
             "incident_date", "incident_at", "transport_mode", "transport_mode_src", "line_reported", "line_id",
             "stop_reported", "stop_id", "stop_match_status", "category", "subcategory", "status", "resolved_at",
             "resolution_type", "created_at", "_loaded_at"],
       warn={
           "S01_INCIDENT_AFTER_SUBMISSION": pl.col("incident_at") > pl.col("submitted_at"),
           "S02_UNKNOWN_TRANSPORT_MODE": pl.col("transport_mode_src").is_not_null() & pl.col("transport_mode").is_null(),
           "S03_LINE_NOT_NORMALIZED": pl.col("line_reported") != pl.col("line_id"),
           "S04_STOP_NOT_MATCHED": pl.col("stop_id").is_null(),
       },
       error={
           "S90_RESOLVED_IN_FUTURE": pl.col("resolved_at") > pl.col("_loaded_at"),
           "S91_RESOLVED_BEFORE_SUBMITTED": pl.col("resolved_at") < pl.col("submitted_at"),
       })

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# MARKDOWN ********************

# ## Karanténa a výsledky pravidel

# CELL ********************

quarantine_all = pl.concat(quarantines, how="vertical")
quarantine_all = quarantine_all.with_columns(pl.lit(datetime.now(timezone.utc)).alias("quarantined_at"))
write_silver("silver_dq_quarantine", quarantine_all)

run_at = datetime.now(timezone.utc)
dq_df = pl.DataFrame(dq_results, schema={"table_name": pl.String, "rule_id": pl.String,
                     "severity": pl.String, "violations": pl.Int64}, orient="row")
dq_df = dq_df.with_columns(pl.lit(run_at).alias("checked_at"))
write_deltalake(f"{onelake_path}/Tables/dbo/ops_dq_result", dq_df.to_arrow(),
                mode="append", storage_options=storage_options)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

# Přehled pro README
print("| Tabulka | Bronze | Úplné duplicity | Duplicitní klíč | Karanténa | Silver |")
print("| --- | ---: | ---: | ---: | ---: | ---: |")
for s in summary:
    print(f"| `silver_{s['table']}` | {s['bronze']} | {s['exact_duplicates']} | {s['key_duplicates']} | "
          f"{s['quarantine']} | {s['silver']} |")

print("\n| Tabulka | Pravidlo | Závažnost | Porušení |")
print("| --- | --- | --- | ---: |")
for table, rule, severity, violations in dq_results:
    print(f"| {table} | {rule} | {severity} | {violations} |")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
