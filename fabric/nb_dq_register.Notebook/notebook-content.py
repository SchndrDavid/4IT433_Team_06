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

common = globals()["common"]
common.use_lakehouse(lakehouse)

# Slovník podle (target_table, rule_id) zabrání náhodným duplicitám
RULES_MAP: dict[tuple[str, str], dict] = {}


def add_rule(
    target_table: str,
    rule_id: str,
    description: str,
    severity: str,
    action: str,
    owner_domain: str,
    column_name: str | None = None,
    expression: str | None = None,
) -> None:
    RULES_MAP[(target_table, rule_id)] = {
        "rule_id": rule_id,
        "target_table": target_table,
        "column_name": column_name,
        "description": description,
        "severity": severity,
        "action": action,
        "owner_domain": owner_domain,
        "expression": expression,
        "is_active": True,
    }


def add_common_rules(
    target_table: str,
    pk_col: str | None = None,
    pk_expr: str | None = None,
    req_expr: str | None = None,
    has_fk: bool = False,
    has_ref: bool = False,
    has_bool: bool = False,
    has_time: bool = False,
    has_key_hash: bool = False,
    is_hist: bool = False,
    is_map: bool = False,
) -> None:
    add_rule(target_table, "pk_missing", "Klíč tabulky je NULL nebo prázdný.", "quarantine", "quarantine", "SG", pk_col, pk_expr)
    add_rule(target_table, "key_not_unique", "Po deduplikaci zůstává víc řádků se stejným klíčem.", "block", "stop", "SG", pk_col)
    add_rule(target_table, "dup_tiebreak", "Mezi rozdílnými řádky se stejným klíčem rozhodlo pomocné kritérium.", "warning", "warning", "SG")
    add_rule(target_table, "required_null", "Povinný sloupec podle katalogu je NULL.", "quarantine", "quarantine", "SG", expression=req_expr)
    add_rule(target_table, "type_cast_failed", "Povinnou hodnotu nelze převést na cílový typ.", "quarantine", "quarantine", "SG")
    add_rule(target_table, "type_cast_optional", "Nepovinnou hodnotu nelze převést na cílový typ.", "warning", "warning", "SG")
    add_rule(target_table, "volume_anomaly", "Počet řádků dávky je mimo očekávaný rozsah.", "block", "stop", "SG")
    add_rule(target_table, "pii_in_log", "Hodnota z osobního sloupce by se zapsala do logu nebo _dq_issues.", "block", "stop", "SG")
    if has_fk:
        add_rule(target_table, "orphan_fk", "Cizí klíč odkazuje na neexistující nadřazený záznam.", "warning", "warning", "SG")
    if has_ref:
        add_rule(target_table, "ref_unknown", "Hodnota není v příslušném číselníku silver.ref_*.", "warning", "warning", "SG")
    if has_bool:
        add_rule(target_table, "bool_unknown", "Boolean mimo povolené hodnoty A/Y/1/true/N/0/false.", "warning", "warning", "SG")
    if has_time:
        add_rule(target_table, "future_timestamp", "Okamžik události je pozdější než _ingested_at dávky.", "warning", "warning", "SG")
        add_rule(target_table, "dst_nonexistent_hour", "Místní čas spadá do neexistující hodiny při změně času.", "warning", "warning", "SG")
        add_rule(target_table, "dst_repeated_hour", "Místní čas spadá do opakované hodiny při změně času.", "warning", "warning", "SG")
    if has_key_hash:
        add_rule(target_table, "key_incomplete", "Chybí vstup pro technický klíč nebo pseudonym (HMAC).", "warning", "warning", "SG")
    if is_hist:
        add_rule(target_table, "hist_overlap", "Intervaly [_valid_from, _valid_to) jedné identity se překrývají.", "block", "stop", "SG")
        add_rule(target_table, "hist_multiple_current", "Jedna identita má víc otevřených verzí (_valid_to IS NULL).", "block", "stop", "SG")
        add_rule(target_table, "hist_nonpositive_interval", "Uzavřený interval má _valid_to <= _valid_from.", "block", "stop", "SG")
        add_rule(target_table, "hist_current_flag_mismatch", "_is_current neodpovídá _valid_to IS NULL.", "block", "stop", "SG")
    if is_map:
        add_rule(target_table, "map_multiple_results", "Na jedno zrno mapy připadá víc než jeden výsledek.", "block", "stop", "SG")
        add_rule(target_table, "map_ambiguous", "Vstup má víc kandidátů na shodu (match_status = ambiguous).", "warning", "warning", "SG")
        add_rule(target_table, "map_unmatched", "Vstup nemá kandidáta (match_status = unmatched).", "warning", "warning", "SG")
        add_rule(target_table, "map_coverage_low", "Podíl potvrzených shod je pod pracovním prahem (80 %).", "warning", "warning", "SG")


# === DOMÉNA S1: Kontroly a finance (Core otázky 1, 5, 6, 8, 11) ===

# 1. silver.cestujici
add_common_rules("silver.cestujici", "person_sk", "person_sk IS NULL", has_ref=True, has_time=True, has_key_hash=True)
add_rule("silver.cestujici", "birthdate_out_of_range", "person_birthdate je v budoucnosti nebo před 1900-01-01.", "warning", "set_null", "S1", "person_birthdate", "person_birthdate IS NOT NULL AND (person_birthdate < CAST('1900-01-01' AS DATE) OR person_birthdate > CAST(_ingested_at AS DATE))")
add_rule("silver.cestujici", "birthdate_implausible", "Věk k datu běhu je nad 110 let.", "warning", "warning", "S1", "person_birthdate")
add_rule("silver.cestujici", "person_duplicate_suspect", "Různé person_sk mají stejné normalizované jméno, příjmení a datum narození.", "warning", "warning", "S1")
add_rule("silver.cestujici", "crm_id_not_unique", "person_crm_id se opakuje u různých person_sk.", "warning", "warning", "S1", "person_crm_id")
add_rule("silver.cestujici", "registration_country_invalid", "person_registration není platný dvoupísmenný kód země.", "warning", "set_null", "S1", "person_registration", "person_registration IS NOT NULL AND LENGTH(TRIM(person_registration)) != 2")

# 2. silver.prepravni_kontrola
add_common_rules("silver.prepravni_kontrola", "inspection_case_sk", "inspection_case_sk IS NULL", "inspection_date IS NULL", has_fk=True, has_ref=True, has_bool=True, has_time=True, has_key_hash=True)
add_rule("silver.prepravni_kontrola", "time_no_date", "Čas kontroly má technické datum 1970-01-01.", "warning", "warning", "S1", "inspection_time", "inspection_time IS NOT NULL AND CAST(inspection_time AS DATE) = CAST('1970-01-01' AS DATE)")
add_rule("silver.prepravni_kontrola", "inspection_outside_validity", "Místní datum kontroly je mimo období platnosti revizora.", "warning", "warning", "S1", "inspection_date")
add_rule("silver.prepravni_kontrola", "identification_missing", "identification_provided = 'N' (bez doložené totožnosti).", "warning", "warning", "S1", "identification_provided", "UPPER(TRIM(identification_provided)) = 'N'")
add_rule("silver.prepravni_kontrola", "paid_on_site_no_payment", "paid_on_site = 'Y', ale k pohledávce neexistuje úspěšná platba v den kontroly.", "warning", "warning", "S1", "paid_on_site")
add_rule("silver.prepravni_kontrola", "line_unmapped", "line_id a transport_mode nelze přiřadit k silver.ref_line.", "warning", "warning", "S1", "line_id")
add_rule("silver.prepravni_kontrola", "stop_unmapped", "station_stop_name nemá potvrzený uzel v map_internal_stop_to_pid_node.", "warning", "warning", "S1", "station_stop_name")
add_rule("silver.prepravni_kontrola", "impossible_move", "Dvě kontroly téhož revizora do 10 minut na uzlech vzdálených přes 5 km.", "warning", "warning", "S1")

# 3. silver.pohledavka
add_common_rules("silver.pohledavka", "receivable_sk", "receivable_sk IS NULL", "inspection_case_sk IS NULL OR surcharge_due IS NULL", has_fk=True, has_ref=True, has_time=True)
add_rule("silver.pohledavka", "surcharge_due_zero", "surcharge_due = 0 (ověřit vazbu na uznanou reklamaci).", "warning", "warning", "S1", "surcharge_due", "surcharge_due = 0")
add_rule("silver.pohledavka", "surcharge_due_gt_original", "surcharge_due > surcharge_original.", "warning", "warning", "S1", "surcharge_due", "surcharge_due IS NOT NULL AND surcharge_original IS NOT NULL AND surcharge_due > surcharge_original")
add_rule("silver.pohledavka", "surcharge_rate_unknown", "surcharge_due není 1 200, 1 500 ani 2 000 Kč a nevysvětluje ji reklamace.", "warning", "warning", "S1", "surcharge_due")
add_rule("silver.pohledavka", "deadline_order_invalid", "Neplatí issue_date <= discount_deadline <= due_date.", "warning", "warning", "S1", "due_date", "(discount_deadline IS NOT NULL AND issue_date > discount_deadline) OR (due_date IS NOT NULL AND discount_deadline IS NOT NULL AND discount_deadline > due_date) OR (due_date IS NOT NULL AND issue_date > due_date)")
add_rule("silver.pohledavka", "issue_before_inspection", "issue_date je dřív než místní datum kontroly.", "warning", "warning", "S1", "issue_date")
add_rule("silver.pohledavka", "outstanding_negative", "outstanding_amount < 0 (přeplatek).", "warning", "set_null", "S1", "outstanding_amount", "outstanding_amount < 0")
add_rule("silver.pohledavka", "outstanding_mismatch", "outstanding_amount se liší od surcharge_due minus úspěšné platby a reklamace.", "warning", "warning", "S1", "outstanding_amount")
add_rule("silver.pohledavka", "multiple_receivables_per_case", "Jedna kontrola má víc pohledávek.", "warning", "warning", "S1", "inspection_case_sk")

# 4. silver.platba
add_common_rules("silver.platba", "payment_sk", "payment_sk IS NULL", "payment_amount IS NULL OR payment_status IS NULL", has_fk=True, has_ref=True, has_time=True)
add_rule("silver.platba", "payment_amount_nonpositive", "Úspěšná platba má payment_amount <= 0.", "warning", "warning", "S1", "payment_amount", "UPPER(TRIM(payment_status)) = 'SUCCESS' AND payment_amount <= 0")
add_rule("silver.platba", "payment_exceeds_due", "Součet úspěšných plateb přesahuje surcharge_due plus náklady vymáhání.", "warning", "warning", "S1", "payment_amount")
add_rule("silver.platba", "payment_before_inspection", "payment_timestamp je dřív než okamžik kontroly.", "warning", "warning", "S1", "payment_timestamp")
add_rule("silver.platba", "payment_reference_duplicate", "transaction_reference se opakuje u různých plateb.", "warning", "warning", "S1", "transaction_reference")
add_rule("silver.platba", "payment_vs_missing", "Bankovní převod nemá variable_symbol.", "warning", "warning", "S1", "variable_symbol")

# 5. silver.collection_vymahani
add_common_rules("silver.collection_vymahani", "collection_action_sk", "collection_action_sk IS NULL", "receivable_sk IS NULL OR action_type IS NULL OR action_date IS NULL", has_fk=True, has_ref=True, has_time=True)
add_rule("silver.collection_vymahani", "collection_amount_negative", "amount_at_action < 0 nebo additional_cost < 0.", "warning", "warning", "S1", "amount_at_action", "amount_at_action < 0 OR additional_cost < 0")
add_rule("silver.collection_vymahani", "collection_before_due", "Krok vymáhání má action_date před due_date pohledávky.", "warning", "warning", "S1", "action_date")
add_rule("silver.collection_vymahani", "collection_step_order", "Pozdější krok vymáhání má dřívější datum než předchozí krok.", "warning", "warning", "S1", "action_date")
add_rule("silver.collection_vymahani", "collection_after_full_payment", "Krok vymáhání je až po plné úhradě pohledávky.", "warning", "warning", "S1", "action_date")
add_rule("silver.collection_vymahani", "collection_status_combo_unknown", "Kombinace action_type × status není v číselníku konečných stavů.", "warning", "warning", "S1", "status")

# 6. silver.claim_reklamace_pokuty
add_common_rules("silver.claim_reklamace_pokuty", "claim_sk", "claim_sk IS NULL", "inspection_case_sk IS NULL OR submitted_at IS NULL", has_fk=True, has_ref=True, has_time=True)
add_rule("silver.claim_reklamace_pokuty", "claim_resolved_no_time", "Rozhodnutá reklamace nemá resolved_at.", "warning", "warning", "S1", "resolved_at", "UPPER(TRIM(claim_status)) = 'RESOLVED' AND resolved_at IS NULL")
add_rule("silver.claim_reklamace_pokuty", "claim_resolved_before_submitted", "resolved_at < submitted_at.", "warning", "warning", "S1", "resolved_at", "resolved_at IS NOT NULL AND submitted_at IS NOT NULL AND resolved_at < submitted_at")
add_rule("silver.claim_reklamace_pokuty", "claim_resolution_status_mismatch", "resolution je vyplněné u otevřené reklamace, nebo chybí u rozhodnuté.", "warning", "warning", "S1", "resolution", "(UPPER(TRIM(claim_status)) = 'RESOLVED' AND resolution IS NULL) OR (UPPER(TRIM(claim_status)) != 'RESOLVED' AND resolution IS NOT NULL)")
add_rule("silver.claim_reklamace_pokuty", "claim_surcharge_increased", "surcharge_after > surcharge_before.", "warning", "warning", "S1", "surcharge_after", "surcharge_after IS NOT NULL AND surcharge_before IS NOT NULL AND surcharge_after > surcharge_before")
add_rule("silver.claim_reklamace_pokuty", "claim_refund_without_acceptance", "refund_amount > 0 u zamítnuté reklamace.", "warning", "warning", "S1", "refund_amount", "UPPER(TRIM(resolution)) = 'REJECTED' AND refund_amount IS NOT NULL AND refund_amount > 0")
add_rule("silver.claim_reklamace_pokuty", "claim_before_inspection", "submitted_at je dřív než okamžik kontroly.", "warning", "warning", "S1", "submitted_at")

# 7. silver.refund
add_common_rules("silver.refund", "refund_sk", "refund_sk IS NULL", "refund_amount IS NULL OR refund_status IS NULL", has_fk=True, has_ref=True, has_time=True)
add_rule("silver.refund", "refund_without_accepted_claim", "Vratka patří k reklamaci, která není uznaná úplně ani zčásti.", "warning", "warning", "S1", "claim_sk")
add_rule("silver.refund", "refund_exceeds_payment", "refund_amount je vyšší než částka původní platby.", "warning", "warning", "S1", "refund_amount")
add_rule("silver.refund", "refund_case_mismatch", "Původní platba a reklamace patří k různým kontrolám.", "warning", "warning", "S1")
add_rule("silver.refund", "refund_completed_no_time", "Dokončená vratka nemá refund_timestamp.", "warning", "warning", "S1", "refund_timestamp", "UPPER(TRIM(refund_status)) = 'COMPLETED' AND refund_timestamp IS NULL")
add_rule("silver.refund", "refund_before_claim_resolution", "refund_timestamp je dřív než resolved_at reklamace.", "warning", "warning", "S1", "refund_timestamp")

# === DOMÉNA S2: Aplikace a prodej (Core otázky 1, 11) ===

# 8. silver.ticket_sale
add_common_rules("silver.ticket_sale", "ticket_sale_id", "ticket_sale_id IS NULL OR TRIM(ticket_sale_id) = ''", has_fk=True, has_ref=True, has_time=True)
add_rule("silver.ticket_sale", "test_record", "Testovací záznam (TS_TEST_ nebo TM_TEST_).", "quarantine", "quarantine", "S2", "ticket_sale_id", "UPPER(TRIM(ticket_sale_id)) LIKE 'TS_TEST_%' OR UPPER(TRIM(ticket_sale_id)) LIKE 'TM_TEST_%'")
add_rule("silver.ticket_sale", "sale_price_unusual", "Cena je mimo očekávaný rozsah pro typ jízdenky a kategorii.", "warning", "warning", "S2", "price_amount")
add_rule("silver.ticket_sale", "validity_minutes_invalid", "validity_minutes chybí nebo je <= 0.", "warning", "warning", "S2", "validity_minutes")
add_rule("silver.ticket_sale", "record_delay_negative", "První pozorované created_at je dřív než čas prodeje.", "warning", "warning", "S2", "created_at")
add_rule("silver.ticket_sale", "record_delay_extreme", "Zpoždění záznamu je delší než 30 dní (k ověření).", "warning", "warning", "S2", "created_at")

# 9. silver.ticket_sale_status_observation
add_common_rules("silver.ticket_sale_status_observation", "ticket_sale_id", "ticket_sale_id IS NULL OR TRIM(ticket_sale_id) = ''", has_fk=True, has_ref=True, has_time=True)
add_rule("silver.ticket_sale_status_observation", "status_observation_duplicate", "Pro jeden prodej a dávku existuje víc stavů.", "block", "stop", "S2", "transaction_status")
add_rule("silver.ticket_sale_status_observation", "status_regression", "Stav v pozdější dávce se vrací z konečného stavu na úspěšný.", "warning", "warning", "S2", "transaction_status")

# 10. silver.app_user
add_common_rules("silver.app_user", "app_user_id", "app_user_id IS NULL OR TRIM(app_user_id) = ''", has_ref=True, has_bool=True, has_time=True, has_key_hash=True)
add_rule("silver.app_user", "test_record", "Testovací záznam účtu.", "quarantine", "quarantine", "S2", "app_user_id", "UPPER(TRIM(app_user_id)) LIKE '%_TEST_%'")
add_rule("silver.app_user", "app_user_key_collision", "Různá app_user_id dávají po normalizaci stejný vstup HMAC.", "block", "stop", "S2", "app_user_id")
add_rule("silver.app_user", "registration_after_first_session", "Čas registrace je pozdější než první relace účtu.", "warning", "warning", "S2", "registered_at")

# 11. silver.app_session
add_common_rules("silver.app_session", "session_id", "session_id IS NULL OR TRIM(session_id) = ''", has_fk=True, has_ref=True, has_time=True, has_key_hash=True)
add_rule("silver.app_session", "test_record", "Testovací záznam relace.", "quarantine", "quarantine", "S2", "session_id", "UPPER(TRIM(session_id)) LIKE '%_TEST_%'")
add_rule("silver.app_session", "session_end_before_start", "Konec relace je dřív než začátek.", "warning", "warning", "S2", "session_end")

# 12. silver.app_event
add_common_rules("silver.app_event", "event_id", "event_id IS NULL OR TRIM(event_id) = ''", has_fk=True, has_ref=True, has_time=True)
add_rule("silver.app_event", "test_record", "Testovací záznam události.", "quarantine", "quarantine", "S2", "event_id", "UPPER(TRIM(event_id)) LIKE '%_TEST_%'")
add_rule("silver.app_event", "event_outside_session", "Čas události leží mimo interval její relace.", "warning", "warning", "S2", "event_timestamp")
add_rule("silver.app_event", "event_sequence_invalid", "Úspěšný nákup bez předchozího zahájení platby v téže relaci.", "warning", "warning", "S2", "event_name")

# 13. silver.map_app_user_to_passenger
add_common_rules("silver.map_app_user_to_passenger", "app_user_key", has_fk=True, has_key_hash=True, is_map=True)
add_rule("silver.map_app_user_to_passenger", "crm_id_not_found", "person_crm_id účtu neexistuje v cestujici.", "warning", "warning", "S2", "person_crm_id")

# === DOMÉNA S3: Doprava (Core otázka 1 — připraveno pro ingest GTFS/PID) ===

add_common_rules("silver.gtfs_route_hist", "route_id", has_fk=True, has_ref=True, is_hist=True)
add_rule("silver.gtfs_route_hist", "gtfs_snapshot_incomplete", "Ve snímku GTFS chybí některý ze souborů agency, routes nebo stops.", "block", "stop", "S3")

add_common_rules("silver.gtfs_stop_hist", "stop_id", is_hist=True)
add_rule("silver.gtfs_stop_hist", "gtfs_snapshot_incomplete", "Ve snímku GTFS chybí některý ze souborů agency, routes nebo stops.", "block", "stop", "S3")
add_rule("silver.gtfs_stop_hist", "coords_invalid", "Souřadnice chybí nebo leží mimo oblast PID.", "warning", "warning", "S3")

add_common_rules("silver.pid_stop_group", "node_id")
add_rule("silver.pid_stop_group", "coords_invalid", "Souřadnice uzlu chybí nebo leží mimo oblast PID.", "warning", "warning", "S3")

add_common_rules("silver.pid_stop", "pid_stop_id", has_fk=True)
add_rule("silver.pid_stop", "coords_invalid", "Souřadnice nástupiště chybí nebo leží mimo oblast PID.", "warning", "warning", "S3")
add_rule("silver.pid_stop", "pid_stop_without_group", "Nástupiště nepatří žádnému uzlu PID.", "warning", "warning", "S3", "node_id")

for map_tbl in (
    "silver.map_internal_line_to_gtfs_route",
    "silver.map_internal_stop_to_pid_node",
    "silver.map_pid_stop_to_gtfs_stop",
):
    add_common_rules(map_tbl, has_fk=True, is_map=True)

# Core číselníky (kap. 10)
CORE_REF_TABLES = [
    "silver.ref_line",
    "silver.ref_transport_mode",
    "silver.ref_payment_method",
    "silver.ref_payment_channel",
    "silver.ref_payment_status",
    "silver.ref_receivable_status",
    "silver.ref_refund_status",
    "silver.ref_claim_reason",
    "silver.ref_claim_resolution",
    "silver.ref_claim_status",
    "silver.ref_collection_action_status",
    "silver.ref_collection_action_type",
    "silver.ref_sale_status",
    "silver.ref_sales_channel",
    "silver.ref_ticket_type",
    "silver.ref_app_event_type",
]
for ref_tbl in CORE_REF_TABLES:
    add_rule(ref_tbl, "pk_missing", "Kód číselníku je NULL nebo prázdný.", "quarantine", "quarantine", "SG", "code")
    add_rule(ref_tbl, "ref_code_duplicate", "Kód číselníku není unikátní.", "block", "stop", "SG", "code")
    add_rule(ref_tbl, "ref_description_missing", "Kód číselníku nemá popis.", "warning", "warning", "SG", "description")

rules_list = list(RULES_MAP.values())
common.register_dq_rules(rules_list)
print(f"Zaregistrováno {len(rules_list)} pravidel pro {len({r['target_table'] for r in rules_list})} core tabulek do meta.dq_rule.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

import polars as pl

dq_df = pl.read_delta(
    common.table_uri("meta.dq_rule"), storage_options=common.storage_options()
)
print("=== SOUHRN meta.dq_rule PODLE TABULKY ===")
with pl.Config(tbl_rows=60, tbl_cols=10):
    print(
        dq_df.group_by("target_table")
        .agg(
            pl.len().alias("celkem"),
            pl.col("expression").is_not_null().sum().alias("s_vyrazem"),
            (pl.col("action") == "quarantine").sum().alias("quarantine"),
            (pl.col("action") == "stop").sum().alias("stop"),
            (pl.col("action") == "set_null").sum().alias("set_null"),
            (pl.col("action") == "warning").sum().alias("warning"),
        )
        .sort("target_table")
    )

print("\n=== DRY-RUN TEST SQL VÝRAZŮ NAD REÁLNÝMI BRONZE TABULKAMI ===")
SILVER_TO_BRONZE = {
    "silver.cestujici": "bronze.cestujici",
    "silver.prepravni_kontrola": "bronze.prepravni_kontrola",
    "silver.pohledavka": "bronze.pohledavka",
    "silver.platba": "bronze.platba",
    "silver.collection_vymahani": "bronze.collection_vymahani",
    "silver.claim_reklamace_pokuty": "bronze.claim_reklamace_pokuty",
    "silver.refund": "bronze.refund",
    "silver.ticket_sale": "bronze.ticket_sale",
    "silver.ticket_sale_status_observation": "bronze.ticket_sale",
    "silver.app_user": "bronze.app_user",
    "silver.app_session": "bronze.app_session",
    "silver.app_event": "bronze.app_event",
}

errors = 0
for silver_tbl, bronze_tbl in SILVER_TO_BRONZE.items():
    expr_rules = dq_df.filter(
        (pl.col("target_table") == silver_tbl) & pl.col("expression").is_not_null()
    ).to_dicts()
    if not expr_rules:
        continue
    lf = pl.scan_delta(
        common.table_uri(bronze_tbl), storage_options=common.storage_options()
    )
    schema = lf.collect_schema()
    sample = (
        lf.head(5)
        .with_columns(common.ingested_at_utc(dtype=schema["_ingested_at"]))
        .collect()
    )
    for r in expr_rules:
        try:
            sample.select(pl.sql_expr(r["expression"]).alias("ok"))
            if r["action"] == "set_null" and r["column_name"] not in sample.columns:
                raise KeyError(f"Chybí column_name={r['column_name']}")
        except Exception as e:
            errors += 1
            print(f"[CHYBA] {silver_tbl}.{r['rule_id']}: {type(e).__name__}")

print(f"Dry-run dokončen: {errors} chyb.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
