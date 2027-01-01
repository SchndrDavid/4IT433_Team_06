# 4IT433 – tým 06: datová platforma DPP v Microsoft Fabric

Semestrální projekt 4IT433 (VŠE, ZS 2026/27). Workspace DEV týmu 06, lakehouse `lh_team_06` s vrstvami **Bronze**
a **Silver** nad interní databází DPP `SQL_4IT433` (workspace `4IT433_SQL`, schéma `dbo`).

## Tým

Tým 06, GitHub: `SchndrDavid` (správce repozitáře), `hroudic16`, `davanastasiii`, `unsweetenedlemonade`, `verv03`.
Rozdělení rolí: zatím nevyplněno.

## Architektura

Zdroje → Python notebooky (bez Sparku) → schéma `bronze` → schéma `silver`, provozní tabulky ve schématu `meta`.
Pojmenování, technické sloupce a rozsah se řídí [standardy guildy](https://github.com/MrLogEN/4it433-git-guild/tree/main/standards).
Všech devět tabulek z Fabric SQL jsme převedli do schématu `bronze`. Notebook `nb_silver` zatím čte
z `dbo.bronze_*`, viz [Odchylky od standardu](#odchylky-od-standardu).

### Práce s Gitem

- Workspace DEV je napojený na větev `dev`, složku `fabric/`. Commity z Fabricu jdou do `dev`.
- README a dokumentace se upravují na GitHubu ve větvi `dev`.
- Do `main` jen přes Pull Request z `dev`, který schválí jiný člen týmu než autor.

### Konvence pojmenování z milníku 1

| Co               | Konvence                                                      | Příklad                                   |
| ---------------- | ------------------------------------------------------------- | ----------------------------------------- |
| Lakehouse        | `lh_team_<číslo týmu>`                                        | `lh_team_06`                              |
| Tabulky          | malá písmena, prefix vrstvy + název zdrojové tabulky          | `bronze_cestujici`, `silver_cestujici`    |
| Provozní tabulky | prefix `ops_`                                                 | `ops_bronze_count_check`, `ops_dq_result` |
| Sloupce Bronze   | beze změny podle zdroje, technické sloupce začínají `_`       | `PERSON_SK`, `_loaded_at`                 |
| Sloupce Silver   | malá písmena a podtržítka                                     | `person_sk`, `inspection_at`              |
| Notebooky        | `nb_<vrstva/krok>`                                            | `nb_bronze_load`                          |
| Commity          | `<oblast>: <co se udělalo>`                                   | `bronze: načtení všech tabulek`           |

## Zdroje dat

| Zdroj | Notebook | Cíl | Kolikrát | Licence |
| --- | --- | --- | --- | --- |
| Fabric SQL `SQL_4IT433` | načteno 9. 11. 2026, převedeno v [`nb_bronze_migrace`](#migrace-fabric-sql) | `bronze.<tabulka>` | 1× | interní |
| Azure SQL `sqdb4it433` | `nb_ingest_azure_sql`, 1. načtení 21. 12. 2026 | `bronze.<tabulka>` | 2× | interní |
| PID GTFS | `nb_ingest_gtfs` | `bronze.gtfs_*` | 2× | [PID](https://pid.cz/o-systemu/opendata/) |
| PID seznam zastávek | `nb_ingest_pid` | `bronze.pid_stops` | 2× | [PID](https://pid.cz/o-systemu/opendata/) |
| Open-Meteo | `nb_ingest_openmeteo` | `bronze.openmeteo_hourly` | 1× | [Open-Meteo](https://open-meteo.com/en/licence) |
| Nager.Date | `nb_ingest_nager` | `bronze.nager_holidays` | 1× | [Nager.Date](https://github.com/nager/Nager.Date/blob/main/LICENSE) |
| ČSÚ | `nb_ingest_csu` | `bronze.csu_accommodation` | 1× | [ČSÚ](https://csu.gov.cz/podminky_pro_vyuzivani_a_dalsi_zverejnovani_statistickych_udaju_csu) |
| Městské části | `nb_ingest_praha` | `bronze.praha_districts` | 1× | [opendata.praha.eu](https://opendata.praha.eu) |

## Sběr dat a kapacita

- Limit týmu je 5 % denní kapacity. Povolený je jen Python notebook bez Sparku, po práci se session zastavuje.
- Azure SQL se načítá jen ve dni, na který je tým zapsaný v rozpisu. `APP_EVENT` šel po třech částech, každá jen jednou.
- **Denní sběr z Golemia neběží.** Spustili jsme ho začátkem listopadu 2026 (`nb_daily_collector`, lakehouse `lh_dpp`).
  Kvůli změnám zadání jsme ho zastavili a notebook i lakehouse smazali, nasbíraná data tedy nemáme. Standard Bronze
  guildy Golemio z práce vyřadil, zadání v4 sběr stále uvádí. Platnost je potřeba potvrdit s vyučujícími.

### Načtení Azure SQL

**1. načtení, 21. 12. 2026**, notebook `nb_ingest_azure_sql`, přímo ze `sqdb4it433`. Ve všech bězích `rows_source` = `rows_written`.

| Tabulka | Část | Řádků | `_run_id` |
| --- | --- | ---: | --- |
| `bronze.app_user` | celá | 64226 | `a1f35af7-560b-4f30-a002-60dee32faf15` |
| `bronze.app_session` | celá | 870258 | `a1f35af7-560b-4f30-a002-60dee32faf15` |
| `bronze.app_campaign` | celá | 8 | `a1f35af7-560b-4f30-a002-60dee32faf15` |
| `bronze.app_store_review` | celá | 3152 | `a1f35af7-560b-4f30-a002-60dee32faf15` |
| `bronze.ticket_sale` | `UPDATED_AT` od 2026-01-01 | 1082706 | `c2685261-8fa7-4e6b-b2b7-05b2b9197dde` |
| `bronze.ticket_sale` | `UPDATED_AT` prázdné | 1 | `0cb43b50-f8c6-4e4a-a7d0-02e085a33b4e` |
| `bronze.app_event` | `EVENT_TIMESTAMP` 2026-01-01 až 2026-03-15 | 662809 | `881f6047-98fd-4aff-9820-19fbd6584394` |
| `bronze.app_event` | `EVENT_TIMESTAMP` 2026-03-15 až 2026-05-25 | 776172 | `b359fb7e-be76-48ea-85b1-e9b77f779353` |
| `bronze.app_event` | `EVENT_TIMESTAMP` od 2026-05-25 | 916410 | `5ef9f166-2f09-4780-b14a-7be8cd9922b0` |

Začátek části se počítá, konec ne. Kontrola proti počtům ve zdroji před načtením (`time_check`): `TICKET_SALE` 1082707,
`APP_EVENT` 2355391, součty částí se shodují. Nejvyšší čas ve zdroji: `UPDATED_AT` 2026-08-08 19:38:06,
`EVENT_TIMESTAMP` 2026-08-02 00:00:15.

**2. načtení** (zatím neproběhlo): malé tabulky celé znovu, u `TICKET_SALE` a `APP_EVENT` jen přírůstek s `time_from` =
`watermark_to` z `meta.run_log` mínus 3 dny a prázdným `time_to`. Každý běh jen jednou, zápis řádky přidává. Když běh skončí
`FAILED`, nejdřív se smažou řádky s jeho `_run_id`, teprve pak se opakuje.

### Načtení externích zdrojů

Načteno 1. 1. 2027, každý zdroj vlastním notebookem. Všechny běhy skončily `SUCCESS` a `rows_source` = `rows_written`.
`_run_id` jednotlivých běhů jsou v `meta.run_log`. Kontrola `nb_explore_bronze_check` po načtení: každá tabulka má jednu dávku.

| Tabulka | Řádků |
| --- | ---: |
| `bronze.gtfs_agency` | 1 |
| `bronze.gtfs_routes` | 869 |
| `bronze.gtfs_route_sub_agencies` | 924 |
| `bronze.gtfs_stops` | 19810 |
| `bronze.pid_stops` | 8519 |
| `bronze.openmeteo_hourly` | 5112 |
| `bronze.nager_holidays` | 26 |
| `bronze.csu_accommodation` | 458479 |
| `bronze.praha_districts` | 57 |

Druhý snímek GTFS a seznamu zastávek PID zatím neproběhl, oba se načtou ve stejný den. Ostatní zdroje se už nenačítají.
U ČSÚ se mezery v názvech sloupců nahradily podtržítkem a kód země `REZIDENCE` je uložený jako `rezidence_id`.

## Tabulky

### Bronze

#### Migrace Fabric SQL

Data z `SQL_4IT433` jsme načetli a ověřili 9. 11. 2026. **Ke zdrojové databázi už nepřistupujeme.**
Při jednorázové migraci podle [standardu Bronze, kap. 2.3](https://github.com/MrLogEN/4it433-git-guild/blob/main/standards/bronze.md#23-fabric-sql-převod-už-načtených-tabulek)
pracoval [`nb_bronze_migrace`](fabric/nb_bronze_migrace.Notebook/notebook-content.py) pouze s daty v `lh_team_06`.

1. Notebook načetl původní tabulky `dbo.legacy_bronze_<tabulka>` a před převodem je zálohoval do
   `Files/raw/fabric_sql/<datum původního načtení>/<tabulka>.parquet`. Zálohy ve `Files` zůstávají.
2. Do `bronze.<tabulka>` zapsal zdrojové sloupce s názvy malými písmeny. Původní `_loaded_at`
   převedl na `_ingested_at` (text ISO 8601 v UTC). Čas tak odpovídá původnímu načtení dat.
   Doplnil `_source = fabric_sql` a společné `_run_id` migračního běhu.
3. Pro každou tabulku porovnal počet původních řádků s počtem zapsaným pod tímto `_run_id`.
   Výsledek, čas zahájení (`started_at`), ID běhu (`run_id`) a cestu k záloze (`raw_file_path`)
   zaznamenal do `meta.run_log`.

#### Kontrola počtů řádků

Všech devět tabulek prošlo kontrolou se stavem `SUCCESS`. Počty souhlasí i s kontrolou z 9. 11. 2026.

| Cílová tabulka | Před migrací | Po migraci |
| --- | ---: | ---: |
| `bronze.cestujici` | 61 964 | 61 964 |
| `bronze.revizor` | 300 | 300 |
| `bronze.prepravni_kontrola` | 5 000 | 5 000 |
| `bronze.pohledavka` | 5 000 | 5 000 |
| `bronze.platba` | 4 582 | 4 582 |
| `bronze.collection_vymahani` | 976 | 976 |
| `bronze.claim_reklamace_pokuty` | 450 | 450 |
| `bronze.refund` | 147 | 147 |
| `bronze.podnet_cestujiciho` | 809 | 809 |
| **Celkem** | **79 228** | **79 228** |

### Silver

#### Číselníky

`nb_silver_ciselniky` sestaví 16 core číselníků `silver.ref_*` a spouští se před ostatními Silver notebooky. Sloupec
`source_values` obsahuje hodnoty ze zdroje oddělené středníkem, podle nich se převádí na `code`. `silver.ref_line` má 853 linek
s klíčem `line_code` + `transport_mode`, číslo linky je bez úvodních nul. Linka 119 v GTFS chybí.

V `TICKET_SALE.PAYMENT_METHOD` jsou různé zápisy téhož (`CARD`, `card`, `Karta`). Hodnotu `Mobil` (336 řádků) převádíme na
`MOBILE_WALLET`: vyskytuje se jen na prodejních místech, kdežto `MOBILE_BILLING` jen u SMS jízdenek.

#### Klíče a deduplikace

Klíče všech interních tabulek v Bronze jsou vyplněné a unikátní (`nb_explore_silver_klice`, 1. 1. 2027), jedinou výjimkou je
`bronze.ticket_sale`. Tu zpracuje `nb_silver_ticket_sale`:

| | Řádků |
| --- | ---: |
| `bronze.ticket_sale` | 1 082 707 |
| karanténa (testovací prodeje `TS_TEST_` a řádek bez času prodeje) | 46 |
| sloučené opakované řádky | 6 473 |
| `silver.ticket_sale` | 1 076 188 |

Z opakovaných řádků je 5 673 úplných kopií. Dalších 800 je stejný prodej zapsaný znovu s jiným `ticket_sale_sk`, `created_at`
a `updated_at`. Zůstává verze s nejnovějším `updated_at`, první čas zápisu je ve `first_created_at`.

Stav prodeje je v `silver.ticket_sale_status_observation`, aktuální má `is_latest = true`: 1 058 952 úspěšných,
11 112 stornovaných a 6 124 vrácených.

| Nález v prodejích | Počet | Rozhodnutí |
| --- | ---: | --- |
| `record_delay_negative` | 677 | zápis dřív než prodej, `record_delay_minutes` je `NULL` |
| `record_delay_extreme` | 25 | zpoždění přes 30 dní, řádek zůstává s příznakem |
| `dst_nonexistent_hour` | 19 | čas v hodině, která 29. 3. 2026 v Praze neexistovala. Převedený čas je `NULL`, původní je v `*_raw` |

Popis níže platí pro původní `nb_silver` z milníku 1.

`nb_silver` přepočítá celý Silver z Bronze při každém běhu – opakovaný běh dá stejný výsledek.

#### Společná pravidla

| Oblast            | Pravidlo |
| ----------------- | -------- |
| Názvy sloupců     | malá písmena a podtržítka (`CASE_STATUS` → `case_status`) |
| Texty             | oříznuté okrajové mezery, vícenásobné mezery → jedna, prázdný text → `NULL` |
| Datové typy       | data `date`, časy `timestamp`, částky `decimal(10,2)` (dopočtené `decimal(12,2)`), klíče `bigint`, `Y`/`N` → `boolean` |
| Datum + čas       | spojené do jednoho sloupce `*_at` (`inspection_at`, `incident_at`) |
| Druh dopravy      | ve zdroji dva číselníky (`Tramvaj`, `Autobus` … vs. `TRAM`, `BUS` …) → jeden kód `METRO / TRAM / BUS / TROLLEYBUS / TRAIN / FUNICULAR / FERRY`; původní hodnota v `transport_mode_src` |
| Duplicity         | úplně stejné řádky se odstraní; má-li jeden klíč víc řádků, zůstane ten s nejnovějším `created_at` |
| Chybějící hodnoty | `NULL` se nedoplňuje odhadem. Kde `NULL` znamená stav (ještě nevyřízeno, revizor stále platný), zůstává. Kde jde o chybu, řádek dostane příznak |
| Nesmyslné hodnoty | **ERROR** → řádek jde do `silver_dq_quarantine` a v Silver tabulce není; **WARN** → řádek zůstává, kód pravidla je ve sloupci `dq_flags`. Počty porušení každého běhu jsou v `ops_dq_result` |
| „V budoucnosti“   | porovnává se s časem načtení řádku (`_loaded_at`) |
| Osobní údaje      | jména, adresy, data narození, CRM ID, čísla dokladů, osobní čísla, e-maily a volné texty se do Silver nepřenášejí |

#### Pravidla po tabulkách

##### `silver_cestujici` ← CESTUJICI
- Nepřenáší se: jméno, datum narození, adresa, CRM ID, číslo dokladu. Zůstává `person_sk`, `nationality`,
  `document_type`, `residence_city` (obec z adresy) a `birth_year`.
- WARN: chybí jméno (P01), nepravděpodobné datum narození – před 1920 nebo v budoucnosti (P02, `birth_year` je pak
  `NULL`), chybí datum narození (P03), státní příslušnost (P04), typ dokladu (P05).

##### `silver_revizor` ← REVIZOR
- Nepřenáší se osobní číslo zaměstnance. `valid_to = NULL` = revizor je stále platný (ponecháno).
- WARN: `valid_to` před `valid_from` (R01), `is_current` neodpovídá `valid_to` (R02).

##### `silver_prepravni_kontrola` ← PREPRAVNI_KONTROLA
- `inspection_at` = datum + čas kontroly, doplněna `inspection_hour`; `person_id` přejmenováno na `person_sk`.
- `zoppk_number = NULL` u kontrol zaplacených na místě je očekávané (ponecháno).
- WARN: neznámý revizor (K01), kontrola mimo platnost revizora (K02), neznámá osoba (K03), neznámý druh dopravy (K04),
  `paid_on_site` neodpovídá vyplnění ZOPPK (K05), záznam vytvořen před kontrolou (K06), chybí čas kontroly (K07).
- ERROR: kontrola v budoucnosti (K90).

##### `silver_pohledavka` ← POHLEDAVKA
- Doplněno `paid_success_amount` = součet úspěšných plateb.
- WARN: neznámá kontrola (H01), lhůty před datem vystavení (H02), přirážka vyšší než původní (H03), dluh vyšší než
  přirážka (H04), stav PAID s nenulovým dluhem (H05), stav PAID, ale zaplaceno méně (H06).
- ERROR: záporná částka (H90).

##### `silver_platba` ← PLATBA
- `variable_symbol = NULL` u plateb na místě je očekávané (ponecháno).
- WARN: neznámá pohledávka (M01), záznam vytvořen před platbou (M02).
- ERROR: platba v budoucnosti (M90), nulová nebo záporná částka (M91).

##### `silver_collection_vymahani` ← COLLECTION_VYMAHANI
- Doplněno `action_step` (1 upomínka → 2 předání → 3 soud → 4 exekuce). `external_party_id = NULL` u upomínek je
  očekávané.
- WARN: neznámá pohledávka (C01), neznámý typ kroku (C02), záporné náklady (C03).
- ERROR: krok v budoucnosti (C90).

##### `silver_claim_reklamace_pokuty` ← CLAIM_REKLAMACE_POKUTY
- Časy s artefaktem `.999` ms zaokrouhleny dolů na celé sekundy. Doplněno `resolution_days`.
- `resolved_at` / `resolution = NULL` u otevřených reklamací je očekávané.
- WARN: neznámá kontrola (L01), reklamace podaná před kontrolou (L02), stav neodpovídá datu vyřízení (L03), přirážka
  po reklamaci vyšší než před ní (L04).
- ERROR: vyřízení v budoucnosti (L90), vyřízení před podáním (L91).

##### `silver_refund` ← REFUND
- WARN: neznámá reklamace (F01) nebo platba (F02), vratka vyšší než platba (F03), vráceno dřív, než byla vratka
  založena (F04).
- ERROR: vratka v budoucnosti (F90), nulová nebo záporná částka (F91).

##### `silver_podnet_cestujiciho` ← PODNET_CESTUJICIHO
- Nepřenáší se: jméno, příjmení, e-mail, text podnětu. `incident_at` = datum + čas incidentu. `line_id` je
  normalizované číslo linky, `line_reported` a `stop_reported` jsou původní texty cestujícího.
- WARN: incident po podání podnětu (S01), neznámý druh dopravy (S02), číslo linky v nenormalizovaném tvaru (S03),
  zastávka nenapárovaná (S04).
- ERROR: vyřízení v budoucnosti (S90), vyřízení před podáním (S91).

## Kvalita dat

### Výsledky posledního běhu

Běh `nb_silver` 9. 11. 2026.

| Tabulka | Bronze | Úplné duplicity | Duplicitní klíč | Karanténa | Silver |
| --- | ---: | ---: | ---: | ---: | ---: |
| `silver_cestujici` | 61964 | 0 | 0 | 0 | 61964 |
| `silver_revizor` | 300 | 0 | 0 | 0 | 300 |
| `silver_prepravni_kontrola` | 5000 | 0 | 0 | 0 | 5000 |
| `silver_pohledavka` | 5000 | 0 | 0 | 0 | 5000 |
| `silver_platba` | 4582 | 0 | 0 | 1 | 4581 |
| `silver_collection_vymahani` | 976 | 0 | 0 | 0 | 976 |
| `silver_claim_reklamace_pokuty` | 450 | 0 | 0 | 2 | 448 |
| `silver_refund` | 147 | 0 | 0 | 0 | 147 |
| `silver_podnet_cestujiciho` | 809 | 0 | 0 | 11 | 798 |

Ve zdroji nejsou duplicitní řádky ani duplicitní klíče – deduplikace v Silver je pojistka pro budoucí načítání.

**Pravidla, která v datech našla porušení** (ostatní pravidla: 0):

| Pravidlo | Závažnost | Porušení | Co to znamená / rozhodnutí |
| --- | --- | ---: | --- |
| P01_NAME_MISSING | WARN | 5 | osoba bez jména – ponechána (je potřeba kvůli vazbě na kontroly), jméno do Silver stejně nejde |
| P02_BIRTHDATE_IMPLAUSIBLE | WARN | 1353 | narození před rokem 1920 – `birth_year = NULL`, řádek zůstává |
| P04_NATIONALITY_MISSING | WARN | 1 | chybí státní příslušnost – ponecháno jako `NULL` |
| P05_DOCUMENT_MISSING | WARN | 1 | chybí typ dokladu – ponecháno jako `NULL` |
| K02_INSPECTOR_NOT_VALID | WARN | 1 | kontrola revizorem mimo období jeho platnosti (otázka DPP č. 7) – ponecháno s příznakem |
| H06_PAID_BUT_UNDERPAID | WARN | 12 | pohledávka ve stavu PAID, ale úspěšné platby jsou nižší než přirážka – ponecháno s příznakem |
| M90_PAYMENT_IN_FUTURE | ERROR | 1 | platba s časem po okamžiku načtení – karanténa |
| L02_SUBMITTED_BEFORE_INSPECTION | WARN | 2 | reklamace podaná dřív než samotná kontrola – ponecháno s příznakem |
| L90_RESOLVED_IN_FUTURE | ERROR | 2 | reklamace vyřízená v budoucnosti – karanténa |
| S01_INCIDENT_AFTER_SUBMISSION | WARN | 169 | incident nastal až po podání podnětu – ponecháno s příznakem (k ověření s DPP) |
| S03_LINE_NOT_NORMALIZED | WARN | 393 | linka zadaná textem (`bus 119`) – normalizovaná hodnota je v `line_id` |
| S04_STOP_NOT_MATCHED | WARN | 183 | podnět bez napárované zastávky (`stop_id = NULL`) – ponecháno |
| S90_RESOLVED_IN_FUTURE | ERROR | 11 | podnět vyřízený v budoucnosti – karanténa |

Pravidla „v budoucnosti“ se porovnávají s časem načtení, takže počty se s dalšími načteními mohou měnit.

## Provoz

Každý ingest zapisuje řádek do `meta.run_log` (stav, počty řádků, `watermark_to`), i při chybě. Automatické opakování je
vypnuté. SLO čerstvosti a upozornění na selhání: zatím nevyplněno.

## Přístupy a osobní údaje

- Do Silver se nepřenášejí jména, adresy, data narození, čísla dokladů, e-maily ani volné texty.
- Klasifikace sloupců je v `docs/klasifikace/`, zatím jen vzor guildy pro `bronze.cestujici`.
- Tajemství patří do Azure Key Vaultu, nikdy do kódu. Pseudonymizace HMAC a matice rolí: zatím nevyplněno.

## Business otázky

Zatím nevyplněno.

## Volby v rámci standardu

- Původní Delta tabulky z Fabric SQL používají `deletionVectors`. V knihovně `deltalake` 1.5.0 je metoda
  `to_pyarrow_table()` kvůli této funkci odmítla načíst. V `nb_bronze_migrace` proto používáme
  `QueryBuilder` ze stejné knihovny. Výsledek dotazu převádíme na `pyarrow.Table` pro zálohu a zápis do Bronze.
- Azure SQL načítáme notebookem `nb_ingest_azure_sql`, ne Copy jobem: jde po částech a sám zapisuje `meta.run_log`.
- `nb_silver_ticket_sale` sestavuje tabulky celé znovu ze všech dávek Bronze, ne přes watermark a MERGE. První pozorovaný čas
  zápisu potřebuje i nejstarší dávku a výsledek je při opakování stejný.
- `APP_SESSION` jsme načetli celou najednou, standard mezi velké tabulky řadí jen `APP_EVENT` a `TICKET_SALE`.

## Odchylky od standardu

| Odchylka | Důvod |
| --- | --- |
| Při migraci jsme ponechali původní tabulky v `dbo` (`drop_old_tables = False`) | `nb_silver` stále čte `dbo.bronze_*` a používá `_loaded_at`. Před úklidem ověříme zálohy i přechod Silver na nové vstupy. |
| `nb_bronze_migrace` čte `dbo.legacy_bronze_*`, ne `dbo.bronze_*` | `dbo.bronze_*` už technické sloupce mají, převod by je zdvojil |
| První snímek GTFS a zastávek PID je až z 1. 1. 2027, ne z doby před 13. 12. 2026 | starší snímky byly v lakehouse `lh_dpp`, který jsme smazali, a zpětně je stáhnout nejde. Změnu jízdních řádů 13. 12. proto historizace nezachytí |
| `INSPECTION_TIME` a `INCIDENT_TIME` jsou v Bronze timestamp s datem 1970-01-01, ne text | tak je načetl JDBC ovladač v milníku 1 a zdroj se znovu nečte |

## Předpoklady

- Časy v Azure SQL bereme jako `Europe/Prague`, zóna není ověřená (`tz_verified = false` v `meta.sources`).
  Proti mluví 19 řádků `TICKET_SALE` s časem v hodině, která 29. 3. 2026 v Praze neexistovala. K ověření s vyučujícími.

## Kontrola

Pull Requesty kontroluje CI guildy (`.github/workflows/pr_check.yaml`). PR do `main` schvaluje jiný člen než autor.

## Použití AI

Při návrhu notebooků a psaní dokumentace jsme používali Claude. Codex pomohl s diagnostikou chyby
`DeltaProtocolError`, úpravou čtení v `nb_bronze_migrace` a aktualizací README. Kód jsme prošli,
spustili ve Fabricu a plně za něj odpovídáme.

## Milníky

### Milník 1 – přehled

Původní načtení 9. 11. 2026 proběhlo přes JDBC v PySparku. Ovladač uložil `INSPECTION_TIME` a
`INCIDENT_TIME` jako timestamp s datem 1970-01-01. Migrace tyto hodnoty zachovala.

Diagram zachycuje historický postup. **PySpark je nyní zakázaný.** Notebooky `nb_bronze_load` a
`nb_bronze_check` už nespouštíme, protože by znovu přistoupily k Fabric SQL.

```mermaid
flowchart LR
    src[("SQL_4IT433<br/>dbo, 9 tabulek")] -- nb_bronze_load --> bronze["bronze_*<br/>přesná kopie + _loaded_at"]
    bronze -- nb_bronze_check --> check["ops_bronze_count_check"]
    bronze -- nb_silver --> silver["silver_*"]
    silver --- q["silver_dq_quarantine<br/>ops_dq_result"]
```

### Milník 2 – rozšíření datové platformy

#### Načtení dat z Azure SQL

1. načtení šesti tabulek ze `sqdb4it433` do schématu `bronze` v lakehouse `lh_team_06` proběhlo 21. 12. 2026 (původně
plánováno na 22. 12.). Výsledky jsou v sekci [Načtení Azure SQL](#načtení-azure-sql).

#### Migrace Bronze a rozšíření Silver

[Migrace Fabric SQL](#migrace-fabric-sql) je dokončená. Dalším krokem je přepojit `nb_silver` na
`bronze.<tabulka>` a při časových kontrolách převádět `_ingested_at` z textu na timestamp v UTC.

Pro rozšíření Silver ověříme, které tabulky, sloupce a vazby potřebujeme
pro otázky DPP 2b, 4a a 6b. U případných odchylek od standardů guild
uvedeme, čeho se týkají a proč jsme je zvolili.
