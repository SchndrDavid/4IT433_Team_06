# 4IT433 – tým 06: datová platforma DPP v Microsoft Fabric

Semestrální projekt 4IT433 (VŠE, ZS 2026/27). Workspace DEV týmu 06, lakehouse `lh_team_06` s vrstvami **Bronze**
a **Silver** nad interní databází DPP `SQL_4IT433` (workspace `4IT433_SQL`, schéma `dbo`).

## Tým

Tým 06, GitHub: `SchndrDavid` (správce repozitáře), `hroudic16`, `davanastasiii`, `unsweetenedlemonade`, `verv03`.
Rozdělení rolí: zatím nevyplněno.

## Architektura

Zdroje → Python notebooky (bez Sparku) → schéma `bronze` → schéma `silver`, provozní tabulky ve schématu `meta`.
Pojmenování, technické sloupce a rozsah se řídí [standardy guildy](https://github.com/MrLogEN/4it433-git-guild/tree/main/standards).
Tabulky z milníku 1 jsou zatím v `dbo`, viz [Odchylky od standardu](#odchylky-od-standardu).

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
| Fabric SQL `SQL_4IT433` | načteno 9. 11. 2026, převod `nb_bronze_migrace` | `bronze.<tabulka>` | 1× | interní |
| Azure SQL `sqdb4it433` | `nb_ingest_azure_sql` | `bronze.<tabulka>` | 2× | interní |
| PID GTFS | `nb_ingest_gtfs` | `bronze.gtfs_*` | 2× | [PID](https://pid.cz/o-systemu/opendata/) |
| PID seznam zastávek | `nb_ingest_pid` | `bronze.pid_stops` | 2× | [PID](https://pid.cz/o-systemu/opendata/) |
| Open-Meteo | `nb_ingest_openmeteo` | `bronze.openmeteo_hourly` | 1× | [Open-Meteo](https://open-meteo.com/en/licence) |
| Nager.Date | `nb_ingest_nager` | `bronze.nager_holidays` | 1× | [Nager.Date](https://github.com/nager/Nager.Date/blob/main/LICENSE) |
| ČSÚ | `nb_ingest_csu` (chybí URL) | `bronze.csu_accommodation` | 1× | [ČSÚ](https://csu.gov.cz/podminky_pro_vyuzivani_a_dalsi_zverejnovani_statistickych_udaju_csu) |
| Městské části | `nb_ingest_praha` (chybí URL) | `bronze.praha_districts` | 1× | [opendata.praha.eu](https://opendata.praha.eu) |

## Sběr dat a kapacita

- Limit týmu je 5 % denní kapacity. Povolený je jen Python notebook bez Sparku, po práci se session zastavuje.
- Velké tabulky Azure SQL (`TICKET_SALE`, `APP_EVENT`) se načítají po měsících, každá část jen jednou.
- Denní sběr z Golemia zajišťuje `nb_daily_collector` v lakehouse `lh_dpp` (v tomto repozitáři zatím není).

### Načtení Azure SQL krok za krokem

Notebook `nb_ingest_azure_sql`, mění se jen buňka parametrů. **Každý krok spusťte jen jednou**, zápis řádky přidává.

1. Kontrola časů: `time_check = "true"`, pro `TICKET_SALE` s `time_column = "UPDATED_AT"` a pro `APP_EVENT`
   s `time_column = "EVENT_TIMESTAMP"`. Nic nenačte. Potom vraťte `time_check = "false"`.
2. Malé tabulky: `source_tables = "APP_USER,APP_SESSION,APP_CAMPAIGN,APP_STORE_REVIEW"`, `time_column` prázdné.
3. `TICKET_SALE` a pak `APP_EVENT` se stejným `time_column` jako v kroku 1, postupně:

   | Část | `time_from` | `time_to` |
   | --- | --- | --- |
   | 1 | prázdné | `2026-02-01` |
   | 2 | `2026-02-01` | `2026-03-01` |
   | 3 | `2026-03-01` | `2026-04-01` |
   | 4 | `2026-04-01` | `2026-05-01` |
   | 5 | `2026-05-01` | `2026-06-01` |
   | 6 | `2026-06-01` | `2026-07-01` |
   | 7 | `2026-07-01` | `2026-08-01` |
   | 8 | `2026-08-01` | prázdné |

4. Jen když krok 1 našel řádky bez převoditelného času: `time_column`, `time_from` i `time_to` prázdné a
   `sql_where = "TRY_CONVERT(datetime2, [UPDATED_AT]) IS NULL"` (u `APP_EVENT` sloupec `EVENT_TIMESTAMP`).
5. V `meta.run_log` mají být všechny běhy `SUCCESS` a součet `rows_written` u tabulky se rovná počtu z kroku 1.

Když část skončí `FAILED`, nejdřív smažte řádky s jejím `_run_id`, teprve pak ji zopakujte.

## Tabulky

### Bronze

- **Přesná kopie zdroje:** názvy sloupců, datové typy i hodnoty beze změny, navíc jen `_loaded_at` (čas načtení).
- **Nástroj (načtení 9. 11. 2026):** PySpark notebook, čtení přes JDBC s tokenem identity, která notebook spouští (žádné heslo v kódu).
- **Opakované spuštění bez duplicit:** každá tabulka se zapisuje v režimu `overwrite` – při dalším běhu se celá
  nahradí aktuálním stavem zdroje.
- Sloupce typu `time` (`INSPECTION_TIME`, `INCIDENT_TIME`) převede JDBC ovladač na timestamp s datem 1970-01-01;
  čas dne zůstává zachovaný, datum se k němu připojuje až v Silver.

#### Kontrola počtů řádků

Počty v Bronze počítá notebook `nb_bronze_check` (kontrolní kód je v repozitáři), výsledek ukládá i do tabulky
`ops_bronze_count_check`. Výsledek běhu 9. 11. 2026:

| Tabulka | Počet ve zdroji | Počet v Bronze | Shoda |
| --- | ---: | ---: | :---: |
| CESTUJICI → `bronze_cestujici` | 61964 | 61964 | ✅ |
| REVIZOR → `bronze_revizor` | 300 | 300 | ✅ |
| PREPRAVNI_KONTROLA → `bronze_prepravni_kontrola` | 5000 | 5000 | ✅ |
| POHLEDAVKA → `bronze_pohledavka` | 5000 | 5000 | ✅ |
| PLATBA → `bronze_platba` | 4582 | 4582 | ✅ |
| COLLECTION_VYMAHANI → `bronze_collection_vymahani` | 976 | 976 | ✅ |
| CLAIM_REKLAMACE_POKUTY → `bronze_claim_reklamace_pokuty` | 450 | 450 | ✅ |
| REFUND → `bronze_refund` | 147 | 147 | ✅ |
| PODNET_CESTUJICIHO → `bronze_podnet_cestujiciho` | 809 | 809 | ✅ |

Opakované spuštění `nb_bronze_load` tabulky přepíše, počty zůstávají stejné jako ve zdroji (žádné duplicity).

### Silver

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

- Azure SQL načítáme notebookem `nb_ingest_azure_sql`, ne Copy jobem: jde po částech a sám zapisuje `meta.run_log`.

## Odchylky od standardu

| Odchylka | Důvod |
| --- | --- |
| Tabulky milníku 1 zůstávají v `dbo` i po převodu do `bronze` | `nb_silver` z nich čte, smažou se až po jeho úpravě |
| `nb_bronze_migrace` čte `dbo.legacy_bronze_*`, ne `dbo.bronze_*` | `dbo.bronze_*` už technické sloupce mají, převod by je zdvojil |
| `INSPECTION_TIME` a `INCIDENT_TIME` jsou v Bronze timestamp s datem 1970-01-01, ne text | tak je načetl JDBC ovladač v milníku 1 a zdroj se znovu nečte |

## Předpoklady

- Časy v Azure SQL bereme jako `Europe/Prague`, zóna není ověřená (`tz_verified = false` v `meta.sources`).

## Kontrola

Pull Requesty kontroluje CI guildy (`.github/workflows/pr_check.yaml`). PR do `main` schvaluje jiný člen než autor.

## Použití AI

Při návrhu notebooků a psaní dokumentace jsme používali AI asistenta (Claude). Kód jsme prošli, spustili ve Fabricu
a plně za něj odpovídáme.

## Milníky

### Milník 1 – přehled

```mermaid
flowchart LR
    src[("SQL_4IT433<br/>dbo, 9 tabulek")] -- nb_bronze_load --> bronze["bronze_*<br/>přesná kopie + _loaded_at"]
    bronze -- nb_bronze_check --> check["ops_bronze_count_check"]
    bronze -- nb_silver --> silver["silver_*"]
    silver --- q["silver_dq_quarantine<br/>ops_dq_result"]
```

| Notebook          | Co dělá                                                                       |
| ----------------- | ----------------------------------------------------------------------------- |
| `nb_bronze_load`  | načte všech 9 tabulek ze zdroje do `bronze_<tabulka>`                         |
| `nb_bronze_check` | porovná počty řádků zdroj vs. Bronze, výsledek do `ops_bronze_count_check`    |
| `nb_silver`       | z každé `bronze_*` vytvoří `silver_*`, vyhodnotí pravidla kvality dat         |

Pořadí spuštění: `nb_bronze_load` → `nb_bronze_check` → `nb_silver`. Po doběhnutí se Spark session zastavuje
(sdílená kapacita).

### Milník 2 – plán rozšíření datové platformy

#### Načtení dat z Azure SQL

Na 22. 12. 2026 je naplánované načtení šesti tabulek ze zdroje
`DB_AZ_Mirrored_sqdb4it433` do schématu `bronze` v lakehouse `lh_team_06`.

- Přesný čas slotu a odpovědná osoba: doplnit po domluvě týmu.
- Seznam tabulek a způsob načtení: doplnit po ověření ve Fabricu.
- Po načtení porovnáme počty řádků a ověříme záznam v `meta.run_log` včetně `watermark_to`.
- Při použití Copy Jobu spustíme po načtení `nb_bronze_run_log`.

#### Migrace Bronze a rozšíření Silver

Devět interních tabulek z Milníku 1 převedeme z `dbo.bronze_<tabulka>`
do `bronze.<tabulka>` podle standardu guildy. Před úklidem původních
tabulek ověříme počty řádků a dostupnost dat pro Silver.

Pro rozšíření Silver ověříme, které tabulky, sloupce a vazby potřebujeme
pro otázky DPP 2b, 4a a 6b. U případných odchylek od standardů guild
uvedeme, čeho se týkají a proč jsme je zvolili.
