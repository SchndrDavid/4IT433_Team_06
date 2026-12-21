# Pokyny pro AI agenty

Tento repozitář je týmový projekt předmětu 4it433 v MS Fabric a na GitHubu.

## Kde jsou pravidla

Závazná pravidla práce s Gitem a GitHubem určuje guilda Git, CI/CD a governance v repozitáři [MrLogEN/4it433-git-guild](https://github.com/MrLogEN/4it433-git-guild). Platí jen to, co je ve větvi `main` ve složce `standards/`. Než něco commitneš, pojmenuješ nebo navrhneš, přečti si příslušný soubor. Shrnutí níže je jen orientační, při rozporu platí guildovní standard.

| Standard | Kdy ho číst |
| --- | --- |
| [Konvence commit zpráv](https://github.com/MrLogEN/4it433-git-guild/blob/main/standards/commit.md) | před každým commitem a před založením PR |
| [Model větví](https://github.com/MrLogEN/4it433-git-guild/blob/main/standards/model_vetvi.md) | před prací s větvemi, PR a releasy |
| [Konvence pojmenování](https://github.com/MrLogEN/4it433-git-guild/blob/main/standards/pojmenovani_tabulek.md) | při pojmenování položky ve Fabricu, tabulky nebo sloupce |
| [Standard Bronze](https://github.com/MrLogEN/4it433-git-guild/blob/main/standards/bronze.md) | před úpravou ingestu, tabulek Bronze, `meta.sources` a `meta.run_log` |
| [Standard Silver](https://github.com/MrLogEN/4it433-git-guild/blob/main/standards/silver.md) | před návrhem tabulky Silver, pravidla DQ nebo historizace |
| [Governance](https://github.com/MrLogEN/4it433-git-guild/blob/main/standards/governance.md) | před prací s osobními údaji, klasifikací sloupců, tajemstvími a logy |

## Nejdůležitější pravidla

- **Commit zprávy** mají tvar `oblast(předmět)!: popis`. Oblasti: `ingest`, `bronze`, `silver`, `dq`, `gov`, `explore`, `sablony`, `ci`, `infra`, `docs`, `milnik`. Popis je česky s diakritikou, začíná malým písmenem a podstatným jménem děje (`přidání`, `oprava`, `úprava`), nemá tečku na konci. Celý první řádek má nejvýš 72 znaků. Jedna oblast na commit. `!` označuje změnu, která rozbije navazující práci (schéma tabulky, přejmenování sloupce).
- **Názvy PR** mají stejný formát. PR vyplňuje šablonu `.github/pull_request_template.md` včetně checklistu.
- **Větve:** `main` je schválený stav, `dev` pracovní a je napojený na workspace DEV ve Fabricu. Do `main` se nikdy necommituje přímo, jen přes PR z `dev`, který schvaluje jiný člen týmu než autor. Větší úpravy dokumentace a CI jdou přes krátkodobou větev `docs/<popis>` nebo `ci/<popis>` z `dev` a PR zpět do `dev`. Historii `main` nikdy nepřepisuj. Historii `dev` přepiš jen při opravě zpráv commitů podle [postupu v modelu větví](https://github.com/MrLogEN/4it433-git-guild/blob/main/standards/model_vetvi.md#oprava-zprávy-commitu-v-dev) a jen na výslovný pokyn uživatele.
- **Fabric položky** jsou ve složce `fabric/` a commitují se z Fabricu přes panel Source control rovnou do `dev`, bez PR. Před commitem se ve Fabricu klikne na **Update**.
- **Pojmenování:** vše `snake_case`, malými písmeny, bez diakritiky.
    - položky: `lh_team_<číslo>`, `pl_<účel>`, `cj_<zdroj>`, `env_<účel>`; notebooky pro `silver`, `dq` a `gov` mají formát `nb_<vrstva>_<zdroj nebo tabulka>`
    - notebooky pro ingest do Bronze: `nb_ingest_<zdroj>` (`nb_ingest_gtfs`); ostatní notebooky Bronze: `nb_bronze_<účel>` (`nb_bronze_run_log`, `nb_bronze_migrace`)
    - průzkum dat jen v `nb_explore_*`; ty se nespouštějí z pipeline ani podle plánu a automaticky spouštěné notebooky průzkumný kód neobsahují
    - tabulky: jen ve schématech `bronze`, `silver`, `meta`, bez prefixu vrstvy v názvu (`bronze.cestujici`); karanténa ve schématu své vrstvy s prefixem `quarantine_` (`silver.quarantine_cestujici`)
    - prefixy `map_` (mapování) a `ref_` (číselníky) jen ve schématu `silver` podle [standardu Silver](https://github.com/MrLogEN/4it433-git-guild/blob/main/standards/silver.md#21-sch%C3%A9mata-a-tabulky)
    - průzkumné notebooky se commitují s oblastí `explore`
    - technické sloupce: `_source`, `_run_id`, `_ingested_at` (v Bronze text ISO 8601 v UTC, v Silver timestamp v UTC), `_valid_from`, `_valid_to`, `_is_current`, `_dq_issues` (Silver)
- **V kódu nejsou tokeny, hesla ani klíče** a **v repozitáři nejsou data** (parquet, CSV, výstupy).

## Kontroly v CI

Každý PR do `main` a `dev` spouští kontroly guildy (`.github/workflows/pr_check.yaml`): tajné klíče (gitleaks), lint (ruff), formát názvu PR a commit zpráv, standardy Fabricu (pojmenování položek a tabulek, Spark v noteboocích, v Silver noteboocích připojení ke zdroji a instalace knihoven, data v repozitáři), klasifikaci sloupců (`docs/klasifikace/*.yml`), povinné sekce README a u PR do `main` zdrojovou větev (jen z `dev`). Kontrola tajných klíčů a commit zpráv běží i při každém pushi do `dev`. Pokud kontrola selže, oprav příčinu dalším commitem, chybný název PR oprav přejmenováním PR. Všechny kontroly PR blokují. Kontrolu nevypínej, neobcházej a `.github/workflows/pr_check.yaml` neupravuj, spravuje ho guilda.

## Když si nejsi jistý

Když pravidlo ve standardech guildy chybí nebo je nejasné, zeptej se uživatele, místo abys ho vymýšlel. Změny pravidel se navrhují pull requestem do repozitáře guildy, ne v tomto repozitáři.
