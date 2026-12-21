## Co se mění
 
<!-- Jednou až třemi větami: co PR přináší a proč. -->
 
**Oblast:** <!-- ingest / bronze / silver / dq / gov / explore / sablony / ci / infra / docs / milnik -->
 
**Dotčené položky a tabulky:**
<!-- např. nb_silver_cestujici, silver.cestujici -->
 
## Jak bylo ověřeno
 
<!-- Co jste spustili a s jakým výsledkem. Výstupy kontrol nebo screenshot přiložte sem. -->
 
## Checklist autora
 
- [ ] Název PR a commit zprávy odpovídají [konvenci commit zpráv](https://github.com/MrLogEN/4it433-git-guild/blob/main/standards/commit.md)
- [ ] V kódu nejsou tokeny, hesla ani klíče
- [ ] V repozitáři nejsou data (parquet, CSV, výstupy)
- [ ] Názvy položek, tabulek a sloupců odpovídají [konvenci pojmenování](https://github.com/MrLogEN/4it433-git-guild/blob/main/standards/pojmenovani_tabulek.md)
- [ ] README je aktualizované
- [ ] Nové nebo změněné sloupce jsou v datovém slovníku včetně klasifikace
- [ ] PR do `main` jde z větve `dev` (u PR do `dev` netýká se), viz [model větví](https://github.com/MrLogEN/4it433-git-guild/blob/main/standards/model_vetvi.md)

## Ověření dat ve Fabricu
 
<!-- Zaškrtněte, nebo napište „netýká se“. -->
 
- [ ] Počty řádků v Bronze odpovídají zdroji
- [ ] Opakované spuštění nevytvořilo duplicity
- [ ] DQ kontroly prošly, vadné řádky jsou v karanténě
- [ ] Osobní údaje v Silver jsou pseudonymizované

## Pro reviewera
 
<!-- Na co se zaměřit, co je sporné, co zůstává na příště. -->
 
