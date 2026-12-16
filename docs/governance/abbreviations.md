# Custom abbreviation file for name expansion

`governance/enrichment/abbreviation0.csv` feeds the "Expand metadata" / name
generation step of metadata enrichment. Each row is `name,abbr1,...,abbrN`
(no header): `name` is the expanded business name that is suggested, the
abbreviations are what is matched in asset and column names, e.g.
`Werk,WERKS`. No `!` rows are used, so the built-in abbreviations stay active.
File names must be `abbreviation<n>.csv`, consecutive from `abbreviation0.csv`.

## How it was derived

Column names were collected from the raw seeds (`01-dbt/seeds/raw_*.csv`) and
the bronze/silver/gold `schema.yml`, split on `_`, and short tokens were
mapped to the name used in `governance/ikc/02_business_terms.csv` (German where
the glossary is German, English for generic tokens such as `qty`, `ts`, `pct`).
SAP field names (`WERKS`, `AUFNR`, `ARBPL`, `AUART`, `BME`) come from the
glossary Abbreviations column. Nothing was invented where the schema gave no
meaning.

Check it with `python3 scripts/governance/validate_abbreviations.py` (format
rules plus the share of abbreviation-like column tokens covered).

## Upload

Project: Import assets > Local file > Data asset, pick the file, then run the
enrichment with name expansion enabled. Globally: an administrator can upload
it as a custom abbreviation file for all projects. Not uploaded by this repo.

## Needs human review

- `FH_MC` -> Fehlerhauptcode: `FH` and `MC` are also listed alone; the split
  (Fehler-Hauptcode / main code) follows the glossary term, not a source spec.
- `REKT` -> Reklamationsart and `REKA` -> Reklamationsgrund: inferred from the
  glossary mapping `REKT_BEZ` to complaint_category and `REKA_GRUND` to
  complaint_reason_text.
- `REK_VORGANG_NR` -> Reklamationsnummer: Babtec complaint number, glossary-based.
- `PL`, `QM`, `VG`, `WE`, `ME`, `DT`, `NUM` are short and may match unrelated
  tokens; drop them if suggestions get noisy.
- `UOM`/`QTY` are English only (Unit of Measure, Quantity); the German
  Mengeneinheit/Menge rows deliberately do not repeat them to avoid one
  abbreviation mapping to two names.
- `TS` maps to Timestamp and Zeitstempel (`TST` only to the latter).
- `CoC` (`ABTEILUNG_ERSTELLER_CoC`) is not covered: its meaning is not defined
  anywhere in the schema or glossary.
- `ID` -> Identifier (English); `PCT`, `AVG`, `HRS`, `MIN` are generic.

Product documentation: [dbt](https://docs.getdbt.com/).
