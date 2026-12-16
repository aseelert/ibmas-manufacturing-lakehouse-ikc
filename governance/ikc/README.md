# IKC Governance — Manufacturing Lakehouse

Business glossary, classifications, data classes and governance rules for the
Manufacturing Lakehouse demo, targeting **IBM Knowledge Catalog (watsonx.data Intelligence)**
on CPD / IBM Software Hub. The artifacts are written in German, matching the
manufacturing source data (SAP-style production orders, quality complaints,
machine states) that flows Bronze → Silver → Gold via dbt / watsonx.data Presto + Iceberg.

These CSVs are the **source of truth** for the import: edit them here, in git, and never in
the IKC UI. They began as the output of `scripts/governance/build_artifacts.py` from
`governance/design/*.json`, but have been edited directly since, so the design JSON now
describes only the original core (18 of the 96 data classes, 75 of the 100 terms) and
`build_artifacts.py` refuses to overwrite them (`--force-overwrite` to reset deliberately).
After an edit run `validate_dataclasses.py`, then `bin/demo governance` (`governance check`
is the read-only diff). The pipeline, ordering rationale and provisioner options are in
[`../README.md`](../README.md).

---

## Category structure

Root category: **`Manufacturing Lakehouse`**. Every other category, term, data class and
rule hangs off it. The path separator is `>>`.

```
Manufacturing Lakehouse
├── Fertigung                      32 terms · 28 data classes · 8 rules
├── Qualität                       16 terms · 13 data classes · 5 rules
├── Anlagen und Maschinen           8 terms · 10 data classes · 3 rules
├── Stammdaten und Organisation    14 terms · 13 data classes
├── Kennzahlen                     18 terms · 20 data classes · 1 rule
└── Data Governance                12 terms · 12 data classes · 2 rules
                                   + the 4 classifications
```

Rule counts per category are from `06_rules.csv` (8+5+3+1+2 = 19).

---

## Files

All files are in `governance/ikc/`. Counts are rows with a non-empty `Name`
(or all data rows where noted), read with Python `csv`.

| Step | File | Artifact type | Count | Notes |
|------|------|---------------|-------|-------|
| 1 | `01_categories.csv` | `category` | 7 | root `Manufacturing Lakehouse` + 6 children |
| 2 | `03_classifications.csv` | `classification` | 4 | `Intern`, `Vertraulich`, `Mitbestimmungspflichtig`, `Freitext mit Personenbezugsrisiko`; all in `Data Governance`, no parents |
| 3 | `02_business_terms.csv` | `glossary_term` | 100 | base pass: name, category, description, tags (90 terms tagged), abbreviations (19 terms) — no relationships |
| 3b | `02b_term_relationships.csv` | `glossary_term` | 70 terms in 105 rows | second term pass: Related Terms, Type of Terms, Part of Terms, Synonyms |
| 4 | `04_data_classes.csv` | `data_class` | 96 | all `Enabled=true`; each has an XML regex `Definition`; all 96 carry a Related Term (85 distinct terms), 22 carry a Classification (Intern 15, Vertraulich 3, Mitbestimmungspflichtig 3, Freitext mit Personenbezugsrisiko 1); 90 are `Regex`, 6 name-only (`OtherMatchingCriteria`) on purpose |
| 5 | `06_rules.csv` | `rule` | 19 | governance policy rules (name, category, description) |

There is **no `05_*` file**: the provisioner's optional `reference_data` stage has no
CSV here and is skipped. `ikc/_archive/` is empty. The 02b file is optional in the sense
that the base terms are valid without it, but it is part of the normal import.

Related file outside this folder: `governance/enrichment/abbreviation0.csv`
(42 abbreviation rows, e.g. `Abteilung,ABT,DEPT`), used by metadata enrichment to
expand column-name abbreviations. It is not imported as an IKC artifact.

### 02b layout

The 105 rows of `02b_term_relationships.csv` cover **70 terms**. A primary row carries
the term name; continuation rows have an **empty Name** and carry one further
relationship value each. Of the rows: 60 fill Related Terms, 26 Type of Terms, 13 Part of
Terms, 6 Synonyms (a row fills one column). Relationship values are full `>>` paths to
published terms.

The six name-only data classes (`OtherMatchingCriteria`, no value regex, on purpose) are
`MFG Personalschluessel`, `MFG Fertigungssteuererschluessel`,
`MFG Arbeitsplatzverantwortlichenschluessel`, `MFG Reklamationsgrund`, `MFG Abschlussdatum`
and `MFG Kafka Metadaten`: the column name is the only reliable signal.

---

## Two traps that silently lose data

!!! danger "Classifications must be the FULL `>>` path"
    In `04_data_classes.csv` the `Classifications` value is
    `Manufacturing Lakehouse >> Data Governance >> Intern`. A **bare name** (`Intern`)
    imports and publishes without any error and the link is **silently dropped**.
    Proven: one class re-imported with the full path got its `classifications`
    relationship. After the import the provisioner reads every class back and repairs
    gaps once (see [`../README.md`](../README.md)), but do not rely on that: write the
    full path. The same rule holds for `Related Terms` and every other reference.

!!! danger "Related Terms are symmetric - one term at a time loses links"
    IKC stores `Related Terms` / `Synonyms` on both terms. A per-term import with
    `merge_option=all` **replaces** that term's whole set and so deletes the reverse
    links written earlier (23 links were lost). Always import the entire
    `02b_term_relationships.csv` in one request - `bin/demo governance` does - and
    never hand-import a single term's rows.

---

## Naming rules

- **Data class name prefix `MFG `** (e.g. `MFG Fertigungsauftragsnummer`). Data class
  names are globally unique across the IKC instance, which also holds IBM's ~165
  built-in data classes; the prefix avoids collisions.
- **XML `DataClass id=` prefix `MFG_`** (e.g. `id="MFG_Fertigungsauftragsnummer"`,
  `name="MFG Fertigungsauftragsnummer"`). All 96 definitions follow it.
- **Category path separator is `>>`** — not `/` or `>`. A term's `Category` is the
  full path from the root: `Manufacturing Lakehouse >> Fertigung`.
- **Multiple values = multiple rows.** Tags, Classifications and Related Terms (and in
  02b Type of / Part of / Synonyms) take one value per continuation row. A comma inside
  a cell is rejected (`GIM00015E`).

---

## Import order

Classifications must come before business terms (terms reference them), and published
terms must exist before data classes bind to them. File numbers are not sequential
by design.

```
01_categories  →  03_classifications  →  02_business_terms  →  02b_term_relationships
              →  04_data_classes  →  (05 reference data: none)  →  06_rules
```

`bin/demo governance` waits after categories, classifications and terms until each artifact
is confirmed PUBLISHED (budget `IKC_PUBLISH_WAIT_SECONDS`, default 300) and stops with exit 1
before the next stage if it is not; after the data classes it re-reads each class and
re-imports once any whose Classifications / Related Terms are missing.

**Publish after every import.** IKC resolves references only against published
artifacts; an unpublished predecessor makes the reference silently inert. Publishing
is a workflow: claim and complete each task in the workflow inbox (the provisioner
does this itself, or use the MCP inbox tools).

Imports use `merge_option=all`, which replaces an artifact's values, so re-running is
safe and updates in place.

---

## Importing, publishing and verifying

```bash
bin/demo governance              # import every CSV in order and publish after each stage
bin/demo governance check        # read-only diff of the CSVs against what is published (exit 0 = 0 differences)
bin/demo status --section ikc    # CSVs, abbreviation file, glossary published vs CSV (per name),
                                 # and the catalog/project/connection/MDI/MDE by their WXD_CPD_* names
bin/demo run-all --rerun-ikc     # governance + catalog in one go
```

`bin/demo governance` wraps `scripts/governance/provision_ikc.py`; `--drop` wipes and
rebuilds the model scoped by category ID under the root (asks for the word `DELETE`).
After publishing, run `bin/demo catalog --run` so metadata enrichment assigns the
business terms and data classes to the silver/gold columns.

---

## Terms without a data class (on purpose)

A data class binds to a term through its `Related Terms` column; the 96 classes bind to
85 distinct terms (several classes may share one term, e.g. the columns of `Berichtsmonat`).
The other **15 of the 100 terms** have no class by design: they describe a concept, a
synonym or a KPI that is not a column of its own, so there is nothing for a column-name
filter to match. Where a real column exists the term does have a class (for example
`Fehlerhauptcode`, `Erstellerabteilung`, `QM-Abteilung`, `Arbeitsplatzverantwortlicher`,
`Bearbeitungsklasse`, `Betriebszustandsbeschreibung`).

| Group | Terms (count) | Why no class |
|-------|---------------|--------------|
| Umbrella / concept | `Personalschlüssel`, `Fertigungsauftrag`, `Arbeitsvorgang`, `Rückmeldung`, `Menge`, `Termin`, `Reklamation`, `Reklamationsposition`, `Fehlerart`, `Ausschuss` (10) | Oberbegriff or entity over several columns; the columns are covered by the specific child terms (`Disponent`, `Fertigungssteuerer`, `Arbeitsplatzverantwortlicher`, `Fehlerhauptcode`, `Fehlerbezeichnung`, `Eingeplanter Ausschuss`, ...) or are row-level concepts with no column of their own |
| Synonym | `Produktionsauftrag`, `Beanstandung`, `Maschinenstatus` (3) | Only a search alias for `Fertigungsauftrag`, `Reklamation`, `Betriebszustand`; no source field of its own |
| KPI | `Ausschussquote`, `Reklamationsquote` (2) | `Ausschussquote` is the umbrella over the geplante, ungeplante and Vorgangs-Ausschussquote (each has a class); `Reklamationsquote` is not materialised in any gold table yet |

Recompute the list after an edit:

```bash
.venv/bin/python - <<'E'
import csv
dc = list(csv.DictReader(open('governance/ikc/04_data_classes.csv', encoding='utf-8', newline='')))
tm = [r for r in csv.DictReader(open('governance/ikc/02_business_terms.csv', encoding='utf-8', newline='')) if r['Name']]
bound = {r['Related Terms'] for r in dc}
print([r['Name'] for r in tm if r['Category'] + ' >> ' + r['Name'] not in bound])
E
```

Person keys and departments are split one class per term: `MFG Personalschluessel` (Disponent),
`MFG Fertigungssteuererschluessel`, `MFG Arbeitsplatzverantwortlichenschluessel`,
`MFG Erstellerabteilung`, `MFG QM-Abteilung` and `MFG Abteilungsschluessel` (CoC key only).

---

## Recount

```bash
python3 - <<'E'
import csv, glob, collections
for f in sorted(glob.glob('governance/ikc/*.csv')):
    r = list(csv.DictReader(open(f, encoding='utf-8-sig')))
    print(f, len(r), collections.Counter(x['Artifact Type'] for x in r))
E
```
