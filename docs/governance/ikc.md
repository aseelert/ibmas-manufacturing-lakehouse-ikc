# IBM Knowledge Catalog Integration

Step 5 of 9: Govern it. A column called `Werk` means nothing to a manager, and a column that holds personal data should be marked as such. Governance fixes that: business terms say what a column means, data classes recognise it by its name or content, and rules say what must hold. [IBM Knowledge Catalog](https://www.ibm.com/docs/en/software-hub) keeps them, and in this demo they are written as CSV files, imported in a fixed order and published with one command. This page shows how. You need the tables from the previous steps; next, the terms are attached to real columns.

## Overview

[IBM Knowledge Catalog](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog) (IKC) provides the governance layer for the Medallion Lakehouse, connecting business semantics to technical data assets. Governance artifacts are authored as CSV files (edited by hand, in git) and imported through the REST API by `bin/demo governance`; nothing is uploaded in the UI.

<div class="workshop-path" markdown>
**Key insight:** Governance artifacts (business terms, data classes) are authored in CSV files under `governance/ikc/` and imported in a specific order. Once published, they can be linked to actual data columns via metadata enrichment.
</div>

## Relationship explorer

Every published artifact and every relationship, read live from IKC. Orange edges
are `classifies` — the data class → business term bindings. Click a node to see
its neighbours, search by name, or switch relationship types off to isolate one.

<div class="dashboard-embed">
  <iframe style="width:100%;height:640px;border:1px solid var(--md-default-fg-color--lightest);border-radius:8px" src="../../assets/dashboards/ikc-explorer.html"
          title="IKC relationship explorer — artifacts and their relationships"
          loading="lazy"></iframe>
</div>

[Open the explorer full screen](../assets/dashboards/ikc-explorer.html){ .md-button .md-button--primary target=_blank }

Regenerate it after any governance change:

```bash
.venv/bin/python scripts/analysis/export_ikc_graph.py    # read the cluster
.venv/bin/python scripts/analysis/build_ikc_explorer.py  # render the page
```

It reads the **cluster**, not the CSVs — so it shows the reciprocal relationships
IBM generates itself, which appear in no import file. IKC also creates
`has_type_of` and `has_part_of` reciprocals for every `Type of` / `Part of` row (26 and 13
stated links), and stores `Related Terms` and `Synonyms` on both terms. A graph built from
the import files would be missing every one of these.

| Artifact type | Count |
|---|---|
| Business terms | 100 |
| Data classes | 96 |
| Rules | 19 |
| Categories | 7 |
| Classifications | 4 |
| **Total** | **226** |

Relationship counts depend on the live cluster; the explorer page shows the current ones. The export of
2026-11-10 (after the reset and reload) holds **226 nodes and 579 edges**. Each edge group was checked
against the CSVs:

| Edge | Count | What (checked against the CSVs) |
|---|---|---|
| `in_category` | 219 | every term, data class, classification, rule and sub-category sits in one category |
| `related` | 216 | 120 term-to-term edges (the 60 stated `Related Terms` links, each stored on both terms) plus 96 term-to-data-class edges |
| `has_type_of` | 29 | the 26 stated `Type of` rows, plus 3 not in any row: `Menge` over `Rückgemeldete Ausschussmenge`, `Eingeplanter Ausschuss` and `Ungeplanter Ausschuss` (each is stated as a type of `Ausschuss`, which is a type of `Menge`; the transitive link is probably IBM-derived `[unverified]`) |
| `has_part_of` | 13 | the 13 stated `Part of` rows |
| `synonym` | 6 | the 6 stated `Synonyms` rows |
| `classifies` | 96 | data class to term, one per data class (the same 96 bindings the `related` group also carries from the term side `[unverified why the export holds both]`) |

Every stated link has an edge: none is missing.

!!! note "Scoped by category id, never by name"
    This instance is shared and carries two categories called `Data Governance`,
    one under each demo root. A name filter silently pulls the other demo's
    artifacts into the graph, so the exporter walks the subtree by **id**.

## Governance Artifact Types

| Artifact Type | Purpose | Example |
|---------------|---------|---------|
| **Categories** | Organize terms hierarchically | `Medallion Manufacturing >> Production` |
| **Business Terms** | Define business concepts | "Production Order", "Scrap Rate" |
| **Data Classes** | Pattern-match column values | Regex for order IDs, dates |
| **Classifications** | Tag sensitivity/usage | "Business Data", "Personal Data" |
| **Rules** | Document data governance policies | "Scrap rate must be 0-100%" |

## File Structure

```text
governance/ikc/
├── 01_categories.csv        # Category hierarchy
├── 02_business_terms.csv    # Business term definitions (base pass)
├── 02b_term_relationships.csv # Related / Type of / Part of / Synonyms (second pass)
├── 03_classifications.csv   # Classification tags
├── 04_data_classes.csv      # Pattern-matching data classes
├── 06_rules.csv             # Governance rules
└── README.md                # Import instructions
```

## Import Order (Critical)

Artifacts have dependencies — import in this exact order:

--8<-- "docs/snippets/governance-import-order.html"

!!! warning "Publish After Each Import"
    After importing each CSV, publish the artifacts via the IKC workflow inbox before proceeding to the next file.
    `bin/demo governance` does this itself and, after categories, classifications and terms,
    waits until the artifact API confirms every artifact PUBLISHED (`IKC_PUBLISH_WAIT_SECONDS`,
    default 300) - if not, it stops with exit 1 before the next stage.

## CSV Format Rules

### Category Separator

Use `>>` (double angle bracket), NOT `/`:

```csv
Name,Artifact Type,Category,Description
Production Order,glossary_term,Medallion Manufacturing >> Production,A manufacturing order from SAP
```

### Multiple Values

Use multiple rows (not comma-separated lists):

```csv
Name,Artifact Type,Category,Tags
Production Order,glossary_term,Medallion >> Production,
,,,manufacturing
,,,sap
,,,orders
```

### Data Class Names

Prefix custom data classes with `MFG ` to avoid collision with built-in IBM data classes:

```csv
Name,Artifact Type,Category,Description
MFG Order ID,data_class,Medallion >> Data Classes,Matches SAP order ID pattern
MFG Scrap Rate,data_class,Medallion >> Data Classes,Percentage value 0-100
```

## Data Class XML Definition

Data classes use XML regex patterns:

```xml
<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<DataClasses xmlns="http://www.ibm.com/infosphere/ia/classification/DataclassesDefinition">
  <DataClass id="MFG_OrderID" name="MFG Order ID"
             description="Matches SAP order ID"
             priority="100" active="true" provider="CUSTOM">
    <RegularExpressionClassifier scope="value">
      <RegularExpression>^[0-9]{10}$</RegularExpression>
    </RegularExpressionClassifier>
    <ColumnNameFilter>
      <ColumnNameRegularExpression>^(order_id|production_order)$</ColumnNameRegularExpression>
    </ColumnNameFilter>
  </DataClass>
</DataClasses>
```

## How the model is built

A few scripts, in this order. Only `provision_ikc.py` talks to the cluster, and it does so
entirely over the REST API — there is no UI step and nothing is uploaded by hand.

```text
governance/design/*.json          original design inputs (HISTORIC and PARTIAL: 18 of 96 classes, 75 of 100 terms)
        │
        │  scripts/governance/build_artifacts.py        validate only (--check)
        │     was the generator; the CSVs are now edited directly, so it refuses to
        │     overwrite them (--force-overwrite would drop what exists only in the CSVs)
        ▼
governance/ikc/*.csv              the artifact set — the source of truth, committed and reviewable
        │
        │  scripts/governance/validate_dataclasses.py   GATE       (offline)
        │     every value regex against the real seed values, every column-name
        │     regex against all 217 medallion columns, plus an over-match pass
        ▼
        │  scripts/governance/provision_ikc.py          PROVISION  (REST API)
        ▼
                    IBM Knowledge Catalog
```

```bash
# governance/ikc/*.csv are edited directly; build_artifacts.py only validates the old design
.venv/bin/python scripts/governance/build_artifacts.py --check
.venv/bin/python scripts/governance/validate_dataclasses.py
.venv/bin/python scripts/governance/provision_ikc.py --drop-only --dry-run   # preview
.venv/bin/python scripts/governance/provision_ikc.py --drop                  # rebuild
bin/demo governance check                                                    # 0 differences
```

Credentials, permissions and every flag are documented in
[`governance/README.md`](https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc/blob/main/governance/README.md).

### It is all API — the CSV is a payload, not a file drop

| Operation | Endpoint | Body |
|---|---|---|
| Create / update | `POST /v3/governance_artifact_types/{type}/import?merge_option=all` | multipart CSV |
| Publish | `POST /v3/workflow_user_tasks/{id}/actions` | JSON |
| Delete | `DELETE /v3/{plural}/{id}/versions/{version_id}`, then approve | JSON |
| Verify | `POST /v3/search`, `GET .../versions`, `GET .../relationships` | JSON |

The CSV is built **in memory** and posted; `governance/ikc/*.csv` exists so the
artifact set is diffable in git, not because the API needs a file. The native
JSON creation endpoints (`POST /v3/glossary_terms`) exist but their request
bodies are not attested for CPD software, so nothing guesses them.

`merge_option=all` **replaces** an artifact's values, so re-running is an
overwrite and is safe. `--drop` removes the previous model first for a
guaranteed-clean rebuild, and `bin/demo reset` now does the same.

### Stage order, and why it cannot change

IKC resolves a reference only against an artifact that already exists **and is
published**. A bad `>>` path is not rejected — the artifact imports and the
reference is silently dropped, so a wrong order yields a model that looks
published and is inert. Each stage is published before the next begins.

| # | Stage | Depends on |
|---|---|---|
| 1 | `categories` | nothing — the root of every `>>` path |
| 2 | `classifications` | categories |
| 3 | `terms` (base pass) | categories + classifications |
| 4 | `data_classes` | published terms — `Related Terms` is a full `>>` path; link check + repair afterwards |
| 5 | `term_relationships` | published terms — the second term pass, ONE bulk request |
| 6 | `reference_data` | optional, no CSV here: skipped |
| 7 | `rules` | published terms + classifications |
| 8 | reference values, data protection rules (held back), share categories, verify | - |

**Publish gate.** After stages 1-3 the run waits until every artifact is PUBLISHED per the
artifact API (poll 5 s, budget `IKC_PUBLISH_WAIT_SECONDS`, default 300) and otherwise stops
with exit 1 before the next stage, naming it (`bin/demo governance --stage <name>`).
**Link repair.** After stage 4 every data class is read back and its `Classifications` and
`Related Terms` compared with the CSV; gaps are re-imported once, then re-checked.
**Exit codes:** 0 all stages OK, 1 any failed stage / unconfirmed gate, 130 Ctrl-C.
**`bin/demo governance check`** (read-only): a missing own link is a difference (exit 1); the
reverse side of a symmetric Related Term / Synonym is expected; an unexplained extra is only a
note. Last verified run: 12/12 stages OK, 0 differences.

Deletion runs the exact reverse, categories deepest-first, because a category
cannot be removed while it still has a subcategory or any artifact naming it as
parent — **including a draft one**.

### Why terms are imported twice

A relationship value is a full path to another term, so the target must already
be published — which it is not while the base rows are still being created.

| Pass | File | Carries |
|---|---|---|
| A | `02_business_terms.csv` | the 100 terms |
| B | `02b_term_relationships.csv` | 105 rows covering 70 terms (Related 60, Type of 26, Part of 13, Synonyms 6) |

In pass B the rows for one term are a **primary row followed by continuation rows
with an empty `Name`**. That is load-bearing: `merge_option=all` replaces all
values and the per-artifact splitter groups on a non-empty first column, so
repeating the name would import each relationship as its own artifact and each
would wipe the previous.

IBM accepts only the "Is a …" half of a hierarchy — the narrower term's row names
the broader one, the part's row names the whole — and creates the `has_type_of`
and `has_part_of` reciprocals itself.

!!! warning "Two traps"
    **Classifications on a data class must be the FULL `>>` path**
    (`Manufacturing Lakehouse >> Data Governance >> Intern`); a bare name is silently dropped.
    **Related Terms are symmetric**: importing them one term at a time replaces each term's
    set and loses links (23 lost); the stage imports the whole 02b CSV at once.

## What is live today

| Artifact type | Count | Notes |
|---|---:|---|
| Categories | 7 | root + 6 business domains |
| Classifications | 4 | Intern · Vertraulich · Mitbestimmungspflichtig · Freitext mit Personenbezugsrisiko |
| Business terms | 100 | German, source-field named in each description; 85 bound to a data class, 15 unbound on purpose |
| Data classes | 96 | 90 `Regex`, 6 name-only (`OtherMatchingCriteria`) on purpose; each binds one term; 22 carry a classification (Intern 15, Vertraulich 3, Mitbestimmungspflichtig 3, Freitext mit Personenbezugsrisiko 1) |
| Rules | 19 | measured, checkable policy statements |
| Relationship rows | 105 | 70 terms; IBM adds the `has_type_of` / `has_part_of` reciprocals |

!!! warning "Read `data_class_type` back — it is the only honest signal"
    `Regex` means the value regex is live. **`OtherMatchingCriteria` means the
    value classifier was not understood** and the class silently degraded to
    column-name matching.

    An earlier model used `<RegularExpressionClassifier>`, which is **not** an
    IBM element. All seven of its data classes stored `OtherMatchingCriteria` —
    their regexes never ran. The documented element is `<RegexClassifier>`.
    In the current model exactly 6 classes are `OtherMatchingCriteria`, on purpose
    (the column name is their only signal): `MFG Personalschluessel`,
    `MFG Fertigungssteuererschluessel`, `MFG Arbeitsplatzverantwortlichenschluessel`,
    `MFG Reklamationsgrund`, `MFG Abschlussdatum`, `MFG Kafka Metadaten`.

    There is also **no numeric range classifier in IKC at all**. `DataLengthFilter`
    bounds the *string length*, not the magnitude; ranges are encoded as a value
    regex and real bounds belong in a rule.

## Metadata enrichment - done

`bin/demo catalog --run` applies the vocabulary (one import + one enrichment per build path:
`<WXD_CPD_MDI>-dbt|-spark|-kafka`, `<WXD_CPD_MDE>-dbt|-spark|-kafka`). Verified after reset ->
governance -> check -> catalog: 35 assets / 684 columns, 0 columns without a data class, 0
without a business term, 0 assets or columns without a description, `governance check` = 0
differences. Details: [CPD demo](cpd-demo.md), [enrichment](enrichment.md).

!!! note "Re-created artifacts need re-created enrichments"
    A re-created term or class gets a new id; column assignments in CPD hold the old ids and are
    not re-resolved. After any delete + recreate run `bin/demo catalog --run --recreate-enrichment`.

## Not yet done

| Item | Why it is not automated |
|---|---|
| **2 data protection rules** | The accepted body for `POST /v3/enforcement/rules` is not attested on this cluster. Capture it with `--dpr-dump-existing` from a rule built once in the UI, then replay with `--dpr-native`. Guessing it would produce exactly the silent-inert artifact this pipeline exists to prevent. |
| **Reference data sets** | No `05_reference_data_sets.csv` yet. Order types (`PP01`…) and units (`ST`, `KG`…) are the obvious candidates, but their meanings are unconfirmed against SAP `T003O` / `T006A`. |
| **Term → data class from the term side** | The `Data Classes` column on a term attaches nothing on this cluster. The binding exists from the data-class side via `Related Terms`. |

## Common Errors

| Error | Cause | Fix |
|-------|-------|-----|
| `GIM00015E` | Referenced artifact is DRAFT | Publish dependency first |
| `WKCBG5003E` | Name collision with system DC | Add `MFG ` prefix |
| `GIM00006E` | Wrong artifact type | Rules use `rule`, not `governance_rule` |

<!-- BEGIN GENERATED: governance-graph -->

## Artifact dependency flow

Generated from `governance/ikc/*.csv` — 7 categories, 100 business terms, 96 data classes, 4 classifications and 19 rules. Re-run `scripts/analysis/governance_graph.py` after changing any of them.

### How the artifact types reference each other

--8<-- "docs/snippets/artifact-relations.html"

The dotted edges are what governance is *for*: a data class matches a column by regex during metadata enrichment, and the term bound to that data class is what gets assigned to the column. A term with no data class is never assigned automatically.

### Category tree

`Manufacturing Lakehouse` is the single root category. The other 6 are its direct children — the hierarchy is exactly two levels deep, with no nesting below that. Every term, data class and rule addresses its category by the full path, e.g. `Manufacturing Lakehouse >> SAP Production Orders`.

--8<-- "docs/snippets/category-tree.html"

### The artifacts that actually exist

The table in the next section lists every data class beside the term it binds to; each row is a real `Related Terms` entry from `04_data_classes.csv`. (The per-category map that used to be drawn here is not shown: it was a default-styled diagram too large to read.)

Terms marked ○ carry **no data class** — 15 of 100. They are documented in the glossary but will not be attached to a column automatically during metadata enrichment.

### Classification hierarchy

The four classifications are `Intern`, `Vertraulich`, `Mitbestimmungspflichtig` and `Freitext mit Personenbezugsrisiko`, all below `Manufacturing Lakehouse >> Data Governance`.

Every data class is classified **Manufacturing Lakehouse >> Data Governance >> Intern** (15 of 96), **Manufacturing Lakehouse >> Data Governance >> Vertraulich** (3 of 96), **Manufacturing Lakehouse >> Data Governance >> Mitbestimmungspflichtig** (3 of 96), **Manufacturing Lakehouse >> Data Governance >> Freitext mit Personenbezugsrisiko** (1 of 96) — the edges are omitted from the graph above because they would all point at the same node. `Confidential Data` and `Personal Data` are defined and available but not yet applied to anything.

### Data class → term bindings

| Data class | Bound term | Category | Classification |
|---|---|---|---|
| `MFG Fertigungsauftragsnummer` | Fertigungsauftragsnummer | Stammdaten und Organisation | Manufacturing Lakehouse >> Data Governance >> Intern |
| `MFG Werksnummer` | Werk | Stammdaten und Organisation | Manufacturing Lakehouse >> Data Governance >> Intern |
| `MFG Auftragsart` | Auftragsart | Fertigung | Manufacturing Lakehouse >> Data Governance >> Intern |
| `MFG Basismengeneinheit` | Basismengeneinheit | Stammdaten und Organisation | Manufacturing Lakehouse >> Data Governance >> Intern |
| `MFG Prueflos` | Prüflos | Stammdaten und Organisation | Manufacturing Lakehouse >> Data Governance >> Intern |
| `MFG Reklamationsnummer` | Reklamationsnummer | Qualität | Manufacturing Lakehouse >> Data Governance >> Intern |
| `MFG Reklamationsstatus` | Reklamationsstatus | Qualität | Manufacturing Lakehouse >> Data Governance >> Intern |
| `MFG Reklamationsart` | Reklamationsart | Qualität | Manufacturing Lakehouse >> Data Governance >> Intern |
| `MFG Fehlerartschluessel` | Fehlerhauptcode | Qualität | Manufacturing Lakehouse >> Data Governance >> Vertraulich |
| `MFG Artikelnummer` | Artikelnummer | Stammdaten und Organisation | Manufacturing Lakehouse >> Data Governance >> Vertraulich |
| `MFG Abteilungsschluessel` | Abteilung | Stammdaten und Organisation | Manufacturing Lakehouse >> Data Governance >> Intern |
| `MFG Erstellerabteilung` | Erstellerabteilung | Stammdaten und Organisation | Manufacturing Lakehouse >> Data Governance >> Intern |
| `MFG QM-Abteilung` | QM-Abteilung | Stammdaten und Organisation | Manufacturing Lakehouse >> Data Governance >> Intern |
| `MFG Reklamationsstandort` | Reklamationsstandort | Stammdaten und Organisation | Manufacturing Lakehouse >> Data Governance >> Intern |
| `MFG Betriebszustand` | Betriebszustand | Anlagen und Maschinen | Manufacturing Lakehouse >> Data Governance >> Intern |
| `MFG Betriebszustandsbeschreibung` | Betriebszustandsbeschreibung | Anlagen und Maschinen | Manufacturing Lakehouse >> Data Governance >> Intern |
| `MFG Zustandskategorie` | Zustandskategorie | Anlagen und Maschinen | Manufacturing Lakehouse >> Data Governance >> Intern |
| `MFG Bearbeitungsklasse` | Bearbeitungsklasse | Kennzahlen | Manufacturing Lakehouse >> Data Governance >> Vertraulich |
| `MFG Personalschluessel` | Disponent | Stammdaten und Organisation | Manufacturing Lakehouse >> Data Governance >> Mitbestimmungspflichtig |
| `MFG Fertigungssteuererschluessel` | Fertigungssteuerer | Stammdaten und Organisation | Manufacturing Lakehouse >> Data Governance >> Mitbestimmungspflichtig |
| `MFG Arbeitsplatzverantwortlichenschluessel` | Arbeitsplatzverantwortlicher | Stammdaten und Organisation | Manufacturing Lakehouse >> Data Governance >> Mitbestimmungspflichtig |
| `MFG Reklamationsgrund` | Reklamationsgrund | Qualität | Manufacturing Lakehouse >> Data Governance >> Freitext mit Personenbezugsrisiko |
| `MFG Verarbeitungszeitstempel` | Verarbeitungszeitstempel | Data Governance | — |
| `MFG Ladelaufkennung` | Ladelaufkennung | Data Governance | — |
| `MFG Herkunftsdatei` | Herkunftsdatei | Data Governance | — |
| `MFG Technischer Datensatzschluessel` | Technischer Datensatzschlüssel | Data Governance | — |
| `MFG Kalendertag` | Kalendertag | Data Governance | — |
| `MFG Reklamationsanlagedatum` | Reklamationsanlagedatum | Qualität | — |
| `MFG Reklamationsabschlussdatum` | Reklamationsabschlussdatum | Qualität | — |
| `MFG Fehlerbezeichnung` | Fehlerbezeichnung | Qualität | — |
| `MFG Reklamation offen Kennzeichen` | Reklamationsstatus | Qualität | — |
| `MFG Berichtsmonat der Reklamation` | Berichtsmonat | Kennzahlen | — |
| `MFG Berichtsjahr der Reklamation` | Berichtsjahr | Kennzahlen | — |
| `MFG Bearbeitungsdauer in Tagen` | Bearbeitungsdauer | Kennzahlen | — |
| `MFG Reklamationsvorlaufzeit in Tagen` | Reklamationsvorlaufzeit | Kennzahlen | — |
| `MFG Erstrueckmeldedatum` | Erste Rückmeldung | Fertigung | — |
| `MFG Letztrueckmeldedatum` | Letzte Rückmeldung | Fertigung | — |
| `MFG Geplanter Starttermin` | Geplanter Starttermin | Fertigung | — |
| `MFG Geplanter Endtermin` | Geplanter Endtermin | Fertigung | — |
| `MFG Auftragserfassungsdatum` | Erfassungsdatum | Fertigung | — |
| `MFG Technisches Abschlussdatum` | Technisches Abschlussdatum | Fertigung | — |
| `MFG Auftragsmenge` | Auftragsmenge | Fertigung | — |
| `MFG Wareneingangsmenge` | Wareneingangsmenge | Fertigung | — |
| `MFG Gutmenge` | Gutmenge | Fertigung | — |
| `MFG Rueckgemeldete Ausschussmenge` | Rückgemeldete Ausschussmenge | Qualität | — |
| `MFG Eingeplante Ausschussmenge` | Eingeplanter Ausschuss | Qualität | — |
| `MFG Ungeplante Ausschussmenge` | Ungeplanter Ausschuss | Qualität | — |
| `MFG Auftragserfuellungsgrad` | Auftragserfüllungsgrad | Kennzahlen | — |
| `MFG Lieferverzugstage` | Lieferverzug | Kennzahlen | — |
| `MFG Geplante Durchlaufzeit` | Durchlaufzeit | Kennzahlen | — |
| `MFG Arbeitsplatz` | Arbeitsplatz | Fertigung | — |
| `MFG Vorgangsnummer` | Vorgangsnummer | Fertigung | — |
| `MFG Vorgangskurztext` | Vorgangskurztext | Fertigung | — |
| `MFG Vorgangsmenge` | Vorgangsmenge | Fertigung | — |
| `MFG Vorgangsausschussquote` | Vorgangs-Ausschussquote | Kennzahlen | — |
| `MFG Vorgangsdauer` | Vorgangsdauer | Kennzahlen | — |
| `MFG Terminierter Vorgangsstart` | Terminierter Vorgangsstart | Fertigung | — |
| `MFG Terminiertes Vorgangsende` | Terminiertes Vorgangsende | Fertigung | — |
| `MFG Ist-Start Vorgang` | Ist-Start Vorgang | Fertigung | — |
| `MFG Ist-Ende Vorgang` | Ist-Ende Vorgang | Fertigung | — |
| `MFG Maschinenkomponente` | Maschinenkomponente | Anlagen und Maschinen | — |
| `MFG Zustandszeitstempel` | Zustandsintervall | Anlagen und Maschinen | — |
| `MFG Betriebstag` | Betriebstag | Anlagen und Maschinen | — |
| `MFG Berichtsmonat Maschinenzustand` | Berichtsmonat | Kennzahlen | — |
| `MFG Zustandskennzeichen` | Zustandskategorie | Anlagen und Maschinen | — |
| `MFG Zustandsdauer in Minuten` | Zustandsdauer | Anlagen und Maschinen | — |
| `MFG Verfuegbarkeitsgrad` | Verfügbarkeitsgrad | Kennzahlen | — |
| `MFG Stillstandsquote` | Stillstandsquote | Kennzahlen | — |
| `MFG Intervallanzahl` | Zustandsintervall | Anlagen und Maschinen | — |
| `MFG Anzahl Betriebszustaende` | Betriebszustand | Anlagen und Maschinen | — |
| `MFG Geplante Ausschussquote` | Geplante Ausschussquote | Kennzahlen | — |
| `MFG Ungeplante Ausschussquote` | Ungeplante Ausschussquote | Kennzahlen | — |
| `MFG Geplante Ausschussmenge` | Eingeplanter Ausschuss | Qualität | — |
| `MFG Auftragsmenge kumuliert` | Auftragsmenge | Fertigung | — |
| `MFG Wareneingangsmenge kumuliert` | Wareneingangsmenge | Fertigung | — |
| `MFG Auftragsanzahl` | Auftragsanzahl | Kennzahlen | — |
| `MFG Termintreuequote` | Termintreue | Kennzahlen | — |
| `MFG Lieferverzug in Tagen` | Lieferverzug | Kennzahlen | — |
| `MFG Geplante Durchlaufzeit in Tagen` | Durchlaufzeit | Kennzahlen | — |
| `MFG Berichtsmonat` | Berichtsmonat | Kennzahlen | — |
| `MFG Vorgangsstatuskennzeichen` | Vorgangsstatus | Fertigung | — |
| `MFG Artikelbezeichnung` | Artikelbezeichnung | Stammdaten und Organisation | — |
| `MFG Vorgangskurzbezeichnung` | Vorgangskurzbezeichnung | Fertigung | — |
| `MFG Parallelfolge` | Parallelfolge | Fertigung | — |
| `MFG Auftragsfreigabedatum` | Auftragsfreigabedatum | Fertigung | — |
| `MFG Komponentenbedarfsdatum` | Komponentenbedarfsdatum | Fertigung | — |
| `MFG Lieferdatum` | Lieferdatum | Fertigung | — |
| `MFG Tagesdatum` | Tagesdatum | Fertigung | — |
| `MFG Abschlussdatum` | Abschlussdatum | Fertigung | — |
| `MFG Kafka Metadaten` | Kafka-Metadaten | Data Governance | — |
| `MFG Merge Entitaet` | Merge-Quellentität | Data Governance | — |
| `MFG Merge Landetabelle` | Landetabelle | Data Governance | — |
| `MFG Merge Gelesene Zeilen` | Gelesene Zeilen | Data Governance | — |
| `MFG Merge Gemergte Zeilen` | Gemergte Zeilen | Data Governance | — |
| `MFG Merge Snapshot` | Letzte Snapshot-ID | Data Governance | — |
| `MFG Merge Laufzeitpunkt` | Letzter Mergelauf | Data Governance | — |

### Terms per category

| Category | Terms | With a data class | Rules |
|---|---:|---:|---:|
| Fertigung | 32 | 26 | 8 |
| Qualität | 16 | 11 | 5 |
| Anlagen und Maschinen | 8 | 7 | 3 |
| Stammdaten und Organisation | 14 | 13 | 0 |
| Kennzahlen | 18 | 16 | 1 |
| Data Governance | 12 | 12 | 2 |

### Term-to-term relationships are not defined yet

`02_business_terms.csv` currently uses the **base pass** columns (`Name, Artifact Type, Category, Description, Tags, Abbreviations`), so no term references another term. IKC supports it through a second import pass, which can only run **after** the data classes are published:

```text
Name, Artifact Type, Category, Description, Tags,
Classifications, Data Classes, Abbreviations, Related Terms
```

`Related Terms` takes the full `>>` path, and **multiple relationships mean multiple rows** — not a comma-separated list. The obvious candidates in this model are the join keys and the derived measures, for example `Scrap Rate Unplanned` → `Ungeplanterausschuss` and `Auftragsmenge`, since the Gold measure is computed from those two SAP fields.

<!-- END GENERATED: governance-graph -->

## Next Steps

- [Governance artifacts](artifacts.md) — pointer to the CSV reference
- [Governance pipeline](https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc/blob/main/governance/README.md) — stages, gate, exit codes
- [Metadata Enrichment](enrichment.md) — Linking artifacts to columns

Product documentation: [dbt](https://docs.getdbt.com/), [Apache Kafka](https://kafka.apache.org/documentation/).

---

Back: [The tables you get](../architecture/data-model.md) · Next: [Enrich the columns](enrichment.md)
