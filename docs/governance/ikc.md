<section class="workshop-hero" markdown>
<span class="eyebrow">Governance</span>
<h1>IBM Knowledge Catalog Integration</h1>
<p>Business terms, data classes, and governance rules that connect business meaning to technical columns.</p>
</section>

## Overview

IBM Knowledge Catalog (IKC) provides the governance layer for the Medallion Lakehouse, connecting business semantics to technical data assets. Governance artifacts are authored as CSV files (edited by hand, in git) and imported through the REST API by `bin/demo governance`; nothing is uploaded in the UI.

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

```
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

```mermaid
flowchart LR
    C["01_categories.csv"] --> CL["03_classifications.csv"]
    CL --> BT["02_business_terms.csv"]
    BT --> DC["04_data_classes.csv"]
    DC --> TR["02b_term_relationships.csv"]
    TR --> R["06_rules.csv"]
    
    style C fill:#e6f3ff
    style CL fill:#e6f3ff
    style BT fill:#e8f5e9
    style DC fill:#fff3cd
    style TR fill:#e8f5e9
    style R fill:#ffefd5
```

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

```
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

```mermaid
graph LR
    CAT["Category<br/><i>01_categories</i>"]
    TERM["Business term<br/><i>02_business_terms</i>"]
    CLS["Classification<br/><i>03_classifications</i>"]
    DC["Data class<br/><i>04_data_classes</i>"]
    RULE["Rule<br/><i>06_rules</i>"]
    COL["Catalogued column<br/><i>in watsonx.data</i>"]
    CAT -->|contains| TERM
    CAT -->|contains| DC
    CAT -->|contains| RULE
    CAT -->|contains| CLS
    DC -->|Related Terms| TERM
    DC -->|Classifications| CLS
    CLS -->|Parent Classification| CLS
    DC -.->|regex match during enrichment| COL
    TERM -.->|assigned to| COL
```

The dotted edges are what governance is *for*: a data class matches a column by regex during metadata enrichment, and the term bound to that data class is what gets assigned to the column. A term with no data class is never assigned automatically.

### Category tree

`Manufacturing Lakehouse` is the single root category. The other 6 are its direct children — the hierarchy is exactly two levels deep, with no nesting below that. Every term, data class and rule addresses its category by the full path, e.g. `Manufacturing Lakehouse >> SAP Production Orders`.

```mermaid
graph LR
    r["Manufacturing Lakehouse<br/><i>root category</i>"]
    r --> c_Fertigung_t["Fertigung<br/><small>32 terms · 26 data classes · 8 rules</small>"]
    r --> c_Qualitt_t["Qualität<br/><small>16 terms · 11 data classes · 5 rules</small>"]
    r --> c_AnlagenundMaschinen_t["Anlagen und Maschinen<br/><small>8 terms · 7 data classes · 3 rules</small>"]
    r --> c_StammdatenundOrganisation_t["Stammdaten und Organisation<br/><small>14 terms · 13 data classes</small>"]
    r --> c_Kennzahlen_t["Kennzahlen<br/><small>18 terms · 16 data classes · 1 rule</small>"]
    r --> c_DataGovernance_t["Data Governance<br/><small>4 classifications</small>"]
```

### The artifacts that actually exist

One box per sub-category of `Manufacturing Lakehouse` — the root is not redrawn here; see the tree above. A data class sits beside the term it binds to, so every arrow is a real `Related Terms` entry from `04_data_classes.csv`.

```mermaid
graph TB
    subgraph c_Fertigung["Fertigung"]
        direction LR
        t_Fertigungsauftrag["Fertigungsauftrag ○"]
        t_Produktionsauftrag["Produktionsauftrag ○"]
        d_MFGAuftragsart[/"MFG Auftragsart"/] --> t_Auftragsart["Auftragsart"]
        t_Arbeitsvorgang["Arbeitsvorgang ○"]
        d_MFGVorgangsnummer[/"MFG Vorgangsnummer"/] --> t_Vorgangsnummer["Vorgangsnummer"]
        d_MFGArbeitsplatz[/"MFG Arbeitsplatz"/] --> t_Arbeitsplatz["Arbeitsplatz"]
        d_MFGVorgangskurztext[/"MFG Vorgangskurztext"/] --> t_Vorgangskurztext["Vorgangskurztext"]
        t_Rckmeldung["Rückmeldung ○"]
        t_Menge["Menge ○"]
        d_MFGAuftragsmenge[/"MFG Auftragsmenge"/] --> t_Auftragsmenge["Auftragsmenge"]
        d_MFGAuftragsmengekumuliert[/"MFG Auftragsmenge kumuliert"/] --> t_Auftragsmenge["Auftragsmenge"]
        d_MFGWareneingangsmenge[/"MFG Wareneingangsmenge"/] --> t_Wareneingangsmenge["Wareneingangsmenge"]
        d_MFGWareneingangsmengekumuliert[/"MFG Wareneingangsmenge kumuliert"/] --> t_Wareneingangsmenge["Wareneingangsmenge"]
        d_MFGVorgangsmenge[/"MFG Vorgangsmenge"/] --> t_Vorgangsmenge["Vorgangsmenge"]
        d_MFGGutmenge[/"MFG Gutmenge"/] --> t_Gutmenge["Gutmenge"]
        t_Termin["Termin ○"]
        d_MFGAuftragserfassungsdatum[/"MFG Auftragserfassungsdatum"/] --> t_Erfassungsdatum["Erfassungsdatum"]
        d_MFGGeplanterStarttermin[/"MFG Geplanter Starttermin"/] --> t_GeplanterStarttermin["Geplanter Starttermin"]
        d_MFGGeplanterEndtermin[/"MFG Geplanter Endtermin"/] --> t_GeplanterEndtermin["Geplanter Endtermin"]
        d_MFGTerminierterVorgangsstart[/"MFG Terminierter Vorgangsstart"/] --> t_TerminierterVorgangsstart["Terminierter Vorgangsstart"]
        d_MFGTerminiertesVorgangsende[/"MFG Terminiertes Vorgangsende"/] --> t_TerminiertesVorgangsende["Terminiertes Vorgangsende"]
        d_MFGIstStartVorgang[/"MFG Ist-Start Vorgang"/] --> t_IstStartVorgang["Ist-Start Vorgang"]
        d_MFGIstEndeVorgang[/"MFG Ist-Ende Vorgang"/] --> t_IstEndeVorgang["Ist-Ende Vorgang"]
        d_MFGErstrueckmeldedatum[/"MFG Erstrueckmeldedatum"/] --> t_ErsteRckmeldung["Erste Rückmeldung"]
        d_MFGLetztrueckmeldedatum[/"MFG Letztrueckmeldedatum"/] --> t_LetzteRckmeldung["Letzte Rückmeldung"]
        d_MFGTechnischesAbschlussdatum[/"MFG Technisches Abschlussdatum"/] --> t_TechnischesAbschlussdatum["Technisches Abschlussdatum"]
        d_MFGVorgangsstatuskennzeichen[/"MFG Vorgangsstatuskennzeichen"/] --> t_Vorgangsstatus["Vorgangsstatus"]
        d_MFGVorgangskurzbezeichnung[/"MFG Vorgangskurzbezeichnung"/] --> t_Vorgangskurzbezeichnung["Vorgangskurzbezeichnung"]
        d_MFGParallelfolge[/"MFG Parallelfolge"/] --> t_Parallelfolge["Parallelfolge"]
        d_MFGAuftragsfreigabedatum[/"MFG Auftragsfreigabedatum"/] --> t_Auftragsfreigabedatum["Auftragsfreigabedatum"]
        d_MFGKomponentenbedarfsdatum[/"MFG Komponentenbedarfsdatum"/] --> t_Komponentenbedarfsdatum["Komponentenbedarfsdatum"]
        d_MFGLieferdatum[/"MFG Lieferdatum"/] --> t_Lieferdatum["Lieferdatum"]
        d_MFGTagesdatum[/"MFG Tagesdatum"/] --> t_Tagesdatum["Tagesdatum"]
        d_MFGAbschlussdatum[/"MFG Abschlussdatum"/] --> t_Abschlussdatum["Abschlussdatum"]
        t_Fertigungsauftrag ~~~ t_Produktionsauftrag
        t_Produktionsauftrag ~~~ t_Arbeitsvorgang
        t_Arbeitsvorgang ~~~ t_Rckmeldung
        t_Rckmeldung ~~~ t_Menge
        t_Menge ~~~ t_Termin
    end
    subgraph c_Qualitt["Qualität"]
        direction LR
        t_Reklamation["Reklamation ○"]
        t_Beanstandung["Beanstandung ○"]
        t_Reklamationsposition["Reklamationsposition ○"]
        d_MFGReklamationsnummer[/"MFG Reklamationsnummer"/] --> t_Reklamationsnummer["Reklamationsnummer"]
        d_MFGReklamationsstatus[/"MFG Reklamationsstatus"/] --> t_Reklamationsstatus["Reklamationsstatus"]
        d_MFGReklamationoffenKennzeichen[/"MFG Reklamation offen Kennzeichen"/] --> t_Reklamationsstatus["Reklamationsstatus"]
        d_MFGReklamationsart[/"MFG Reklamationsart"/] --> t_Reklamationsart["Reklamationsart"]
        d_MFGReklamationsgrund[/"MFG Reklamationsgrund"/] --> t_Reklamationsgrund["Reklamationsgrund"]
        d_MFGReklamationsanlagedatum[/"MFG Reklamationsanlagedatum"/] --> t_Reklamationsanlagedatum["Reklamationsanlagedatum"]
        d_MFGReklamationsabschlussdatum[/"MFG Reklamationsabschlussdatum"/] --> t_Reklamationsabschlussdatum["Reklamationsabschlussdatum"]
        t_Fehlerart["Fehlerart ○"]
        d_MFGFehlerartschluessel[/"MFG Fehlerartschluessel"/] --> t_Fehlerhauptcode["Fehlerhauptcode"]
        d_MFGFehlerbezeichnung[/"MFG Fehlerbezeichnung"/] --> t_Fehlerbezeichnung["Fehlerbezeichnung"]
        t_Ausschuss["Ausschuss ○"]
        d_MFGEingeplanteAusschussmenge[/"MFG Eingeplante Ausschussmenge"/] --> t_EingeplanterAusschuss["Eingeplanter Ausschuss"]
        d_MFGGeplanteAusschussmenge[/"MFG Geplante Ausschussmenge"/] --> t_EingeplanterAusschuss["Eingeplanter Ausschuss"]
        d_MFGUngeplanteAusschussmenge[/"MFG Ungeplante Ausschussmenge"/] --> t_UngeplanterAusschuss["Ungeplanter Ausschuss"]
        d_MFGRueckgemeldeteAusschussmenge[/"MFG Rueckgemeldete Ausschussmenge"/] --> t_RckgemeldeteAusschussmenge["Rückgemeldete Ausschussmenge"]
        t_Reklamation ~~~ t_Beanstandung
        t_Beanstandung ~~~ t_Reklamationsposition
        t_Reklamationsposition ~~~ t_Fehlerart
        t_Fehlerart ~~~ t_Ausschuss
    end
    subgraph c_AnlagenundMaschinen["Anlagen und Maschinen"]
        direction LR
        d_MFGMaschinenkomponente[/"MFG Maschinenkomponente"/] --> t_Maschinenkomponente["Maschinenkomponente"]
        d_MFGZustandszeitstempel[/"MFG Zustandszeitstempel"/] --> t_Zustandsintervall["Zustandsintervall"]
        d_MFGIntervallanzahl[/"MFG Intervallanzahl"/] --> t_Zustandsintervall["Zustandsintervall"]
        d_MFGBetriebszustand[/"MFG Betriebszustand"/] --> t_Betriebszustand["Betriebszustand"]
        d_MFGAnzahlBetriebszustaende[/"MFG Anzahl Betriebszustaende"/] --> t_Betriebszustand["Betriebszustand"]
        t_Maschinenstatus["Maschinenstatus ○"]
        d_MFGBetriebszustandsbeschreibung[/"MFG Betriebszustandsbeschreibung"/] --> t_Betriebszustandsbeschreibung["Betriebszustandsbeschreibung"]
        d_MFGZustandskategorie[/"MFG Zustandskategorie"/] --> t_Zustandskategorie["Zustandskategorie"]
        d_MFGZustandskennzeichen[/"MFG Zustandskennzeichen"/] --> t_Zustandskategorie["Zustandskategorie"]
        d_MFGZustandsdauerinMinuten[/"MFG Zustandsdauer in Minuten"/] --> t_Zustandsdauer["Zustandsdauer"]
        d_MFGBetriebstag[/"MFG Betriebstag"/] --> t_Betriebstag["Betriebstag"]
    end
    subgraph c_StammdatenundOrganisation["Stammdaten und Organisation"]
        direction LR
        d_MFGWerksnummer[/"MFG Werksnummer"/] --> t_Werk["Werk"]
        d_MFGFertigungsauftragsnummer[/"MFG Fertigungsauftragsnummer"/] --> t_Fertigungsauftragsnummer["Fertigungsauftragsnummer"]
        d_MFGBasismengeneinheit[/"MFG Basismengeneinheit"/] --> t_Basismengeneinheit["Basismengeneinheit"]
        d_MFGArtikelnummer[/"MFG Artikelnummer"/] --> t_Artikelnummer["Artikelnummer"]
        d_MFGAbteilungsschluessel[/"MFG Abteilungsschluessel"/] --> t_Abteilung["Abteilung"]
        d_MFGErstellerabteilung[/"MFG Erstellerabteilung"/] --> t_Erstellerabteilung["Erstellerabteilung"]
        d_MFGQMAbteilung[/"MFG QM-Abteilung"/] --> t_QMAbteilung["QM-Abteilung"]
        d_MFGReklamationsstandort[/"MFG Reklamationsstandort"/] --> t_Reklamationsstandort["Reklamationsstandort"]
        t_Personalschlssel["Personalschlüssel ○"]
        d_MFGPersonalschluessel[/"MFG Personalschluessel"/] --> t_Disponent["Disponent"]
        d_MFGFertigungssteuererschluessel[/"MFG Fertigungssteuererschluessel"/] --> t_Fertigungssteuerer["Fertigungssteuerer"]
        d_MFGArbeitsplatzverantwortlichenschluessel[/"MFG Arbeitsplatzverantwortlichenschluessel"/] --> t_Arbeitsplatzverantwortlicher["Arbeitsplatzverantwortlicher"]
        d_MFGPrueflos[/"MFG Prueflos"/] --> t_Prflos["Prüflos"]
        d_MFGArtikelbezeichnung[/"MFG Artikelbezeichnung"/] --> t_Artikelbezeichnung["Artikelbezeichnung"]
    end
    subgraph c_Kennzahlen["Kennzahlen"]
        direction LR
        t_Ausschussquote["Ausschussquote ○"]
        d_MFGGeplanteAusschussquote[/"MFG Geplante Ausschussquote"/] --> t_GeplanteAusschussquote["Geplante Ausschussquote"]
        d_MFGUngeplanteAusschussquote[/"MFG Ungeplante Ausschussquote"/] --> t_UngeplanteAusschussquote["Ungeplante Ausschussquote"]
        d_MFGVorgangsausschussquote[/"MFG Vorgangsausschussquote"/] --> t_VorgangsAusschussquote["Vorgangs-Ausschussquote"]
        d_MFGAuftragserfuellungsgrad[/"MFG Auftragserfuellungsgrad"/] --> t_Auftragserfllungsgrad["Auftragserfüllungsgrad"]
        d_MFGGeplanteDurchlaufzeit[/"MFG Geplante Durchlaufzeit"/] --> t_Durchlaufzeit["Durchlaufzeit"]
        d_MFGGeplanteDurchlaufzeitinTagen[/"MFG Geplante Durchlaufzeit in Tagen"/] --> t_Durchlaufzeit["Durchlaufzeit"]
        d_MFGVorgangsdauer[/"MFG Vorgangsdauer"/] --> t_Vorgangsdauer["Vorgangsdauer"]
        d_MFGLieferverzugstage[/"MFG Lieferverzugstage"/] --> t_Lieferverzug["Lieferverzug"]
        d_MFGLieferverzuginTagen[/"MFG Lieferverzug in Tagen"/] --> t_Lieferverzug["Lieferverzug"]
        d_MFGTermintreuequote[/"MFG Termintreuequote"/] --> t_Termintreue["Termintreue"]
        t_Reklamationsquote["Reklamationsquote ○"]
        d_MFGBearbeitungsdauerinTagen[/"MFG Bearbeitungsdauer in Tagen"/] --> t_Bearbeitungsdauer["Bearbeitungsdauer"]
        d_MFGBearbeitungsklasse[/"MFG Bearbeitungsklasse"/] --> t_Bearbeitungsklasse["Bearbeitungsklasse"]
        d_MFGVerfuegbarkeitsgrad[/"MFG Verfuegbarkeitsgrad"/] --> t_Verfgbarkeitsgrad["Verfügbarkeitsgrad"]
        d_MFGStillstandsquote[/"MFG Stillstandsquote"/] --> t_Stillstandsquote["Stillstandsquote"]
        d_MFGBerichtsmonatderReklamation[/"MFG Berichtsmonat der Reklamation"/] --> t_Berichtsmonat["Berichtsmonat"]
        d_MFGBerichtsmonatMaschinenzustand[/"MFG Berichtsmonat Maschinenzustand"/] --> t_Berichtsmonat["Berichtsmonat"]
        d_MFGBerichtsmonat[/"MFG Berichtsmonat"/] --> t_Berichtsmonat["Berichtsmonat"]
        d_MFGBerichtsjahrderReklamation[/"MFG Berichtsjahr der Reklamation"/] --> t_Berichtsjahr["Berichtsjahr"]
        d_MFGReklamationsvorlaufzeitinTagen[/"MFG Reklamationsvorlaufzeit in Tagen"/] --> t_Reklamationsvorlaufzeit["Reklamationsvorlaufzeit"]
        d_MFGAuftragsanzahl[/"MFG Auftragsanzahl"/] --> t_Auftragsanzahl["Auftragsanzahl"]
        t_Ausschussquote ~~~ t_Reklamationsquote
    end
    subgraph c_DataGovernance["Data Governance"]
        direction LR
        d_MFGVerarbeitungszeitstempel[/"MFG Verarbeitungszeitstempel"/] --> t_Verarbeitungszeitstempel["Verarbeitungszeitstempel"]
        d_MFGLadelaufkennung[/"MFG Ladelaufkennung"/] --> t_Ladelaufkennung["Ladelaufkennung"]
        d_MFGHerkunftsdatei[/"MFG Herkunftsdatei"/] --> t_Herkunftsdatei["Herkunftsdatei"]
        d_MFGTechnischerDatensatzschluessel[/"MFG Technischer Datensatzschluessel"/] --> t_TechnischerDatensatzschlssel["Technischer Datensatzschlüssel"]
        d_MFGKalendertag[/"MFG Kalendertag"/] --> t_Kalendertag["Kalendertag"]
        d_MFGKafkaMetadaten[/"MFG Kafka Metadaten"/] --> t_KafkaMetadaten["Kafka-Metadaten"]
        d_MFGMergeEntitaet[/"MFG Merge Entitaet"/] --> t_MergeQuellentitt["Merge-Quellentität"]
        d_MFGMergeLandetabelle[/"MFG Merge Landetabelle"/] --> t_Landetabelle["Landetabelle"]
        d_MFGMergeGeleseneZeilen[/"MFG Merge Gelesene Zeilen"/] --> t_GeleseneZeilen["Gelesene Zeilen"]
        d_MFGMergeGemergteZeilen[/"MFG Merge Gemergte Zeilen"/] --> t_GemergteZeilen["Gemergte Zeilen"]
        d_MFGMergeSnapshot[/"MFG Merge Snapshot"/] --> t_LetzteSnapshotID["Letzte Snapshot-ID"]
        d_MFGMergeLaufzeitpunkt[/"MFG Merge Laufzeitpunkt"/] --> t_LetzterMergelauf["Letzter Mergelauf"]
    end
    c_Fertigung ~~~ c_Qualitt
    c_Qualitt ~~~ c_AnlagenundMaschinen
    c_AnlagenundMaschinen ~~~ c_StammdatenundOrganisation
    c_StammdatenundOrganisation ~~~ c_Kennzahlen
    c_Kennzahlen ~~~ c_DataGovernance
    classDef dc fill:#edf5ff,stroke:#0f62fe,stroke-width:1.5px;
    class d_MFGFertigungsauftragsnummer,d_MFGWerksnummer,d_MFGAuftragsart,d_MFGBasismengeneinheit,d_MFGPrueflos,d_MFGReklamationsnummer,d_MFGReklamationsstatus,d_MFGReklamationsart,d_MFGFehlerartschluessel,d_MFGArtikelnummer,d_MFGAbteilungsschluessel,d_MFGErstellerabteilung,d_MFGQMAbteilung,d_MFGReklamationsstandort,d_MFGBetriebszustand,d_MFGBetriebszustandsbeschreibung,d_MFGZustandskategorie,d_MFGBearbeitungsklasse,d_MFGPersonalschluessel,d_MFGFertigungssteuererschluessel,d_MFGArbeitsplatzverantwortlichenschluessel,d_MFGReklamationsgrund,d_MFGVerarbeitungszeitstempel,d_MFGLadelaufkennung,d_MFGHerkunftsdatei,d_MFGTechnischerDatensatzschluessel,d_MFGKalendertag,d_MFGReklamationsanlagedatum,d_MFGReklamationsabschlussdatum,d_MFGFehlerbezeichnung,d_MFGReklamationoffenKennzeichen,d_MFGBerichtsmonatderReklamation,d_MFGBerichtsjahrderReklamation,d_MFGBearbeitungsdauerinTagen,d_MFGReklamationsvorlaufzeitinTagen,d_MFGErstrueckmeldedatum,d_MFGLetztrueckmeldedatum,d_MFGGeplanterStarttermin,d_MFGGeplanterEndtermin,d_MFGAuftragserfassungsdatum,d_MFGTechnischesAbschlussdatum,d_MFGAuftragsmenge,d_MFGWareneingangsmenge,d_MFGGutmenge,d_MFGRueckgemeldeteAusschussmenge,d_MFGEingeplanteAusschussmenge,d_MFGUngeplanteAusschussmenge,d_MFGAuftragserfuellungsgrad,d_MFGLieferverzugstage,d_MFGGeplanteDurchlaufzeit,d_MFGArbeitsplatz,d_MFGVorgangsnummer,d_MFGVorgangskurztext,d_MFGVorgangsmenge,d_MFGVorgangsausschussquote,d_MFGVorgangsdauer,d_MFGTerminierterVorgangsstart,d_MFGTerminiertesVorgangsende,d_MFGIstStartVorgang,d_MFGIstEndeVorgang,d_MFGMaschinenkomponente,d_MFGZustandszeitstempel,d_MFGBetriebstag,d_MFGBerichtsmonatMaschinenzustand,d_MFGZustandskennzeichen,d_MFGZustandsdauerinMinuten,d_MFGVerfuegbarkeitsgrad,d_MFGStillstandsquote,d_MFGIntervallanzahl,d_MFGAnzahlBetriebszustaende,d_MFGGeplanteAusschussquote,d_MFGUngeplanteAusschussquote,d_MFGGeplanteAusschussmenge,d_MFGAuftragsmengekumuliert,d_MFGWareneingangsmengekumuliert,d_MFGAuftragsanzahl,d_MFGTermintreuequote,d_MFGLieferverzuginTagen,d_MFGGeplanteDurchlaufzeitinTagen,d_MFGBerichtsmonat,d_MFGVorgangsstatuskennzeichen,d_MFGArtikelbezeichnung,d_MFGVorgangskurzbezeichnung,d_MFGParallelfolge,d_MFGAuftragsfreigabedatum,d_MFGKomponentenbedarfsdatum,d_MFGLieferdatum,d_MFGTagesdatum,d_MFGAbschlussdatum,d_MFGKafkaMetadaten,d_MFGMergeEntitaet,d_MFGMergeLandetabelle,d_MFGMergeGeleseneZeilen,d_MFGMergeGemergteZeilen,d_MFGMergeSnapshot,d_MFGMergeLaufzeitpunkt dc;
```

Terms marked ○ carry **no data class** — 15 of 100. They are documented in the glossary but will not be attached to a column automatically during metadata enrichment.

### Classification hierarchy

```mermaid
graph LR
    k_Intern(["Intern"])
    k_Vertraulich(["Vertraulich"])
    k_Mitbestimmungspflichtig(["Mitbestimmungspflichtig"])
    k_FreitextmitPersonenbezugsrisiko(["Freitext mit Personenbezugsrisiko"])
```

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

```
Name, Artifact Type, Category, Description, Tags,
Classifications, Data Classes, Abbreviations, Related Terms
```

`Related Terms` takes the full `>>` path, and **multiple relationships mean multiple rows** — not a comma-separated list. The obvious candidates in this model are the join keys and the derived measures, for example `Scrap Rate Unplanned` → `Ungeplanterausschuss` and `Auftragsmenge`, since the Gold measure is computed from those two SAP fields.

<!-- END GENERATED: governance-graph -->

## Next Steps

- [Governance artifacts](artifacts.md) — pointer to the CSV reference
- [Governance pipeline](https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc/blob/main/governance/README.md) — stages, gate, exit codes
- [Metadata Enrichment](enrichment.md) — Linking artifacts to columns
