---
name: ikc-governance
description: "Use when authoring or importing IBM Knowledge Catalog (IKC / watsonx.data Intelligence) governance artifacts for the Manufacturing manufacturing lakehouse — categories, business terms, classifications, data classes and rules as CSV. Covers CSV structure, the staged import order and why it exists, the data-class-to-term binding that makes automatic term assignment work at all, and verification. Triggers on phrases like: 'create governance', 'add business terms', 'import to IKC', 'add data classes', 'governance CSV', 'watsonx intelligence glossary', 'classify columns', 'IKC import', 'why is no term assigned'."
---

# IKC Governance — authoring the CSVs, and why the rules are what they are

Artifacts live in `governance/ikc/`, one CSV per artifact type, and are imported
by `scripts/governance/provision_ikc.py` (`bin/demo governance`). That script
already encodes everything below — **import it, do not reimplement it**. This
page exists so the *reasons* survive, because most of these rules were paid for
with failed imports that reported success.

For the HTTP contracts behind the import — auth, endpoints, publishing through
the workflow inbox, deletion — see the **`ikc-rest-api`** skill. This page is
about the content of the CSVs.

Cluster: `cpd-cpd-instance.apps.cluster.example.com`
(CPD 5.3, build 5.3.1066 — check with `GET /v3/glossary_status/heartbeat`).

---

## The one thing that decides whether any of this works

**A business term reaches a column through a data class, not through cleverness.**

IKC has two term-assignment mechanisms, and on a fresh instance only one of them
does anything:

1. **The ML model** trains on term assignments that already exist. On a new
   instance there are none, and the enrichment log says so plainly:

   ```
   "Number of terms"            : 90
   "Number of tables"           : 0
   "Number of distinct columns" : 0
   "Number of term assignments" : 0
   ```

   Ninety terms known, zero examples to learn from. It contributes nothing on
   the first run. This is a bootstrapping problem, not a misconfiguration.

2. **The data class binding** works from cold. Profiling matches a column to a
   data class; the data class names a term in `Related Terms`; the term follows.

   ```
   column values → data class (value regex / column-name filter) → related term
   ```

So: **every data class that should drive an assignment must carry a
`Related Terms` value.** All 96 `MFG ` data classes in this project do (85 distinct terms are bound; 15 terms are unbound on
purpose: concept, synonym and KPI umbrella terms with no column of their own). Without
that, enrichment runs green and assigns nothing, and there is no error anywhere
to tell you why.

Bind from the **data class** side. The `Data Classes` column on a *term* is
accepted by the importer and attaches nothing. Gen AI suggestions
(`llm_based_assignments`) stay below the 0.9 assign threshold, so they do not replace this.

---

## Two traps that silently lose data (both proven)

> **TRAP 1 - Classifications must be the FULL `>>` path.** In `04_data_classes.csv` write
> `Manufacturing Lakehouse >> Data Governance >> Intern`, never `Intern`. A bare name imports
> and publishes with no error and the link is silently dropped; re-importing one class with the
> full path produced its `classifications` relationship. The same holds for `Related Terms`.

> **TRAP 2 - Related Terms are symmetric.** IKC stores `Related Terms` / `Synonyms` on both terms.
> Importing them one term at a time with `merge_option=all` replaces each term's whole set and
> deletes the reverse links the previous term wrote (23 lost). Import the entire
> `02b_term_relationships.csv` in ONE request - `bin/demo governance` does (15 s, all 105 rows land).
> Never hand-import a single term's rows.

The provisioner guards both: it waits for the publish of categories / classifications / terms
(`IKC_PUBLISH_WAIT_SECONDS`, default 300; exit 1 before the next stage if unconfirmed), and after the
data classes it reads every class back and re-imports once any with missing Classifications / Related
Terms. `bin/demo governance check` (read-only) must end with 0 differences.

---

## File structure and import order

```
governance/ikc/
  01_categories.csv          categories — the root of every >> path
  03_classifications.csv     imported BEFORE terms: a term may carry one
  02_business_terms.csv      base pass — no data class or related-term refs
  02b_term_relationships.csv second pass — relationships need published terms
  04_data_classes.csv        Related Terms = full >> path; MFG prefix
  06_rules.csv               Artifact Type is "rule", not "governance_rule"
```

The numbers are deliberately out of sequence. **`03` before `02`** because a term
can reference a classification, and a reference only resolves against a
*published* artifact.

```
categories → classifications → terms → data classes → term relationships → rules
```

**Publish after every stage before starting the next** (the run enforces this with a publish gate). Import creates drafts,
and nothing resolves against a draft. Importing everything at once leaves a pile
of artifacts whose cross-references were silently dropped.

Terms are imported **twice** — the base pass creates them, the second pass adds
relationships — because a relationship resolves only against a published term.

---

## CSV rules that are load-bearing

- **Category separator is ` >> `** (double angle bracket), never `/` and never a
  single `>`. The MCP `get_glossary_csv_schema` documents `/`; it is wrong for
  this backend.
- Artifact **names may not contain `>`**.
- Every cross-reference is the **full path**:
  `Manufacturing Lakehouse >> Fertigung >> Fertigungsauftragsnummer`. A short name yields
  `GIM00015E`.
- **Multiple values = multiple rows.** Tags, classifications and related terms
  all use continuation rows: fill `Name` only on the first row, leave it empty on
  the continuations and fill just the extra value. Comma-separated values are
  read as one long literal.
- Column names are **case-sensitive**.
- `merge_option=all` **replaces** an artifact's values. Re-importing a full row
  set is therefore idempotent; re-importing a partial one wipes the fields you
  left out.

### Column headers per type

```
categories:
  Name, Artifact Type, Category, Description

business_terms (base pass — no data class or related-term columns):
  Name, Artifact Type, Category, Description, Tags, Abbreviations

business_terms (relationship pass):
  Name, Artifact Type, Category, Related Terms, Synonyms, Type of Terms, Part of Terms

classifications:
  Name, Artifact Type, Category, Description, Parent Classification

data_classes:
  Name, Artifact Type, Category, Description, Tags, Classifications,
  Related Terms, Enabled, Definition

rules:
  Name, Artifact Type, Category, Description       (Artifact Type = "rule")
```

---

## Data class XML — the silent-failure surface

```xml
<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<DataClasses xmlns="http://www.ibm.com/infosphere/ia/classification/DataclassesDefinition">
  <DataClass id="MFG_Werksnummer" name="MFG Werksnummer"
             description="SAP plant code" priority="100" active="true" provider="CUSTOM">
    <RegexClassifier scope="value">
      <RegularExpression><![CDATA[^(?:1000|2000|3000|4000|5000|6020)(?:\.0+)?$]]></RegularExpression>
    </RegexClassifier>
    <ColumnNameFilter>
      <ColumnNameRegularExpression><![CDATA[^(?:Werk|WerksNummer|order_plant_id|plant_id|werk|werksnummer)$]]></ColumnNameRegularExpression>
    </ColumnNameFilter>
  </DataClass>
</DataClasses>
```

That is the live definition of `MFG Werksnummer`, and three details in it are
deliberate:

- **Wrap every regex in `<![CDATA[ … ]]>`.** The definition is XML inside a CSV
  cell; an unescaped `&`, `<` or `>` in a pattern makes the whole document
  unparseable, and IKC's response to unparseable is to drop the classifier
  rather than fail the import.
- **`(?:\.0+)?$`** — profiling reads Presto integers that can surface as
  `1000.0`. Without the optional decimal tail the class matches nothing on the
  bronze layer, where the column is still a string.
- **Every real casing spelled out** in the column-name alternation
  (`Werk|WerksNummer|werk|…`) instead of an inline `(?i)`, because whether the
  column-name engine honours the flag is undocumented.

> **The element is `<RegexClassifier>`, not `<RegularExpressionClassifier>`.**
> The latter is not an IBM element. IKC parses the XML, finds no recognised
> classifier, and **degrades the class to column-name matching only** — the
> import succeeds, the publish succeeds, and the value regex never runs. Read
> `data_class_type` back after publishing: `Regex` means live,
> `OtherMatchingCriteria` means the classifier was not understood, `Java` is an
> IBM built-in. This is the single most expensive mistake on this page.

Other facts worth keeping:

- **There is no numeric range classifier.** `DataLengthFilter` bounds the *string
  length*, not the magnitude. Express ranges as a value regex or a
  `ValueListClassifier`; real bounds belong in a rule.
- `ColumnNameFilter` is an **AND pre-filter** — values are only evaluated on
  columns whose name matches. A value regex that would over-match elsewhere is
  safe while a column filter gates it.
- Prefer an explicit alternation of the real column names in every casing over an
  inline `(?i)`; whether the column-name engine honours the flag is undocumented.
- Priority: higher wins. IBM built-ins sit near 12, so 100 is safe.
- Enrichment assigns a data class at **≥75%** of a column's sampled values
  matching — so a regex that is right for 70% of rows assigns nothing.

---

## The `MFG ` prefix, and why it is not cosmetic

Data class names are **globally unique across the whole IKC instance**, not
scoped to a category. IBM ships hundreds of published built-ins. Publishing a
draft whose name collides fails with:

```
WKCBG5003E: Publish failed: Saving entity failed because the entity attributes are not unique
```

So **every custom data class name is prefixed `MFG `** and every XML
`DataClass id=` is prefixed `MFG_`. The instance also hosts a Retail demo using
`RML `/`RML_` — the prefixes are what keep the two demos from colliding in a
namespace neither of them controls.

The same reasoning drives the enrichment's **governance scope**: term assignment
proposes terms only from the six Manufacturing categories, so the Retail glossary in the
same instance cannot bleed into manufacturing results.

---

## Known errors and what they actually mean

| Error | Cause | Fix |
|---|---|---|
| `GIM00015E` | referenced artifact is a DRAFT or absent | publish the dependency, re-import |
| `GIM00015E` on Related Terms | short name used instead of the full `>>` path | `Manufacturing Lakehouse >> Qualität >> Reklamationsnummer` |
| `WKCBG5003E` | data class name collides with a published built-in | add the `MFG ` prefix |
| `GIM00006E` | wrong artifact type in the CSV | rules use `rule`, not `governance_rule` |
| `WKCBG2118E` on delete | a pre-existing draft blocks it | approve the draft, then delete the newly published version — the version id moves each time, so loop |
| silent no-op | `<RegularExpressionClassifier>` used | switch to `<RegexClassifier>`; check `data_class_type` |
| enrichment assigns nothing | data classes carry no `Related Terms` | bind terms from the data class side |
| class has no classification after import | `Classifications` was a bare name | use the full `>>` path |
| term lost its related terms | per-term import of symmetric relationships | import all of 02b in one request |
| columns keep old/no terms after a re-create | assignments hold the old artifact ids | `bin/demo catalog --run --recreate-enrichment` |

**The rule that explains most failures: IKC does not reject a bad reference. It
imports the artifact and silently drops the reference.** A wrong `>>` path, a
classification that does not exist, an unrecognised XML element — all import
"successfully", publish clean, and leave an inert artifact. Never conclude
something worked because the import returned `SUCCEEDED`. Read the artifact back
and check the field you care about.

---

## Verifying

```bash
bin/demo governance --verify-only     # read-only inventory of what is published
bin/demo governance check             # CSVs vs cluster, read-only; exit 0 = 0 differences
bin/demo catalog --status             # how many terms actually landed on columns
```

`--status` is the honest end-to-end check: it counts real term assignments per
asset, because an enrichment can complete successfully having assigned nothing.

By API (see `ikc-rest-api` for the full contracts):

```
POST /v3/search   {"query":{"bool":{"must":[{"match":{"metadata.artifact_type":"data_class"}}]}},"size":200}
```

`/v3/search` can lag by one artifact; the direct artifact API is the truth.
`artifact_id` is at the **top level** of each row, not under `metadata`. Check
each `MFG ` class has a non-empty `terms` array — that is the binding the whole
enrichment depends on.

**Pick the MCP server for the right cluster.** Servers are named by site —
`…-chemnitz` (this repo), `…-toronto` (SaaS), `…-dach` (TechZone) — because their
endpoints and credentials live in `.bob/mcp.json` / `.claude/.mcp.json`, not in
`.env`. Use the wrong one and you verify, or *create*, artifacts on another
instance with no error anywhere:

```bash
bin/demo mcp-check          # names the ACTIVE server; .env decides
bin/demo mcp-check --fix    # sync the active server's credentials from .env
```

The MCP server `mcp__ibm-watsonx-data-intelligence__*` is useful for
verification (`list_data_classes_by_search_term`, `search_governance_artifacts`,
`get_my_workflow_inbox_tasks`) but **not** for authoring: its
`import_glossary_from_csv` supports only `category` and `glossary_term`, so
classifications, data classes and rules must go through the REST import that
`provision_ikc.py` uses.

---

## Where this fits

```
bin/demo governance     builds the vocabulary   (this skill)
bin/demo catalog --run  applies it to columns   (ikc-rest-api skill)
```

The glossary is inert until an enrichment matches it against real data. Run the
governance import first — term assignment can only match terms that are already
published.
