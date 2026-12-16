# Metadata Enrichment

Step 6 of 9: Enrich the columns. Terms and classes only help when they sit on the columns. Metadata enrichment does that work: it reads the tables in [watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata), recognises columns with the data classes and attaches the matching business term, so nobody tags 600 columns by hand. This page shows how the job is set up and what you will see in the catalog afterwards. It follows [Govern it](ikc.md); the next step shows where each table came from.

The settings used on this page live in `.env`; the complete file is in the [Full .env example](../configure.md#full-env-example).

## Overview

Metadata enrichment connects published governance artifacts (business terms, data classes) to the actual columns in your [Iceberg](https://iceberg.apache.org/docs/latest/) tables, enabling automated classification and semantic search.

--8<-- "docs/snippets/enrichment-flow.html"

## Creating an Enrichment Asset

### Via UI

1. Navigate to **Data → Metadata enrichment**
2. Click **Create enrichment asset**
3. Configure:
   - **Name**: `lakehouse_demo_enrichment`
   - **Connection**: Select the Presto connection
   - **Scope**: Select tables to enrich

### Via MCP

```python
# Create enrichment asset
create_or_update_metadata_enrichment_asset(
    name="lakehouse_demo_enrichment",
    connection_id="presto-connection-id",
    scope={
        "schemas": ["dbt_lh_02_bronze", "dbt_lh_03_silver", "dbt_lh_04_gold"]
    }
)
```

## Running Enrichment

### Via UI

1. Open the enrichment asset
2. Click **Run enrichment**
3. Monitor progress in the job status panel

### Via MCP

```python
# Execute enrichment
execute_metadata_enrichment_asset(
    asset_name="lakehouse_demo_enrichment"
)
```

## What Gets Enriched

| Column Type | Matched By | Result |
|-------------|------------|--------|
| `plant_id` | `MFG Werksnummer` data class | Column linked to the `Werk` term |
| `complaint_number` | `MFG Reklamationsnummer` data class | Column linked to the `Reklamationsnummer` term |
| `operating_state_short` | `MFG Betriebszustand` data class | Column linked to the `Betriebszustand` term |

## Verification

After enrichment, verify the links:

### Via UI

1. Navigate to **Data → Tables**
2. Select a table (e.g., `bronze_sap_production_orders`)
3. Click **Columns** tab
4. Check the **Business term** and **Data class** columns

### Via MCP

```python
# Search for enriched columns
search_governance_artifacts(
    rhs_type="column",
    query_value="order_id"
)
```

## Names, methods and results

One enrichment per build path: `<WXD_CPD_MDE>-dbt|-spark|-kafka` (base name from `.env`; a fresh `.env`
derives `<DEMO_NAME>-mde-dbt` ...), fed by the matching `<WXD_CPD_MDI>-...` import. `bin/demo catalog --run`
creates and runs them.

**How a term reaches a column:** data class (regex / column-name filter) -> the term named in its
`Related Terms`. Terms never reach a column any other way; a column with no matching class gets no term. The
Gen AI method (`term_assignment.llm_based_assignments`, on by default, `WXD_CPD_MDE_LLM_TERMS=false` turns it
off, needs the platform AI service; behaviour without it `[unverified]`) only suggests below the 0.9
assign threshold.

**Re-created artifacts:** a deleted + re-created term or class has a new id and CPD does not re-resolve the old
column assignments. Recreate the enrichments (`bin/demo catalog --run --recreate-enrichment`); a plain re-run
only processes un-enriched assets.

**Verified result** (reset -> governance -> check -> catalog, 2026-11-10): 35 assets / 684 columns, 0 columns
without a data class, 0 without a business term, 0 without a description; `governance check` 0 differences;
3 imports + 3 enrichments `Completed`. Descriptions come from [dbt](https://docs.getdbt.com/) `schema.yml` ([Kafka](https://kafka.apache.org/documentation/)-only objects:
`03-kafka/catalog_docs.yml`).

## Relationships, keys and the project defaults

The provisioner (`bin/demo catalog`) configures three things the UI calls out
separately.

### Set relationships

`analyze_relationships` is switched on as a fourth objective. Inside the
enrichment job it proposes primary and foreign keys, and candidate relationships
between assets and columns, from the **profiling statistics and the similarity
of column names** — no second pass over the data.

The pass that confirms them *against* the data is a separate job per type:

```bash
bin/demo catalog --relationships              # pk_deep, then fk_deep, 50% sample
bin/demo catalog --relationships --sampling-percent 100
```

`pk_deep` has to run before `fk_deep` — foreign keys are scored against the
primary keys that passed. The API rejects `pk_shallow` / `fk_shallow`: shallow is
the objective above. Results land on the data asset as `entity.key_analyses`
(`pk_suggested`, `fk_assigned`, `primary_keys`, …).

### Quality checks from terms and relationships

`quality_origins` is set to **profiling + business terms + relationships**, not
profiling alone. A term assigned to a column then contributes the expectations
defined on the term, and a discovered key produces referential-integrity and
uniqueness checks.

### Project defaults — Manage ▸ Metadata enrichment

Written as soon as the project exists, because an enrichment reads them *when it
runs*: settings applied afterwards mean running again.

| Setting | Value |
|---|---|
| Term assignment methods | name matching, class-based, ML-based, **rule-based** |
| Assets used for training and adjustment | this **project**, not the Default catalog |
| Tuning options | enabled, **balanced** preset (`fine_tuning_parameters_version: v2`) |
| Key relationships | suggest ≥ 0.8 and **assign automatically** ≥ 0.8 |
| Quality check origins | profiling, business terms, relationships |

```bash
bin/demo catalog --settings   # re-apply them alone
bin/demo catalog --status     # read them back
```

The **selectable categories** are not part of these settings — they are the
enrichment's own governance scope, the six Medallion categories.

Full API contracts and the traps behind each field:
[CPD catalogue API](cpd-catalog-api.md).

## Enrichment Workflow

```mermaid
sequenceDiagram
    participant U as User
    participant IKC as IKC
    participant ME as Enrichment Engine
    participant WXD as watsonx.data

    U->>IKC: Publish business terms
    U->>IKC: Publish data classes
    U->>IKC: Create enrichment asset
    U->>ME: Run enrichment
    ME->>WXD: Scan table columns
    ME->>IKC: Match patterns
    ME->>WXD: Update column metadata
    WXD-->>U: Columns enriched
```

## Best Practices

### 1. Publish All Artifacts First

Enrichment only matches **published** artifacts. Draft artifacts are ignored.

```bash
# Verify no drafts remain
list_data_classes_by_search_term(search_term="MFG", draft=True)
# Should return 0 results
```

### 2. Test Patterns Before Import

Test regex patterns against sample data:

```python
import re
pattern = r"^[0-9]{10}$"
assert re.match(pattern, "0001234567")  # Should match
assert not re.match(pattern, "12345")   # Should not match
```

### 3. Incremental Enrichment

Run enrichment after each dbt layer completion:

```bash
bin/demo dbt run --select bronze
# Run enrichment for bronze tables

bin/demo dbt run --select silver
# Run enrichment for silver tables
```

## Troubleshooting

### Columns Not Matched

1. **Pattern too restrictive**: Broaden the regex
2. **Column name filter**: Check `ColumnNameRegularExpression`
3. **Artifact not published**: Verify in workflow inbox

### Wrong Term Linked

1. Check data class priority (higher = matched first)
2. Review overlapping patterns
3. Adjust regex specificity

### Enrichment Job Failed

1. Check connection credentials
2. Verify table accessibility
3. Review job logs in UI

### Everything fails with "Invalid username, password, CRN or API key"

The connection asset holds a **copy** of the API key it was created with, and a
rotated key leaves it dead: profiling, the metadata import and the deep key
analysis all end *CompletedWithErrors* with `status code=561` in the run log.

```bash
bin/demo catalog --refresh-credentials   # rewrite it from .env
```

`bin/demo catalog` warns about the drift on every run.

### Deep key analysis ends "Failed" straight away

The area was busy: only one key analysis runs per enrichment at a time, and the
message is dressed up as `The pod for this service might not be running`. A
cancelled run does not free it immediately either — its task keeps going. Wait,
then re-run `bin/demo catalog --relationships`.

### Deep key analysis ends "CompletedWithErrors"

Read the run log before assuming the credential. A per-asset
`JSONException: The value for key: [fields] was null` skips that asset and lets
the rest through — check `entity.key_analyses` on the assets to see which ones
produced keys.

Product documentation: [IBM Knowledge Catalog](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog).

---

Back: [Govern it](ikc.md) · Next: [See the lineage](../lineage/openlineage.md)
