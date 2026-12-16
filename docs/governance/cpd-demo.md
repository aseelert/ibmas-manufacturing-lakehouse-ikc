# The IKC demo in CPD — what exists, and what documents it

This page is the map of the live [IKC](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog) demo in Cloud Pak for Data: every object that exists there, such as the project, catalog, connection and metadata import, and which file documents it. It is for readers who open the CPD console and want to know what they see. Run the objects with the commands below; the API contracts are on the [CPD catalogue API](../governance/cpd-catalog-api.md) page.

The settings used on this page live in `.env`; the complete file is in the [Full .env example](../configure.md#full-env-example).

```bash
bin/demo governance          # the glossary — run this first
bin/demo catalog --run       # the catalogue that applies it
```

Nothing in the CPD UI is left blank. Descriptions come from the [dbt](https://docs.getdbt.com/) project, not
from prose invented for the catalogue, so the two cannot drift apart without
someone editing `01-dbt/models/*/schema.yml` — which re-running `bin/demo
catalog` then propagates.

---

## The objects

| # | Object | Name | Documented by |
|---|---|---|---|
| 0 | Platform assets catalog | *Platform assets catalog* | IKC post-install (pre-existing) |
| 0 | Default catalog | *Default* | IKC post-install (pre-existing) |
| 1 | Project | **ibmas-dlh-medallion-project** | description + 4 tags |
| 2 | Platform connection | **ibmas-watsonx-data-presto-con** | description + 4 tags |
| 2 | Project connection | *reference* to the platform one | description + 4 tags |
| 3 | Metadata import | **`<WXD_CPD_MDI>-dbt`**, `-spark`, `-kafka` (one per build path) | description + 4 tags |
| 4 | Metadata enrichment | **`<WXD_CPD_MDE>-dbt`**, `-spark`, `-kafka` (one per build path) | description + 3 tags |
| 5 | Jobs | one per import / enrichment | description + 3 tags each |
| 6 | Data assets | 12 tables | description + tags + **217 column descriptions** |
| 7 | Governed catalog | **ibmas-dlh-medallion-catalog** | 5 settings; holds silver + gold only |

Names come from `WXD_CPD_PROJECT` / `_CATALOG` / `_CONNECTION` / `_DSD` / `_MDI` / `_MDE`. A fresh `.env`
derives them from `DEMO_NAME` (for example `ibmas-lakehouse-demo-project`, `...-mdi-dbt`, `...-mde-dbt`);
an older `.env` without the keys keeps the legacy `ibmas-dlh-medallion-*` names, which is what the
examples below show. `WXD_CPD_MDI` / `WXD_CPD_MDE` are **base** names: the provisioner appends
`-dbt|-spark|-kafka` (overrides: `WXD_CPD_MDI_DBT|_SPARK|_KAFKA`, same for `_MDE_`). Override in `.env`;
the provisioner adopts by name, so a new name makes a new object.
Live ids are printed by `bin/demo catalog --status`; they are per-provision and
deliberately not pinned here.

---

## 1 · Project

**ibmas-dlh-medallion-project** — `type: cpd`, `storage: assetfiles`, private,
generator `manufacturing-lakehouse-ikc`.

> Governance workspace for the Medallion manufacturing medallion lakehouse. Holds
> the metadata import of the dbt-built bronze, silver and gold Iceberg tables in
> watsonx.data and the metadata enrichment that profiles them and assigns the
> Medallion business glossary.

Tags: `lakehouse`, `governance`, `lakehouse`, `medallion`.

Project tags are a **sub-resource**. `GET /v2/projects/{id}` does not return
them; `GET /v2/projects/{id}/tags` does. Reading the wrong one is how you
conclude tagging silently failed.

## 2 · Connections

One connection, in two places, with one copy of the credential.

| Where | What it is |
|---|---|
| Platform assets catalog | the real connection — holds host, instance id, API key, CA cert |
| The project | a **reference** (`ref_catalog_id` + `ref_asset_id`), no properties of its own |

The project needs its own connection because a metadata import resolves
connections **by project** only. It does not need a second copy of the API key,
so it gets a reference: rotate the credential in the platform catalog and the
project follows.

> IBM watsonx.data Presto engine `presto-01` serving the Medallion manufacturing
> lakehouse. Iceberg catalog `iceberg_data`, schemas `dbt_lh_*`.
> Authenticates as `<cpd-admin-user>` with a Cloud Pak for Data API key.

Tags: `lakehouse`, `lakehouse`, `presto`, `watsonx-data`.

Connector: `lakehouse` ("[IBM watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata) Presto"), `deployment_type:
software_ent`. The two properties that trip people up — `host` is the **CPD
host**, and `username` is **`<cpd-admin-user>`**, not `ibmlhapikey_<cpd-admin-user>` — are
explained in `cpd-catalog-api.md`.

## 3 · Metadata import

**`<WXD_CPD_MDI>-dbt`** (legacy `.env`: `ibmas-dlh-medallion-mdi-dbt`)

> Imports the technical metadata of the dbt-built medallion tables (bronze,
> silver, gold) from watsonx.data into the project. The Spark-built schema is
> deliberately out of scope so the two build paths stay comparable.

Scope — three of the 19 schemas in `iceberg_data`:

```text
/iceberg_data/dbt_lh_02_bronze
/iceberg_data/dbt_lh_03_silver
/iceberg_data/dbt_lh_04_gold
```

Excluded on purpose: `dbt_lh_01_raw` (add with `--include-raw`) and
`spark_lh`, which the [Spark](https://spark.apache.org/docs/latest/) path writes — the two build paths are meant to be
compared, not merged into one catalogue.

`unified_lineage` is `false`: there is no lineage service on this cluster. See
`lineage-options.md`.

Tags: `dbt`, `lakehouse`, `medallion`, `metadata-import`.

## 4 · Metadata enrichment

**`<WXD_CPD_MDE>-dbt`** (legacy `.env`: `ibmas-dlh-medallion-mde-dbt`)

> Profiles the imported Medallion medallion tables, assigns data classes, and
> matches columns against the Medallion business glossary.

| Setting | Value |
|---|---|
| Objectives | `profile`, `assign_terms`, `analyze_quality`, `analyze_relationships` |
| Governance scope (the selectable categories) | Medallion Lakehouse, Fertigung, Qualität, Anlagen und Maschinen, Stammdaten und Organisation, Kennzahlen |
| New terms filed under | Medallion Lakehouse |
| Sampling | top 1 000 rows, 100 values classified per column |
| Quality checks | all 15 suggested checks enabled |
| Quality check origins | profiling **+ business terms + relationships** |
| Deep key analysis | `pk_deep` then `fk_deep`, 50% of records sampled |

`analyze_relationships` — the UI's **Set relationships** — derives primary and
foreign keys and candidate relationships between assets and columns from the
profiling statistics and the similarity of column names, inside the enrichment
job. The **deep** pass that confirms them against the data is a separate job per
type, started by `bin/demo catalog --relationships` (and by `--run`), sampling
half the records.

Switching on the two extra quality origins is what makes a business term and a
discovered key produce checks: a term carries the quality expectations defined
on it, and a key produces referential-integrity and uniqueness checks.

### Project defaults — Manage ▸ Metadata enrichment

Written by the provisioner immediately after the project is created, because an
enrichment reads them **when it runs**:

| Setting | Value |
|---|---|
| Term assignment methods | name matching, class-based, ML-based, **rule-based** |
| Assets used for training and adjustment | this **project** (not the Default catalog) |
| Tuning options | enabled, **balanced** preset (`v2`) |
| Key relationships | suggest ≥ 0.8 and **assign automatically** ≥ 0.8, primary and foreign keys |
| Quality check origins | profiling, business terms, relationships |

Re-apply them alone with `bin/demo catalog --settings`; `bin/demo catalog --status`
prints them back.

The governance scope is what keeps this honest: term assignment proposes terms
from those six categories and nowhere else, so the Retail demo's glossary in the
same instance cannot bleed into the manufacturing results. all 100 of this demo's terms
sit in that scope (the shared instance also holds the Retail demo's 15 terms, which stay out).

Tags: `lakehouse`, `medallion`, `metadata-enrichment`.

### How a term actually reaches a column

Worth understanding before reading the results, because IKC has two independent
mechanisms and only one of them works on a fresh instance.

**1 — the machine-learning model.** IKC trains a model on term assignments that
already exist, and the enrichment log prints what it learned. On this instance,
the first run said:

```text
Model description: Model generated by automatic training on 2026-09-04T07:15:36Z.
  Reason to initiate training: No previous model found
  "Number of terms"            : 90
  "Number of tables"           : 0
  "Number of distinct columns" : 0
  "Number of term assignments" : 0
```

Ninety terms known, **zero examples to learn from**. A fresh instance has never
had a column assigned by hand, so the model contributes nothing on the first
run. It gets better only once assignments exist — which is a bootstrapping
problem, not a misconfiguration.

**2 — the data class binding.** This is the path that works from cold. Each of
the 96 `MFG ` data classes names a business term in its `Related Terms` (85 distinct terms are bound;
15 are unbound on purpose, see `governance/ikc/README.md`):

| Data class | Term |
|---|---|
| MFG Werksnummer | Werk |
| MFG Fertigungsauftragsnummer | Fertigungsauftragsnummer |
| MFG Reklamationsnummer | Reklamationsnummer |
| MFG Betriebszustand | Betriebszustand |
| … 92 more | |

When profiling matches a column to a data class, the bound term follows. So the
chain that actually produces results on day one is:

```text
column values → data class (regex / column-name filter) → related term
```

**3 - Gen AI term assignment.** The project setting `term_assignment.llm_based_assignments` is
switched **on** by default (`WXD_CPD_MDE_LLM_TERMS=false` turns it off). It needs the platform's AI
service; what it does when none is configured is `[unverified]`. Its suggestions stay below the 0.9
assign threshold, so on this model the data classes are what actually assign terms: a column with no
matching class gets no term.

Bind from the **data class** side. The `Data Classes` column on a *term*
attaches nothing — see the `ikc-rest-api` skill.

This is also why `profile` is switched on alongside `assign_terms`: without a
profile there is nothing for a data class to match against.

### Reading a run that partly failed

The enrichment log is the only place that says *per asset* what happened. Fetch
it with:

```text
GET /v2/jobs/{job_id}/runs/{run_id}/logs?project_id=…&limit=200
```

It prints running counts per phase, then an `Asset failures:` block naming each
asset and its error. A run can finish with a green state while individual assets
failed — the counts are what tell you:

```text
Profiling status:
- in progress: 0   completed: 9   failed: 3   skipped: 0
- in progress: 9   completed: 0   failed: 0   skipped: 3     ← term assignment
```

An asset that fails profiling is **skipped** by term assignment, so three
profiling failures become three assets with no terms. Re-run just those with
selective enrichment rather than the whole job:

```text
POST /metadata_enrichment/v3/metadata_enrichment_assets/{mde_id}/start_selective_enrichment?project_id=…
{"data_asset_selection": {"ids": ["<asset-id>", …]}}
```

> **Do not create or delete connections while an enrichment is running.** On the
> first run here, three assets failed profiling with
> `GET /v2/connections/assets/{id} … 404 Not Found`, in a three-minute window
> that coincided exactly with connection create/delete probing in the same
> project. The correlation is strong but was not isolated further; treat the
> connections service as something the profiler depends on for the whole run.

### Result, and re-created artifacts

Verified after `reset -> bin/demo governance -> governance check -> bin/demo catalog --run --no-deep-keys`
(2026-11-10): 35 assets / **684 columns**, 0 without a data class, 0 without a business term, 0 assets
or columns without a description, 3 imports + 3 enrichments `Completed`, `problems: none`.

A re-created term or data class gets a **new id**, and the column assignments already stored in CPD hold
the old ones and are not re-resolved. After any delete + recreate of governance artifacts run
`bin/demo catalog --run --recreate-enrichment`; a plain re-run only processes assets that were not
enriched yet.

## 5 · Jobs

Both jobs are created by their parent asset (`create_job=true` on the import;
the `job` block on the enrichment) and are annotated so the Jobs list explains
itself rather than showing two bare names.

| Job | Description |
|---|---|
| *`<MDI>-dbt` job* | Runs the metadata import that reads the dbt medallion tables from watsonx.data into this project. Re-run it after a dbt build that adds or changes columns. |
| *`<MDE>-dbt`* | Runs the metadata enrichment: profiles the imported tables, assigns data classes, and matches columns against the Medallion business glossary. |

Tags: `lakehouse`, `medallion`, plus the asset type each one drives.

Run either with `POST /v2/jobs/{job_id}/runs`; `bin/demo catalog --run` does both
in order and waits, because the enrichment's scope is the assets the import
creates.

## 6 · Data assets — 12 tables, 217 columns

| Layer | Tables | Columns |
|---|---|---|
| Bronze | `bronze_sap_production_orders`, `bronze_sap_operations`, `bronze_babtec_complaints`, `bronze_opcua_component_states` | 64 |
| Silver | `silver_sap_production_orders`, `silver_sap_operations`, `silver_babtec_complaints`, `silver_opcua_component_states` | 88 |
| Gold | `gold_production_quality_kpi`, `gold_complaint_analysis`, `gold_machine_availability` | 64 |
| Semantic | `metricflow_time_spine` | 1 |

Every asset carries a description and every column carries a column
description (the dbt path alone: 217 of 217; across all three paths 35 assets / 684 columns), verified by reading them back, not assumed from a 2xx.

### Where the text comes from

`01-dbt/models/*/schema.yml`. `scripts/governance/document_catalog.py` parses
those files and pushes model descriptions onto the assets and column
descriptions onto `column_info`. Nothing is authored twice. The only exception is the
[Kafka](https://kafka.apache.org/documentation/)-only objects dbt does not model (`merge_state`, `_kafka_metadata`), documented in
`03-kafka/catalog_docs.yml`, which the script reads next to the dbt files.

Two gaps were found by auditing the catalogue and fixed **in dbt**, which is the
point of the exercise:

- the four silver models carry `_ingested_at`, `_source_file` and
  `_ingest_batch_id` forward from bronze but never documented them — 12 columns;
- `metricflow_time_spine` had no `schema.yml` entry at all — 1 column.

If a future model appears undocumented, the run says so by name and leaves the
description blank rather than inventing one. The fix is a dbt edit, then re-run.

### Tags

Chosen to be selective enough to filter the asset browser with:

| Tag | Meaning |
|---|---|
| `lakehouse`, `medallion`, `dbt` | on every asset — provenance |
| `bronze` + `raw-typed` / `silver` + `cleansed` / `gold` + `kpi-mart` | the layer |
| `fertigung` / `qualitaet` / `anlagen` / `kennzahlen` | subject area, matching the glossary categories |

Column descriptions are written to `/{column}/column_description`, never to
`/{column}`. Patching the column object wholesale would erase the
`column_terms` and `data_class` an enrichment wrote there — so the documentation
pass is safe to run before, during or after an enrichment run.

---

## 7 · The governed catalog

**ibmas-dlh-medallion-catalog** — the consumer-facing destination, under
enforced governance.

```bash
bin/demo catalog --publish
```

### The five settings, and the fields behind them

| Option | Field | Why |
|---|---|---|
| Enforce data protection rules | `is_governed: true` | the DPRs from `bin/demo governance` apply to every asset — masking and row filtering actually take effect |
| Allow reporting on asset metadata | `configurations.reporting_authorized: true` | asset metadata is queryable by the reporting service |
| Share properties across workspaces | `is_sharing_properties: true` | enrichment properties follow the asset into other projects |
| Overwrite the original asset if re-created | `configurations.duplicate_action: "UPDATE"` | re-publishing after a dbt rebuild updates in place instead of piling up duplicates |
| Purge assets automatically upon removal | `configurations.default_purge_on_delete: true` | deleting an asset removes it from storage rather than leaving orphans |

> `is_governed` is **fixed at creation time** — it cannot be switched on later.
> The provisioner therefore *verifies* all five and reports mismatches rather
> than pretending it can patch what it cannot.

### What goes in — silver and gold only

```text
layers: silver, gold (7 of 12 assets)
not published: bronze_*, metricflow_time_spine
```

Bronze is raw-typed landing data — correct types, no business logic, audit
columns still attached. Publishing it to a consumer-facing catalog invites people
to build on the wrong layer. `metricflow_time_spine` is semantic-layer
scaffolding, not a business entity. Both stay in the project, where they are
still fully documented and enriched.

Change the set with `CATALOG_LAYERS` in `provision_cpd_catalog.py`.

### Creating it — and the storage trap

The bucket contract is not obvious, and two things have to be right together:

```json
POST /v2/catalogs?check_bucket_existence=false
{
  "name": "…", "description": "…", "generator": "…", "bss_account_id": "999",
  "is_governed": true, "is_sharing_properties": true,
  "configurations": {"duplicate_action": "UPDATE",
                     "reporting_authorized": true,
                     "default_purge_on_delete": true},
  "bucket": {"bucket_type": "assetfiles"}
}
```

- **`bucket_type` must be `assetfiles`**, matching the project's own storage. An
  S3/[MinIO](https://min.io/docs/minio/linux/index.html) bucket is accepted at create time and then refuses every publish:
  `ATTSV3058E … bucket types are not the same. The source bucket is of type
  'assetfiles', and the target bucket …`.
- **`check_bucket_existence=false` is required, not optional.** With the check
  on, the create 404s with `BUCSV3015E: Bucket does not exist,
  container_type='catalog'` — the catalog's bucket cannot exist before the
  catalog does.

### The storage root has to be primed

A brand-new catalog has no storage root, and the first thing that needs one is a
publish from a project — which fails on that alone:

```text
NGPDL4105E: Failed to copy object … target container_type='catalog' …
            {"reason":"Target root location does not exist"}
```

Creating an asset **natively in the catalog** copies nothing and leaves the root
in place. So `prime_catalog_storage()` creates a throwaway asset and deletes it
straight away; publishing works from then on. `publish_to_catalog()` also
recognises that exact error and primes-then-retries once, so the recovery is
automatic either way.

`/v2/asset_files` would provision it directly, but answers **403 "Permission
denied to non service"** to a user token — this is the service-only path the UI's
backend uses, which is why creating the catalog in the UI never hits any of this.

> **`POST /v2/catalogs` can return 201 and create nothing.** Several probes
> returned a guid and were then absent from `GET /v2/catalogs`, 404 on GET, and
> failed to DELETE. Always read the list back — `ensure_governed_catalog()` does.

### Publishing order

The connection must reach the catalog before any asset that uses it:

```text
ATTSV3055E: Cannot publish assetId '…' … publish connection asset '…' first
```

The helper publishes the connection first for that reason, and `catalog_id` goes
in the **body** — as a query parameter alongside `project_id` it is rejected with
`COMSV3013E`.

---

## Verifying it

```bash
bin/demo catalog --status
```

Reports every object, both jobs' latest run state, and a per-asset table of
column / term / data-class counts. It counts **real term assignments** rather
than reporting job state, because an enrichment over an empty data scope
completes successfully and assigns nothing — a green job is not evidence.

---

## What is deliberately not here

- **Lineage graph.** The [Manta](https://www.ibm.com/docs/en/manta-data-lineage) scanner-service is installed and accepts
  [OpenLineage](https://openlineage.io/docs/) events (`POST /gov_lineage/v2/lineage_events/openlineage` → 201);
  the graph-query API (`search_lineage_assets`, `query_lineage`) still 404s —
  that's a separate lineage-graph component. The transformation graph is also
  surfaced via [Marquez](https://marquezproject.ai/docs/quickstart) / [OpenMetadata](https://docs.open-metadata.org/). See `lineage-options.md`.
- **The Spark-built schema.** `spark_lh` is excluded from the import so the
  dbt and Spark paths stay independently comparable.
- **Data protection rules.** Authored by `bin/demo governance`, not here.

Product documentation: [Apache Iceberg](https://iceberg.apache.org/docs/latest/).
