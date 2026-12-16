# Governance Scripts

Two halves of one story. `provision_ikc.py` builds the governance **vocabulary**
— categories, classifications, business terms, data classes and rules — from the
CSVs in `governance/ikc/`. `provision_cpd_catalog.py` builds the **pipeline that
applies it**: a watsonx.data connection, a project, a metadata import over the
dbt medallion tables, and a metadata enrichment that profiles them and assigns
those terms to real columns.

Run them in that order. Term assignment can only match terms that are already
published.

## Scripts

| Script | Purpose | Usage |
|--------|---------|-------|
| `provision_ikc.py` | Import + publish + verify all IKC artifacts | `bin/demo governance` |
| `provision_cpd_catalog.py` | Connection → project → metadata import → enrichment | `bin/demo catalog` |
| `document_catalog.py` | Push the dbt documentation onto every CPD asset | (a stage of the above) |
| `build_artifacts.py` | Validate the (partial, historic) design JSON; refuses to overwrite the hand-edited CSVs without `--force-overwrite` | — |
| `validate_dataclasses.py` / `validate_abbreviations.py` | Check data-class regexes against real column values / the abbreviation list | — |
| `check_ikc_sources.py` | Read-only diff of the CSVs against what IKC has published | `bin/demo governance check` |
| `provision_reporting_pg.py` (+ `deploy_reporting_postgres.sh`) | Reporting PostgreSQL + CPD connection/DSD/roles + IKC reporting registration | `bin/demo reporting-db` |

## Quick Start

```bash
bin/demo governance --dry-run     # show every write, perform none
bin/demo governance               # import, publish and verify all stages
bin/demo governance --verify-only # read-only inventory of what is published
```

## Why Order Matters

Artifacts are imported **and published** one stage at a time, because each stage
resolves references against the *published* state of the previous one. Importing
everything at once leaves drafts that cannot resolve their cross-references
(`GIM00015E`).

| # | Stage | Artifact type | CSV | Depends on |
|---|-------|---------------|-----|------------|
| 1 | `categories` | `category` | `01_categories.csv` | nothing — categories are the root of every `>>` path |
| 2 | `classifications` | `classification` | `03_classifications.csv` | categories |
| 3 | `terms` | `glossary_term` | `02_business_terms.csv` | categories + classifications |
| 4 | `data_classes` | `data_class` | `04_data_classes.csv` | **published** terms — Related Terms needs the full `>>` path; link check + repair afterwards |
| 5 | `term_relationships` | `glossary_term` | `02b_term_relationships.csv` | published terms; ONE bulk request whatever `--mode` says |
| 6 | `reference_data` | - | none (optional, skipped) | categories |
| 7 | `rules` | `rule` | `06_rules.csv` | published terms + classifications |

Then reference values, data protection rules (held back: `06_data_protection_rules.json` is
absent), share categories and a verify pass.

**Publish gate.** After `categories`, `classifications` and `terms` the run waits until each
artifact of the stage is PUBLISHED per the artifact API (poll 5 s, budget
`IKC_PUBLISH_WAIT_SECONDS`, default 300). Unconfirmed -> exit 1 **before** the next stage, also
with `--keep-going`; re-run with `bin/demo governance --stage <name>`.
**Link repair.** After `data_classes` each class is read back and its Classifications and
Related Terms compared with the CSV; a class with a gap is re-imported once and re-checked.
**Exit codes:** 0 ok (a dry run is always 0), 1 failed stage / unconfirmed gate, 130 Ctrl-C.
Pipeline narrative, `governance check` semantics and reset behaviour: [`governance/README.md`](../../governance/README.md).

The file numbers are deliberately non-sequential: `03_classifications` is
imported *before* `02_business_terms`, because a term may carry a classification.

## Options

| Option | Meaning |
|--------|---------|
| `--dry-run` | Show every write that would happen, without performing it |
| `--stage <name>` | Run only this stage (repeatable). Default: all, in order |
| `--mode per-artifact` | *(default)* Import+publish one artifact at a time — precise error attribution |
| `--mode bulk` | One CSV import per type, then publish everything it created — fewer calls (`term_relationships` is always bulk) |
| `--no-publish` | Import only, leave everything in draft |
| `--publish-only` | Publish existing drafts without re-importing |
| `--verify-only` | Read-only: report what is published per artifact type |
| `--keep-going` | Continue after a stage fails instead of stopping |
| `--drop` / `--drop-only` | Delete the governance subtree (scoped by category id under `--drop-root`, default `DEMO_GOVERNANCE_ROOT`, else the first top-level category of `01_categories.csv`). Asks for the word `DELETE`; refused non-interactively without `-y/--yes` |
| `--auth {auto,token,api-key,password}` | Credential to use. `auto` mints a fresh token from `WXD_CPD_PASSWORD`, then `WXD_API_KEY`; stored bearer token is last |
| `--save-api-key` | Deprecated, does nothing — use `bin/demo setup --rotate-api-key` |
| `--skip-dpr` | Do not create data protection (masking) rules |
| `--env-file PATH` | Path to `.env` (default: repo root) |
| `-v`, `--verbose` | Log every HTTP request and response status |

## Prerequisites

- `.env` with `WXD_CPD_HOST`, `WXD_CPD_USERNAME`, and one of
  `WXD_CPD_PASSWORD` / `WXD_API_KEY` / `WXD_SPARK_BEARER_TOKEN` (all written by `bin/demo setup`; the
  provisioner never mints an API key)
- The `cpadmin` user needs `author_governance_artifacts` and
  `manage_governance_workflow` permissions
- `.venv` created by `bin/demo setup`

## CSV Authoring Rules

These are load-bearing — most failed imports trace back to one of them:

- **Category separator is `>>`** (double angle bracket), never `/` or `>`
- A term's `Category` must be the **full `>>` path** from the top-level category
- **`Classifications` on a data class = the FULL `>>` path** (`Manufacturing Lakehouse >> Data Governance >> Intern`);
  a bare name is silently dropped
- **Related Terms are symmetric**: never import them term by term (links get lost); the 02b CSV goes in one request
- **Multiple values = multiple rows.** Tags, Classifications and Related Terms
  use continuation rows: repeat Name/Type/Category on the *first* row only, then
  leave those three columns blank and put one value per row. A comma-separated
  list in a single cell is read as ONE name → `GIM00015E`
- Artifact **names may not contain `>`**
- Data class names are **globally unique across the whole IKC instance**, and IBM
  ships hundreds of built-ins. All custom data classes are therefore prefixed
  `MFG ` (and their XML `DataClass id=` with `MFG_`) to avoid `WKCBG5003E`
- Rules use artifact type `rule`, not `governance_rule`

## Error Codes

| Error | Cause | Fix |
|-------|-------|-----|
| `GIM00015E` | Referenced artifact is still DRAFT or missing | Publish the dependency stage first, then re-import |
| `GIM00015E` on Related Terms | Short name used instead of the full `>>` path | Use the full path, e.g. `Manufacturing Lakehouse >> Stammdaten und Organisation >> <term>` (see `governance/ikc/02_business_terms.csv`) |
| `WKCBG5003E` | Data class name collides with a published IBM built-in | Add the `MFG ` prefix |
| `GIM00006E` | Wrong artifact type in the CSV | Rules use `rule`, not `governance_rule` |
| HTTP 405 on data protection rules | Policy service not exposed on this CPD version | Create them in the IKC UI |

## REST Endpoints Used

The publish flow is not in the public SaaS API docs; these are the CPD 5.3 paths:

```
POST /v3/governance_artifact_types/{type}/import?merge_option=all   import a CSV
GET  /v3/workflows?artifact_id=..&include_user_tasks=true           find publish task
GET  /v3/workflow_user_tasks/{task_id}                              read task form
POST /v3/workflow_user_tasks/{task_id}/actions                      claim / complete
POST /v3/search                                                     verify published
```

Note that `/v3/search` returns **published artifacts only** — a freshly imported
draft is invisible there, which is why `--verify-only` reports drafts separately. The index can
also lag by one artifact; the direct artifact API is the truth.

## Verifying the Result

```bash
bin/demo governance --verify-only
```

Expected for this project once provisioning has run (the number of data rows in each CSV under
`governance/ikc/`; the CSVs are the source of truth, so recount after a rebuild):

| Artifact type | CSV | Rows | Notes |
|---------------|-----|------|-------|
| `category` | `01_categories.csv` | 7 | `Manufacturing Lakehouse` + 6 children |
| `classification` | `03_classifications.csv` | 4 | Intern, Vertraulich, Mitbestimmungspflichtig, Freitext mit Personenbezugsrisiko |
| `glossary_term` | `02_business_terms.csv` (+ `02b_term_relationships.csv`, 105 rows, 70 terms) | 100 | SAP / Babtec / OPC-UA source concepts |
| `data_class` | `04_data_classes.csv` | 96 | all prefixed `MFG `; 85 distinct terms bound |
| `rule` | `06_rules.csv` | 19 | data-quality governance rules |

`bin/demo governance check` compares every row with what is published. `draft=0` on every row means every stage published cleanly. Totals will be
higher than the Medallion counts because IBM built-ins and any other project's
artifacts share the instance.

## Next Step

Once data classes are published, run metadata enrichment so the column-level
data-class assignments get applied to the Gold tables:

```
gold_production_quality_kpi · gold_complaint_analysis · gold_machine_availability
```

---

## `provision_cpd_catalog.py` — the cataloguing chain

```bash
bin/demo catalog --dry-run      # print every write, perform none
bin/demo catalog                # create the chain, leave the jobs unstarted
bin/demo catalog --run          # create it and run import + enrichment to completion
bin/demo catalog --status       # read-only: what exists, and how many terms landed
bin/demo catalog --include-raw  # also import dbt_lh_01_raw — a NEW import only; an existing one is reported as drift
bin/demo catalog --publish      # publish connection + assets into the governed catalog
bin/demo catalog --publish --catalog "Some Other Catalog"
bin/demo catalog --no-document  # skip pushing the dbt docs onto the assets
bin/demo catalog --rerun-unenriched   # re-enrich only the assets with no profile
```

What it creates, all of it idempotent — objects are adopted by name, never
duplicated, so re-running is how you resume after a failure:

| # | Object | Name |
|---|--------|------|
| 0 | precondition | both post-install catalogs present, governance tenant `READY` |
| 1 | project | `WXD_CPD_PROJECT` |
| 2 | platform connection | `WXD_CPD_CONNECTION` (in the Platform assets catalog) |
| 2 | project connection | a **reference** to the platform one — no second copy of the API key |
| 3 | metadata import | base `WXD_CPD_MDI`; per path `WXD_CPD_MDI_DBT`, `_SPARK`, `_KAFKA` (default `<base>-dbt`, `-spark`, `-kafka`) |
| 4 | metadata enrichment | base `WXD_CPD_MDE`; per path `WXD_CPD_MDE_DBT`, `_SPARK`, `_KAFKA` |

One project, one MDI + one MDE per build path. A path whose schemas do not exist yet is skipped (SKIP line);
`--use-case dbt|spark|kafka|all` limits a run. `--publish` publishes one path only (the `--use-case` one, else dbt):
`duplicate_action: UPDATE` would overwrite same-named assets of another path.

Names come from `.env` (`WXD_CPD_*`). A fresh `.env` derives them from `DEMO_NAME` (`<DEMO_NAME>-project`,
`-presto-con`, `-mdi`, `-mde`, …); without the keys the code falls back to the legacy
`ibmas-dlh-medallion-project` / `-mdi` / `-mde` / `-catalog` and `ibmas-watsonx-data-presto-con` / `-dsd`.
Changing a name creates a new object (adopted by name). **Ownership**: everything created carries
`[owner:<DEMO_NAME>]` in its description; a same-named foreign project/catalog is refused unless
`--adopt-foreign`, `--drop` and `bin/demo reset` delete only marked objects, and `--mark-owned` (typed
`MINE`) claims unmarked ones that are ours. Flags: `--strict` (exit 3 = an import/enrichment run was left
unfinished, 4 = it finished with problems), `--settings`, `--relationships`, `--refresh-credentials`,
`--dsd-only`, `--drop`.

The import scope is `dbt_lh_02_bronze`, `dbt_lh_03_silver`, `dbt_lh_04_gold`.
`dbt_lh_01_raw` is excluded unless you ask for it, and the Spark schema
(`spark_lh`) is excluded on purpose — the two build paths are meant to be
compared, not merged into one catalogue.

The enrichment runs `profile`, `assign_terms`, `analyze_quality` and `analyze_relationships`
(`MDE_OBJECTIVES`), with its governance scope restricted to this demo's categories so no other demo's
glossary can match. Enrichment defaults (rule-based term assignment, balanced tuning, key relationships)
are written to `/metadata_enrichment/v3/settings` right after the project is created.

### Ordering constraint inside the script

The enrichment is bound to the assets the **import created**, which do not exist
until the import has run. `--run` therefore waits for the import to reach
`Completed` before binding the data scope and starting the enrichment. Without
`--run` the chain is created but the binding step will report that there is
nothing to bind yet — re-run with `--run` afterwards.

Binding is also not what it looks like: naming the import in the enrichment's
`data_scope.container_assets` links the two in the UI but leaves the
enrichment's asset list empty, and **a job over an empty scope succeeds while
enriching nothing**. `--status` counts real term assignments for exactly that
reason — a green job is not evidence.

### Recovering a partly-failed enrichment

An enrichment run can finish green while individual assets failed to profile —
and an asset that fails profiling is **skipped** by term assignment, so it ends
with no terms. `--status` names those assets; `--rerun-unenriched` re-enriches
just them through `start_selective_enrichment`, instead of re-running the whole
job over everything.

Per-asset detail lives only in the run log:

```
GET /v2/jobs/{job_id}/runs/{run_id}/logs?project_id=…&limit=200
```

which prints per-phase counts and an `Asset failures:` block naming each asset
and its error.

> Do not create or delete connections while an enrichment is running. On the
> first run here, three assets failed profiling with
> `GET /v2/connections/assets/{id} … 404`, in a window that coincided with
> connection probing in the same project.

### The governed catalog

`--publish` targets **`WXD_CPD_CATALOG`** (`ibmas-dlh-medallion-catalog` by default) and publishes **silver
and gold only** — bronze is raw-typed landing data and `metricflow_time_spine` is
semantic-layer scaffolding; neither belongs in a consumer-facing catalog. They
stay in the project, fully documented and enriched. Change the set with
`CATALOG_LAYERS`.

| Option | Field |
|---|---|
| Enforce data protection rules | `is_governed: true` |
| Allow reporting on asset metadata | `configurations.reporting_authorized: true` |
| Share properties across workspaces | `is_sharing_properties: true` |
| Overwrite the original asset if re-created | `configurations.duplicate_action: "UPDATE"` |
| Purge assets automatically upon removal | `configurations.default_purge_on_delete: true` |

`is_governed` cannot be turned on after creation, so the script **verifies** all
five and reports mismatches instead of pretending it can patch them.

Creation needs `bucket: {"bucket_type": "assetfiles"}` (matching the project's
storage — an S3 bucket is accepted and then refuses every publish) together with
`?check_bucket_existence=false` (with the check on, the create 404s because the
catalog's bucket cannot exist before the catalog).

A new catalog also has no storage root, so the first publish fails with
`"Target root location does not exist"`. `prime_catalog_storage()` creates and
deletes a throwaway asset to provision it, and the publish helper primes-and-
retries if it sees that error.

> `POST /v2/catalogs` can return **201 and create nothing**. Always read
> `GET /v2/catalogs` back — the helper does.

### Where the API contracts live

`docs/governance/cpd-catalog-api.md` — every endpoint, payload and trap, each
one executed against this cluster. Read it before changing any call in this
script; several of the contracts differ from IBM's own published client, and
one of them (`metadata_enrichment_legacy_assets`) is a route that only exists on
SaaS.

### Lineage

Both Manta components are installed and live (scanner-service for OpenLineage ingest, and the Neo4j
lineage graph), so a dbt run's lineage resolves onto the catalogue assets; `bin/demo catalog` creates the
Presto Data Source Definition those `presto://` events resolve against (`--dsd-only`, `--skip-dsd`). The
cataloguing import itself is `import_type: "metadata"` with `unified_lineage: false`. DataStage's own lineage
import fails on this build and is not replaced by OpenLineage events from our scripts, except the one
opt-in demo push described in `CLAUDE.md` ("Lineage"). See `docs/governance/lineage-options.md`.

---

## `document_catalog.py` — nothing empty in CPD

A metadata import produces structurally complete assets with no prose: no asset
description, no column descriptions, one auto-tag naming the schema. This stage
fills that in, and it does **not** invent the text — `01-dbt/models/*/schema.yml`
already carries reviewed model and column documentation, and that is what gets
pushed. dbt stays the single source of truth; re-running after a dbt doc change
is how the two are kept in step.

The one exception is the Kafka-only objects dbt does not model (`merge_state`, `_kafka_metadata`):
they are documented in `03-kafka/catalog_docs.yml`, which `document_catalog.py` reads next to the
dbt `schema.yml` files. dbt remains the source of truth for everything it defines.

It runs as a stage of `bin/demo catalog`. Skip it with `--no-document`.

| Object | What it sets |
|---|---|
| 12 data assets | description, layer/domain tags, a description for every documented column |
| Metadata import | description + tags (the create-time description lands on the *entity*; the UI reads the *asset*) |
| Metadata enrichment | description + tags |
| Both jobs | description + tags, so the Jobs list explains itself |
| Both connections | tags (description is set at create time) |
| Project | tags |

### Four API contracts worth knowing

- `PATCH /v2/assets/{id}` takes a **json-patch array** with
  `Content-Type: application/json-patch+json`. A plain merge body is rejected
  with `request_body_error`. One call covers every CAMS asset type — data
  assets, imports, enrichment areas and jobs alike.
- Column descriptions go to
  `PATCH /v2/assets/{id}/attributes/column_info`, at path
  **`/{column}/column_description`** — never `/{column}`. Patching the column
  object wholesale erases the `column_terms` and `data_class` an enrichment
  wrote there. With the deeper path this stage is safe before, during or after
  an enrichment run.
- Project tags are a sub-resource: `POST /v2/projects/{id}/tags/{tag}`, which
  needs `Content-Type: application/json` despite having no body, and is read
  back from `GET /v2/projects/{id}/tags` — **not** from `GET /v2/projects/{id}`,
  which omits them entirely.
- Connections are patched at `/v2/connections/{id}` with the tag list at `/tags`,
  not `/metadata/tags`.

### Publishing to a catalog

`bin/demo catalog --publish` pushes the connection and the silver and gold data assets into the
governed catalog (`WXD_CPD_CATALOG`; `--catalog NAME` picks another). The connection must go first — otherwise
`ATTSV3055E … publish connection asset '<id>' first to the catalog '<id>'`.
`catalog_id` belongs in the **body**; sending it as a query parameter next to
`project_id` is rejected with `COMSV3013E`.

### When a model is undocumented

The run names it and leaves the description blank rather than inventing one. The
fix is a dbt edit, then re-run. Auditing the live catalogue this way already
found two real gaps and both were fixed in dbt: the four silver models carried
`_ingested_at`, `_source_file` and `_ingest_batch_id` forward from bronze
without documenting them, and `metricflow_time_spine` had no `schema.yml` entry
at all.
