---
name: ikc-rest-api
description: >
  The IBM Knowledge Catalog / watsonx.data Intelligence v3 REST API as it actually
  behaves on this CPD 5.3 cluster — auth, reading artifacts, creating them by CSV
  import, publishing through the workflow inbox, deleting, and the relationship and
  data-class contracts. Every endpoint here was verified against the live instance,
  and the traps are the ones that silently produce an inert artifact. Use when
  asked to check, create, change or remove governance artifacts (categories,
  business terms, classifications, data classes, rules) via API rather than the UI.
  Triggers on: 'IKC API', 'governance artifact', 'glossary term API', 'data class',
  'publish artifact', 'workflow inbox', 'delete governance artifact', 'v3/search',
  'governance_artifact_types', 'enforcement rules', 'why is my data class not matching'.
  Also covers the cataloguing chain that consumes those artifacts — platform
  connections, projects, metadata import (MDI) and metadata enrichment (MDE) —
  triggering on: 'create a connection', 'platform connection', 'watsonx.data
  connector', 'datasource_types', 'create a project', 'metadata import',
  'metadata enrichment', 'assign business terms to columns', 'MDI', 'MDE',
  'catalog exists', 'platform assets catalog', 'lineage without Manta'.
---

# IKC v3 REST API — verified behaviour on this cluster

Base: `https://$WXD_CPD_HOST/v3` · all calls need `Authorization: Bearer <token>`
and the cluster CA (`WXD_SSL_VERIFY=certs/watsonxdata-ca.pem`).

Working reference implementation: `scripts/governance/provision_ikc.py`.
Do not reimplement it — import it and reuse `IKCClient`.

## Keeping this file current — read before writing any API call

**Check here first. If the endpoint is missing, add it before moving on.**

The cost of not doing this is paid every session: an endpoint gets reverse
engineered from 400s, used once, and lost, so the next session pays again — and
the traps (the ones that answer 2xx and do nothing) get rediscovered the hard
way. This file exists so an API contract is learned once.

The loop, whenever you are about to call a CPD/IKC endpoint:

1. **Search this file** for the path. Found and attested → use it as written.
2. **Not here?** Write the call, verify it against the live cluster, then **add
   it** to the matching section below — before finishing the task, not "later".
3. **Behaves differently than documented?** Correct the entry and say what
   changed. A wrong entry is worse than a missing one.

What an entry must carry, because a bare path is not knowledge:

- the **method and full path**, including the query parameters that are required
- the **request body shape** when a wrong field name is rejected or ignored
- the **response shape** you actually read (where the id lives, how deep)
- the **failure mode**, especially any 2xx that silently does nothing
- whether it is **verified live** or inferred — mark inferred ones `[unverified]`

The same rule applies to `ibmas-watsonxdata-rest-api` for `/lakehouse/api/v3`,
and to `docs/governance/cpd-catalog-api.md` for the connection/project/MDI/MDE
chain. Add the endpoint to whichever one owns that surface.

## The one rule that explains most failures

**IKC does not reject a bad reference. It imports the artifact and silently drops
the reference.** A wrong `>>` path, a classification that does not exist, an
unknown XML element — all import "successfully" and publish clean, and the
artifact is inert. Never conclude something worked because the import returned
`SUCCEEDED`; read the artifact back and check the field you care about.

## MCP servers are per-cluster — name them, and .env picks the one

Several CPD instances are in play, so the MCP servers are **named by site** and
all of them stay configured at once:

| Server | Cluster |
|---|---|
| `…-chemnitz` | CPD on `example.com` — **this repo** |
| `…-toronto` | SaaS, ca-tor |
| `…-dach` | CPD on the DACH TechZone cluster |

And they are not interchangeable products — three different packages, only one
of which is usable here:

| Package | What it is | On CPD? |
|---|---|---|
| `ibm-watsonx-data-intelligence-mcp-server` | IKC / Data Intelligence — glossary, MDI, MDE, workflow inbox | **yes**, this is the one |
| `ibm-watsonxdata-dl-retrieval-mcp-server` | **"dl" = Document Library** — semantic search over document libraries *inside* watsonx.data (Milvus-backed). Not IBM product documentation, which is what the name suggests | **no**, and now removed — `/lakehouse/api/v3/document_libraries` is 404 "not found in the supported APIs list" on this build |
| `ibm-watsonxdata-mcp-server` | the actual lakehouse — engines, catalogs, schemas, tables, SQL, Spark, ingestion (32 tools) | **no** — SaaS only. It starts and lists all 32 tools against CPD, then every call fails `Provided API key could not be found`: it does IBM Cloud IAM token exchange and wants a `crn:v1:bluemix:…` instance id. Configure it as `-toronto` |

No *IBM* lakehouse MCP supports CPD software, so `ibm-watsonx-data-lakehouse-chemnitz`
is the local server `scripts/mcp/watsonxdata-validator-mcp.py` instead (33 tools;
`docs/mcp/lakehouse-server.md`). It reads `.env` directly,
which makes it immune to credential drift but not to its own label: repoint
`.env` at another cluster and a tool still called `-chemnitz` quietly queries
that one. `mcp-check` compares an env-following server's site label against the
site `.env` actually resolves to, and fails when they diverge.

A server listing tools is not evidence it works. Both non-CPD servers above
negotiate MCP happily and only fail at the first real call.

Before using any `mcp__*` tool, confirm which one is live for this repo:

```bash
bin/demo mcp-check          # names the ACTIVE server, non-zero exit on a problem
bin/demo mcp-check --fix    # sync the ACTIVE server's credentials from .env
```

**Why the naming is not cosmetic.** A server entry can carry its own endpoint *and
its own credentials* in the client config (`DI_SERVICE_URL`, `DI_APIKEY`,
`CPD_ENDPOINT`, `CPD_PASSWORD`; the `-toronto`/`-dach` placeholders do). The
`-chemnitz` entries carry an empty `env` — `scripts/mcp/launch-mcp` sources `.env` —
but nothing links a server for another site to `.env`. Each client reads its own file:
Claude Code `<repo>/.mcp.json` (repo root), Bob `.bob/mcp.json`, Codex
`.codex/config.toml`; `.claude/.mcp.json` is read by nothing. Call
`mcp__ibm-watsonx-data-intelligence-chemnitz__import_glossary_from_csv`
without checking, and the artifacts can land on Toronto while every script in
this repo is talking to Chemnitz — the import "succeeds", the artifacts are just
somewhere else. A site suffix makes the target obvious from the tool name alone,
which is the only defence at the moment you pick a tool.

**`.env` (`WXD_CPD_HOST`) decides which one is active.** A server pointing
somewhere else is not drift — that is the point of having three. What would be
wrong is no server matching `.env`, a cluster-bound server with no site suffix,
a site label mapping to two hosts *for the same server family*, the same server carrying different
credentials in the two config files, or an **active server whose credentials no
longer match `.env`**. `mcp-check` catches all five.

The last two were both real here, and the second is the subtler one:

- two different `DI_APIKEY` values for the same server, so which identity you
  authenticated as depended on which client loaded first;
- `watsonxdata-documents` carrying a `CPD_PASSWORD` that `.env` had rotated away
  from. It was **identical in both files** and pointed at the right host, so
  every cross-file and host check passed — and the server had been failing 401
  the whole time. Nothing surfaces that: an MCP server that cannot authenticate
  just has no tools, and an absent tool looks like a tool you did not need.

That is why the check compares each active server's credentials against `.env`
directly. Cross-file agreement proves the two configs are consistent, not that
either is correct.

`--fix` only ever touches the **active** server's credentials. It never repoints
a host: a server named for another site and pointing there is correct, and
rewriting it would quietly destroy the multi-cluster setup.

The live configs are gitignored; `.mcp.json.example` and `.bob/mcp.json.example` are the
tracked templates carrying all three sites.

## Auth

```python
tok = resolve_token(auth_url=..., cpd_host=..., username="cpadmin",
                    verify=..., env_path=..., method="auto")
```
Tries **password → API key → stored bearer token** for `--auth auto`, so long
demo tasks mint a fresh bearer token instead of trusting a stale JWT from `.env`.
`WXD_CPD_BEARER_TOKEN` and `WXD_SPARK_BEARER_TOKEN` expire often; durable values
are `WXD_CPD_PASSWORD` and `WXD_API_KEY`. `--save-api-key` is a deprecated no-op —
minting a key invalidates every other holder; that is `bin/demo setup --rotate-api-key`.

Publishing assigns workflow tasks to the uid decoded from the token, so the token
must belong to an account that can complete its own approvals.

## Reading

| Purpose | Call |
|---|---|
| Published artifacts of a type | `POST /v3/search` — body `{"query":{"bool":{"must":[{"match":{"metadata.artifact_type":"<type>"}}]}},"size":N}` |
| List drafts | `GET /v3/governance_artifact_types/{type}?sub_string=&limit=N` — **`limit` 1..200**; above that it is `400 WKCBG2013E`, and code that swallowed the 400 read "no drafts". Page 200 at a time. It lists drafts only |
| One artifact's versions | `GET /v3/{plural}/{artifact_id}/versions` |
| Term relationships | `GET /v3/glossary_terms/{id}/relationships?type=all` |
| Data protection rules | `GET /v3/enforcement/rules` |

`{plural}` is `categories`, `classifications`, `glossary_terms`, `data_classes`,
`rules`.

**Two shapes, and it matters.** A *published* artifact from `/v3/search` is nested:
`{"artifact_id":..., "metadata":{"name":...}, "categories":{"primary_category_id":...}}`.
A *draft* from `/v3/governance_artifact_types/{type}` is flat, with **no
`categories` object at all** and the parent under `parent_category:
{"artifact_id":..., "name":...}`. Code that reads only the nested shape silently
drops every draft.

**The listing is intermittent.** `GET /v3/governance_artifact_types/{type}` has
returned 1 draft and then 0 seconds apart on this cluster. Never build a
destructive plan from it alone.

## Creating — CSV import only

```
POST /v3/governance_artifact_types/{type}/import?merge_option=all
  multipart/form-data, file=<csv bytes>
```

This is the only creation contract confirmed to work here. Native JSON endpoints
(`POST /v3/glossary_terms`, `/v3/categories`, `/v3/data_classes`) exist but their
request bodies for *software* are not attested in IBM's shipped client or in
cpdctl — do not guess them.

`merge_option=all` **replaces** an artifact's values, so re-importing is an
overwrite, not a merge. Re-running a full provision is therefore safe and
idempotent; importing a partial row set wipes the fields you left out.

CSV rules that are load-bearing:
- Category paths use ` >> `, never `/`.
- Relationship values are the **full path**, `Root >> Category >> Artifact Name`.
- **Multiple values = multiple rows**, never comma-separated. Continuation rows
  repeat nothing: leave `Name` empty and fill only the extra value.
- Column names are case-sensitive.

## Publishing — every artifact goes through the workflow inbox

Import creates a **draft**. Nothing resolves against a draft.

```
GET  /v3/workflows?artifact_id=..&include_user_tasks=true&return_active_workflows=true
POST /v3/workflow_user_tasks/{task_id}/actions      # claim, then complete
```

Use `IKCClient.publish_artifact(artifact_id, name)`; it claims and completes.
Publishing is **asynchronous** — an artifact can still read as draft for a few
seconds after the task completes. Poll, do not assume.

## Deleting — also workflow-governed, and this is the trap

```
categories        DELETE /v3/categories/{artifact_id}
everything else   DELETE /v3/{plural}/{artifact_id}/versions/{version_id}
```

`DELETE` on a published version returns **2xx having only created a delete
draft**. The artifact is still live. Approve that draft through the same workflow
inbox, then verify by direct read. A 2xx on its own means nothing.

Other behaviours to code for:
- A pre-existing draft makes `DELETE` fail with **`WKCBG2118E`**. Approving it only
  *republishes* the artifact (version `_1` → `_2`); you must then delete the newly
  published version. Loop, because the version id moves each time.
- Categories have **no `/versions` sub-resource** — probing it always 404s, so
  never use it as an existence check.
- A category cannot be deleted while it has a subcategory or any artifact naming
  it as parent — **including a DRAFT one**.
- The refusal names the blocker precisely:
  `... there exists a DRAFT relationship "parent_category" from rule:<uuid>`.
  Parse `from ([a-z_]+):([0-9a-f-]{36})`, delete that, retry. More reliable than
  enumerating drafts, given the intermittent listing.
- Only `skip_workflow_if_possible` is accepted as a query parameter.
- Delete in reverse dependency order: rule → data_class → glossary_term →
  classification → category, categories deepest-first.

## Dependency order for creation

Each stage must be **published** before the next runs.

```
categories → classifications → terms → data_classes → term_relationships → rules
```

Terms are imported **twice**: the base pass creates them, the second pass adds
relationships, because a relationship resolves only against a published term.

## Data classes — the silent-failure surface

Read the stored `data_class_type` back after publishing. It is the only honest
signal:

| Value | Meaning |
|---|---|
| `Regex` | value regex is live |
| `OtherMatchingCriteria` | **column-name matching only** — the value classifier was not understood |
| `Java` | an IBM built-in |

`<RegularExpressionClassifier>` **is not an IBM element.** IKC parses the XML,
finds no recognised classifier, and degrades the class to
`OtherMatchingCriteria` — import succeeds, publish succeeds, the regex never
runs. The documented element is **`<RegexClassifier>`** containing
`<RegularExpression>`.

Other facts:
- **There is no numeric range classifier.** `DataLengthFilter` bounds the *string
  length*, not the magnitude. Encode ranges as a value regex or a
  `ValueListClassifier`; real bounds belong in a rule.
- `ColumnNameFilter` is an **AND pre-filter** — values are only evaluated on
  columns whose name matches. A value regex that would over-match elsewhere is
  harmless while a column filter gates it.
- Prefer an explicit alternation of real column names in every casing over an
  inline `(?i)`; whether the column-name engine honours the flag is undocumented.
- Priority: higher wins, IBM built-ins sit near 12, so 100 is safe.
- Enrichment assigns at ≥75% of a column's values matching.

## Reading data class relationships (verified 2026-11)

```
GET /v3/data_classes/{id}/versions/{vid}?include_relationship=all&all_parents=true
```

- The relationship blocks on a data class are **`parent_category`**, **`terms`** and
  **`classifications`**, and a block is **only present when the link exists**: a missing
  `classifications` key means "no classification link", not an empty list.
- The classification side exposes **no `data_classes` block**; read the link from the data class.
- `/v3/search` can lag by one artifact right after an import; the direct artifact API is the truth.
- A stale workflow in state `Discarding` can linger (seen: 2026-10-26, an old copy of a term); it is
  inert and does not block imports or deletes.
- `Classifications` in the import CSV must be the full `>>` path; a bare name is silently dropped
  (no error, no relationship block).
- `Related Terms` / `Synonyms` are stored symmetrically; a per-term `merge_option=all` import loses
  the reverse links, so import the whole relationship CSV in one request.

## Term relationships

CSV column → stored `relationship_type`, all verified:

| Column | Stored as |
|---|---|
| `Related Terms` | `related` (symmetric) |
| `Type of Terms` | `is_type_of` |
| `Part of Terms` | `is_part_of` |
| `Synonyms` | `synonym` |

Only the "Is a …" half is expressible: the narrower term's row names the broader
one, the part's row names the whole. IBM creates `has_type_of` / `has_part_of`
automatically. `GET .../relationships` **requires** `type=`; valid values are the
response keys (`all`, `related_terms`, …) — `type_of_terms` is rejected.

The `Data Classes` column on a term attaches nothing here; bind from the data
class side with `Related Terms` instead.

## Jobs and enrichment lifecycle

Verified live on 4 September 2026 while rebuilding an enrichment.

```
GET  /v2/jobs?project_id={pid}                       every job in the project
GET  /v2/jobs/{job_id}/runs?project_id={pid}         its runs
POST /v2/jobs/{job_id}/runs?project_id={pid}         start one; body {"job_run": {}}
POST /v2/jobs/{job_id}/runs/{run_id}/cancel?project_id={pid}    → 204, no body
DELETE /metadata_enrichment/v3/metadata_enrichment_assets/{mde_id}?project_id={pid}
```

A run's state is at `entity.job_run.state`, not on the run's metadata.

### `CompletedWithErrors` is not success — read the run back

```
GET /v2/jobs/{job_id}/runs/{run_id}?project_id={pid}
```

A **metadata import** run reaches `CompletedWithErrors` when it failed to
discover part of its scope, and everything downstream then works perfectly over
the assets that did land. On 2026-09-07 that dropped 5 of 12 assets — the whole
gold layer — and the pipeline exited 0, because the state was the only thing
read. The run's own payload carries the count and the reason:

| Field | Meaning |
|---|---|
| `create_fail` | assets the import could not create |
| `create_fail_with_children` | a parent that failed and took its columns with it |
| `error_details[].message` | why, per asset — usually names the table |

`[unverified]` — the **nesting** of those three inside the run body is not
attested here; only the field names are. `provision_cpd_catalog.py` therefore
searches for them by name at any depth (`_collect_values`) and aggregates with
`max()`, never `sum()` — the same counter can appear both in the run summary and
again per scope path. A payload that renames the block degrades to "no counters
found", never to a wrong number, and the state alone is still treated as
evidence of failure.

The usual message is the transient Presto flap:

```
Columns could not be obtained: IBM watsonx.data instance is not responding
```

which clears within seconds, so **retry the import once** before reporting it —
re-running an import adopts and updates the assets it already created rather
than duplicating them. `run_import_and_verify()` in
`scripts/governance/provision_cpd_catalog.py` is the implementation; import it
or run it, do not reimplement.

**Terminal states are `Completed`, `CompletedWithErrors`, `Failed`, `Canceled`.**
`Running`, `Starting`, `Queued` and — the one that costs you an hour —
**`Canceling`** are not. A cancel is asynchronous: the run sits in `Canceling`
for a while, and anything that refuses to proceed on "incomplete job runs" keeps
refusing during that window. Filter on the terminal set, never on a hand-written
list of busy states.

**Deleting an enrichment is refused while any run is non-terminal:**

```
403 {"code": "forbidden",
     "message": "Cannot delete Metadata Enrichment Asset because it has
                 incomplete job runs."}
```

Cancel every non-terminal run, wait for them to reach `Canceled`, then delete.

**The deep key analysis is what fills the job list.** Each
`POST .../start_relationship_analysis` spawns a `wkc_relationship_analysis_flow_*`
job, and when the analysis fails those runs stay `Running` forever. 79
accumulated here across a handful of attempts and blocked the delete every time.
`provision_cpd_catalog.py --no-deep-keys` skips it.

## Re-running an enrichment does not re-enrich

**A re-run only processes assets that are not already enriched.** Re-running
over a project whose assets all carry a profile finishes in **0 seconds** and
changes nothing — including when the glossary has grown since the last run.
`objective.datascope_of_reruns: "all"` does **not** change this; it was set here
and the run still no-opped.

So after adding data classes or terms, a re-run is not enough. Delete the
enrichment asset and create it fresh — `--recreate-enrichment` — which is also
the only way to change an `objective`, since that is honoured at create time.

## governance_scope gates data classes, not just terms

`objective.governance_scope` is documented as the categories term assignment may
propose from. It also gates **data class matching**. A published, enabled data
class whose value regex matches 100% of a column's values will produce

```json
"data_class": {"selected_data_class": {"id": "U", "name": "NoClassDetected"},
               "suggested_classes": null}
```

— no candidate at all — when its category is not in the scope. Symptom: one
whole category's worth of columns comes back empty across several unrelated data
types while every in-scope category matches at confidence 1. Add the category to
`GOVERNANCE_CATEGORIES` and recreate the enrichment.

## Reading what an enrichment actually assigned

```
POST /v2/asset_types/data_asset/search?project_id={pid}&limit=200   body {"query": "*:*"}
GET  /v2/assets/{asset_id}?project_id={pid}                         → entity.column_info
```

Per column in `column_info`:

| field | meaning |
|---|---|
| `data_class.selected_data_class.name` | the class, or `"NoClassDetected"` (id `"U"`) when nothing matched |
| `data_class.suggested_classes` | candidates; `null` means nothing was even considered |
| `column_terms[].term_display_name` | the assigned term |
| `column_terms[].specification` | how it was assigned — see below |
| `inferred_type` | present only on columns the profiler actually reached |

**`data_class` is truthy on an unmatched column** — it holds the
`NoClassDetected` sentinel. Counting `if column.get("data_class")` reports 100%
coverage on a table where nothing matched. Compare the name against the
sentinel.

`specification` names the mechanism, and the mix tells you what is carrying the
result: `Data class based assignment` (the only one that works from cold),
`NAME_MATCHING` (column name vs term name — needs no values, so it reaches
all-NULL columns), `ML based term assignment` (nothing on a fresh instance).

## Not attested

`POST /v3/enforcement/rules` — the accepted body is unknown. Capture a real one
with `provision_ikc.py --dpr-dump-existing out.json` from a rule built by hand in
the UI, then replay with `--dpr-native`. Do not invent it.

## Reporting data mart — `/v3/reporting/{tenant}` (wkc-bi-data-service)

What "Configuration and settings > Setup reporting" does in the UI; driven by
`scripts/governance/provision_reporting_pg.py` (`bin/demo reporting-db`). CPD has a single tenant: `999`
(`WXD_REPORTING_TENANT_ID` overrides). IKC data (assets, glossary, workflows, …) is copied into a PostgreSQL
database that the tenant registers by platform catalog id + platform connection id.

| Call | Notes |
|---|---|
| `GET /v3/reporting/{tenant}/register` | 200 = registered. Read live 2026-10-16: `platform_asset_connection_id`, `status`, `sync_state`, and the zones under `schema_zone_mapping` as `{"active":[{"schema_name","projects":[{"id","status",…}],"catalogs":[],"categories":[]}],"awating_commit":[…]}` — the key is spelled **`awating_commit`** (sic), and entries there already count as covered. Not registered: non-2xx with `IKCBI2008E` "Tenant not registered" in the body (the code also accepts a bare 404) `[404 unverified]`; any other non-2xx means "cannot tell" — do not read an outage as "nothing registered". The body also carries `user_apikey`: never print a slice of the whole JSON, only `status`/`sync_state` |
| `POST /v3/reporting/{tenant}/register` | Body `{"global_schema_name", "platform_asset_catalog_id", "platform_asset_connection_id", "data_protection_rules":{"enabled":true}, "workflows":{"enabled":true}, "user_profiles":{"enabled":false}, "schema_zone_mapping":[{"schema_name":<zone>,"project_ids":[…],"catalog_ids":[…]}]}`. **The POST shape (`project_ids`/`catalog_ids`) is not the GET shape** (`projects`/`catalogs` objects), so a registration read back cannot be replayed |
| `POST /v3/reporting/{tenant}/start` | Starts the synchronisation; an "already …" answer is fine |
| `POST /v3/reporting/{tenant}/reset` | Stops the sync and deletes the registration, **not** the data in the database. Poll `GET …/register` until it turns non-2xx (the reset is not instant, ~60 s budget) before registering again. A register failing after a reset leaves reporting OFF until it succeeds |

A registration is cluster-wide, so only reset one that points at *our* connection
(`platform_asset_connection_id`); a registration of another connection is a refusal, not an overwrite.
Adding a project or catalog to a zone means `reset` + `register` (zone drift is detected by comparing the
GET ids with the current project/catalog ids).

## Transport

A full rebuild is ~500 requests over half an hour and this cluster drops
connections. Retry `ConnectionError` / `Timeout` / `ChunkedEncodingError` with
backoff; never retry an HTTP status — that is a real answer.

---

# The cataloguing chain — connection → project → MDI → MDE

The section above builds the governance *vocabulary*. This one builds the
pipeline that applies it to real columns. Full contracts, payloads and probe
results: **`docs/governance/cpd-catalog-api.md`**. Working implementation:
`scripts/governance/provision_cpd_catalog.py` — import it or run it, do not
reimplement.

```
GET  /v2/catalogs                                    is the instance initialised?
POST /transactional/v2/projects                      project
POST /v2/connections?catalog_id=… | ?project_id=…    connection (create BOTH)
GET  /v2/connections/{id}/assets?path=…              discovery
POST /v2/metadata_imports?project_id=…&create_job=true
POST /metadata_enrichment/v3/metadata_enrichment_assets?project_id=…
POST /metadata_enrichment/v3/metadata_enrichment_assets/{id}/update_data_scope
POST /v2/jobs/{job_id}/runs                          runs both of the above
```

Same bearer token as `/v3`. Reuse `resolve_token()` from `provision_ikc.py`.

## Why the chain is shaped this way

Five decisions that are not obvious from the endpoints alone, and that a future
reader will otherwise undo:

**The connection exists twice, but the credential once.** A metadata import
resolves connections *by project* and cannot see a platform-only one, so the
project needs its own. It does not need a second copy of the API key — the
project's is a **reference** (`ref_catalog_id` + `ref_asset_id`) to the platform
connection. Rotate the key in one place and every project follows.

**The enrichment is bound after the import runs, not at creation.** Naming the
import in `data_scope.container_assets` links the two in the UI and sets
`mde_enabled` on the import, but leaves the enrichment's asset list empty — the
assets it needs do not exist until the import has run. Hence: create → run import
→ `update_data_scope` → poll → run enrichment. Getting this order wrong produces
a green job that enriched nothing.

**Success is counted, never assumed.** Three separate calls in this chain return
2xx while doing nothing: a delete that only creates a draft, a catalog create
that is discarded, an enrichment over an empty scope. So `--status` counts real
term assignments per column rather than reporting job state, and every create
reads its object back. Treat any 2xx here as a claim to be checked.

**Documentation is copied, not authored.** Asset and column descriptions come
from `01-dbt/models/*/schema.yml`. Keeping prose in two places guarantees they
diverge; an undocumented model is therefore left blank and warned about rather
than filled in with invented text, so the fix lands in dbt where it belongs.

**Bronze stays out of the catalog.** The project holds all twelve tables, fully
documented and enriched; the governed catalog holds silver and gold only. Bronze
is raw-typed landing data with audit columns still attached, and publishing it to
a consumer-facing catalog invites people to build on the wrong layer.

## The traps, in the order you will hit them

**`/v2/catalogs` uses the key `catalogs`, not `resources`.** Every other v2
collection uses `resources`. Find the two post-install catalogs by their fixed
`entity.uid` — `ibm-global-catalog` (Platform assets catalog) and
`ibm-default-catalog` (Default) — not by display name. If `ibm-global-catalog`
is absent, IKC's post-install job has not run and nothing downstream works.

**Projects are created at `/transactional/v2/projects`, not `/v2/projects`.**
The latter exists but leaves the asset container unwired. `generator` is
validated (≥8 chars, no `.` or `_`); `verify_unique_name` is a *query
parameter* and returns `Extraneous properties for project` if put in the body.
The response is `{"location": …}` with **no `metadata.guid`** — parse the guid
out of `location`.

**`/v2/datasource_types` pages by offset and caps `limit` at 100** (unlike
`/v2/connections`, which pages by token). Resolve the connector by
`entity.name`; the asset id is per-cluster. watsonx.data is `lakehouse`
("IBM watsonx.data Presto"), *not* `presto`.

**Required connection properties are decided by `complexConditions`, not by the
flat `required` flags** — read `GET /v2/datasource_types/{id}?connection_properties=true`.
The flags are the union across all deployment types. Send `deployment_type`
(`software_ent` on CPD); omitting it selects a branch that also demands
`instance_name`.

**For the watsonx.data connector on CPD, `host` is the CPD host and `username`
is the plain CPD user.** Not the Presto route, and not `ibmlhapikey_<user>` —
that is a Presto *JDBC* convention that dbt needs and this connector rejects.
Anything else answers HTTP 561 `CDICO9007E … Invalid username, password, CRN or
API key`. Pin the engine with `engine_host`/`engine_port` if you want to.

**`catalog_id` vs `project_id` is a query parameter on the connection create
URL**, never part of the payload — the body is byte-identical. Create the
connection **twice**: once in the platform catalog so every project can see it,
once in the project because an MDI resolves its connection *by project* only.

**There is no connection test endpoint; create *is* the test.** `POST
/v2/connections/test` is 405 (that is the `/{id}` handler matching `test` as an
id). A bad credential fails the create and stores nothing. CPD 5.3 also rejects
unknown properties and names them — the fastest way to learn a real contract.

**Connection discovery returns CATALOGS at the top level, not schemas.** The
tree is `/<catalog>/<schema>/<table>`, so an MDI scope reads
`/iceberg_data/dbt_lh_02_bronze`. Match schema names one level down or the
scope silently matches nothing.

**`create_job=true` is what makes an MDI runnable.** Without it you get a draft
with nothing to execute. `GET /v2/metadata_imports` is **405** — read an import
back through `GET /v2/assets/{id}?project_id=…` and take
`entity.metadata_import.job_id`.

**MDE lives at `/metadata_enrichment/v3`, and IBM's own MCP server posts to the
wrong route.** `metadata_enrichment_legacy_assets` is SaaS-only and answers
HTTP 500 `RESTEASY003210` here; on CPD 5.3 create and read share
`metadata_enrichment_assets`. `job` is required in the body.
`objective.governance_scope` is `[{"id", "type": "category"}]` and is what
restricts term assignment to your categories;
`objective.term_assignment.term_generation_target_category_id` is where *newly
generated* terms are filed — different field, similar name.

**Binding an MDE to an MDI does not populate its asset list.** The create-time
`data_scope.container_assets.metadata_imports` sets `mde_enabled` on the import
and shows the link in the UI, but the enrichment reads back with
`data_scope: null`. Add the assets explicitly with `update_data_scope` *after*
the import has run, then poll
`GET /metadata_enrichment/v3/data_scope_operations/{op}` to `succeeded`.
**Running the job against an empty scope succeeds and enriches nothing** — the
most confusing way this fails.

**`POST /v2/jobs/{job_id}/runs` returns the run id in `href`, not
`metadata.asset_id`** — unlike most v2 creates. Body is `{"job_run": {}}`. Poll
`GET /v2/jobs/{job_id}/runs/{run_id}`; busy states are `Running`, `Starting`,
`Queued`, `Initializing`.

**A job id is nested differently per asset type:**
`entity.metadata_import.job_id` but `entity.metadata_enrichment_area.job.id`.

## Annotating — descriptions and tags

An import produces assets with no prose. `scripts/governance/document_catalog.py`
fills them from `01-dbt/models/*/schema.yml` (dbt is the source of truth; never
author catalogue prose twice). Contracts:

**`PATCH /v2/assets/{id}?project_id=…` takes a json-patch ARRAY** with
`Content-Type: application/json-patch+json`; a plain merge body is rejected with
`request_body_error`. Paths are `/metadata/description` and `/metadata/tags`.
This one call covers every CAMS asset type — data assets, metadata imports,
enrichment areas and jobs alike. An MDI's *create-time* description lands on
`entity.metadata_import.description`, which the UI does not show; the asset
description is separate and must be set explicitly.

**Column descriptions:** `PATCH /v2/assets/{id}/attributes/column_info`, also a
json-patch array, at path **`/{column}/column_description`**. Patching
`/{column}` replaces the whole column object and erases the `column_terms` and
`data_class` an enrichment wrote — use the deeper path and the write is safe
before, during or after an enrichment.

**Project tags are a sub-resource.** `POST /v2/projects/{id}/tags/{tag}` (no
body, but `Content-Type: application/json` is still required), read back at
`GET /v2/projects/{id}/tags`. `GET /v2/projects/{id}` omits them, which is how
you wrongly conclude tagging failed. Tags passed in the create body do stick.

**Connections** are patched at `/v2/connections/{id}?project_id=…` with tags at
`/tags`, not `/metadata/tags`.

**Jobs:** `PATCH /v2/jobs/{id}` wants a json-patch array but with
`Content-Type: application/json`, and returns 2xx while leaving
`entity.job.description` unchanged. Set the job's description through
`/v2/assets/{job_id}` instead — that is what the Jobs list renders.

## Creating a catalog

Fields: `is_governed` (enforce data protection rules — **fixed at creation**),
`is_sharing_properties` (share properties across workspaces),
`configurations.reporting_authorized` (allow reporting on asset metadata),
`configurations.duplicate_action` = `UPDATE` (overwrite the original) or
`IGNORE`, `configurations.default_purge_on_delete` (purge on removal).

```
POST /v2/catalogs?check_bucket_existence=false
  … "bucket": {"bucket_type": "assetfiles"}
```

Both parts are load-bearing. `bucket_type` must be **`assetfiles`** to match the
project's storage — an S3 bucket is accepted and then refuses every publish
(`ATTSV3058E … bucket types are not the same`). And `check_bucket_existence=false`
is required, because with the check on the create 404s with `BUCSV3015E` (the
catalog's bucket cannot exist before the catalog does). watsonx.data's MinIO keys
are rejected outright: the service validates `credentials_rw` against the
platform's own store and ignores any `endpoint`.

**A 201 proves nothing** — probes returned a guid and were then absent from
`GET /v2/catalogs`. Always read the list back.

**Prime the storage root** on a new catalog, or the first publish from a project
fails with `NGPDL4105E … "Target root location does not exist"`. Create a
throwaway asset natively in the catalog (`POST /v2/assets?catalog_id=…`) and
delete it; publishing works afterwards. `/v2/asset_files` would provision it
directly but is **403 "Permission denied to non service"** for user tokens.

## Publishing assets to a catalog

`POST /v2/assets/{asset_id}/publish?project_id=…` with `{"catalog_id": "…"}` in
the **body**. Passing `catalog_id` as a query parameter alongside `project_id`
is rejected with `COMSV3013E`. Publish the **connection asset first** — a data
asset whose connection is not yet in the target catalog fails with
`ATTSV3055E … publish connection asset '<id>' first to the catalog '<id>'`.

## Lineage

Both Manta components are installed and live as of 2026-09-18 (two prior
"corrected" notes here were each only half-right — this is the third and
current state, verified with real returned data, not just a status code).
The **scanner-service** (OpenLineage ingest, namespace mappings, technology
templates) has been live throughout: `POST /gov_lineage/v2/lineage_events/
openlineage` → 201. The **lineage-graph** component (Neo4j-backed) went live
later the same day — its `DataLineage`/`WKC` CRs were at mismatched versions
until then, so the scanner-worker accepted events but couldn't write them to
the graph store. Both are now reconciled and `search_lineage_assets`/
`query_lineage` return real, correctly-edged data — confirmed for
`bronze_babtec_complaints → silver_babtec_complaints → gold_complaint_analysis`.

`query_lineage`'s body needs **snake_case** fields — `initial_asset_ids`,
`visible_asset_ids` (camelCase 400s with a misleading "must not be null"
even when the camelCase keys are present) — and `visible_asset_ids` must not
contain a node together with its own hierarchy-parent (e.g. an `OpenLineage
Task` and the `OpenLineage Data Set` under it) — 400s: `"Invalid hierarchy of
visible assets in graph! Asset ID X has a parent with ID Y within the visible
set."` A single asset id in both arrays returns just that one node plus
one-sided `"type": "summary"` edges (no counterpart id) — that's "there are
more neighbors, expand to see them," not a broken graph.

Full status, the namespace-mapping table, the CR-mismatch fix, and how to
enable it from dbt/Spark: `docs/governance/lineage-options.md`. The Presto
engine's Data Source Definition (DSD) — what those namespace mappings
resolve a `presto://` event against — is documented in
`docs/governance/cpd-catalog-api.md` under "Data Source Definition (DSD) —
Manta lineage registration".

A cataloguing MDI is `import_type: "metadata"` with `unified_lineage: false`.
`import_type: "lineage"` (with `unified_lineage: true`) IS accepted here — it is
a separate scan that resolves the connection to a DSD; see
`docs/governance/lineage-options.md` (corrected 2026-09-21; this note used to say
it was "not offered"). What the metadata path leaves for the *governance graph*
(as opposed to the transformation graph above) is asset relationships and
enrichment assignments.

## Two MDI types — scope format is connector-specific

The scope field name is `paths` in both MDI types, but the **format** is
completely different and mixing them up causes silent failure or a 400:

| MDI `import_type` | `scope.paths` entry | Example |
|---|---|---|
| `"metadata"` (Presto, catalog) | Catalog-style path: `/<catalog>/<schema>` | `/iceberg_data/dbt_lh_03_silver` |
| `"lineage"` (DataStage) | Project/flow regex: `<project>/<flow>` | `Manufacturing Manufacturing Lakehouse/My Flow` |

A Presto-style path in a lineage MDI produces **no output** (silently accepted,
nothing scanned). A project/flow path in a metadata MDI returns **HTTP 400
`"paths is required"`** — the API rejects the body shape. IBM docs phrase this
as `scope.include` but the actual request body field is `scope.paths` in both
cases (verified live 2026-09-30).

## DSD read path — /v2/data_source_definitions/{id} does NOT exist

DSDs are generic CAMS assets of type `ibm_data_source` stored in the Platform
assets catalog. The endpoint `/v2/data_source_definitions/{id}` returns **404**
on this CPD build. Read a DSD back via:

```
GET /v2/assets/{dsd_id}?catalog_id=<platform_catalog_id>
→ entity.ibm_data_source.data_source_endpoints.values[].{host, port, physical_collection}
```

The Platform assets catalog id on this cluster: `a7e08ff3-6a89-4f01-87e7-16924549e028`.

## DataStage lineage MDI — data_source_definition_id is silently dropped

`POST /v2/metadata_imports` accepts `data_source_definition_id` in the body
without error, but **does not persist it** — the stored asset has no such field.
WKC then fails at run time with:

```
Cannot invoke "DatasourceDefinitionInfoHolder.dataSourceAssetId()" because
getDatasourceDefinitionInfo() is null
```

This is a WKC platform bug (verified 2026-09-30, support ID
`18798af1-e719-42ae-859a-f90ae3b9f23d`). The script
(`scripts/datastage/manta_data_lineage_scan.py`) is correct per IBM docs:
https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x?topic=import-datastage-cloud-pak-data-lineage-configuration

The MDI auto-starts one run at creation time. If you trigger
`POST /v2/jobs/{id}/runs` on a fresh MDI whose auto-run has already finished,
the API returns **HTTP 403** `"already in one of the finished states"` — not a
real error. Read back the latest run via `GET /v2/jobs/{id}/runs?limit=1` and
use that run_id for polling.

## DataStage lineage connection — password field MUST be the CPD login password

**The Manta `NextGenExtractor` authenticates to the DataStage API via:**
```
POST /icp4d-api/v1/authorize   (JSON body: the CPD username and its password from .env — WXD_CPD_USERNAME / WXD_CPD_PASSWORD)
```

This is the CPD **native-password** auth path. It does **not** accept API keys
in the `password` field — the request returns HTTP 401 and the extractor reports:

```
DATA_STAGE_EXTRACTION_ERRORS DATA_STAGE_EXTRACTION_FAILED_EMPTY_TOKEN
DataStage API extraction has failed because the authorization token has not been obtained.
eu.profinit.manta.connector.datastage.extractor.NextGenExtractor
```

The CPD `/icp4d-api/v1/authorize` endpoint has two distinct credential paths:

| Request body | Works |
|---|---|
| `{"username": "cpadmin", "api_key": "<api_key>"}` | ✓ 200 |
| `{"username": "cpadmin", "password": "<cpd_login_password>"}` | ✓ 200 |
| `{"username": "cpadmin", "password": "<api_key>"}` | ✗ 401 |

The **DataStage connection** uses the `password` field (not `api_key`). The
connection properties therefore must carry the **CPD login password**, stored
in `.env` as `WXD_CPD_PASSWORD`. The API key (`WXD_API_KEY`) is a ZenApiKey
credential used for all other REST calls — it does NOT go in the DataStage
connection's `password` field.

**This cluster's identity setup:** LDAP (389ds) + OIDC (authentik) as identity
providers. The `cpadmin` account is LDAP-managed. Further named users exist. The CPD login password for `cpadmin` is stored
in `.env` as `WXD_CPD_PASSWORD`. Verified 2026-09-30.

**Fix in `manta_data_lineage_scan.py`:** `password = _env("WXD_CPD_PASSWORD")`
(changed from `_env("WXD_API_KEY")`). A missing `WXD_CPD_PASSWORD` now raises
`RuntimeError` with an explanation before touching the cluster.

**Updating the connection on a live MDI (already exists):** The MDI stores
`connection_id` in `entity.metadata_import.connection_id`. Patch it via:
```
PATCH /v2/metadata_imports/{mdi_id}?project_id=...
  {"connection_id": "<new_conn_id>"}
```
Note: `PATCH /v2/assets/{mdi_id}` with json-patch on that path returns
`HTTP 400 "no such path in target JSON document"` — use the metadata_imports
endpoint instead. Verified 2026-09-30.

**Rewriting the scope of a live MDI:** same endpoint, body
`{"scope": {"paths": ["/iceberg_data/dbt_lh_02_bronze", ...]}}` → 200; read it back
with `GET /v2/assets/{mdi_id}?project_id=…` (`entity.metadata_import.scope.paths`).
Verified 2026-11-04. The id, job and any enrichment binding are kept.
