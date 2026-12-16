# CPD catalogue API — connection, project, metadata import, metadata enrichment

Everything on this page was executed against
`cpd-cpd-instance.apps.cluster.example.com` (Cloud Pak for Data 5.3,
[watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata) 2.3) on 4 September 2026. Where a contract differs from IBM's own
published client, the difference is called out — several of them are the reason
a first attempt fails.

The settings used on this page live in `.env`; the complete file is in the [Full .env example](../configure.md#full-env-example).

The working implementation is `scripts/governance/provision_cpd_catalog.py`.
Import it or run it; do not reimplement it.

```text
bin/demo catalog --dry-run     # print every write, perform none
bin/demo catalog               # create the chain, do not run the jobs
bin/demo catalog --run         # create it, run import + enrichment + key analysis
bin/demo catalog --include-raw # also import dbt_lh_01_raw (a NEW import only — an existing
                               # one with another scope is reported as drift, not changed)
bin/demo catalog --settings    # only the project's default enrichment settings
bin/demo catalog --relationships          # only the deep primary/foreign key analysis
bin/demo catalog --refresh-credentials    # rewrite the connections' API key from .env
```

Run `bin/demo governance` first: term assignment only matches terms that are
already published.

---

## The chain

```text
[0] catalogs            GET  /v2/catalogs
[1] project             POST /transactional/v2/projects
[2] connection          POST /v2/connections?catalog_id=…   (platform)
                        POST /v2/connections?project_id=…   (project)
[3] discovery           GET  /v2/connections/{id}/assets?path=…
[4] metadata import     POST /v2/metadata_imports?project_id=…&create_job=true
    run it              POST /v2/jobs/{job_id}/runs
[5] metadata enrichment POST /metadata_enrichment/v3/metadata_enrichment_assets
    bind the assets     POST /metadata_enrichment/v3/metadata_enrichment_assets/{id}/update_data_scope
    run it              POST /v2/jobs/{job_id}/runs
    deep key analysis   POST /metadata_enrichment/v3/metadata_enrichment_assets/{id}/start_relationship_analysis
```

The project's **default enrichment settings** are written between [1] and [2] —
`PATCH /metadata_enrichment/v3/settings?project_id=…`. They are defaults an
enrichment inherits *when it runs*, so they have to exist before the first run.

Auth is the same bearer token the [IKC](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog) v3 API uses — see the `ikc-rest-api`
skill. `resolve_token()` in `scripts/governance/provision_ikc.py` is the ladder
(password → API key → stored bearer token) and is reused verbatim here. The
stored bearer token is deliberately last because it expires.

---

## [0] Catalogs — the freshness check

```text
GET /v2/catalogs?limit=100
```

`/v2/catalogs` is its own snowflake: the collection key is **`catalogs`**, not
the `resources` every other v2 collection uses. Read both.

Two catalogs are created by IKC's post-install job and identified by a fixed
`entity.uid`, not by their display name:

| `uid` | Name | `is_governed` |
|---|---|---|
| `ibm-global-catalog` | Platform assets catalog | `false` |
| `ibm-default-catalog` | Default | `true` |

On this cluster both are present, so the instance is **not** fresh. If
`ibm-global-catalog` is absent the post-install job has not completed and
nothing below will work — treat it as a precondition, not a warning.

The platform catalog's `metadata.guid` is per-cluster and is what the connection
call needs; the `uid` is only how you find it.

> IBM's docs say to resolve the platform catalog by `entity.name`
> ("Platform assets catalog") and describe the `uid` values as undocumented.
> They are stable on this cluster and are the more robust key — a display name
> is localisable — but match on either.

### Is governance initialised, and what build is this?

```text
GET /v3/glossary_status/tenant_init_status   →  {"status": "READY"}
GET /v3/glossary_status/heartbeat            →  status, version, db2_status
POST /v3/glossary_status/tenant_init             (initialises it)
```

This is the explicit signal, better than inferring initialisation from whether
default categories happen to exist. The heartbeat also carries the build, which
matters because **`GET /api/v1/aboutInfo` is a 404 here**:

```json
{"status": "OK", "version": "5.3.1066", "db2_status": "UP",
 "build_info": {"semantic_version": "5.3", "build_time": "2026-05-20T10:20:15.053Z"}}
```

### Auth: this build returns `token`, not `accessToken`

```text
POST /icp4d-api/v1/authorize
{"username": "<cpd-admin-user>", "api_key": "…"}        (or "password")
```

IBM's CPD 5.3 page documents the response as
`{"_messageCode_", "message", "accessToken"}`. **This build returns
`{"_messageCode_", "message", "token"}`** — there is no `accessToken` key. Read
`token` and fall back to `accessToken`, never the reverse.

---

## [1] Project

```text
POST /transactional/v2/projects?verify_unique_name=true
```

Use the **transactional** endpoint. `POST /v2/projects` exists but is not the
creation API and leaves the asset container unwired.

```json
{
  "name": "Medallion Manufacturing Lakehouse",
  "description": "…",
  "generator": "manufacturing-lakehouse-ikc",
  "type": "cpd",
  "public": false,
  "enforce_members": false,
  "storage": {"type": "assetfiles"},
  "tags": ["lakehouse", "lakehouse", "governance"]
}
```

- `type: "cpd"` is the on-prem project type.
- `storage.type: "assetfiles"` is the Software Hub backing store. Optional on
  CPD, sent explicitly so the container is created deterministically.
- `generator` is **validated**: at least 8 characters, and no `.` or `_`.
  Hyphens are fine. Violations come back as
  `Entity body.generator contains invalid characters` or
  `falls below the minimum acceptable length`.
- `verify_unique_name` is a **query parameter**. Putting it in the body yields
  `HTTP 400 Extraneous properties for project: verify_unique_name`.

The response is `{"location": "/v2/projects/<guid>"}` — there is **no
`metadata.guid`** on this response. Parse the guid out of `location`.

A 409, or `"not unique"` in the body, means the name was taken between your
lookup and the call: adopt the existing project rather than failing.

---

## [2] Connection — IBM watsonx.data Presto

### Resolving the connector

```text
GET /v2/datasource_types?limit=100&offset=0
```

The registry is **global** — no project or catalog scope — and pages by
**offset**, unlike `/v2/connections` which pages by token. This build caps
`limit` at 100; asking for 200 silently returns 100. There are 142 connectors.

Three are lakehouse-adjacent; only one is right:

| `entity.name` | `entity.label` | `asset_id` on this cluster |
|---|---|---|
| `lakehouse` | **IBM watsonx.data Presto** | `d22e3e36-5ab3-4361-b418-2dba4b227879` |
| `presto` | Presto | `11849f0a-54cc-448d-bb8c-d79206636e3d` |
| `iceberg-metastore` | Iceberg metastore | `6d349434-1517-4a8c-b17b-23c481a3deb3` |

Resolve by `entity.name` at runtime. The asset id is per-cluster.

### Which properties are required

```text
GET /v2/datasource_types/{id}?connection_properties=true
```

The flat `required: true` flags are the **union across all deployment types**
and are misleading on their own. `entity.properties.complexConditions` is what
actually decides, keyed off `deployment_type`:

| `deployment_type` | additionally required |
|---|---|
| `software_ent` (ours) | `instance_id`, `auth_method`, `api_key`, `username`, `host`, `port` |
| `saas` | `cloud_resource_name`, `crn` |
| *not set* | also `instance_name` — which is why omitting `deployment_type` fails |

So `deployment_type` is not garnish. Send it.

### The two values that are counter-intuitive

Both were established by probing; every other combination answers **HTTP 561**
`CDICO9007E … Invalid username, password, CRN or API key: Unauthorized`.

| Property | Correct value | The tempting wrong value |
|---|---|---|
| `host` | the **CPD host** (`$WXD_CPD_HOST`) | the Presto route (`$WXD_HOST`) |
| `username` | the plain CPD user (`<cpd-admin-user>`) | `ibmlhapikey_<cpd-admin-user>` |

The connector talks to the watsonx.data **control plane** at
`/lakehouse/api/v3` on the CPD host and finds the engine itself from
`instance_id`. `ibmlhapikey_<user>` is a Presto **JDBC** convention — [dbt](https://docs.getdbt.com/) needs
it, this connector rejects it.

The Presto route still has a home: `engine_host` / `engine_port` / `engine_ssl`
pin the query engine explicitly instead of letting the control plane choose.

Probe results, for the record:

| Variant | Result |
|---|---|
| CPD host + `<cpd-admin-user>` + API key | **PASS** |
| CPD host + `<cpd-admin-user>` + password (`auth_method: username_password`) | **PASS** |
| CPD host + `<cpd-admin-user>` + API key + explicit engine route | **PASS** |
| CPD host + `ibmlhapikey_<cpd-admin-user>` + API key | 561 |
| Presto host + `<cpd-admin-user>` + API key | 561 |
| Presto host + `ibmlhapikey_<cpd-admin-user>` + API key | 561 |

### The payload

```json
{
  "name": "Medallion Lakehouse - watsonx.data",
  "description": "…",
  "datasource_type": "d22e3e36-5ab3-4361-b418-2dba4b227879",
  "origin_country": "us",
  "properties": {
    "deployment_type": "software_ent",
    "host": "cpd-cpd-instance.apps.cluster.example.com",
    "port": "443",
    "instance_id": "1234567890123456",
    "auth_method": "username_apikey",
    "username": "<cpd-admin-user>",
    "api_key": "…",
    "ssl": "true",
    "ssl_certificate": "-----BEGIN CERTIFICATE----- …",
    "ssl_certificate_validation": "true",
    "engine_id": "presto-01",
    "engine_host": "ibm-lh-lakehouse-presto-01-presto-svc.apps.…",
    "engine_port": "443",
    "engine_ssl": "true",
    "engine_ssl_certificate": "-----BEGIN CERTIFICATE----- …"
  }
}
```

Every value is a **string**, port included. That is the form the platform writes
into its own connection assets.

### Platform vs project scope

```text
POST /v2/connections?catalog_id=<platform catalog guid>   → platform connection
POST /v2/connections?project_id=<project guid>            → project connection
```

`catalog_id` vs `project_id` is a **query parameter on the create URL**, never
part of the payload. The body is byte-identical either way.

Create **both** — but not as two copies. A metadata import resolves its
connection **by project** and will not find a platform-only connection, so the
project needs one; there is no reason for it to carry a second copy of the API
key.

Give the project a **reference** instead:

```json
POST /v2/connections?project_id=<project guid>
{
  "name": "Medallion Lakehouse - watsonx.data",
  "description": "…",
  "datasource_type": "d22e3e36-5ab3-4361-b418-2dba4b227879",
  "origin_country": "us",
  "ref_catalog_id": "<platform catalog guid>",
  "ref_asset_id":   "<platform connection asset id>"
}
```

No `properties` block. Verified on this cluster: the create answers 201, a read
of the referencing asset returns the original's full resolved `properties`, and
`GET /v2/connections/{ref_id}/assets` discovers normally through it. The
credential lives in exactly one place, so rotating it does not mean editing
every project.

Note the referencing create does **not** re-validate the credential — it answers
201 immediately, because the properties it points at were already validated when
the platform connection was created.

### There is no test endpoint — create *is* the test

`POST /v2/connections/test` answers `405 unsupported_method` for both POST and
PUT: that is the `/v2/connections/{id}` handler matching `test` as an id, not a
test route. `/v2/connections/actions/test` is `404 not_implemented`.

This does not matter, because **create validates**. A bad credential fails the
create with HTTP 561 and a real message, and nothing is stored. To probe
variants without leaving debris, create and then `DELETE /v2/connections/{id}`.

CPD 5.3 also **rejects unknown properties outright** and names them in the
error, which is the fastest way to learn a connector's real contract.

### Data Source Definition (DSD) — Manta lineage registration

A "Data Source Definition" is **not its own REST resource**, despite the name
and despite `search_data_source_definition` existing as its own MCP tool.
`POST`/`GET /v2/datasource_definitions` is a routing-level 404 on this cluster
— plain-text `Error 404 - Not Found`, not even a CAMS JSON error, meaning
nothing is wired to that path at all. A DSD is a generic catalog asset of type
**`ibm_data_source`** (`GET /v2/asset_types/data_source_definition` 404s;
`ibm_data_source` is the real one), and its `scope_restrictions` lock it to the
**Platform assets catalog only** — never a `project_id` or any other
`catalog_id`. Verified live 2026-09-18 by reading back a real example already
on this cluster (`IBMAS-Reporting-Postgres-DSD`), then creating and reading
back a second one for the Presto engine.

```text
POST /v2/assets?catalog_id=<platform catalog guid>
{
  "metadata": {
    "name": "Medallion Lakehouse - watsonx.data Presto DSD",
    "description": "…",
    "asset_type": "ibm_data_source",
    "origin_country": "us",
    "rov": {"mode": 0}
  },
  "entity": {
    "ibm_data_source": {
      "data_source_state": "ACTIVE",
      "data_source_type_id": "<same /v2/datasource_types id the connection uses>",
      "data_source_endpoints": {
        "values": [
          {"host": "…", "port": 443,  "physical_collection": "<instance id>"},
          {"host": "…", "port": 8443, "physical_collection": "<instance id>"}
        ]
      }
    }
  }
}
```

Read back at `GET /v2/assets/{asset_id}?catalog_id=<platform catalog guid>`.

Traps, all confirmed live:

- **`data_source_type_id` is the connector's own id**, not a separate lineage
  technology id — reuse whatever `resolve_datasource_type()` already resolved
  for the connection (here, `lakehouse` / "IBM watsonx.data Presto"), so the
  DSD does not disagree with the connection about what it's registering. [Manta](https://www.ibm.com/docs/en/manta-data-lineage)'s
  own technology registry (`GET /gov_lineage/v2/scanner_configuration/
  openlineage/technology_templates`, `.../namespace_mappings`) is a **completely
  separate id space** — the predefined `presto://` namespace mapping resolves a
  dataset to a DSD by **matching `data_source_endpoints` host:port**, per IBM's
  own tutorial (ibm.com/docs/en/watsonx/wdi/2.2.x?topic=events-openlineage-mappings-tutorial),
  not by any equality between this field and a technology template id.
- **`data_source_endpoints.values` is an array** (confirmed from the asset
  type's own schema, `GET /v2/asset_types/ibm_data_source`) — one DSD can carry
  several endpoints. Registering both the external route and the internal
  cluster-local address on the **same** DSD means an [OpenLineage](https://openlineage.io/docs/) event from
  either origin resolves to the same asset.
- **Each endpoint entry has FOUR fields**, not just `host`/`port`:
  `normalized_address` and **`physical_collection`** (label "Physical
  collection") also exist. For a multi-tenant/CRN-based connector like
  watsonx.data, the CPD UI relabels `physical_collection` **"Instance ID or
  CRN"** — it is the same field the `search_data_source_definition` MCP tool
  describes as "database name, bucket name, or project ID", just relabelled per
  connector. Port is a **number**, unlike the connection asset's string
  properties, and there is no `database` field on this asset type at all — the
  database/schema stays on the connection.
- **Search key is `results`, not `resources`** — `POST
  /v2/asset_types/ibm_data_source/search?catalog_id=…` with body
  `{"query": "asset.name:\"<name>\""}` answers a correct `total_rows` even when
  read off the wrong key, which looks exactly like the eventual-consistency lag
  this cluster is known for elsewhere and is not: the array is just empty.
- **Endpoints must be globally unique across DSD assets.** Creating a second
  DSD whose `data_source_endpoints` repeats a `host`/`port` pair already
  registered to another asset answers `400 ReservedValue "These endpoints
  already exist in another data source definition asset."` — delete or adopt
  the existing one instead of retrying the create.
- Internal (cluster-local) host:port for a Presto engine should be **read**,
  not guessed from a service-naming convention: `GET /lakehouse/api/v3/
  presto_engines/{engine_id}` (needs `AuthInstanceId`, which `/v2` and `/v3` do
  not) returns `host_name` and `port` — confirmed to match the real k8s Service
  (`oc get svc` shows `ibm-lh-lakehouse-presto-01-presto-svc` on `8443/8481`,
  exactly what this call reports; the intuitive guess `ibm-lh-presto-svc.<ns>.svc`
  does not correspond to any real Service on this cluster).

---

### Lineage-graph query API — live as of 2026-09-18, snake_case only

`/gov_lineage/v2/search_lineage_assets` and `query_lineage` (both `POST`)
404'd earlier in this project (the Neo4j-backed graph component's
`DataLineage`/`WKC` CRs were at mismatched versions — see
`docs/governance/lineage-options.md`'s "Resolved as of 2026-09-18" note).
Once fixed, both endpoints work, verified with real returned data, not just a
status code. A bare `GET` on either answers `405`, not `404` — the tell,
while debugging, that the route exists and just wants the other verb. Their
body field names are **snake_case**, not the camelCase the error message's
own Java-style path (`queryGraph.request.initialAssetIds`) implies. A single
asset also reads directly: `GET /gov_lineage/v2/lineage_assets/{id}` → 200
with that asset's own record (no graph traversal, just the one node).

```text
POST /gov_lineage/v2/search_lineage_assets
{"query": "<substring>", "limit": 20}
→ 200 {"lineage_assets": [{"id": "...", "name": "...", "type": "Table" |
        "OpenLineage Data Set" | "OpenLineage Task" | "System" | "Catalog" | …,
        "hierarchical_path": [...]}, ...]}
```

```text
POST /gov_lineage/v2/query_lineage
{"initial_asset_ids": ["<id>"], "visible_asset_ids": ["<id>", ...],
 "direction": "BOTH", "depth": 10}
→ 200 {"assets_in_view": [...], "edges_in_view": [{"source": "<id>",
        "target": "<id>", "type": "direct" | "summary"}, ...],
        "graph_calculation_timestamp": ..., "graph_calculation_datetime": ...}
```

Traps, both confirmed live:

- **camelCase 400s with a misleading error.** `{"initialAssetIds": [...],
  "visibleAssetIds": [...]}` answers `400 "queryGraph.request.initialAssetIds:
  must not be null, ..."` **even though the fields are present** — the
  validator is checking for the snake_case names and reporting the ones it
  didn't find as simply absent. Losing time here means checking payload
  *content* when the real bug is the field *names*.
- **`visible_asset_ids` rejects a node together with its own hierarchy
  parent.** Passing an `OpenLineage Task` id alongside the `OpenLineage Data
  Set` id nested under it (or any asset with its own ancestor) 400s: `"Invalid
  hierarchy of visible assets in graph! Asset ID X has a parent with ID Y
  within the visible set."` Pick assets that don't contain one another.
- **A single id in both arrays returns an unexpanded node, not an empty
  graph.** `assets_in_view` has just that one asset; `edges_in_view` has
  one-sided `{"source"|"target": "<id>", "type": "summary"}` entries with no
  opposite id — that means "there are neighbors, not yet in `visible_asset_ids`
  to show them," not that the asset has no lineage. Add candidate neighbor ids
  (found via `search_lineage_assets`) to `visible_asset_ids` to actually see
  edges; a `"type": "direct"` edge between two ids already in the visible set
  is the real signal a connection resolved.

---

## [3] Discovery — and the path shape that catches everyone

```text
GET /v2/connections/{connection_id}/assets?project_id=…&path=/&limit=200
```

Returns `{"assets": [{"path": "/iceberg_data", …}, …]}`.

**The top level is watsonx.data CATALOGS, not schemas.** On this cluster:

```text
/hive_data   /iceberg_data   /wxd_system_data
```

The tree is `/<catalog>/<schema>/<table>`, so a metadata-import scope is written
against `/iceberg_data/dbt_lh_02_bronze`, never `/dbt_lh_02_bronze`. Descend
one level before matching schema names or the scope silently matches nothing.

`iceberg_data` holds 19 schemas on this cluster; the dbt ones are
`dbt_lh_02_bronze`, `dbt_lh_03_silver`, `dbt_lh_04_gold` (plus
`dbt_lh_01_raw`, excluded by default) and the [Spark](https://spark.apache.org/docs/latest/) path's `spark_lh`,
excluded on purpose so the two build paths stay comparable.

Discovery doubles as the **functional** connection test: wrong credentials or an
unreachable engine fail here with a real message.

---

## [4] Metadata import

```text
POST /v2/metadata_imports?project_id=…&job_name=…&create_job=true
```

```json
{
  "name": "Medallion Lakehouse - dbt Medallion Tables",
  "description": "…",
  "import_type": "metadata",
  "unified_lineage": false,
  "connection_id": "1ce77ae6-…",
  "target_project_id": "4306980f-…",
  "scope": {"paths": ["/iceberg_data/dbt_lh_02_bronze",
                      "/iceberg_data/dbt_lh_03_silver",
                      "/iceberg_data/dbt_lh_04_gold"]}
}
```

- **`create_job=true` is what makes the import runnable.** Without it you get a
  draft definition with nothing to execute. `job_name` names it in the Jobs list.
- `scope.paths` — `"/cat/schema"` imports a whole schema, `"/cat/schema/table"`
  a single table, `"/"` everything.
- Omit `target_catalog_id` and assets land in the **project**, which is what
  enrichment needs. Set it and they go to a catalog instead.
- `import_type` is `"metadata"` for cataloguing. `"lineage"` **is accepted** (the
  lineage service is installed — corrected 2026-09-21) and pairs with
  `unified_lineage: true`, but creating it does **not** start a run: `POST
  /v2/jobs/{id}/runs` does, and it can answer `403 "The job run is already in
  one of the finished states"` when the run failed inside the call — read
  `GET /v2/jobs/{id}/runs` before believing the 403. See
  `docs/governance/lineage-options.md` for what it does for `ibm-datastage-cp4d`.
- `unified_lineage` is `false` for `metadata` imports.
- **One MDI per build path, three schemas each — not the whole catalog.** dbt scopes
  `/iceberg_data/<WXD_SCHEMA>_02_bronze|_03_silver|_04_gold` (raw only with `--include-raw`); Spark and [Kafka](https://kafka.apache.org/documentation/) get
  their own MDI + MDE over `spark_lh_*` / `kafka_lh_*` (`WXD_CPD_MDI_SPARK`, `_KAFKA`); the dbt path is `WXD_CPD_MDI_DBT`. `WXD_CPD_MDI` / `WXD_CPD_MDE` are BASE names and the defaults are `<base>-dbt|-spark|-kafka` (a fresh `.env`: `<DEMO_NAME>-mdi-dbt` ...), the same for the `_MDE_` variables.
  All three live in the one project. The table names are identical across paths, so a CPD project holds
  same-named assets; they differ only in `metadata.resource_key` (`lh_<id>:/iceberg_data/<schema>/<table>`), which
  is what the provisioner filters on to bind each MDE and to publish one path (`duplicate_action: UPDATE` would
  overwrite same-named assets). A path whose schemas are absent is skipped.
- **Rewriting the scope of an existing import:**
  `PATCH /v2/metadata_imports/{mdi_id}?project_id=…` with
  `{"scope": {"paths": [...]}}` → **200**, and `GET /v2/assets/{mdi_id}` reads the
  new paths back (verified live 2026-11-04). The id is unchanged, so an
  enrichment bound to the import stays bound. `ensure_metadata_import()` does
  this automatically when the stored scope differs; the old assets from the
  previous scope stay in the project until the next import run replaces them.

`GET` on `/v2/metadata_imports` answers **405** — the collection is POST-only.
Read an import back through the generic asset API instead:

```text
GET /v2/assets/{mdi_id}?project_id=…
```

`entity.metadata_import.job_id` is the job to run. After the import is bound to
an enrichment you will also see `entity.metadata_enrichment_area_info.area_id`
and `mde_enabled: true`.

### Running it

```text
POST /v2/jobs/{job_id}/runs?project_id=…      body: {"job_run": {}}
GET  /v2/jobs/{job_id}/runs/{run_id}?project_id=…
```

The create answers **201** with `{"href": ".../runs/<run-id>?…", "entity": …}` —
there is **no `metadata.asset_id`** on this response, unlike most v2 creates.
Parse the run id out of `href`.

Poll `entity.job_run.state`; the busy states are `Running`, `Starting`,
`Queued`, `Initializing`, and the terminal one you want is `Completed`. A
three-schema, twelve-table import took ~100 s.

---

## [5] Metadata enrichment

Base path is **`/metadata_enrichment/v3`** — not `/v2`, and not under `/v3`.

### Creating it

```text
POST /metadata_enrichment/v3/metadata_enrichment_assets?project_id=…
```

> **IBM's own MCP server posts to `metadata_enrichment_legacy_assets`.** That
> route is SaaS-only and answers `HTTP 500 RESTEASY003210: Could not find
> resource for full path` on CPD 5.3. On this cluster create and read share one
> collection: `metadata_enrichment_assets`.

```json
{
  "name": "Medallion Lakehouse - Medallion Enrichment",
  "job": {"name": "Medallion Lakehouse - Medallion Enrichment"},
  "data_scope": {"container_assets": {"metadata_imports": ["b1694c40-…"]}},
  "objective": {
    "enrichment_options": {"structured": {
      "profile": true, "assign_terms": true, "analyze_quality": true,
      "analyze_relationships": true, "semantic_expansion": false,
      "data_search": false, "dq_sla_assessment": false,
      "dq_gen_constraints": false
    }},
    "governance_scope": [{"id": "<category-uuid>", "type": "category"}],
    "term_assignment": {"term_generation_target_category_id": "<category-uuid>"},
    "sampling": {"structured": {
      "method": "random", "analysis_method": "fixed",
      "sample_size": {"name": "Basic",
                      "options": {"row_number": 1000,
                                  "classify_value_number": 100}}}},
    "datascope_of_reruns": "all",
    "data_quality": {"structured": {
      "dq_checks_suggested": [{"id": "completeness", "enabled": true}, "…"],
      "quality_origins": {"profiling": true, "business_terms": true,
                          "relationships": true}}}
  },
  "tags": ["lakehouse", "medallion"]
}
```

Fields that are easy to get wrong:

- **`job` is required** and its `name` is what appears in the Jobs list. Omit it
  and you get `[createMetadataEnrichmentAsset.mdeAssetPrototype.job] must not be
  null`.
- **`objective.governance_scope`** is a list of `{"id", "type": "category"}`.
  Term assignment proposes terms from these categories **and nowhere else** —
  this is what keeps another demo's glossary out of your results.
- **`objective.term_assignment.term_generation_target_category_id`** is where
  *newly generated* terms are filed. It is **not** the assignment scope; those
  are different fields with similar names.

The eight objectives are `profile`, `assign_terms`, `analyze_quality`,
`analyze_relationships`, `semantic_expansion`, `data_search`,
`dq_sla_assessment`, `dq_gen_constraints`. `profile` is a prerequisite for
`assign_terms` — a term is matched against a profiled column. All eight flags
have to be present in the body; the server does not default the missing ones.

- **`analyze_relationships` is the UI's "Set relationships".** Inside the
  enrichment job it derives primary/foreign keys and candidate relationships
  between assets and columns from the *profiling statistics and column-name
  similarity* — the shallow analysis, no second pass over the data. The
  value-comparing variant is a separate job, below.
- **`data_quality.quality_origins`** decides what the suggested quality checks
  are derived from: `profiling` (observed values), `business_terms` (the
  expectations defined on the term assigned to a column) and `relationships`
  (the keys just found — referential integrity, uniqueness). The platform
  default is profiling alone.

### Changing an enrichment that already exists

The objective is written at **create time only**. Editing the create payload
does nothing to an area that exists; patch it:

```text
PATCH /metadata_enrichment/v3/metadata_enrichment_assets/{mde_id}?project_id=…
Content-Type: application/merge-patch+json
{"objective": { …the whole objective, read back and modified… }}
```

Send the objective **read-modify-write**. The merge is not deep: posting only
`data_quality.structured.quality_origins` replaces `structured` wholesale and
takes the fifteen suggested quality checks with it.

### Deep key analysis — a separate job, not an objective

```text
POST /metadata_enrichment/v3/metadata_enrichment_assets/{mde_id}/start_relationship_analysis?project_id=…
{"key_analysis_objectives": {
   "type": "pk_deep",
   "is_all_dataset": true,
   "sampling_percent": 50,
   "overwritten_config": {"options": {
       "max_number_of_multiple_columns": 3, "min_confidence": 0.8,
       "auto_selection": true, "auto_selection_threshold": 0.9,
       "pk_min_confidence": 0.9}}}}
```

- **`type` accepts only `pk_deep`, `fk_deep` and `overlap`.** `pk_shallow` /
  `fk_shallow` are rejected — `Key Analysis type must be one of [fk_deep,
  pk_deep, overlap]` — because shallow *is* the `analyze_relationships`
  objective.
- **Run `pk_deep` before `fk_deep`**: foreign keys are scored against the
  primary keys that passed.
- **`sampling_percent`** is 0–100 of the records, drawn at random; `0` means
  every record. There is no named preset in the API — "moderate" is a number.
- **`overwritten_config.options` is all-or-nothing**: send one threshold and the
  server expects the whole set.
- The answer is **202** `{"job_run_id": …, "href": "…/jobs/{job_id}/runs/{run_id}…"}`
  — the job id exists only inside the href. Each type is its own job run
  ("… (PK Detection)", "… (Relationship Detection)").
- **Deep analysis reads the data**, so it fails on a stale connection
  credential — as `CompletedWithErrors`, with `KEYA1001E … status code=561` and
  `Invalid username, password, CRN or API key` in the run log.
- **One analysis at a time per area.** The POST is accepted (202) and the *job*
  then fails with `The key analysis service is already running (analysis service
  Id=…, analysis type=…, task Id=…)`, wrapped in a misleading `The pod for this
  service might not be running`. Cancelling a run does not free the service
  immediately — its task keeps going — so a retry straight after a cancel fails
  the same way, and two people driving one enrichment collide.
- **A `Failed` run never ran; a `CompletedWithErrors` run did.** Only the run log
  distinguishes them: `GET /v2/jobs/{job_id}/runs/{run_id}/logs?project_id=…`
  answers `{"results": [line, …]}`.
- Results land on each data asset as `entity.key_analyses` — `pk_suggested`,
  `pk_assigned`, `fk_suggested`, `fk_assigned`, `overlap_suggested`,
  `primary_keys`. An asset the analysis skipped has no `key_analyses` at all.
- A per-asset `org.apache.wink.json4j.JSONException: The value for key: [fields]
  was null` skips that asset and lets the run finish
  `CompletedWithErrors`. Observed on the two Presto views, the time spine and
  both `component_states` tables; the other seven produced key candidates.

---

## [5b] Project default enrichment settings

The UI's **Manage ▸ Metadata enrichment**. One object per project:

```text
GET   /metadata_enrichment/v3/settings?project_id=…
PATCH /metadata_enrichment/v3/settings?project_id=…
Content-Type: application/merge-patch+json
```

Unknown fields are accepted and dropped silently, so read the response back
rather than trusting a 200. What the provisioner sets:

| UI | Field | Value here |
|---|---|---|
| Term assignment methods | `term_assignment.name_matching` / `.class_based_assignments` / `.ml_based_assignments_default` / `.rule_based_assignments` | all four on |
| Gen AI based term assignment | `term_assignment.llm_based_assignments` (the "Gen AI based term assignment" button) | `true`; `WXD_CPD_MDE_LLM_TERMS=false` turns it off. Default on a new project is `false`. Needs the platform's AI service/model; [unverified] what it answers when none is configured. Suggestions stay below the 0.9 assign threshold, so term assignment on this model comes from data classes |
| Assets used for training and adjustment | `term_assignment.default_ml_configuration.scope` | `project` |
| | `semantic_expansion.assets_with_assigned_display_names_container_type` / `…_container_id` | `project` / this project |
| Tuning options | `term_assignment.fine_tuning_parameters_enabled` + `…_version` | `true`, `v2` |
| Key relationships | `key_analysis.pk_shallow_analysis_config` / `.fk_shallow_analysis_config` | `min_confidence` 0.8, `auto_selection` true, `auto_selection_threshold` 0.8 |
| Data quality origins | `data_quality.quality_origins` | profiling + business terms + relationships |

Traps:

- **The tuning *version* is the preset.** `v1` is neutral (every factor 0.0),
  `v2` is the balanced configuration — the server fills in a 5% cut for an
  algorithm suggesting more than 4 terms over the average, a 10% cut past 4 data
  classes, and a 10% raise when several algorithms confirm each other. `custom`
  is your own five numbers.
- `fine_tuning_parameters_version` may only be sent while
  `fine_tuning_parameters_enabled` is true, and explicit
  `fine_tuning_parameters` only with version `custom` — a preset version
  refuses them (`When fine_tuning_parameters_version is a default version, then
  fine_tuning_parameters must not be provided`).
- **Enabling tuning and setting the version in one call leaves the five
  parameters at zero.** Patch the version once more on its own and they
  populate. The provisioner checks and retries.
- **`default_ml_configuration` has no project field.** `scope: "project"` means
  this project; the `catalog_id` left from the platform default stays in the
  object unused. Sending `project_id` is silently dropped.
- Enum values are only discoverable by sending a bad one:
  `[termAssignment.fineTuningParametersVersion.<bogus>] invalid enum value`.

The **selectable categories** are not here — they are the enrichment's own
`objective.governance_scope`.

The create is **asynchronous**: it answers with a data-scope operation, not the
asset. The enrichment's id is **`target_resource_id`**; `id` is the operation.

### Binding the assets — the step that is easy to miss

`data_scope.container_assets.metadata_imports` at create time makes the UI show
the link and sets `mde_enabled` / `MDE_instrumented` on the **import**. It does
**not** populate the enrichment's asset list: read the enrichment back and
`data_scope` is `null`.

Add the assets explicitly, after the import has run so they exist:

```text
POST /metadata_enrichment/v3/metadata_enrichment_assets/{mde_id}/update_data_scope?project_id=…
{"assets_to_add": {"ids": ["<data-asset-uuid>", …]}}
```

This is a background operation. It answers
`{"id": "<op>", "status": "not_started", …}`, and the op must reach `succeeded`
before the job is started:

```text
GET /metadata_enrichment/v3/data_scope_operations/{op_id}?project_id=…
```

Statuses: `not_started` → `in_progress` → `succeeded` (also
`succeeded_with_errors`, `failed`, `canceled`). Took ~15 s for 12 assets.

**Running the job against an empty scope succeeds and enriches nothing.** That
is the most confusing way this can fail, which is why the poll is not optional.

The project's data assets — i.e. what the import produced — come from:

```text
POST /v2/asset_types/data_asset/search?project_id=…&limit=200   {"query": "*:*"}
```

### Running it

Same as the import. `entity.metadata_enrichment_area.job.id` off
`GET /v2/assets/{mde_id}` (note: `job.id` here, but `job_id` on an import —
the two asset types nest it differently), then `POST /v2/jobs/{job_id}/runs`.

### Selective re-run

To enrich a subset without a full job:

```text
POST /metadata_enrichment/v3/metadata_enrichment_assets/{mde_id}/start_selective_enrichment?project_id=…
{"data_asset_selection": {"ids": [...]}}
```

Returns `{"job_run_id": …}`.

---

## [6] Documenting what was created

An import leaves every asset without prose. `document_catalog.py` fills it from
`01-dbt/models/*/schema.yml`. Contracts:

| Purpose | Call | Content-Type | Body |
|---|---|---|---|
| Asset description + tags | `PATCH /v2/assets/{id}?project_id=…` | `application/json-patch+json` | array; paths `/metadata/description`, `/metadata/tags` |
| Column descriptions | `PATCH /v2/assets/{id}/attributes/column_info?project_id=…` | `application/json-patch+json` | array; path `/{column}/column_description` |
| Project tags | `POST /v2/projects/{id}/tags/{tag}` | `application/json` | none |
| Read project tags | `GET /v2/projects/{id}/tags` | — | — |
| Connection tags | `PATCH /v2/connections/{id}?project_id=…` | `application/json-patch+json` | array; path `/tags` |

Four things that are easy to get wrong:

- **`PATCH /v2/assets/{id}` needs a json-patch array**, not a merge body. A
  `{"metadata": {...}}` envelope is rejected with `request_body_error … must be
  array`. The same call annotates every CAMS asset type — data assets, metadata
  imports, enrichment areas and jobs.
- **Patch `/{column}/column_description`, never `/{column}`.** The shallow path
  replaces the entire column object, erasing the `column_terms` and `data_class`
  an enrichment wrote there. With the deeper path the documentation pass is safe
  to run before, during or after an enrichment.
- **Project tags do not appear in `GET /v2/projects/{id}`.** They live at
  `/tags`. Tags sent in the create body *do* stick — reading the wrong endpoint
  is what makes them look lost. The POST has no body but still requires
  `Content-Type: application/json`.
- **A metadata import has two descriptions.** The one set at create time lands
  on `entity.metadata_import.description`; the UI reads `metadata.description`
  on the asset. Set both.

`PATCH /v2/jobs/{id}` is a trap: it wants a json-patch array but with
`Content-Type: application/json`, and then answers 2xx while leaving
`entity.job.description` unchanged. Annotate jobs through `/v2/assets/{job_id}`.

## Creating a catalog

Options map to real fields:

| UI checkbox | Field |
|---|---|
| Enforce data protection rules | `is_governed: true` |
| Allow reporting on asset metadata | `configurations.reporting_authorized: true` |
| Share properties across workspaces | `is_sharing_properties: true` |
| Overwrite the original asset if re-created | `configurations.duplicate_action: "UPDATE"` |
| Purge assets automatically upon removal | `configurations.default_purge_on_delete: true` |

`duplicate_action` also takes `IGNORE` (what the Default catalog uses).
**`is_governed` is fixed at creation** and cannot be enabled afterwards — a
catalog created without it must be recreated.

```json
POST /v2/catalogs?check_bucket_existence=false
{
  "name": "Medallion Manufacturing Data Catalog",
  "description": "…",
  "generator": "manufacturing-lakehouse-ikc",
  "bss_account_id": "999",
  "is_governed": true,
  "is_sharing_properties": true,
  "configurations": {"duplicate_action": "UPDATE",
                     "reporting_authorized": true,
                     "default_purge_on_delete": true},
  "bucket": {"bucket_type": "assetfiles"}
}
```

Two things must be right together, and the failure modes look unrelated:

- **`bucket_type` must be `assetfiles`**, matching the project's storage type.
  An S3 bucket (`bucket_name` + `credentials_rw`) is accepted at create time and
  then refuses every publish from an assetfiles project:
  `ATTSV3058E … bucket types are not the same. The source bucket 'null' is of
  type 'assetfiles', and the target bucket '<name>' …`.
- **`check_bucket_existence=false` is required.** With the check on, the create
  404s with `BUCSV3015E: Bucket does not exist. container_type='catalog',
  container_id='<new guid>'` — the catalog's bucket cannot exist before the
  catalog does.

Supplying watsonx.data's [MinIO](https://min.io/docs/minio/linux/index.html) keys does not help: the catalog service validates
`credentials_rw` against the **platform's own** storage server, ignoring any
`endpoint` in the payload (`NGPDL4023E … The AWS Access Key ID you provided does
not exist`), even though those keys list MinIO buckets fine directly.
`bluemix_cos_credentials` is the SaaS path — it demands
`bluemix_cos_credentials.editor.api_key`, an IBM Cloud key.

> **`POST /v2/catalogs` can answer 201 and create nothing.** Several probes
> returned 201 with a guid and were then absent from `GET /v2/catalogs`, 404 on
> `GET /v2/catalogs/{guid}`, and failed to `DELETE`. There is no debris, but the
> 201 is worthless as evidence. **Always read the list back.**

### Priming the storage root

A brand-new catalog has no storage root. The first publish from a project needs
one and fails without it:

```text
NGPDL4105E: Failed to copy object.
  source container_type='project' … target container_type='catalog' …
  message='{"reason":"Target root location does not exist"}'
```

Creating an asset **natively in the catalog** copies nothing and leaves the root
behind, so:

```text
POST   /v2/assets?catalog_id=<id>     (a throwaway data_asset)
DELETE /v2/assets/{id}?catalog_id=<id>
```

and publishing works from then on. `prime_catalog_storage()` does this on every
newly created catalog, and `publish_to_catalog()` also detects that exact error
and primes-then-retries once.

`/v2/asset_files?catalog_id=…` is the direct provisioning route but answers
**403 "Permission denied to non service"** to a user token — it is reserved for
internal services, which is why creating the catalog in the UI never hits any of
this.

## [7] Publishing to a catalog

```text
POST /v2/assets/{asset_id}/publish?project_id=…      {"catalog_id": "<guid>"}
```

- `catalog_id` goes in the **body**. As a query parameter next to `project_id`
  it is rejected: `COMSV3013E: Both project_id and catalog_id query parameters`.
- **Publish the connection asset first.** A data asset whose connection is not
  yet in the target catalog fails with
  `ATTSV3055E … publish connection asset '<id>' first to the catalog '<id>'`.
  The error names the id, so it is self-correcting if you missed it.

## Endpoint summary

| Purpose | Call | Notes |
|---|---|---|
| Auth | `POST /icp4d-api/v1/authorize` | response key is `token`, not `accessToken` |
| Governance ready? | `GET /v3/glossary_status/tenant_init_status` | `{"status":"READY"}` |
| Build version | `GET /v3/glossary_status/heartbeat` | 5.3.1066 here |
| List catalogs | `GET /v2/catalogs?limit=100` | key is `catalogs`, not `resources` |
| Create catalog | `POST /v2/catalogs?check_bucket_existence=false` | `bucket: {"bucket_type":"assetfiles"}`; a 201 proves nothing — read the list back |
| Prime its storage | `POST` then `DELETE /v2/assets?catalog_id=…` | else the first publish fails with "Target root location does not exist" |
| Create project | `POST /transactional/v2/projects?verify_unique_name=true` | returns `location`, not a guid |
| List projects | `GET /v2/projects?limit=100` | |
| List connectors | `GET /v2/datasource_types?limit=100&offset=N` | offset paging, cap 100 |
| Connector contract | `GET /v2/datasource_types/{id}?connection_properties=true` | read `complexConditions` |
| Create connection | `POST /v2/connections?project_id=…` / `?catalog_id=…` | validates on create |
| Reference a connection | same, body has `ref_catalog_id` + `ref_asset_id`, no `properties` | no credential copy |
| Delete connection | `DELETE /v2/connections/{id}?project_id=…` | |
| Discover paths | `GET /v2/connections/{id}/assets?path=…&project_id=…` | `/catalog/schema/table` |
| Create/find a DSD | `POST /v2/assets?catalog_id=<platform>` / `POST /v2/asset_types/ibm_data_source/search?catalog_id=<platform>` | not `/v2/datasource_definitions`; search key is `results` |
| Presto internal host:port | `GET /lakehouse/api/v3/presto_engines/{id}` | needs `AuthInstanceId`; `host_name` + `port` |
| Create import | `POST /v2/metadata_imports?project_id=…&create_job=true` | `GET` on the collection is 405 |
| Read import | `GET /v2/assets/{mdi_id}?project_id=…` | `entity.metadata_import.job_id` |
| Create enrichment | `POST /metadata_enrichment/v3/metadata_enrichment_assets?project_id=…` | not `…_legacy_assets` |
| Read enrichment | `GET /metadata_enrichment/v3/metadata_enrichment_assets/{id}?project_id=…` | |
| Bind assets | `POST …/metadata_enrichment_assets/{id}/update_data_scope?project_id=…` | async |
| Poll that | `GET /metadata_enrichment/v3/data_scope_operations/{op}?project_id=…` | |
| Selective run | `POST …/metadata_enrichment_assets/{id}/start_selective_enrichment?project_id=…` | |
| Run any job | `POST /v2/jobs/{job_id}/runs?project_id=…` | run id is in `href` |
| Poll a job run | `GET /v2/jobs/{job_id}/runs/{run_id}?project_id=…` | `entity.job_run.state` |
| Project data assets | `POST /v2/asset_types/data_asset/search?project_id=…` | `{"query":"*:*"}` |
| Annotate any asset | `PATCH /v2/assets/{id}?project_id=…` | json-patch array |
| Column descriptions | `PATCH /v2/assets/{id}/attributes/column_info?project_id=…` | path `/{col}/column_description` |
| Project tags | `POST /v2/projects/{id}/tags/{tag}` · `GET …/tags` | not on `GET /v2/projects/{id}` |
| Publish to a catalog | `POST /v2/assets/{id}/publish?project_id=…` | `catalog_id` in the body; connection first |
| Categories (for scope) | `POST /v3/search` `metadata.artifact_type: category` | `artifact_id` is top-level |

## Endpoints that do NOT exist on this cluster

| Call | Result |
|---|---|
| `POST /v2/connections/test` | 405 — no test route |
| `POST /metadata_enrichment/v3/metadata_enrichment_legacy_assets` | 500 — SaaS only |
| `GET /v2/metadata_imports` | 405 — POST-only collection |
| `POST`/`GET /v2/datasource_definitions` | 404 — routing-level, not wired to any backend; a DSD is `ibm_data_source` under `/v2/assets` instead, see [2] Connection above |
| `GET /gov_lineage/v2/search_lineage_assets`, `query_lineage` | 405 — both need `POST`; see "Lineage-graph query API" above for the live contract (fixed 2026-09-18, previously 404 while the graph component's CRs were mismatched) |
| `GET /api/v1/aboutInfo` | 404 — use `/v3/glossary_status/heartbeat` |
| `PATCH /v2/jobs/{id}` for a description | 2xx, changes nothing |
| `GET /usermgmt/v1/user/currentUser` | 404 |

Product documentation: [Apache Iceberg](https://iceberg.apache.org/docs/latest/), [PostgreSQL](https://www.postgresql.org/docs/18/), [Red Hat OpenShift](https://docs.redhat.com/en/documentation/openshift_container_platform).
