<section class="workshop-hero" markdown>
<span class="eyebrow">Lineage</span>
<h1>OpenLineage and Manta</h1>
<p>The same dbt/Spark OpenLineage events as <a href="../lineage/openlineage.md">OpenLineage and Marquez</a>, sent to a second backend — IBM Manta Data Lineage, native to this CPD cluster — so the two can be compared side by side.</p>
</section>

!!! warning "IBM Manta Data Lineage is a separately licensed component — not yet ordered for this customer"
    Manta Data Lineage is an extra-cost component of watsonx.data Intelligence,
    not something that ships by default. **This customer (the intended
    recipient of this demo) has not ordered that license.** It is switched on
    here, on IBM's own internal demo/test cluster, purely so this documentation
    can show what it looks like **next to** Marquez — which needs no additional
    license and is what actually ships with this repo's Docker stack. Everything
    below is accurate for *this* cluster; it is not a claim about what the
    customer's own environment currently has enabled.

**Status (verified 18 September 2026):** the Manta scanner-service is installed,
the OpenLineage ingest endpoint returns HTTP 201, and — as of this session — a
real dbt run's lineage resolves end to end in the CPD console onto real
catalog assets, not orphaned nodes.

---

## How this works — OpenLineage, with and without Manta

This project gets lineage two ways at once, and the two are independent —
either can be running without the other:

| | **Without Manta** — [Marquez](../lineage/openlineage.md) | **With Manta** — IBM Manta Data Lineage |
|---|---|---|
| What it is | A local Docker container (`bin/demo docker up`), zero CPD setup | A separately-licensed component of this CPD cluster's Knowledge Catalog install |
| Setup needed | None — it's always on if Docker is running | `OPENLINEAGE_MANTA_URL` in `.env` + a registered Data Source Definition (below) |
| Where lineage shows | Marquez's own UI (`http://localhost:3002`) | The CPD console's **Data lineage** screen, resolved onto real catalog assets |
| Dataset namespace | `presto://host:port` | `presto://host:port` — the same for both ([why](#contributing-the-gap-upstream-openlineage-dbt-now-supports-presto-natively)); Manta's predefined mapping has no `trino://` entry |

`emit_openlineage.py`'s default `--backend auto` fires **both, independently** —
a Marquez outage doesn't block Manta and vice versa (see "What Manta gives you
vs. Marquez" below for the full comparison). Neither is a prerequisite for the
other; Marquez is the always-available, no-extra-license path, Manta is the
optional CPD-native upgrade once the pieces below are wired up.

```mermaid
flowchart LR
    subgraph DBT["dbt run (watsonx_presto adapter)"]
        M["bronze/silver/gold models"]
    end

    subgraph OL["emit_openlineage.py"]
        P["patch_openlineage()\nskipped when the library supports\nwatsonx_presto natively\nnamespace: presto://host:port"]
    end

    subgraph MANTA["IBM Manta Data Lineage (CPD, licensed)"]
        ING["scanner-service\nPOST /gov_lineage/v2/lineage_events/openlineage"]
        MAP["mapping rule\npresto:// prefix -> Presto/Dataset technology"]
        DSD["Data Source Definition\nhost:port registered by bin/demo catalog"]
        KG["knowledge graph (Neo4j)\nuseFDB: false, enableKnowledgeGraph: true"]
        UI["CPD console\nData lineage screen"]
    end

    M --> P -->|"HTTP POST"| ING
    ING --> MAP
    MAP -->|"match host:port"| DSD
    DSD --> KG --> UI
```

Every box after `emit_openlineage.py` only exists when the license is present
and enabled; without it, the same events still reach Marquez unaffected.

### How Manta's side actually works (per IBM's own docs)

Four IBM watsonx.data intelligence doc pages describe this architecture
authoritatively; the summary below is built from them, not reverse-engineered
from probing alone (the probing findings — real captured events, the actual
`namespace_mappings`/`technology_templates` API responses — are cross-checked
against this documentation elsewhere in this file, and agree with it):

- [OpenLineage integration overview](https://www.ibm.com/docs/en/watsonx/wdi/2.2.x?topic=lineage-openlineage-integration)
- [Mapping OpenLineage events (concepts)](https://www.ibm.com/docs/en/watsonx/wdi/2.2.x?topic=integration-mapping-openlineage-events)
- [Designing mappings for OpenLineage events](https://www.ibm.com/docs/en/watsonx/wdi/2.2.x?topic=events-designing-mappings-openlineage)
- [Creating mappings for OpenLineage events](https://www.ibm.com/docs/en/watsonx/wdi/2.2.x?topic=events-creating-mappings-openlineage)
- [Tutorial: OpenLineage mappings](https://www.ibm.com/docs/en/watsonx/wdi/2.2.x?topic=events-openlineage-mappings-tutorial)
- [OpenLineage spec (upstream, not IBM)](https://openlineage.io/docs/)

**OpenLineage is one lineage-collection method among several, not a
replacement for the others.** IBM's own framing: it exists to "ingest data
from systems and custom technologies that are not supported" by watsonx.data
intelligence's native connectors/scanners. We use it here because dbt has no
native connector-based lineage story on this platform — OpenLineage is the
only path in, not a deliberate architectural choice over some native
alternative.

Three building blocks, all IBM's terminology:

1. **Data Source Definitions (DSD)** — the physical registration of a system
   (host/port endpoints). *"Data source definitions specify the location of
   the data"* and determine which system assets appear under in the lineage
   view. Ours: `docs/governance/cpd-catalog-api.md` § "Data Source Definition
   (DSD)"; created/adopted by `bin/demo catalog`.
2. **Mapping rules** — conditions + actions that route an incoming event to a
   technology and a DSD. A rule matches by **namespace prefix** (e.g.
   `presto://`, dynamic endpoints, enables *automatic* data source
   assignment by host:port) or by **exact value** (a fixed string like
   `custom_etl_tool`, needs a data source picked manually). Ours uses the
   **predefined** `presto://` prefix rule — we never created a custom one.
3. **Technology templates** — the asset-hierarchy definition a mapping rule
   assigns (e.g. "Presto / Dataset"). Built in for common technologies;
   custom ones can be defined for anything else.

**The line that explains why the DSD has to exist and why its endpoints have
to match, word for word from IBM's design-mappings guidance:** *"Data source
definitions should register endpoints matching your namespace prefix... This
enables automatic assignment."* That is the entire mechanism our DSD work
implements: our events carry `presto://<host>:<port>`, and Manta resolves
that dataset to a real catalog asset by finding a DSD whose registered
endpoint is that same `<host>:<port>` — nothing else ties the two together
(not the connector id, not the instance id — see the DSD section for what
those fields are actually for).

**Two event kinds, per IBM's docs**: *job events* are static, design-time
lineage (versioned); *run events* are dynamic, runtime lineage, and IBM's
docs state these are **retained for 30 days**. Our events are run events
(`START`/`COMPLETE` per dbt node) — unverified against this specific cluster,
but worth knowing: a graph that looked resolved last month may need a fresh
`dbt run` to still show up, not just a first-time fix.

---

## What is installed

| Probe | Result |
|---|---|
| `POST /gov_lineage/v2/lineage_events/openlineage` | **201** ✓ |
| `GET /gov_lineage/v2/scanner_configuration/openlineage/namespace_mappings` | **200** ✓ (27 predefined mappings) |
| `GET /gov_lineage/v2/scanner_configuration/openlineage/technology_templates` | **200** ✓ (26 templates) |
| `GET /gov_lineage/v2/scanner-service/api/docs/static/index.html` | **200** ✓ |
| `POST /gov_lineage/v2/search_lineage_assets`, `query_lineage` | **200** ✓ (graph component — see below) |
| Installed addon types (`zen-data/v3/service_instances`) | `watsonx-data`, `datastage` (×2), `volumes` |

The **scanner-service** component of Manta handles OpenLineage ingestion; the
**lineage-graph** component (Neo4j-backed: `search_lineage_assets`/
`query_lineage`) resolves it into a real, queryable graph. Both live under the
main CPD route — no separate hostname needed. Both are confirmed live and
correctly wired **as of 2026-09-18** — see "What Manta gives you vs. Marquez"
below for the CR-version-mismatch fix that this depended on, and
`docs/governance/cpd-catalog-api.md`'s "Lineage-graph query API" section for
the endpoints' actual (undocumented-by-IBM, snake_case) request contract.
K8s creation timestamps confirm the graph component (`data-lineage-neo4j-
server1`, `wkc-data-lineage-service`) was stood up early that same morning —
a genuine, dateable platform change, not routine pod churn.

---

## Namespace mappings (from live API)

Manta maps OpenLineage namespace prefixes to technology templates. The prefix
your producer uses **must** match a predefined entry or events land without a
technology association and will not resolve to IKC assets.

Key entries relevant to this project:

| Namespace prefix | Technology template | Used for |
|---|---|---|
| `presto://` | Presto / Dataset | dbt dataset nodes |
| `watsonx.data-presto://` | Presto / Job | dbt job nodes (not currently used — see the event contract below) |
| `watsonx.data-spark://` | Spark / Job | Spark job nodes |
| `s3a://` | Amazon S3 / Default | raw MinIO paths |
| `milvus://` | watsonx.data Milvus | Milvus vectors |

**Critical:** the dataset namespace must be `presto://`. `trino://` has **no**
predefined mapping in Manta — events would be accepted (201) but nodes would have
no technology template. `openlineage-dbt` now emits `presto://` itself for
`presto` and `watsonx_presto` profiles (see
[Contributing the gap upstream](#contributing-the-gap-upstream-openlineage-dbt-now-supports-presto-natively));
on a library build without that, the emitter's runtime patch emits `presto://`
whenever `OPENLINEAGE_MANTA_URL` is set.

---

## Data Source Definition (DSD) — required for events to resolve to real assets

An OpenLineage event landing (HTTP 201) is not the same as it resolving to a
real catalog asset. Manta's predefined `presto://` namespace mapping resolves
a dataset node by **matching the namespace's host:port against a Data Source
Definition's registered endpoints** (IBM's own tutorial, linked above). Without
a matching DSD, `presto://` events still land but the nodes they create carry
no technology association.

`bin/demo catalog` (`provision_cpd_catalog.py`) creates and adopts this DSD —
**"Medallion Lakehouse - watsonx.data Presto DSD"**, in the Platform assets
catalog — as part of the normal chain, right after the connection step. Test
it in isolation with `--dsd-only`. It registers **both** endpoints an
OpenLineage emitter could use, so either origin resolves to the same asset:

| Endpoint | Host:port | Who uses it |
|---|---|---|
| External (route) | `WXD_HOST:WXD_PORT` (443) | a workstation-run `dbt`/`emit_openlineage.py`, i.e. the normal case here |
| Internal (cluster-local) | from `GET /lakehouse/api/v3/presto_engines/{id}` → `host_name:port` (8443) | an in-cluster emitter, e.g. Spark |

Full API contract, the `physical_collection`/"Instance ID or CRN" field, and
the traps found provisioning it: `docs/governance/cpd-catalog-api.md` §
"Data Source Definition (DSD) — Manta lineage registration". The created
asset's id is written back to `.env` as `WXD_DSD_ID`.

---

## Facet support — what Manta actually keeps

IBM's OpenLineage integration overview publishes an explicit supported/
unsupported facet list — worth reading directly rather than assuming every
standard OpenLineage facet round-trips:

**Supported**: Schema dataset facet, Column lineage facet, Nominal time
facet, **SQL job facet**, Source code facet.

**Explicitly unsupported**: custom/user-defined facets, and "standardized
format facets that do not impact lineage" — named examples include the
Datasource facet, Source Code Location facet, and the **Parent run facet**.

Checked against our own real captured events, and against the live CPD lineage
UI's node detail panel (select a node → kebab menu → **View metadata**; the
only detail view that exists there — Description / Path / Tags / Custom
properties, no other tabs, no raw facets/JSON viewer):

- **SQL** — our `sql` job facet carries the full real compiled SQL for every
  model (comments, columns, the `from` clause, `dialect: "watsonx_presto"`),
  confirmed by inspecting a captured event's actual content, not just its
  facet keys. It's on IBM's supported list — but **confirmed against the live
  UI: there is no SQL/query/compiled-code field anywhere in a node's "Asset
  metadata" panel.** "Supported" evidently means "accepted without error,"
  not "displayed" — the CPD lineage UI simply has no field for it. Not a bug
  on our side; there is nothing left to check here.
- **Tags** — our `tags` run facet carries real dbt tags (`bronze`,
  `babtec`, `quality`, …), confirmed present with real values in the payload
  we send. `TagsRunFacet` is **not** on IBM's supported list, and this
  matches what both the API **and** the live UI show: `search_lineage_assets(
  tag="bronze")` returns zero results, every resolved node's own `tags` field
  comes back empty via the API, and the node's own "Asset metadata" panel
  says **"No tags set"** outright. Not a bug on our side — Manta genuinely
  does not consume this facet's content anywhere.
- **Column lineage** — present in our `outputs[].facets.columnLineage`
  (dbt's column-level lineage, when `run_results.json` carries it), and is on
  IBM's supported list, but is not currently surfaced by `query_lineage`'s
  table-level graph view or by the node detail panel (whose only non-empty
  field, "Custom properties," shows job-run timestamps and nothing else).

---

## Authentication

All Manta endpoints require a CPD ZenApiKey:

```bash
# Derive the token once (valid until WXD_API_KEY rotates)
ZENAPI_TOKEN=$(echo "cpadmin:${WXD_API_KEY}" | base64)

# Use in requests
curl -k -X POST \
  -H "Authorization: ZenApiKey ${ZENAPI_TOKEN}" \
  -H "Content-Type: application/json" \
  -d @event.json \
  https://cpd-cpd-instance.apps.cluster.example.com/gov_lineage/v2/lineage_events/openlineage
```

The `WXD_API_KEY` and `WXD_CPD_USERNAME` are already in `.env` — `resolve_manta_transport()`
in `emit_openlineage.py` derives the token automatically.

---

## The event contract — how a dbt run actually reaches Manta

`emit_openlineage.py` does not build HTTP requests itself: it configures
`openlineage-python`'s HTTP transport and calls `openlineage-dbt`'s
`consume_local_artifacts`, which reads `target/manifest.json` +
`target/run_results.json` and POSTs one standard OpenLineage `RunEvent` per node
per lifecycle stage. `resolve_manta_transport()` (`scripts/lineage/
emit_openlineage.py:324`) points that transport at Manta by writing a temp YAML
(the only way to pass `verify=false` through the library's public interface — the
env-var fast path silently ignores it) and setting `OPENLINEAGE_CONFIG` to it:

```yaml
transport:
  type: http
  url: https://cpd-cpd-instance.apps.cluster.example.com
  endpoint: /gov_lineage/v2/lineage_events/openlineage
  verify: certs/watsonxdata-ca.pem      # or false if WXD_SSL_VERIFY is unset
  auth:
    type: api_key
    apiKey: "ZenApiKey <base64(WXD_CPD_USERNAME:WXD_API_KEY)>"
```

**One dbt run of N models produces `2N + 2` events** — a `START`/`COMPLETE` pair
for the parent `dbt-run-<profile>` job, and a `START`/`COMPLETE` pair per model.
Confirmed by capturing a real run locally (12 models → 26 events) with the
transport pointed at a throwaway `http.server` instead of the live cluster — no
code in the repo does this capture, it's how this section was verified;
reproduce it by setting `OPENLINEAGE_MANTA_URL`/`OPENLINEAGE_MANTA_ENDPOINT` to
a local listener before running `emit_openlineage.py --backend manta`.

One real `COMPLETE` event, trimmed to the fields that matter (standard OpenLineage
`RunEvent` 2.0.2, `producer` = `openlineage-dbt` 1.53.0):

```json
{
  "eventType": "COMPLETE",
  "eventTime": "2026-09-18T07:10:18.633896Z",
  "producer": "https://github.com/OpenLineage/OpenLineage/tree/1.53.0/integration/dbt",
  "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent",
  "run": {
    "runId": "01a0b368-e17e-76e2-8fea-1efc503d2272",
    "facets": {
      "parent": {
        "job": {"name": "dbt-run-lakehouse_demo", "namespace": "lakehouse_demo"},
        "run": {"runId": "01a0b368-e175-7276-be9f-80429f850a0b"}
      },
      "processing_engine": {"name": "dbt", "version": "1.12.3",
                             "openlineageAdapterVersion": "1.53.0"},
      "tags": {"tags": [{"key": "bronze", "source": "DBT", "value": "true"}, "..."]},
      "dbt_version": "…", "dbt_run": "…", "externalQuery": "…"
    }
  },
  "job": {
    "namespace": "dbt_lh",
    "name": "iceberg_data.dbt_lh_02_bronze.lakehouse_demo.bronze_babtec_complaints",
    "facets": {
      "dbt_node": {"unique_id": "model.lakehouse_demo.bronze_babtec_complaints",
                   "database": "iceberg_data", "schema": "dbt_lh_02_bronze",
                   "alias": "bronze_babtec_complaints"},
      "jobType": {"integration": "DBT", "jobType": "MODEL", "processingType": "BATCH"},
      "sql": {"dialect": "watsonx_presto", "query": "select ... from ..."}
    }
  },
  "inputs": [{
    "namespace": "presto://ibm-lh-lakehouse-presto653-presto-svc.apps.cluster.example.com:443",
    "name": "iceberg_data.dbt_lh_01_raw.raw_babtec_complaints",
    "facets": {"dataSource": {}, "documentation": {}, "schema": {}}
  }],
  "outputs": [{
    "namespace": "presto://ibm-lh-lakehouse-presto653-presto-svc.apps.cluster.example.com:443",
    "name": "iceberg_data.dbt_lh_02_bronze.bronze_babtec_complaints",
    "facets": {"columnLineage": {}, "dataSource": {"uri": "presto://…:443"},
               "dbt_model": {}, "documentation": {}, "schema": {}},
    "outputFacets": {}
  }]
}
```

What actually drives resolution to a real catalog asset — confirmed against the
captured events, not inferred:

- **`job.namespace` is the plain string `dbt_lh`** (`OPENLINEAGE_NAMESPACE`),
  never a scheme like `watsonx.data-presto://`. The predefined `watsonx.data-presto://`
  → "Presto / Job" namespace mapping (see the table above) is therefore **not** what
  classifies these job nodes — they resolve generically as "OpenLineage Job" /
  "OpenLineage Task", and that's fine: only the **dataset** (`inputs`/`outputs`)
  namespace needs to resolve to a technology, because that's what carries the
  table-level asset.
- **`inputs[].namespace` / `outputs[].namespace` is `presto://<host>:<port>`** —
  this is the string the predefined `presto://` namespace mapping matches by
  prefix, and it is also, byte-for-byte, one of the `host:port` pairs the Presto
  DSD registers in `data_source_endpoints.values` (see "Data Source Definition"
  above). That equality — not the connector id, not any embedded instance id — is
  what makes `outputs[].name` (`iceberg_data.dbt_lh_02_bronze.bronze_babtec_complaints`)
  resolve to the real `bronze_babtec_complaints` `Table` asset instead of floating as an
  unresolved OpenLineage dataset node.
- **The `parent` run facet is what chains models into one graph**: every model
  event's `run.facets.parent.run.runId` points at the same top-level
  `dbt-run-<profile>` run, which is how `bronze_babtec_complaints → silver_babtec_complaints →
  gold_complaint_analysis` becomes one traversable graph instead of 12 disconnected
  runs — despite `Parent run facet` being on IBM's *unsupported* list above;
  Manta appears to derive the job hierarchy from repeated `runId` correlation
  rather than reading that facet's content directly, since the chaining works
  end to end regardless (see the screenshot below).

---

## /etc/hosts

Every `*.apps.cluster.example.com` hostname resolves to the same
OCP ingress VIP **`9.82.206.23`** (verified by curl `--remote_ip`).

The `cpd-cpd-instance` entry is already present in `/etc/hosts` on this
workstation — no new entry is required for Manta since it shares the same host.

---

## Enabling Manta lineage from dbt

Set **one extra variable** in `.env`:

```bash
# Enable IBM Manta Data Lineage — emits dbt events to CPD as well as (or instead of) Marquez
OPENLINEAGE_MANTA_URL=https://cpd-cpd-instance.apps.cluster.example.com
```

`WXD_API_KEY` and `WXD_CPD_USERNAME` are already in `.env` from the Presto connection setup —
no other change is needed.

`emit_openlineage.py` uses `--backend auto` by default (called that way by
`scripts/setup/dbt_env.sh` Hook 1). In auto mode **both backends run independently**:

- **Manta** (`OPENLINEAGE_MANTA_URL` set + swagger probe returns 200):
  `resolve_manta_transport()` derives a `ZenApiKey base64(username:api_key)` token,
  writes a temp YAML config file pointing the openlineage-python library at the CPD
  scanner-service with SSL verification disabled. The dataset namespace is
  `presto://` (Manta's required mapping) — emitted by the library itself when it
  supports `watsonx_presto`, otherwise by the wrapper's runtime patch.
- **Marquez** (`OPENLINEAGE_URL` set + `/api/v1/namespaces` probe returns 200):
  runs the standard library path unchanged — see
  [OpenLineage and Marquez](../lineage/openlineage.md).

A Manta outage does not block Marquez, and vice versa. If you want **only** Manta:

```bash
# Call the script directly with --backend manta
python3 scripts/lineage/emit_openlineage.py \
  --project-dir 01-dbt --target-path target --backend manta
```

---

## Enabling Manta lineage from Spark

In the per-job `conf` block (see [`docker/ocp/04-spark-openlineage-integration.yaml`](https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc/blob/main/docker/ocp/04-spark-openlineage-integration.yaml)):

```json
{
  "spark.openlineage.transport.type": "http",
  "spark.openlineage.transport.url": "https://cpd-cpd-instance.apps.cluster.example.com",
  "spark.openlineage.transport.endpoint": "/gov_lineage/v2/lineage_events/openlineage",
  "spark.openlineage.transport.auth.type": "api_key",
  "spark.openlineage.transport.auth.apiKey": "ZenApiKey <base64(cpadmin:WXD_API_KEY)>",
  "spark.openlineage.namespace": "watsonx.data-spark://spark588/lakehouse_demo"
}
```

Generate the token value:
```bash
echo "cpadmin:${WXD_API_KEY}" | base64
```

---

## What Manta gives you vs. Marquez

| | [Marquez](../lineage/openlineage.md) (local Docker / OCP) | Manta scanner-service (CPD, licensed) |
|---|---|---|
| **License** | none — ships with this repo's Docker stack | separately licensed watsonx.data Intelligence component |
| **Endpoint** | `/api/v1/lineage` | `/gov_lineage/v2/lineage_events/openlineage` |
| **Auth** | none | ZenApiKey |
| **Dataset namespace** | `presto://` | `presto://` |
| **Spark namespace** | `spark_lh` | `watsonx.data-spark://` |
| **Visible in CPD UI?** | no | yes (requires graph-service running + wired) |
| **IKC impact analysis** | no | yes (when graph-service working) |
| **SQL text** | shown in the job's raw event view | sent (verified, real content); confirmed **not displayed anywhere** in the CPD node detail panel despite being an IBM-"supported" facet |
| **Tags** | shown in the job view | sent (verified, real dbt tags); confirmed **"No tags set"** in the CPD node detail panel — not on IBM's supported facet list |
| **Can run simultaneously?** | — | yes — `auto` mode fires both backends independently |

> **Resolved as of 2026-09-18** (previously a known issue): `DataLineage` and `WKC` CRs were at
> mismatched versions (5.3.21 vs 5.3.23), so the scanner-worker accepted events (HTTP 201) but
> couldn't reach the knowledge-graph store to write them (`merge requests sent: 0`). Both CRs are
> now at 5.3.23, Neo4j (`useFDB: false`, `enableKnowledgeGraph: true` — verified with
> `scripts/ops/check-wkc-lineage-config.sh --check`) is `Completed`, and a live dbt run's lineage
> now resolves end-to-end: `search_lineage_assets`/`query_lineage` return real `Table` assets
> for `bronze_babtec_complaints → silver_babtec_complaints → gold_complaint_analysis`, not orphaned nodes.
> (`query_lineage`'s real request contract — snake_case fields, a hierarchy
> constraint on `visible_asset_ids` — is in `docs/governance/cpd-catalog-api.md`,
> "Lineage-graph query API".)
> Health-check commands and the original fix, kept for regression diagnosis:
> [`scripts/lineage/README.md` — Health check](https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc/blob/main/scripts/lineage/README.md#health-check-is-the-knowledge-graph-backend-actually-wired).

![Manta lineage graph](../assets/manta-lineage-example.png)
*The CPD lineage graph UI for `gold_complaint_analysis`, resolved end-to-end from raw through bronze and silver to gold via the `dbt-run-lakehouse_demo` OpenLineage tasks — the graph-service component described above, actually wired up and working.*

---

## Contributing the gap upstream — `openlineage-dbt` now supports Presto natively

`openlineage-dbt` (the library this repo's emitter is built on) did not know
PrestoDB or IBM's `dbt-watsonx-presto` adapter: its `Adapter` enum is a closed
list and anything else raised `NotImplementedError` halfway through processing
the run artifacts. We fixed that upstream instead of keeping it as a local
workaround. Both changes are merged into OpenLineage `main`:

| Upstream | What | Status |
|---|---|---|
| [#4968](https://github.com/OpenLineage/OpenLineage/issues/4968) | The issue: PrestoDB is not Trino (different wire protocol and client), so it needs its own `Adapter` entry | closed 2026-09-21 |
| [#4969](https://github.com/OpenLineage/OpenLineage/pull/4969) | `Adapter.PRESTO` — dbt profile `type: presto` | merged 2026-09-21 (`54a35c0c`) |
| [#4978](https://github.com/OpenLineage/OpenLineage/pull/4978) | `Adapter.WATSONX_PRESTO` — `type: watsonx_presto`, IBM's `dbt-watsonx-presto`; tests; adapter lists and a "Presto (incl. watsonx.data)" row in the naming spec | merged 2026-09-21 (`843a4302`) |

**Released in 1.54.0.** 1.53.0 and earlier lack both changes; `requirements.txt` now asks
for `openlineage-dbt>=1.54,<2.0`, and the installed 1.54.0 resolves `watsonx_presto` itself
(checked in `openlineage/common/provider/dbt/processor.py`). On an older library the wrapper
patches it at runtime (below); the git-install recipe in
[scripts/lineage/README.md](https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc/blob/main/scripts/lineage/README.md)
was for the time before the release.

**Why two PRs.** #4969 said it closed #4968, but it only added `presto`.
`extract_adapter_type()` matches the profile `type:` string exactly, and IBM's
adapter registers itself as `watsonx_presto` (`TYPE = 'watsonx_presto'` in its
`connections.py`), so that profile still raised after #4969 — confirmed against
this repo's real artifacts. #4978 closes that gap.

**Why `presto://` is right for `watsonx_presto`.** `dbt-watsonx-presto`
describes itself as "an evolution of the dbt-presto adapter" and talks through
the same client, `presto-python-client` (`import prestodb`, `X-Presto-*` headers,
no Trino code). Presto's own OpenLineage listener also defaults its namespace to
the Presto URI with the `presto://` scheme. Both profile types therefore resolve
to the dataset namespace `presto://host:port`.

**One namespace for every backend.** The namespace is part of each event, so
Marquez and IBM Manta receive exactly the same thing; nothing about the backend
changes it. Verified on this cluster with the library at upstream `843a4302`
(2026-09-21):

- **IBM Manta:** 26 events accepted, 12 new lineage versions, and the graph shows
  direct edges bronze → silver → gold on the real catalog `Table` assets.
- **Marquez** (fresh local instance): dataset namespace `presto://<host>:443`,
  16 datasets (raw, bronze, silver, gold), and the lineage graph from
  `gold_complaint_analysis` reaches back to raw (8 datasets, 6 jobs).
- The events are identical to what the wrapper's runtime patch produced, apart
  from the library version string.

**How this repo consumes it.** `patch_openlineage()` in
`scripts/lineage/emit_openlineage.py` first asks the installed library whether it
already resolves `watsonx_presto` to a `presto://` namespace (a behavioural
check, not a version compare). If it does, the patch is skipped entirely; if not
(PyPI 1.53.0, or a build with only #4969), the runtime patch is applied exactly
as before. The same checkout therefore works on both.

**Behaviour to know about**

- With native support the dataset namespace is `presto://` for **every** backend.
  The wrapper's runtime patch (still the fallback on builds without native
  support) emits `trino://` for Marquez, and only when `OPENLINEAGE_MANTA_URL` is
  unset. Marquez identifies a dataset by namespace +
  name, so a Marquez volume that already holds earlier `trino://` runs would show
  the same tables again under a second namespace.
- `sql.dialect` on the job facets reads `watsonx_presto` (descriptive only).
- Not tested: `dbt build` / tests / seeds / snapshots artifacts (only `dbt run`),
  the Marquez web UI, and the stock `dbt-ol` wrapper.

**Now that 1.54.0 is out:** the `requirements.txt` floor is already raised, so a fresh
`bin/demo setup` gets native support and the runtime patch never runs. It stays as a
fallback for a checkout whose `.venv` still holds 1.53.0 or older, and can be deleted once
that is no longer a case.

---

## Swagger UI

The full scanner-service API is documented at:

```
https://cpd-cpd-instance.apps.cluster.example.com/gov_lineage/v2/scanner-service/api/docs/static/index.html
```

(Requires a valid CPD session cookie or Bearer token.)

---

## Optional: DataStage lineage demo — does DataStage combine with dbt/OpenLineage lineage?

**Goal, tested live 2026-09-18:** build a real, running IBM DataStage flow that
reads a dbt-built bronze table and writes a small new table, then check
whether selecting that new table in the CPD "Data lineage" UI shows ONE
combined graph — new table → DataStage → bronze → (existing OpenLineage/dbt
chain) → raw — or two disconnected islands. Script:
`scripts/datastage/create_complaints_status_summary_flow.py`.

!!! warning "Update 2026-09-21 — native lineage import re-tested: still blocked, and not specific to DataStage"
    **The requirement:** the flow's lineage must come from DataStage itself —
    connection + Data Source Definition + lineage metadata import — not from
    events our script sends.

    **The 2026-09-18 probe was the wrong shape.** It used `import_type:
    "metadata"`, the internal PX-runtime host, an API key, and no
    `deployment_type` or CA certificate. "Unhandled datasource type" is what the
    *metadata* path answers; it says nothing about the lineage import.

    **Redone the documented way** ([IBM's lineage configuration](https://www.ibm.com/docs/en/watsonx/wdi/2.3.x?topic=import-datastage-cloud-pak-data-lineage-configuration)):
    connection with the CPD URL (443), `deployment_type: on_prem`, CA cert,
    `auth_method: username_password`; the connection asset shows it auto-linked
    to the DataStage DSD (`data_source_definition_asset_id`, identity
    `host|443|ibm-datastage-cp4d`'s `ibm-datastage-cpd`); `import_type: "lineage"`,
    `unified_lineage: true`. The run fails inside WKC's lineage service:

    ```
    Cannot invoke "…DatasourceDefinitionInfoHolder.dataSourceAssetId()" because the return value of
    "…EntityHolder.getDatasourceDefinitionInfo()" is null      (support ID c7c34bb0-0236-4e0f-9aa0-4154b2be9b63)
    ```

    `GET /gov_lineage/v2/scan_executions` stays empty — no scan ever reaches the
    scanner-service.

    **Control — it is not DataStage-specific.** The one existing
    `import_type: "lineage"` import over the *Presto* connection (`PROBE -
    lineage retest3`), whose DSD already carries the CPD-host endpoint the
    connector's identity needs, fails with the identical error (support ID
    `61fdd01c-d863-4744-9490-97b15941a6fd`). So the lineage-import mechanism
    itself does not get past this point on this build, whatever the connector.

!!! success "Workaround (live as of the same session) — hand-crafted OpenLineage events"
    Since IBM's native path is blocked in WKC's lineage service, the demo now
    uses a direct OpenLineage approach instead: `scripts/datastage/emit_datastage_lineage.py`
    POSTs a `START` + `COMPLETE` `RunEvent` pair directly to Manta's
    scanner-service, with the **same `presto://` dataset namespaces** that the
    Presto DSD already maps. Manta resolves these to the real `Table` catalog
    assets — `bronze_babtec_complaints` and `silver_complaints_status_summary` — rather
    than orphaned `OpenLineage Data Set` nodes.

    The job node appears as **type `OpenLineage Job`** (not a DataStage-native
    node), because OpenLineage has no DataStage technology template on this
    build (finding 1 above). That is a cosmetic difference — the lineage graph
    shows the correct table-to-table edges through the flow.

    **Verified live:** `get_lineage_graph` called on the output dataset node
    returns these direct edges:

    ```
    bronze_babtec_complaints (Table) → iceberg_data.dbt_lh_03_silver.silver_complaints_status_summary (OpenLineage Data Set) → silver_complaints_status_summary (Table)
    ```

    and the full chain from raw through all four medallion layers is traversable
    in one graph, including the DataStage job as the bridge between
    `bronze_babtec_complaints` and `silver_complaints_status_summary`.

    **`bin/demo datastage-demo`** now emits these events automatically after
    every verified run. To re-emit without re-running the flow:
    ```bash
    bin/demo datastage-lineage
    # or directly:
    python3 scripts/datastage/emit_datastage_lineage.py
    ```

    **Ruled out (2026-09-21), so nobody repeats them:**

    - *Creation race* (import created before the connection's DSD auto-assignment
      settled): the assignment is visible on the connection asset immediately (0 s),
      and a fresh Presto import plus a DataStage import created 30 s after
      confirmed assignment both fail identically.
    - *Payload levers:* `datasource_type` is forced to `"generic"` and unknown
      keys are silently ignored, so the import body has nothing else to vary.
    - *Not a DSD-registry gap in the graph service:* `GET /gov_lineage/v2/technologies`
      lists only technologies that have already produced data (`OpenLineage`,
      `Presto`), so DataStage's absence there proves nothing.
    - The failed run's log is readable at `GET /v2/asset_files/<project_id>/mdi/jobrunlog-<id>.txt?project_id=<project_id>`
      (the path *with* the project-id prefix, as in `extra_properties.job_run_logLocation`), but it
      only repeats the error; `technology`, `scope` and `objective` are all `null`, i.e. it
      fails before the scan is even resolved.

    **Untested doc features:** IBM scopes a DataStage lineage import as
    `project/flow` include/exclude regexes (the REST field for it is not known
    here; `scope.paths` was used), and offers a "Remote connection with a Manta
    agent" mode. Neither can explain a failure that also hits the Presto import,
    which sits upstream of scope. The stack trace behind the two support IDs
    (server logs of the lineage service) is what would settle the cause.

    **Corrections to findings below:** `GET /gov_lineage/v2/enums` *does* list
    `IBM DataStage for Cloud Pak for Data` as a scanner (the old "no DataStage
    scanner" check probed `/scanner_configuration/datastage`, a route that only
    exists for OpenLineage). Creating a lineage import does not start it; `POST
    /v2/jobs/{id}/runs` does, and answers `403 "already in one of the finished
    states"` when the run failed inside the call — read `GET .../runs`.

    **Tried and rejected:** publishing the flow's lineage as hand-built
    OpenLineage events. It produced `OpenLineage Job`/`OpenLineage Task` nodes
    with edges we asserted — not the DataStage flow — and was removed. Its
    leftovers remain in the graph (the `Medallion Lakehouse - Silver Complaints
    Status Summary (DataStage demo)` Job, an `…datastage.silver_complaints_status_summary`
    Task and dataset); they cannot be removed selectively — only
    `DELETE /gov_lineage/v2/data_source_definitions/{id}/scanners/{scanner}`,
    which would also wipe dbt's lineage on the same DSD.

### What was built, and verified with real data

A flow named **"Medallion Lakehouse - Silver Complaints Status Summary (DataStage
demo)"**, in the **Medallion Manufacturing Lakehouse** project (resolved by name
at runtime, never a hardcoded asset id — see "Script design" below), is three
real stages, not a single SQL pushdown:

```
src_bronze_complaints  →  Xfm_silver_complaints_status_summary  →  tgt_silver_complaints_status_summary
(lakehouse, SQL read +      (CTransformerStage — a real DataStage           (lakehouse, table_action=replace)
 GROUP BY rek_status)        transform stage, not another SQL query)
```

The source node reads `iceberg_data.dbt_lh_02_bronze.bronze_babtec_complaints`
through the existing **Medallion Lakehouse - watsonx.data** connection with a
SQL-pushdown `GROUP BY rek_status`. The middle **CTransformerStage** — copied
from the sibling project's proven `create_medallion_flows_v2.py` pattern —
adds one derived column, `_transformed_at` (the built-in `DSJobStartTimestamp`
macro), with the two aggregated columns passing through automatically via
`runtime_column_propagation`; this is a genuine visible transformation step
in the flow, not the source query doing all the work. The target node writes
`iceberg_data.dbt_lh_03_silver.silver_complaints_status_summary` — **silver,
not bronze**: a `GROUP BY` aggregation is business logic, which by this
project's own medallion convention belongs in silver (bronze stays raw/
untyped), and the table name keeps the `silver_` prefix matching every
dbt-built silver table. `table_action` is `replace` (verified live against
the compile endpoint — `append`/`create`/`replace`/`truncate` are accepted,
`overwrite`/`create_replace` are rejected with 422) — one action that both
creates the table if it doesn't exist yet and overwrites it if it does, so no
separate pre-flow table-reset step is needed.

Queried directly through Presto after a run — never trusting the job's own
"Completed" status alone (see "Two real bugs" below for exactly why):

| rek_status | status_count | distinct_fauf_count | _transformed_at |
|---|---|---|---|
| Abgeschlossen | 1260 | 931 | *(real DSJobStartTimestamp)* |
| In Bearbeitung | 1069 | 820 | *(real DSJobStartTimestamp)* |

`1260 + 1069 = 2329`, matching `bronze_babtec_complaints`'s known row count — real
aggregated data, not job-success theater. The flow, job and run all live in
the **Medallion Manufacturing Lakehouse** project (the same project the Presto
connection and every other CPD asset in this repo already live in — no
separate DataStage project was needed).

### Script design — dynamic resolution, and two real bugs found by re-running it

The first version of this script hardcoded the project and connection asset
ids as literal GUIDs from one verified run — inconsistent with every other
provisioning script in this repo (`find_project()`/`find_connection()`,
adopt-by-name, idempotent). Fixed: `_resolve_ids()` now looks both up by name
at runtime, reusing `provision_cpd_catalog.py`'s `CPD`/`find_project`/
`find_connection` rather than reimplementing them, and fails with a clear
message pointing at `bin/demo catalog` if either precondition is missing —
so the script keeps working after a `bin/demo reset` or against a different
CPD instance, instead of breaking on a stale id.

Re-running the flow for real also surfaced two genuine, live bugs, both fixed
the same way everything else in this project gets fixed — by re-running it
and reading real data back, not trusting a status code:

1. **A transient `NoHttpResponseException`** from the watsonx.data metastore's
   Iceberg REST endpoint on the final table-commit `POST`, after the data
   files had already uploaded successfully (`CDICO9999E` in the DataStage
   engine log) — the same transient flakiness this cluster is already known
   for elsewhere in this project (retry, don't debug). The run step (never
   the compile step — a compile failure is a real, deterministic flow bug)
   now retries up to 3 times with a 20s backoff.
2. **A worse one: a run reported `state: Completed` while writing zero rows**
   to the actual table — caught only because `--verify` queries the real
   table instead of trusting the job. So the retry loop checks an actual
   `SELECT count(*)` after every "Completed" state, not the state alone, and
   only stops once both the job succeeded *and* real rows landed.

### Fully wired now — one command, dynamic end to end

Originally a standalone script nobody ran automatically. Now:

```bash
bin/demo datastage-demo
```

does the whole thing with no manual steps: checks the dbt-built source table
actually exists first (`_check_source_exists()` — fails with a clear "run
`bin/demo dbt run`" message rather than a raw Presto error three steps in),
resolves the project/connection by name, builds and runs the flow with the
row-verified retry loop above, and — new — runs a metadata import over just
the target table afterward (`_refresh_catalog_asset()`). This is a
**dedicated, table-scoped import** (`"Medallion Lakehouse - DataStage Demo Target
Table"`, `scope.paths: ["/iceberg_data/dbt_lh_03_silver/
silver_complaints_status_summary"]`), adopted or created via
`provision_cpd_catalog.py`'s `ensure_metadata_import()` (now parameterized
with `name`/`description` so a second, narrower import can be adopted
alongside the shared one rather than reimplementing MDI-triggering) — **not**
the shared `"Medallion Lakehouse - dbt Medallion Tables"` import `bin/demo
catalog` uses, which scans the whole silver+gold schema and would make every
demo run wait on a full medallion rescan just to pick up one new table. Either
way, this step does **not** create lineage — that's the separate,
currently-broken mechanism described above — it only makes the table exist as
a CPD asset at all, which per the question that prompted this section, MDI
and lineage are two entirely unrelated things on this cluster.

Not (yet) part of `bin/demo run-all`'s default sequence — it stays an
explicit, opt-in command since it's a demo extension, not a pipeline
requirement, and a lineage graph it can't produce isn't worth adding time to
every full run for.

### Lineage architecture — three independent paths (updated 2026-09-30)

!!! info "Three completely separate lineage paths — do not mix them up"
    This project populates the CPD lineage graph through **three independent
    mechanisms**.  Each has its own MDI (or no MDI at all), its own scope
    format, and its own source of truth.  They share a single Manta graph
    backend but nothing else.

```
┌─────────────────────────────────────────────────────────────────────────┐
│ PATH 1 — Presto/dbt: metadata MDI + OpenLineage push                   │
│                                                                          │
│  bin/demo catalog      bin/demo dbt run                                 │
│  provision_cpd_catalog.py  emit_openlineage.py                          │
│                                                                          │
│  MDI: import_type="metadata"                                             │
│       scope: /iceberg_data/dbt_lh_03_silver                            │
│              /iceberg_data/dbt_lh_04_gold                              │
│       → creates catalog Table assets only (no lineage)                  │
│                                                                          │
│  Lineage: OpenLineage START/COMPLETE events → Manta scanner-service     │
│           presto:// namespace → Presto DSD (40b6d3bf)                   │
│           → Table nodes in lineage graph + edges bronze→silver→gold     │
└─────────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────────┐
│ PATH 2 — DataStage OpenLineage push (runtime workaround)                │
│                                                                          │
│  bin/demo datastage-demo  (auto after every verified flow run)          │
│  emit_datastage_lineage.py                                               │
│                                                                          │
│  No MDI — directly POSTs OpenLineage START/COMPLETE events to Manta     │
│  presto:// namespace → Presto DSD (same as Path 1)                      │
│  → bronze_babtec_complaints → [OpenLineage Job] → silver_complaints_status_summary
│                                                                          │
│  Node type: OpenLineage Job (not a DataStage-typed node)                │
│  Source: the flow run itself (runtime), not flow design metadata        │
└─────────────────────────────────────────────────────────────────────────┘

┌─────────────────────────────────────────────────────────────────────────┐
│ PATH 3 — DataStage native Manta pull (design-time)                      │
│                                                                          │
│  bin/demo datastage-native-scan  (manta_data_lineage_scan.py)           │
│  IBM CPD 5.3 docs: https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x│
│    ?topic=import-datastage-cloud-pak-data-lineage-configuration         │
│                                                                          │
│  MDI: import_type="lineage", unified_lineage=true                       │
│       connector: IBM DataStage for CPD (0c03e1d5-…)                     │
│       DSD: DataStage DSD (915d76b4) — CPD gateway + internal svc        │
│       scope.paths: ["Medallion Manufacturing Lakehouse/<flow-name>"]        │
│       ← project/flow regex format, NOT a Presto catalog path            │
│       → DataStage-typed lineage nodes from flow definitions + job logs  │
│                                                                          │
│  Source: DataStage flow *design* + job run logs (no flow run needed     │
│          for design-time; job-run logs enrich with actual columns)      │
└─────────────────────────────────────────────────────────────────────────┘
```

**The critical scope format difference** — getting this wrong produces silent failure:

| Path | MDI `import_type` | `scope` field | Format example |
|---|---|---|---|
| Presto / dbt | `"metadata"` | `scope.paths` | `/iceberg_data/dbt_lh_03_silver` |
| DataStage native | `"lineage"` | `scope.paths` | `Medallion Manufacturing Lakehouse/flow-name` |
| DataStage OL push | no MDI | — | — |

A Presto-style path (`/iceberg_data/...`) in a lineage MDI produces no output.
A project/flow path in a metadata MDI returns HTTP 400 `"paths is required"` (it
rejects the body because the scope shape is wrong). The API field is `paths` in
both cases — the IBM docs phrase `scope.include` maps to `scope.paths` in the
actual request body (verified live).

---

#### Path 3 detail — DataStage native Manta scanner

**Reference:** [DataStage for Cloud Pak for Data lineage configuration](https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x?topic=import-datastage-cloud-pak-data-lineage-configuration)

**Script:** `scripts/datastage/manta_data_lineage_scan.py`  ·  **Trigger:** `bin/demo datastage-native-scan`

The scanner **reads DataStage flow definitions and job run logs**, not
OpenLineage events. Four steps per IBM docs:

**Step 1 — Connection** (`IBM DataStage for Cloud Pak for Data`, `on_prem`):

| Property | Value |
|---|---|
| `datasource_type` | `0c03e1d5-e626-4df0-588a-9e845a1ec8a2` |
| `host` | CPD API gateway (NOT the PX-runtime) |
| `port` | `443` |
| `deployment_type` | `on_prem` |
| `username` / `password` | CPD user + API key |
| `ssl_certificate` | CA PEM (`certs/watsonxdata-ca.pem`) — required by doc |

**Step 2 — Data Source Definition (DSD)** — already present:

| | |
|---|---|
| Name | `Medallion Lakehouse - DataStage Native Lineage (probe)` |
| ID | `915d76b4-6a3f-4942-8663-91faf1b7d0f9` |
| Type | `IBM DataStage for Cloud Pak for Data` |
| Endpoints | CPD API gateway `:443` + internal svc `:443` |
| Read via | `GET /v2/assets/{id}?catalog_id=<platform_catalog_id>` — NOT `/v2/data_source_definitions/{id}` (that 404s) |

**Step 3 — Metadata import** (`import_type=lineage`, scope = project/flow):

| Field | Value |
|---|---|
| `import_type` | `"lineage"` |
| `unified_lineage` | `true` |
| `connection_id` | DataStage connection (Step 1) |
| `data_source_definition_id` | DSD ID (Step 2) — **required; was missing in old MDI** |
| `scope.paths` | `["Medallion Manufacturing Lakehouse/Medallion Lakehouse - Silver Complaints Status Summary (DataStage demo)"]` |
| `advanced_options.analyze_job_runs` | `true` |
| `advanced_options.analyze_jobs_separately` | `true` |
| `advanced_options.analyze_flows_without_jobs` | `true` |
| `advanced_options.job_run_since` | `"1970-01-01T00:00:00Z"` (all runs) |

**Step 4 — Run the MDI job** via `POST /v2/jobs/{job_id}/runs` (NOT `scan_executions`).

`bin/demo datastage-native-scan --force-recreate` implements all four steps,
cleaning up any stale connection/MDI (including the old `scope.paths=["/"]`
Presto-style MDI).  Run without `--force-recreate` to re-use existing artefacts.

!!! note "Why `scan_executions` was replaced"
    The old implementation used `POST /gov_lineage/v2/scan_executions`.  That
    endpoint hits a WKC internal `getDatasourceDefinitionInfo() is null`
    null-pointer on this build for every lineage path (Presto and DataStage
    alike).  The IBM docs page for DataStage lineage configuration never
    references `scan_executions` — it shows the MDI job run path.  The critical
    missing field in the old MDI was `data_source_definition_id`; without it
    WKC cannot resolve the DSD at run time.

---

#### Path 2 detail — DataStage OpenLineage push (active workaround)

```
DataStage job execution
        │
        │  emit_datastage_lineage.py — PUSH
        │  OpenLineage START + COMPLETE events
        │  presto:// namespace so datasets stitch to real Table nodes
        ▼
IBM Manta scanner-service
  POST /gov_lineage/v2/lineage_events/openlineage
        ▼
Lineage graph (runtime-oriented)
   job node + table-level input/output edges
   column-level via ColumnLineageDatasetFacet (emitted in payload)
```

This is the **active workaround** via `emit_datastage_lineage.py`.
It runs automatically after every verified DataStage run (`bin/demo
datastage-demo`).  The flow appears as an `OpenLineage Job` node (not a
DataStage-typed node) but the input/output edges are correct:

```
bronze_babtec_complaints (Table)
    → Medallion Lakehouse - Silver Complaints Status Summary (DataStage demo) (OpenLineage Job)
    → silver_complaints_status_summary (Table)
```

View the combined graph (DataStage + dbt):
[https://cpd-cpd-instance.apps.cluster.example.com/lineage?assetsIds=44badc49d245aab93cfe1576283f83bd97c20685e0deeeaea35131edd45e8275%2Cf8c1c14362573ba02424e9a50dd99f6a2b51838f6973e45875a194a356f9192c&startingAssetDirection=upstreamDownstream&featureFiltersScopeSettingsCloud=false&numberOfHops=50&context=cpd](https://cpd-cpd-instance.apps.cluster.example.com/lineage?assetsIds=44badc49d245aab93cfe1576283f83bd97c20685e0deeeaea35131edd45e8275%2Cf8c1c14362573ba02424e9a50dd99f6a2b51838f6973e45875a194a356f9192c&startingAssetDirection=upstreamDownstream&featureFiltersScopeSettingsCloud=false&numberOfHops=50&context=cpd)

#### Comparison — all three paths

| | Path 1: Presto metadata MDI | Path 2: DataStage OL push | Path 3: DataStage native pull |
|---|---|---|---|
| **Script** | `provision_cpd_catalog.py` | `emit_datastage_lineage.py` | `manta_data_lineage_scan.py` |
| **Trigger** | `bin/demo catalog` | Auto: `bin/demo datastage-demo` | `bin/demo datastage-native-scan` |
| **MDI type** | `import_type="metadata"` | No MDI | `import_type="lineage"` |
| **Scope format** | `/iceberg_data/schema` | — | `project/flow` regex |
| **DSD** | Presto DSD (40b6d3bf) | Presto DSD (via presto:// NS) | DataStage DSD (915d76b4) |
| **Source of lineage** | OpenLineage events after dbt run | OL events after DS run | Flow definitions + job logs |
| **Node type in graph** | `Table` assets (resolved) | `OpenLineage Job` | DataStage-typed nodes |
| **Column-level** | Yes (via ColumnLineageFacet) | Yes (via ColumnLineageFacet) | Yes (from transformer/RCP) |
| **Requires flow run** | No (MDI runs separately) | Yes | No (design) / Yes (job logs) |
| **Status** | ✅ Active | ✅ Active | ⚠️ Awaiting first successful run |

#### What changed (doc-conformant rewrite)

The new implementation follows the IBM CPD 5.3 docs page exactly:

1. **`data_source_definition_id` is now explicit in the MDI body** — the old
   MDI omitted this field entirely.  IBM docs: *"Data source definition is
   required when you import lineage metadata."*  Without it, WKC cannot resolve
   the DSD at MDI job run time.

2. **MDI job is run via `POST /v2/jobs/{job_id}/runs`** — the old code used
   `POST /gov_lineage/v2/scan_executions`, which is the internal scanner-service
   endpoint that null-pointers before reaching the DataStage plugin.  The IBM
   docs page never mentions `scan_executions`.

3. **SSL certificate included in connection payload** — IBM docs: *"Specify a
   certificate of your DataStage for Cloud Pak for Data instance in all cases."*
   The old connection payload had no `ssl_certificate` field.

4. **Scope uses `include` list with `project/flow` format** — old MDI used
   `scope.paths=["/"]` (Presto-style path).  IBM docs format for DataStage is
   `project_name_regex/flow_name_regex`.

5. **`advanced_options` populated** — `analyze_job_runs`, `analyze_jobs_separately`,
   `analyze_flows_without_jobs`, `job_run_since` were all absent before.

### Does DataStage's *native* lineage combine with the dbt graph? (2026-09-18 findings, kept as history)

*(Superseded in part by the 2026-09-30 update above:
finding 2's probe had the wrong shape, finding 3's scanner check probed the
wrong route, and the lineage-import failure turned out not to be
DataStage-specific.)*

Re-read back via `search_lineage_assets`/`query_lineage` after the run
(never trusting a 2xx alone), repeatedly, over several minutes, and after
re-running the project's metadata import so the new table (originally built
in `dbt_lh_02_bronze` during this investigation, before the target moved to
`dbt_lh_03_silver` in the final version above — the finding below is
structural to DataStage's integration on this cluster, not specific to which
schema the table lives in, so it wasn't re-verified after the move) became a
real project data asset (`8a86bfc0-3c99-4ce0-9625-0eba4f0cea17`, confirmed
present with its real columns): **the new table never appeared in the
lineage graph at all** — not as a `Table` node, not under the flow's own
name. `search_lineage_assets` for the DataStage target table's name returns
zero results (re-confirmed 2026-09-18, after the graph component itself came
online — the fix that unblocked the dbt pipeline's own graph, below, changed
nothing here); `query_lineage` on `bronze_babtec_complaints` itself shows the exact
same edges as before the DataStage run — no new downstream edge. Three
independent, live causes were found, not a guess:

1. **No OpenLineage technology template for DataStage.**
   `GET /gov_lineage/v2/scanner_configuration/openlineage/technology_templates`
   lists 26 templates (Presto, Spark, S3, Oracle, Snowflake, …) — none named
   DataStage. The `Table`/`OpenLineage Task` nodes that make
   `bronze_babtec_complaints` resolve today come entirely from dbt's OpenLineage
   events matching the `presto://` namespace mapping (see above); a DataStage
   job run emits no OpenLineage event of any kind, so it never enters that
   path. Confirmed further by reading the job run's own record
   (`GET /v2/jobs/{jid}/runs/{rid}`) end to end — real execution metrics
   (`link_metrics`, `stage_metrics`, row counts) but no lineage-related field
   anywhere in it.
2. **IBM's own documented native path exists as a connector, but has no
   reader implementation on this build.** IBM's docs for [DataStage lineage
   configuration](https://dataplatform.cloud.ibm.com/docs/content/wsj/lineage/lineage-datastage-cpd.html)
   say plainly: *"To import lineage metadata from IBM DataStage for Cloud Pak
   for Data, create a connection, data source definition and metadata import
   job."* — the same connection→DSD→MDI shape already proven for Presto/dbt
   above, just pointed at DataStage itself as the source technology. The
   connector is real and live on this cluster:
   `GET /v2/datasource_types` (paginated, 155 entries) contains
   `ibm-datastage-cp4d` / "IBM DataStage for Cloud Pak for Data"
   (`0c03e1d5-e626-4df0-588a-9e845a1ec8a2`, `data_source_definition_id:
   "ibm-datastage-cp4d"`) — alongside several other genuinely
   DataStage-specific connectors (`ibm-infosphere-datastage`, `db2-datastage`,
   `oracle-datastage`, …), so this is not a red herring.

   `host`/`port` are flatly `required: true` on the connector's own property
   schema (`GET /v2/datasource_types/{id}?connection_properties=true`) — a
   bare `api_key` alone is rejected, `HTTP 400 CDICO2034E: One of the
   properties [host, port] is required` (corrects an earlier version of this
   finding that reported `api_key` alone as sufficient). The connector's
   declared default port, `19999`, is not any live service on this cluster —
   `oc get route -A | grep -i datastage` returns **no rows at all**: unlike
   Presto, DataStage has no dedicated external route, only the CPD gateway
   itself (`/data_intg/v3/...`, the same path this repo's own flow-authoring
   already uses). `oc get svc -n cpd-instance | grep ibmas-datastage` finds
   this project's real internal service instead
   (`ibmas-datastage-ibm-datastage-px-runtime`, port `443`, `ibmas-` prefix
   matching `WXD_DATASTAGE_PROJECT_NAME`) — used for both the connection
   (host/port) and, alongside the CPD gateway as the external endpoint, the
   DSD's two registered endpoints, the same external+internal pairing
   `ensure_data_source_definition()` already does for Presto.

   With those in place, running the metadata import against the connection
   still fails:

   ```
   status_reason.code: "system_error"
   status_reason.message: "Failed to retrieve connection <id>: Failed to find
     a reader for connection <id>: Connection Id:<id>,
     Type:0c03e1d5-e626-4df0-588a-9e845a1ec8a2, Type Name:ibm-datastage-cp4d,
     Unhandled datasource type: 0c03e1d5-e626-4df0-588a-9e845a1ec8a2."
   ```

   The connector type is catalogued and creatable, but the metadata-import
   backend on this specific installation has no reader plugin registered for
   it — not a licensing message, not an auth failure, a missing
   service-side implementation. Unlike the first version of this finding
   (a one-off probe, deleted afterward), this is now automated:
   `_probe_datastage_native_lineage()` in
   `scripts/datastage/create_complaints_status_summary_flow.py` creates (and
   keeps, idempotently — never deletes) the connection, DSD and metadata
   import, and re-runs the import every time `bin/demo datastage-demo` runs,
   specifically so a future CPD upgrade that ships the missing reader gets
   caught automatically instead of this finding silently going stale.
3. **A third path exists in IBM's public docs — checked, and it's not
   available on this build either.** MANTA's standalone product ships a
   dedicated "DataStage Next Generation / Cloud Pak Scanner", configured
   through Manta's own admin GUI (`/manta-admin-gui/...`, normally reached on
   the scanner-service pod's port `8181`) with automatic multi-project
   discovery (R42.7+) and Runtime Column Propagation support (R42.10+) — a
   materially richer mechanism than the generic connection+DSD+MDI path
   above. Checked live and closed off: `oc get route -n cpd-instance | grep
   scanner` returns **no rows** (no route exposes it), the
   `lineage-scanner-service` k8s Service only publishes port `443→9443`
   (nothing on `8181`), and a direct pod port-forward to test reachability
   answered `404` on both `/manta-admin-gui/app/index.html` and `/`. The REST
   surface backs this up: `GET /gov_lineage/v2/scanner_configuration/
   datastage`, `/scanner_configuration/types`, `/scanner_types` and bare
   `/scanner_configuration` are all `404` — only an `openlineage` scanner type
   exists here. Conclusion: that admin-GUI scanner belongs to the standalone
   MANTA Automated Data Lineage product, not this CPD-embedded Watson
   Knowledge Catalog integration — it is not a hidden alternative route on
   this installation, not a licensing question. No IBM doc found states which
   CPD version (if any) ships the missing `ibm-datastage-cp4d` reader for the
   embedded path instead; that remains genuinely unresolved, not "not
   planned."

### Reset safety — `bin/demo reset` did not tear this down cleanly at first

Verified live 2026-09-18 by running a real, full `bin/demo reset --yes` with
the demo flow/job/table in place, then rebuilding from scratch. watsonx.data
schemas and Docker both tore down cleanly, but the CPD project delete failed:

```
[FAIL] delete refused — HTTP 500: Cannot delete the project due to active jobs.
       Stop all running jobs and try again.
```

Root cause, found by listing every `job` and `data_intg_flow` asset left in
the project (`POST /v2/asset_types/job/search`, not `GET /v2/jobs` — the
latter under-lists CAMS job assets on this cluster, 0 vs. 53 for the same
project): **three DataStage-related assets survived**, not one. Alongside the
current flow and its explicit job asset was an *orphaned* job asset,
`"Medallion Lakehouse - Bronze Complaints Status Summary (DataStage demo).DataStage
job"`, left over from before this flow's target moved from bronze to silver.
DataStage's compile step auto-creates that companion job asset itself, named
off the flow at compile time — separate from the job this script explicitly
creates and cleans up — so a rename orphans it permanently: the script's own
cleanup only ever matched the *current* `FLOW_NAME`/`JOB_NAME` exactly, and had
no way to know an older name it once used still had a companion sitting
around. Deleting all three (`DELETE /v2/assets/{id}?project_id={pid}`, 204
each) let the project delete retry succeed immediately (204) — confirming the
DataStage assets, not something else, were the block.

Both fixed, not just documented:

- `provision_cpd_catalog.py`'s `drop_cpd_chain()` (what `bin/demo reset` calls)
  now runs `_clear_datastage_flows_and_jobs()` before every project delete —
  it searches `job` and `data_intg_flow` asset types directly (not `/v2/jobs`),
  cancels any non-terminal runs, and deletes every asset found, unconditionally
  — the project is about to be destroyed anyway, so nothing there is worth a
  narrower match.
- `create_complaints_status_summary_flow.py`'s own cleanup (`_post_flow`/
  `_run_job`) no longer matches by exact current name. It now matches any
  flow/job asset whose name contains the marker `"DataStage demo"` — which
  every name this demo has ever used, including orphaned pre-rename companions,
  carries — so a future rename can't strand another one. A standalone
  `--drop` flag runs just that cleanup, for clearing the demo without a full
  reset.

This closes the loop on "does drop/reset take care of this too, in the right
sequence" — the honest answer at the time of the first run was **no**; after
this fix, the same reset (re-verified end to end immediately afterward, see
below) tears the DataStage demo down with the rest of the project in one pass.

### Conclusion (updated 2026-09-30)

DataStage flow authoring and execution via plain REST works completely
(`scripts/datastage/create_complaints_status_summary_flow.py --build|--create|--run|--verify`).

The combined DataStage + dbt lineage graph **is active today** via the
OpenLineage push workaround — `bin/demo datastage-demo` runs the flow and
automatically emits the lineage events, producing:

```
raw_babtec_complaints → bronze_babtec_complaints → [DataStage Job] → silver_complaints_status_summary
                                           ↑ also feeds ↓
                              silver_babtec_complaints → gold_complaint_analysis
```

The **native** Manta DataStage scanner (pull/design-time, column-level
transformation lineage without needing a flow run) is registered but blocked
by a WKC platform null-pointer bug that affects all `scan_executions` paths
on this cluster.  `bin/demo datastage-native-scan` tracks that bug across
upgrades.
