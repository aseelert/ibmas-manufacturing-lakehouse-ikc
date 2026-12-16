# Lineage Scripts

OpenLineage event emission for dbt models and OpenMetadata table seeding from dbt artifacts.

## Scripts

| Script | Purpose | Usage |
|--------|---------|-------|
| `emit_openlineage.py` | Emit OpenLineage events from dbt run artifacts to Marquez or IBM Manta | Automatic (post-run hook); manual: `python3 scripts/lineage/emit_openlineage.py` |
| `seed_om_all.py` | Discover which dbt / Spark / Kafka schemas exist in Presto and seed OpenMetadata for those: descriptions, lineage (+ Kafka topics), profiles, sample data, data quality tests + results, domains | `.venv/bin/python scripts/lineage/seed_om_all.py [--only descriptions,lineage,profile,sample,quality,domains]` (also Pass 5 of `bin/demo om-ingest`) |
| `om_extras.py` | Second half of the OpenMetadata seeding: column lineage, pipelines, extra data quality tests + suites, metadata (called by `seed_om_all.py`) | `seed_om_all.py --only columns,pipelines,quality,metadata` |
| `seed_om_glossary.py` | Mirror the IKC glossary (100 terms, relations) into OpenMetadata; `--columns` applies the IKC column term assignments | `.venv/bin/python scripts/lineage/seed_om_glossary.py --columns` |
| `seed_openmetadata.py` | Create table + column entities in OpenMetadata from dbt catalog.json | `python3 scripts/lineage/seed_openmetadata.py` (superseded by `bin/demo om-ingest`) |

---

## emit_openlineage.py

Posts OpenLineage events from dbt run artifacts to either **Marquez** (local Docker /
OCP) or **IBM Manta Data Lineage** (CPD scanner-service), depending on which URL is set
in `.env`.

### Why This Script Exists

`openlineage-dbt` up to and including 1.53.0 does not recognise the `watsonx_presto` dbt
adapter type (IBM's `dbt-watsonx-presto`): the Adapter enum in openlineage-common is a closed
list matched exactly against the dbt profile's `type:`. We fixed that upstream — `presto` in
[#4969](https://github.com/OpenLineage/OpenLineage/pull/4969) and `watsonx_presto` in
[#4978](https://github.com/OpenLineage/OpenLineage/pull/4978), both merged into OpenLineage
`main` and not yet released. With them the library emits the dataset namespace
`presto://<host>:<port>` itself, the same for **Marquez and Manta** (both verified — see
[the write-up](https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc/blob/main/docs/governance/lineage-options.md#contributing-the-gap-upstream-openlineage-dbt-now-supports-presto-natively)).

Until a release ships them, this script keeps working on a library that lacks them. **The
fallback patch** (applied only when the library does not support `watsonx_presto` itself):

1. Extends the Adapter enum at runtime to add `WATSONX_PRESTO`
2. Wraps `DbtArtifactProcessor.extract_adapter_type` with a `TRINO` fallback (defensive — it
   does not fire in practice once the enum member exists; the adapter type stays `WATSONX_PRESTO`)
3. Patches `DbtArtifactProcessor.extract_namespace` to return the namespace URI, chosen by
   whether `OPENLINEAGE_MANTA_URL` is set (the variable, **not** `--backend`):
   - set → `presto://<host>:<port>` — Manta's `namespace_mappings` table has a predefined
     `presto://` entry (Presto/Dataset template) but no `trino://` entry; the wrong prefix
     produces a 201 with no technology association
   - unset (Marquez-only setups) → `trino://<host>:<port>`

**Skipped automatically when the library already supports it.** Before patching, the
script asks the installed library whether it resolves `watsonx_presto` to a `presto://`
namespace on its own (`_library_resolves_watsonx_presto` — a behavioural check, not a
version compare). A build containing
[OpenLineage PR #4978](https://github.com/OpenLineage/OpenLineage/pull/4978) (merged
2026-09-21 as `843a4302`, **not yet on PyPI** — the latest release is 1.53.0) does; then
none of the three steps above run, the log says
`openlineage-common resolves watsonx_presto natively — runtime patch skipped`, and the
namespace is `presto://` for every backend (Marquez included). Any other build — PyPI
1.53.0, or upstream main with only #4969 (which knows `presto` but not `watsonx_presto`) —
gets the patch exactly as described above.

To run on it before 1.54.0 ships, install from upstream main pinned to the merge commit.
Use plain `pip` with `--no-deps`: nothing else in the venv moves, and no Rust build is
triggered (`uv pip install` *without* `--no-deps` honours OpenLineage's
`tool.uv.sources` and compiles `openlineage-sql` from source, which needs a Rust
toolchain; `pip` takes its 1.53.0 wheel from PyPI, which works):

```bash
U="git+https://github.com/OpenLineage/OpenLineage.git@843a4302728924f953e5a3baec6e83d34dce1f24"
.venv/bin/pip install --no-deps --force-reinstall \
  "openlineage-python @ $U#subdirectory=client/python" \
  "openlineage-integration-common @ $U#subdirectory=integration/common" \
  "openlineage-dbt @ $U#subdirectory=integration/dbt"
```

Roll back with `pip install --no-deps --force-reinstall openlineage-python==1.53.0
openlineage-integration-common==1.53.0 openlineage-dbt==1.53.0`.
`requirements.txt` deliberately stays on the PyPI range: an unreleased git commit is not a
dependency to bake into a fresh `bin/demo setup` (a fresh venv gets 1.53.0 and the
wrapper's patch, which still works). When `openlineage-dbt` 1.54.0 reaches PyPI, raise the
floor to `>=1.54.0,<2.0`; the block above is then unnecessary.

### Backend Selection

`emit_openlineage.py` has three modes, controlled by `--backend`:

| `--backend` | Behaviour |
|-------------|-----------|
| `auto` *(default)* | Both Manta **and** Marquez are tried independently — each only runs when its URL is set **and** the probe returns HTTP 200 |
| `manta` | Manta only (requires `OPENLINEAGE_MANTA_URL`) |
| `marquez` | Marquez only (requires `OPENLINEAGE_URL`) |

| URL variable | Backend | Namespace prefix |
|-----------|---------|-----------------|
| `OPENLINEAGE_MANTA_URL` set | IBM Manta Data Lineage (CPD) | `presto://` |
| `OPENLINEAGE_URL` set | Marquez (local Docker or OCP route) | `presto://` with native library support; the fallback patch emits `trino://` when `OPENLINEAGE_MANTA_URL` is unset |
| Neither set | skipped entirely | — |

Both can be active simultaneously in `auto` mode — a Manta outage does not block
Marquez emission, and vice versa.

### When It Runs

Automatically after every successful `bin/demo dbt run` or `bin/demo dbt build`.
Triggered by Hook 1 in `scripts/setup/dbt_env.sh`, which calls the script once with
`--backend auto`. The script checks each configured backend itself, using the repo's
one TLS trust store (`scripts/lib/tls.py`):

| Backend | Checks before sending | Not sent when |
|---|---|---|
| Manta | scanner-service answers · `GET /v2/catalogs` accepts the ZenApiKey · the Presto DSD (`WXD_CPD_DSD`) exists | no TLS trust anchor (unless `WXD_SSL_VERIFY=false`), unreachable, credential rejected, **DSD missing** (skipped, not failed) |
| Marquez | `/api/v1/namespaces` answers | unreachable (skipped — the local stack is optional) |

**Outcome is visible.** `consume_local_artifacts` swallows every per-event error and
returns 0, so the script counts the library's own log lines instead. It prints one
`lineage: manta=ok(26 events) marquez=skipped` line and records each backend in
`.state/lineage.json` (`outcome`, `reason`, `events_ok`, `events_failed`, `url`, `ts`;
the DataStage emitter adds backend `datastage`).

| Exit | Meaning |
|---|---|
| 0 | every configured backend that was tried received the events |
| 1 | `run_results.json` or `openlineage-dbt` missing |
| 2 | a backend did not get the events (rejected, credential, unreachable Manta, no TLS trust) |
| 3 | nothing failed, but Manta was skipped: the Presto DSD does not exist yet |

Lineage stays non-fatal for `bin/demo dbt` (a loud WARNING) unless `LINEAGE_STRICT=1`.

**Order on a fresh cluster.** The Presto DSD is created by the catalog stage, which runs
after dbt; events sent before it exists land as nodes without a technology association.
So the first dbt run skips Manta (exit 3) and prints the re-emit command:
`bin/demo catalog --dsd-only`, then
`.venv/bin/python scripts/lineage/emit_openlineage.py --project-dir 01-dbt --target-path target --backend manta`.
`--no-dsd-check` sends anyway.
`bin/demo run-all` automates this: with Manta configured and no `WXD_DSD_ID` in `.env` it runs
`catalog --dsd-only` before the dbt stage, and after the catalog stage it re-sends the dbt events to Manta
when dbt ran in that run or `.state/lineage.json` shows the last Manta outcome was not ok (never fails the
stage).

### Quick Start

**Option A — Marquez (local Docker):**

```bash
# Set in .env
OPENLINEAGE_URL=http://localhost:5020
OPENLINEAGE_NAMESPACE=dbt_lh

# Start Marquez, run dbt — lineage emits automatically
bin/demo docker up
bin/demo dbt run

# View lineage in Marquez UI
open http://localhost:3002
```

**Option B — IBM Manta Data Lineage (CPD):**

```bash
# Set in .env — one extra line, that's it
OPENLINEAGE_MANTA_URL=https://cpd-cpd-instance.apps.cluster.example.com

# WXD_API_KEY and WXD_CPD_USERNAME are already in .env from the Presto connection setup.
# No other change needed.

bin/demo dbt run
# → lineage emitted to CPD scanner-service POST /gov_lineage/v2/lineage_events/openlineage
```

### Where Lineage Lands

- **Marquez**: Local Docker at `http://localhost:5020` (API), `http://localhost:3002` (UI),
  or OCP route at `https://marquez-api.apps.cluster.example.com`
- **IBM Manta (CPD)**: Scanner-service at the main CPD route.
  Endpoint: `POST /gov_lineage/v2/lineage_events/openlineage` → HTTP 201 on success.
  Visible in CPD UI when the Manta graph-service component is also running.
- **Namespace**: `dbt_lh` (configurable via `OPENLINEAGE_NAMESPACE`)
- **Job count**: 13 jobs (12 dbt models + 1 parent run)
- **Spark lineage**: Separate path — see `scripts/spark/README.md`.
  Spark jobs call `_inject_openlineage_conf()` in `submit_job.py`, which also picks up
  `OPENLINEAGE_MANTA_URL` and switches to Manta auth + `watsonx.data-spark://` namespace.

### Environment Variables

| Variable | Purpose | Default |
|----------|---------|---------|
| `OPENLINEAGE_MANTA_URL` | Manta CPD base URL — enables Manta backend | *(unset)* |
| `OPENLINEAGE_MANTA_ENDPOINT` | Manta ingest path override | `/gov_lineage/v2/lineage_events/openlineage` |
| `OPENLINEAGE_URL` | Marquez API endpoint (used when MANTA_URL unset) | `http://localhost:5020` |
| `OPENLINEAGE_NAMESPACE` | Namespace shown in backend UI | `dbt_lh` |
| `WXD_CPD_USERNAME` | CPD username for ZenApiKey (Manta only) | `cpadmin` |
| `WXD_API_KEY` | CPD API key for ZenApiKey derivation (Manta only) | *(from .env)* |
| `WXD_SSL_VERIFY` | CA bundle path or `false` (Manta SSL) | *(from .env)* |
| `DBT_TARGET_PATH` | Path to dbt artifacts directory | `target/` (repo root) |
| `DBT_PROFILES_DIR` | Path to dbt profiles directory | `01-dbt/profiles` |

### Options

| Option | Meaning |
|--------|---------|
| `--project-dir PATH` | Path to dbt project directory (default: `./`) |
| `--target-path PATH` | Path to dbt target directory (default: `DBT_TARGET_PATH` → repo-root `target/`) |
| `-t`, `--target NAME` | dbt target name (default: `dev`) |
| `--profile NAME` | dbt profile name (default: auto-detected from `dbt_project.yml`) |
| `--backend manta\|marquez\|auto` | which backend(s) to emit to (default: `auto`) |
| `--no-dsd-check` | send to Manta even when the Presto DSD does not exist yet |

### Manual Invocation

```bash
# After a dbt run, emit lineage manually (picks up OPENLINEAGE_MANTA_URL or OPENLINEAGE_URL from .env)
python3 scripts/lineage/emit_openlineage.py \
  --project-dir 01-dbt \
  --target-path target

# Override namespace for a one-off run
OPENLINEAGE_NAMESPACE=production \
  python3 scripts/lineage/emit_openlineage.py
```

### How Manta Auth Works

Manta's scanner-service requires a `ZenApiKey` in the `Authorization` header:

```
Authorization: ZenApiKey base64("cpadmin:<WXD_API_KEY>")
```

`resolve_manta_transport()` derives this automatically from `WXD_CPD_USERNAME` and
`WXD_API_KEY`.  The openlineage-python library's env-var fast-path ignores any
`verify=False` setting, so the function writes a temp YAML config file and sets
`OPENLINEAGE_CONFIG` to point at it — this is the only way to pass SSL config through
the public library interface.

### Prerequisites

- `.venv` created by `bin/demo setup`
- `openlineage-dbt>=1.18,<2.0` installed (in `requirements.txt`)
- `target/run_results.json` and `target/manifest.json` present (created by `dbt run`)
- **Marquez**: running locally (`bin/demo docker up`) or accessible at `OPENLINEAGE_URL`
- **Manta**: `OPENLINEAGE_MANTA_URL` set, `WXD_API_KEY` non-empty

### Error Handling

If `run_results.json` is not found:
```
run_results.json not found at <path>
  Fix options:
    1. Run dbt first:   bin/demo dbt run
    2. Pass explicit:   --target-path /absolute/path/to/target
    3. Set in .env:     DBT_TARGET_PATH=/absolute/path/to/target
```

Non-fatal OpenLineage emission failures are logged but do not block the dbt workflow.

---

## Spark OpenLineage (via submit_job.py)

Spark jobs submitted via `scripts/spark/submit_job.py` automatically inject OpenLineage
conf keys when a lineage URL is set. The same priority logic as above applies:

| Variable | Backend | Spark namespace |
|----------|---------|----------------|
| `OPENLINEAGE_MANTA_URL` set | Manta (CPD) | `watsonx.data-spark://<job_name>/<namespace>` |
| `OPENLINEAGE_SPARK_URL` or `OPENLINEAGE_URL` set | Marquez | `spark_lh` |

**Manta-specific Spark conf keys added automatically:**

```
spark.openlineage.transport.auth.type   = api_key
spark.openlineage.transport.auth.apiKey = ZenApiKey <base64(username:api_key)>
spark.openlineage.transport.disableSslVerification = true
```

The `disableSslVerification=true` key is supported by openlineage-spark JAR ≥1.13. The
CPD HTTPS route is reachable from executor pods via the OCP ingress VIP — no in-cluster
substitute is needed (unlike the Marquez path, which auto-substitutes to the ClusterIP svc).

---

## seed_openmetadata.py

Creates table and column entities in OpenMetadata from dbt's `catalog.json`, bypassing the
Presto connector's pyhive limitation.

### Why This Script Exists

OpenMetadata's Presto connector uses pyhive for `SHOW COLUMNS`, which triggers watsonx.data's
AMS token-refresh mechanism and fails with `AMS_CANNOT_GET_TOKEN: 65630` after the first query.
As a result, Pass 1 of the ingestion workflow (`metadata-ingestion.yaml`) creates table shells
with zero columns.

This script reads `catalog.json` instead — it already contains every model's database, schema,
table name, and all column names + types.

### When to Use It Directly

**Normal workflow: Use `bin/demo om-ingest` instead.** It runs all 4 ingestion passes in order.

Use `seed_openmetadata.py` directly only when:
- Debugging column ingestion issues
- Testing table seeding without a full ingestion cycle
- Working with a custom `catalog.json` file outside the standard workflow

### Options

| Option | Meaning |
|--------|---------|
| `--service NAME` | OpenMetadata DatabaseService name (default: `lakehouse-watsonxdata-presto`) |
| `--catalog-file PATH` | Path to dbt catalog.json (default: `target/catalog.json`) |

### Usage

```bash
# Preferred: full ingestion flow
bin/demo om-ingest

# Direct invocation for debugging
bin/demo dbt docs generate
python3 scripts/lineage/seed_openmetadata.py
python3 scripts/lineage/seed_openmetadata.py --service my-presto-service
```

### Environment Variables

| Variable | Purpose | Default |
|----------|---------|---------|
| `OM_BASE` | OpenMetadata URL | `http://localhost:8595` |
| `WXD_DBT_ARTIFACT_DIR` | Path to dbt artifacts directory | `target/` |

---

## Integration with bin/demo

| Command | Lineage Script | When It Runs |
|---------|----------------|--------------|
| `bin/demo dbt run` | `emit_openlineage.py` | After success (when MANTA_URL or OPENLINEAGE_URL is set) |
| `bin/demo dbt build` | `emit_openlineage.py` | After success (when MANTA_URL or OPENLINEAGE_URL is set) |
| `bin/demo om-ingest` | (supersedes `seed_openmetadata.py`) | Pass 2 of 4: dbt auto-ingest via OpenMetadata connector |

---

## Verifying the Result

**Marquez (local Docker):**
```bash
open http://localhost:3002
# Navigate to namespace: dbt_lh
# Expected: 13 jobs (12 models + 1 parent run)
# Check lineage: bronze_sap_production_orders → silver_sap_production_orders → gold_production_quality_kpi
```

**IBM Manta Data Lineage (CPD):**
```bash
# Probe the scanner-service directly
# NOTE: runId MUST be a valid UUID — Manta's worker (eu.profinit.manta) deserialises
#       it as java.util.UUID and rejects non-UUID strings with a 400/500 error.
ZENAPI=$(echo "cpadmin:${WXD_API_KEY}" | base64)
curl -sk -H "Authorization: ZenApiKey ${ZENAPI}" \
  https://cpd-cpd-instance.apps.cluster.example.com/gov_lineage/v2/lineage_events/openlineage \
  -X POST -H "Content-Type: application/json" \
  -d '{"eventType":"START","eventTime":"2025-01-01T00:00:00Z","run":{"runId":"00000000-0000-0000-0000-000000000001"},"job":{"namespace":"presto://localhost:443","name":"test"},"inputs":[],"outputs":[],"producer":"test"}' \
  -o /dev/null -w "%{http_code}"
# Expected: 201

# CPD UI (requires graph-service component):
open https://cpd-cpd-instance.apps.cluster.example.com/catalog
# → Platform Navigator → Data lineage (if graph-service is installed)
```

**Scanner-service Swagger UI** (full API docs):
```
https://cpd-cpd-instance.apps.cluster.example.com/gov_lineage/v2/scanner-service/api/docs/static/index.html
```

---

## Gotchas

- **Manta namespace prefix matters**: `trino://` has no predefined mapping in Manta's
  `namespace_mappings` table — events land but nodes have no technology template and won't
  resolve to IKC assets. The library now emits `presto://` itself for `presto` and
  `watsonx_presto`; the fallback patch switches to `presto://` when `OPENLINEAGE_MANTA_URL`
  is set.
- **Manta `runId` must be a UUID**: Manta's Java worker (`eu.profinit.manta`) strictly
  deserialises `runId` as `java.util.UUID`.  Strings like `"test-probe-001"` cause an
  `InvalidFormatException` and the event is silently dropped or rejected.  Always use a
  proper v4 UUID (e.g. `python3 -c "import uuid; print(uuid.uuid4())"`).
- **Manta SSL**: CPD uses a self-signed cert. The openlineage-python library's env-var
  fast-path ignores `verify=False`, so `resolve_manta_transport()` writes a temp YAML
  config file as a workaround. The Spark JAR uses
  `spark.openlineage.transport.disableSslVerification=true` instead.
- **Manta graph-service**: The scanner-service (ingest) and graph-service (query/UI,
  Neo4j-backed) are separate components. HTTP 201 from the ingest endpoint confirms the
  event was received, but it only surfaces in the CPD UI / resolves through
  `search_lineage_assets`/`get_lineage_graph` when the graph-service is also running and
  wired to the knowledge-graph store — see **Health check** below for what "wired"
  requires and how to verify it.
- **Marquez namespace isolation**: dbt lineage lives in `dbt_lh`, Spark lineage in
  `spark_lh`. They are separate namespaces.
- **Target path resolution**: `emit_openlineage.py` makes `--target-path` absolute before
  passing to the library — a relative path fails because `DbtLocalArtifactProcessor` joins
  it with `project_dir`.
- **Marquez + Spark executor reachability**: Marquez auto-substitutes the localhost/HTTPS
  route to the in-cluster ClusterIP svc for Spark. Manta does NOT — the HTTPS CPD route is
  reachable from inside the cluster and must be used as-is.

---

## Health check: is the knowledge-graph backend actually wired?

Two independent things both have to be true for an accepted event (HTTP 201) to
become a resolvable lineage graph. Check both before assuming a problem is a code
or DSD issue rather than cluster infrastructure.

**1. WKC is configured for the Neo4j backend, not FoundationDB.**

`spec.useFDB: true` makes the WKC operator expect `fdbcluster` +
`wdp-kg-ingestion-service` + `wkc-data-lineage-service` deployments that IBM Manta
Data Lineage (as opposed to MANTA Automated) never creates — WKC reconciles
`Completed` while those deployments never appear and Neo4j is never provisioned,
which looks identical to a healthy install until you check the graph. The correct
config is `useFDB: false` + `enableKnowledgeGraph: true`.
`scripts/ops/check-wkc-lineage-config.sh --check` verifies (and `--fix` corrects)
this on demand; run it unconditionally, it's idempotent.

**2. The `DataLineage` and `WKC` CRs are at the same version.**

A mismatch here was a real, previously-documented bug on this cluster: `DataLineage`
sat at **5.3.21** while `WKC` was at **5.3.23**, so the scanner-worker (installed
against the older stack) could not reach the knowledge-graph store to write processed
events — HTTP 201 on ingest, but the scanner-worker log repeated

```
[WARN] [HttpClientImpl$1] HTTP request failed, ... timeouts: ...
Finishing input processing, merge requests sent: 0
```

every ~60s, and the CPD UI / `search_lineage_assets` never showed anything.
**Resolved on this cluster** — verified 2026-09-18, both CRs report `5.3.23`,
`RECONCILED 5.3.23`, `STATUS Completed`, and a live dbt run's lineage now resolves
end-to-end through `get_lineage_graph` (real `Table` assets, not orphaned
OpenLineage nodes). Re-check with:

```bash
oc get datalineage -n cpd-instance     # VERSION and RECONCILED should match WKC
oc get wkc -n cpd-instance             # ditto
oc get neo4jcluster -n cpd-instance    # STATUS should be Completed
oc get endpoints wdp-kg-ingestion-service wkc-data-lineage-service -n cpd-instance
                                        # both need a real pod IP, not <none>
```

If this regresses (version drifts apart again, or the log line above reappears),
the original fix options still apply:

```bash
# Re-reconcile WKC — no data risk, try first
oc patch wkc wkc-cr -n cpd-instance --type merge \
  -p '{"spec":{"dummy_reconcile":"'"$(date +%s)"'"}}'
# Wait ~5 min, then re-check: oc get wkc -n cpd-instance -w

# Or explicitly pin DataLineage to WKC's version
oc patch datalineage datalineage-cr -n cpd-instance --type merge \
  -p '{"spec":{"version":"5.3.23"}}'
# Monitor: oc get datalineage -n cpd-instance -w
```

After either fix, re-emit and re-check:

```bash
python3 scripts/lineage/emit_openlineage.py \
  --project-dir 01-dbt --target-path target --backend manta
```

Then check the CPD UI at `https://cpd-cpd-instance.apps.cluster.example.com/lineage`,
or query it directly with the `search_lineage_assets` / `get_lineage_graph` MCP tools
(`ibm-watsonx-data-intelligence-chemnitz`) — no UI needed.

---

## DataStage lineage is not emitted from here

`emit_openlineage.py` only ever sends dbt (and, via `submit_job.py`, Spark) events. DataStage's own lineage must
come from DataStage itself (`bin/demo datastage-native-scan`: connection + DSD + `import_type: "lineage"`
import), which fails inside WKC on this build. The single allowed stand-in is
`scripts/datastage/emit_datastage_lineage.py`: one hand-built START + COMPLETE pair for the demo flow
(`bronze_babtec_complaints` -> `silver_complaints_status_summary`), sent to Manta only when `OPENLINEAGE_MANTA_URL`
is set and **only** by `bin/demo datastage-demo`, `datastage-import --run` and `datastage-lineage` - never by
`run-all`, `dbt` or this script. It appears as an "OpenLineage Job" node with edges we assert; do not present
it as DataStage's own lineage and do not add further hand-built events. Its outcome is recorded in
`.state/lineage.json` under backend `datastage`. See `docs/governance/lineage-options.md`.
