# CLAUDE.md - Medallion Lakehouse IKC Project

## Project context

Bronze -> Silver -> Gold medallion lakehouse for manufacturing data on **dbt + IBM watsonx.data
(Presto/Iceberg)**, with **IBM Knowledge Catalog (IKC)** governance artifacts kept as hand-edited
CSVs in `governance/ikc/` (the source of truth; `governance/design/*.json` is historic and partial). Cluster, catalog and MCP servers are the same as in the
sibling project [ibmas-watsonxdata-dbt](../ibmas-watsonxdata-dbt); only the dbt schema prefix
(`dbt_lh_*`) and the domain differ.

The code is the source of truth: when a doc and a script disagree, read the script, then fix the doc.

## Key conventions

### dbt

- **Always** `bin/demo dbt <cmd>` (wraps `scripts/setup/dbt_env.sh`, loads `.env`) - never bare `dbt`.
- Three use cases, three schema families (layer number inside the name): dbt `dbt_lh_01_raw|02_bronze|03_silver|04_gold`
  (`WXD_SCHEMA=dbt_lh`), Spark `spark_lh_01_raw|...|04_gold` (`WXD_SPARK_SCHEMA`; raw loaded by
  `bin/demo ingest --target spark`), optional Kafka shift-left `kafka_lh_02_bronze|03_silver|04_gold` (no raw
  layer: the Connect sink writes `bronze_<source>` into `WXD_KAFKA_SCHEMA`, `merge_medallion.py` merges silver
  and gold only and never writes bronze). Table names are identical in all three (`raw_|bronze_|silver_<source>`,
  source = `sap_production_orders|sap_operations|babtec_complaints|opcua_component_states`); only the schema
  carries the path.
  `macros/generate_schema_name.sql` disables dbt's default prefixing.
- **PARQUET only**: `properties={"format": "'PARQUET'"}` (inner single quotes required).
- **Gold materialization is set per model** (`gold_production_quality_kpi` = table, the other two = views).
  `WXD_GOLD_MATERIALIZED` (default `view`) is only the folder default, so it affects just a gold model that
  sets no `materialized` itself - a model's own config wins. `CREATE MATERIALIZED VIEW` does not exist on
  Presto Iceberg.
- **One view per query**: this Presto fails any query that resolves two views (and any query that reads
  the same table twice - self-join, `IN (SELECT ... FROM same_table)`) with `Multiple entries with same
  key: AccessControlInfo{...}`. A view plus base tables is fine; rank or filter off a CTE instead.
  `gold_complaint_analysis` and `gold_machine_availability` are views, `gold_production_quality_kpi` a table.
- **Never `dbt seed` raw data** (Presto OOMs on large inserts). Raw tables load only through
  `bin/demo ingest` (cpdctl -> Spark). `01-dbt/seeds/raw_*.csv` are upload inputs, not seed targets.
- **OpenLineage + `watsonx_presto`**: `openlineage-dbt` <= 1.53.0 rejects the profile type. Fixed upstream
  (OpenLineage #4969 `presto`, #4978 `watsonx_presto`, merged 2026-09-21, unreleased; PyPI latest 1.53.0).
  Dataset namespace `presto://host:port` for Marquez and Manta. `scripts/lineage/emit_openlineage.py::
  patch_openlineage()` patches at runtime only when the installed library lacks `watsonx_presto`; `.venv`
  runs upstream commit `843a4302` (recipe: `scripts/lineage/README.md`). When 1.54.0 ships: raise the
  `requirements.txt` floor and delete the patch. Write-up: `docs/governance/lineage-options.md`.

### Cluster access - `.env` is the only source

- **Credentials, API key, tokens and endpoints come from `.env` (`WXD_*`)** - never from an ambient login,
  a default kubeconfig or a remembered value. No engine id is hardcoded anywhere: use
  `WXD_PRESTO_ENGINE_ID` / `WXD_SPARK_ENGINE_ID` (they drift on re-provision; `bin/demo setup` re-discovers
  them). `.env` must be mode 0600 (`bin/demo` fixes it and says so).
- **`oc` runs only against a private kubeconfig**, `.state/kubeconfig` (0600, gitignored), logged in with
  `WXD_OPENSHIFT_API` + `WXD_OC_USER` + `WXD_OC_PASSWORD` (or `WXD_OC_TOKEN`) by `scripts/lib/oc_env.py`.
  Bash gets it through `_load_env`, python through `oc_env.use()` (call it before any `oc`); standalone
  shell scripts take it from `python scripts/lib/oc_env.py --kubeconfig`. With unusable credentials
  `KUBECONFIG` points at a file that does not exist, so `oc` fails loudly. Never `oc login` into the default
  kubeconfig, never read `oc config current-context`; `WXD_OPENSHIFT_CONTEXT` is unused. Only setup, env,
  upload, reset and datastage-* log in (`DEMO_OC_LOGIN=1`); everything else reuses the file without network.
- The login is the OpenShift OAuth challenge flow over **verified TLS** (no password in argv). CA:
  `WXD_OPENSHIFT_CA`, else pinned on first contact in `.state/ocp-ca.<api-host>.pem` (fingerprints printed);
  a changed certificate is refused until that file is deleted. Every `oc` call has a 10 s request timeout.
- **One TLS trust store**: python scripts take `verify` from `scripts/lib/tls.py` (`tls.init()` before
  importing `requests`/`urllib3`/`boto3`). Order: `WXD_SSL_VERIFY=false` (opt-out) -> `WXD_SSL_VERIFY` path ->
  `certs/watsonxdata-ca.pem` -> OS store (`truststore`) -> off with one warning. Never add another
  `_ssl_verify()`. `WXD_OBJECT_STORE_SSL_VERIFY` is retired. The MinIO route is HTTPS-only.
- **Connection JSONs are generated, not exported.** `scripts/setup/build_presto_json.py` builds
  `watsonx_data/instance_details.json` (Presto) and `spark_details.json` (Spark) from
  `GET /zen-data/v3/service_instances` (only `addon_type: watsonx-data`), `/lakehouse/api/v3/presto_engines`
  and `/spark_engines` (header `AuthInstanceId`) and the certificate chains the routes serve; `oc` only
  cross-checks (advisory). `bin/demo setup` runs `--all` on every run, also on a blank system; the UI export
  is only the fallback without `oc`. `--check` exits 3 when stale. With several engines the one the file
  already names stays selected while it runs, then `.env`, else the lowest id with a warning.
  `prepare_env.py` auto-detects exactly `spark_details.json`.
- **Blank system**: `.env` needs only `WXD_OPENSHIFT_API`, `WXD_OC_USER`, `WXD_OC_PASSWORD` (plus `oc` and
  Python >= 3.10); `WXD_CPD_PASSWORD` is read from the platform secret when unset. `bin/demo setup` starts
  with a ~1 s input check (read-only; `--skip-preflight` skips it), runs a first-run wizard on a terminal
  when `.env` is missing, rebuilds a `.venv` older than 3.10, and installs cpdctl into `bin/` after a pinned
  SHA-256 check (nothing in `/usr/local/bin`). `bin/demo help first-run`.

- Cluster: CPD host `cpd-cpd-instance.apps.cluster.example.com` (`WXD_CPD_HOST`), Iceberg catalog
  `iceberg_data`, CA bundle `certs/watsonxdata-ca.pem` (written by setup from the chains the routes serve).

### Credentials - the API key is durable, the token is not

- `WXD_API_KEY` never expires; `WXD_SPARK_BEARER_TOKEN` does. Everything prefers the key and derives the
  token from it (the lakehouse MCP server builds a `ZenApiKey` header from the key).
- **`GET /usermgmt/v1/user/apiKey` is not a read**: on CPD 5.3 it mints a new key and invalidates the old
  one. So the only way to keep a key is not to call it.
- `bin/demo setup` keeps a working key (exit **4** when it wrote `.env` but obtained none).
  `bin/demo token` never mints by itself: a rejected key stops with a hint; `--allow-rotate` mints on a 401,
  `--refresh-key` mints even a working key (asks; `--yes`). `bin/demo rotate` and `setup --rotate-api-key`
  mint (both ask).
- A rotation breaks every other holder: Metabase, OpenMetadata, other checkouts, running MCP servers and
  the CPD connection credential. `bin/demo rotate` repairs the first two, `bin/demo catalog
  --refresh-credentials` the last. Detail: `docs/reference/credentials.md`.

### `bin/demo` runtime contract

- `bin/demo` is only the entry point; commands live in `scripts/cli/*.sh` and **all usage text lives in
  `scripts/cli/help.sh`**. Global options: `--debug --log FILE --no-log --no-timestamps --no-color --ascii
  --skip-preflight`. Every run logs stderr (secrets masked, files 0600) to `logs/` + `logs/last-status.json`
  (read-only forms: `logs/last-readonly.json`).
- **One mutating command per checkout** (`.state/demo.lock`): a second one exits **75** and runs nothing.
  Exit codes: 0 ok, 1 failed, 2 unknown command/option, 3 `--check`/`--strict` "work pending or left
  unfinished" (upload/ingest `--check`, `catalog --strict`, `build_presto_json.py --check`), 4 setup/env
  without a working API key or `catalog --strict` finished with problems, 75 lock held, 130/143/129
  Ctrl-C/TERM/HUP (run-all records the running stage as failed). Read-only forms (`--check`, `--status`,
  `--dry-run`, `status`, `preflight`, `run-all --plan`) take no lock and do no oc login.
- **`bin/demo run-all [dbt|spark|kafka]`** = setup -> (docker) -> upload -> ingest -> the engine of the use case
  (default dbt). Off by default: docker, spark, kafka, governance, catalog, reporting. `--enable-governance`
  adds governance + catalog + reporting (reporting failure only warns); `--enable-docker[=metabase,marquez,openmetadata]`
  starts the local services. A run card lists the options, the stages left out and the lineage targets.
  `--from/--until/--only/--skip/--with`,
  `--resume` (skips fresh stages, re-runs downstream of a re-run and stages whose inputs changed),
  `--redo`, `--keep-data`, `--force-data`, `--rerun-ikc`, `-i`, `--plan`. The catalog stage runs `--strict`
  (exit 3/4 = `warn`). A stage table is printed before every run.
- **Skip manifests** `.state/upload.json` and `.state/ingest.json`: unchanged files / tables whose row
  count and CSV sha256 match are skipped; `--force` redoes, `--keep-data` never drops. `bin/demo data status`
  shows what would run. Spark: `bin/demo spark submit` is a **dry run** unless `--submit`.
- **`bin/demo status`** = live read-only dashboard (runtime, credentials, endpoints, local files, IKC,
  cluster data, last runs, a RUNNING line while a command holds the lock) ending in a gap summary with the
  fixing command per stage; `--no-live` = local files only. `bin/demo preflight` = readiness check
  (`--stages`, `--strict`, `--plan`, `--doctor`).
- Docker stack: ports bound to `127.0.0.1` only; Metabase admin password `MB_SETUP_PASSWORD` is generated
  into `.env` on a new stack. Container runtime is docker/OrbStack or podman (`DEMO_CONTAINER_CLI`).

### Destructive commands ask first, and only touch what is ours

- `bin/demo reset` prints the inventory and requires the word **`DELETE`**; `y`/`yes` abort; non-interactive
  input without `--yes` is refused. `provision_ikc.py --drop`/`--drop-only`, `catalog --drop`,
  `reporting-db --drop`, `datastage-demo --drop`, `docker down -v|--rmi` (`DEMO_ASSUME_YES` is not enough)
  and `scripts/ops/drop_schema.sh` carry the same gate. `--dry-run` never prompts.
- **Ownership markers**: objects this demo creates carry `[owner:<DEMO_NAME>]` in their description (older
  ones: the quoted `DEMO_NAME`); drops and `reset` delete only marked objects and list same-named foreign ones
  as "kept, not ours". `catalog --adopt-foreign` writes into a same-named foreign project/catalog;
  `catalog --mark-owned` (typed `MINE`) claims unmarked objects that really are ours.
- Reset keeps: `--keep-remote --keep-docker` = local-only; `--keep-upload` keeps seeds, `bin/cpdctl`, `.env`;
  `--keep-data` = `--keep-upload` **plus** the ingested raw tables (rebuild: `bin/demo run-all --from setup
  --skip upload --skip ingest`). `--keep-wxd` keeps only the dbt schemas - it is not local-only. Reset never
  touches MinIO, Spark applications or Manta lineage, and verifies by read-back (CLEAN / LEFT / UNKNOWN).
- `scripts/ops/check-wkc-lineage-config.sh` is read-only unless `--fix`.

### IKC governance artifacts

- **Import order**: `01_categories` -> `03_classifications` -> `02_business_terms` -> `04_data_classes` ->
  `02b_term_relationships` -> `06_rules` (numbers are non-sequential by design: classifications precede terms).
- **Publish after every import** (workflow inbox or MCP tool; `bin/demo governance` does both,
  `governance check` is a read-only diff).
- `Classifications` in `04_data_classes.csv` must be the FULL path (`Manufacturing Lakehouse >> Data
  Governance >> Intern`); a bare name is silently dropped on import. Terms reach columns only through data classes.
- `02b_term_relationships` goes in as ONE bulk request (one term at a time loses symmetric links).
  `bin/demo governance` has a publish gate (waits `IKC_PUBLISH_WAIT_SECONDS`, default 300; else exit 1 before the
  next stage, resume with `--stage <name>`) and a data-class link check with one repair pass.
  `governance check` is the read-only diff (exit 0 = cluster matches the CSVs).
- Deleted + re-created artifacts get new ids and catalog assets keep the old ones: after reset/`--drop`
  run `bin/demo catalog --run --recreate-enrichment`.
- `build_artifacts.py` no longer overwrites the CSVs (`--force-overwrite` to do so).
- Category path separator `>>`, not `/`. Data class names prefix `MFG `; XML DataClass ids prefix `MFG_`.
  Multiple values (tags, classifications, related terms) = multiple CSV rows.
- `import_glossary_from_csv` (MCP) supports only `category` and `glossary_term`; classifications and data
  classes need the UI or REST API.

### CPD cataloguing (connection -> project -> MDI -> MDE)

- `scripts/governance/provision_cpd_catalog.py` = `bin/demo catalog`; idempotent, adopts objects by name.
  Full contracts and traps: `docs/governance/cpd-catalog-api.md`.
- Connector is `lakehouse` ("IBM watsonx.data Presto"), not `presto`. `host` is the **CPD host**; `username`
  is `cpadmin` (`ibmlhapikey_*` is dbt/JDBC-only). Discovery paths are `/catalog/schema/table`
  (`/iceberg_data/dbt_lh_02_bronze`). The project connection is a **reference** (`ref_catalog_id` +
  `ref_asset_id`) to the platform one, so the API key exists in one place.
- MDE is `/metadata_enrichment/v3`; binding an MDI to it does not fill its asset list - call
  `update_data_scope` after the import ran. Enrichment defaults (rule-based term assignment, balanced tuning
  `fine_tuning_parameters_version: "v2"`, key relationships auto-assigned at 0.8) are merge-patched to
  `/metadata_enrichment/v3/settings` right after the project is created; an enrichment reads them when it
  runs. `--settings` re-applies them alone. "Set relationships" = `analyze_relationships` in the enrichment
  options; the deep key analysis is its own job (`start_relationship_analysis`: only `pk_deep`, `fk_deep`,
  `overlap`; `pk_deep` first; `sampling_percent` 50; `--relationships`).
- An enrichment's objective is written at create time only; the provisioner reconciles it by read-modify-write
  merge-patch (a partial merge drops the DQ check list).
- **A rotated API key kills the stored connection credential** (reads answer 561; import, profiling and key
  analysis finish "with errors"). `catalog` warns on drift; `--refresh-credentials` rewrites it (json-patch
  array - a merge body is 415).
- Documentation: **dbt is the source of truth.** Descriptions are read from `01-dbt/models/*/schema.yml` by
  `scripts/governance/document_catalog.py` and pushed into CPD; never author catalogue prose twice (exception: Kafka-only objects `merge_state`,
  `_kafka_metadata` are documented in `03-kafka/catalog_docs.yml`). An
  undocumented model is left blank and warned about. `PATCH /v2/assets/{id}` takes a json-patch array; column
  descriptions go to `/{column}/column_description`, never `/{column}` (that erases terms and data classes).
  What exists in CPD: `docs/governance/cpd-demo.md`.
- **Catalogs**: governed destination `WXD_CPD_CATALOG` (`catalog --publish`); silver and gold only
  (`CATALOG_LAYERS`). `is_governed` is fixed at creation. Create with `bucket: {"bucket_type":"assetfiles"}`
  **and** `?check_bucket_existence=false`; prime the storage root (create + delete a native asset) or the first
  publish fails; `POST /v2/catalogs` can answer 201 and create nothing - read `GET /v2/catalogs` back. Publish
  the connection asset first, `catalog_id` in the body.
- **Object names come from `WXD_CPD_*`** (`PROJECT`, `CATALOG`, `CONNECTION`, `DSD`, `MDI`, `MDE`,
  `PG_CONNECTION`, `PG_DSD`; `WXD_DATASTAGE_PROJECT_NAME` defaults to `WXD_CPD_PROJECT`). A value in `.env`
  wins. A fresh `.env` derives them from `DEMO_NAME` (`<DEMO_NAME>-project`, `-catalog`, `-presto-con`,
  `-presto-dsd`, `-mdi`, `-mde`, `-reporting-pg-con`, `-reporting-pg-dsd`); an older `.env` without the keys
  keeps the legacy `ibmas-dlh-medallion-*` / `ibmas-watsonx-data-presto-con|dsd` names. Changing a name
  creates a new object (adopted by name). DataStage scripts resolve project/connection ids by name
  (`WXD_DATASTAGE_PROJECT_ID` / `_CONNECTION_ID` override).

### Lineage

- Manta is live: scanner-service (`POST /gov_lineage/v2/lineage_events/openlineage` -> 201) and the Neo4j
  lineage graph (`search_lineage_assets` / `query_lineage`: `POST`, **snake_case** bodies only - camelCase 400s
  with a misleading "must not be null"). A dbt run's lineage resolves onto real catalog assets. `bin/demo dbt`
  emits it after `run`/`build` (`LINEAGE_STRICT=1` makes undelivered lineage fail the command); run-all
  re-sends it to Manta after the catalog stage when needed.
- **DataStage's own lineage must come from DataStage itself** (connection + DSD + `import_type: "lineage"`
  metadata import = `bin/demo datastage-native-scan`). On this build that import fails inside WKC with
  `getDatasourceDefinitionInfo() is null` - identically for the Presto connection (re-tested 2026-09-21), so
  it is the mechanism, not DataStage.
- **Two allowed exceptions** (hand-built, ASSERTED events; every other flow and any column lineage stays out):
  1. `scripts/datastage/emit_datastage_lineage.py` sends a single START + COMPLETE pair (input
     `bronze_babtec_complaints`, output `silver_complaints_status_summary`, the Presto DSD's `presto://`
     namespace) to Manta, only when `OPENLINEAGE_MANTA_URL` is set. **Opt-in by command**: only `datastage-demo`,
     `datastage-import --run` and `datastage-lineage` send it. It shows as an "OpenLineage Job" node with edges
     we assert: never present it as DataStage's own lineage. Remove the push once the native import works.
  2. `scripts/lineage/emit_kafka_lineage.py` (`bin/demo kafka lineage --emit`) sends one START + COMPLETE pair
     per entity for the producer (seed csv -> `mfg.raw.*` topic, only for what `.state/kafka.json` records) and
     for the Iceberg sink (topic -> `kafka_lh_02_bronze.bronze_*`, only while Connect reports the connector
     RUNNING), because Kafka Connect and `csv_to_kafka.py` have no OpenLineage integration. Job namespace
     `kafka_lh`; each job's documentation facet says it is asserted. **Opt-in by that command only**.
  Neither is ever sent by `run-all`, `dbt` or any other script. See `docs/governance/lineage-options.md`.
- **Where each track sends** (each target only when configured AND it answers, never a failure when it does not):
  dbt and Kafka run on the workstation and can reach all three: Manta, local Docker Marquez (`OPENLINEAGE_URL`)
  and the OpenShift Marquez (`OPENLINEAGE_OCP_URL`, else `marquez-api.<apps domain>` from `WXD_CPD_HOST`,
  installed by `docker/ocp/install-marquez-ocp.sh` into its OWN namespace `MARQUEZ_NAMESPACE`, default
  `lakehouse-marquez`, owner-labelled, deleted by `bin/demo reset`; never the CPD namespace). Spark runs in cpd-instance pods: Manta and the OpenShift
  Marquez only (composite transport when both answer); a workstation address is never a Spark target.
  Job namespaces differ per track so they are listed apart: `dbt_lh`, `spark_lh`, `kafka_lh`.
- **Spark lineage to Manta = a relay, not a second transport.** The Spark job sends to ONE backend, the OpenShift
  Marquez (the composite transport to Manta + Marquez delivered nothing in three runs, jars 1.32.0 and 1.55.0;
  `OPENLINEAGE_SPARK_COMPOSITE=true` still tries it). `bin/demo spark relay` (also run by `run-all spark|kafka`,
  failure only warns) copies that run's CAPTURED events from the OpenShift Marquez to Manta, once each
  (`.state/lineage-relay.json`): job namespace -> `watsonx.data-spark://<app>/<ns>`, dataset `s3://<bucket>` +
  `<schema>/<table>` -> `presto://host:port` + `catalog.schema.table` (dbt's identity, so Manta resolves the real
  catalog tables). These are real captured events with two fields rewritten - NOT a third hand-built exception;
  it skips itself when the job sends to Manta itself. Manta accepting them (HTTP 2xx) is verified; that they link
  to the catalog assets is not (check the CPD lineage UI).

### API calls - look it up before you build it

Before writing code that calls a REST endpoint, check the skill that owns the surface; if the endpoint is
missing, add it once it works (method + full path, body shape where a wrong field is rejected or ignored, the
response field actually read, the failure mode; mark anything not verified live `[unverified]`; correcting a
wrong entry outranks adding one). The traps here answer 2xx and do nothing.

| Surface | Owner |
|---|---|
| IKC / governance `/v3`, reporting, jobs, MDI, MDE | `.claude/skills/ikc-rest-api/SKILL.md` |
| watsonx.data `/lakehouse/api/v3`, zen-data instances | `.claude/skills/ibmas-watsonxdata-rest-api/SKILL.md` |
| connection -> project -> MDI -> MDE chain | `docs/governance/cpd-catalog-api.md` |
| credentials, API key, tokens | `docs/reference/credentials.md` |

### MCP servers - named per cluster, `.env` picks the active one

Every cluster-bound server carries a **site suffix**: `-chemnitz` (CPD on `example.com`,
**this repo**), `-toronto` (watsonx.data Intelligence SaaS, ca-tor), `-dach` (CPD on the DACH TechZone cluster).

- **`.env` (`WXD_CPD_HOST`) wins**: it decides which server is active; fix the MCP config to match `.env`,
  never the reverse. **Run `bin/demo mcp-check` before using any MCP tool**; `--fix` syncs only the active
  server's credentials from `.env` and never repoints a host. It also catches a server with different API
  keys across the two config files and an active server whose credential no longer matches `.env`.
- The `-chemnitz` entries carry an empty `env`: `scripts/mcp/launch-mcp` sources `.env` (the validator reads
  it itself), so they cannot go stale. Servers for other sites carry their own endpoint and key - nothing
  links those to `.env`, so the wrong one silently writes artifacts to another cluster.
- **Each client reads its own file**: Claude Code `<repo>/.mcp.json` (repo root!), Bob `.bob/mcp.json`, Codex
  `.codex/config.toml`. `.claude/.mcp.json` is read by nothing. Claude Code has no `disabled` flag, so only
  the `-chemnitz` pair goes in `.mcp.json`. Live configs are gitignored; the `*.example` files are tracked.
- **Launch every stdio server through `scripts/mcp/launch-mcp <server>`**, never a bare `python3`: it
  version-checks the interpreter (validator floor 3.9; an MCP client's `PATH` often resolves macOS
  `/usr/bin/python3` 3.9.6) and refuses to start the intelligence server unless `.venv-intelligence` is 3.12
  with all three patches.

| Server | What it is |
|---|---|
| `ibm-watsonx-data-intelligence-chemnitz` | IBM `ibm-watsonx-data-intelligence-mcp-server`: glossary, MDI, MDE, workflow inbox (87 tools) |
| `ibm-watsonx-data-lakehouse-chemnitz` | **Written here**, `scripts/mcp/watsonxdata-validator-mcp.py`: 33 tools (engines, catalogs, schemas/tables, Iceberg DDL, SQL, Spark, Milvus, `validate_lakehouse`). Stdlib only, reads `.env` directly |
| `...-intelligence-dach`, `...-intelligence-toronto` | same IKC server against other sites (placeholders) |
| `ibm-watsonx-data-lakehouse-toronto` | IBM's own `ibm-watsonxdata-mcp-server`, **SaaS only**: against CPD it lists 32 tools, then fails every call with `Provided API key could not be found` |

Removed: `watsonxdata-documents-*` ("dl" = Document Library inside watsonx.data; the API is a 404 on this
build). **A server listing tools is not evidence it works.** Rules that matter: `execute_insert` /
`execute_update` must poll `nextUri` (`POST /v1/statement` answers 200 `QUEUED` and never runs otherwise);
the intelligence server needs three source patches against `mcp` 2.x (`scripts/mcp/install-intelligence-venv`).
Full reference: `docs/mcp/`.

---

## Workflow: new data entity end-to-end

1. Drop the CSV in `data/input/csv/` or the Excel file in `data/input/excel/`
2. `bin/demo setup` (converts Excel and CSV to seeds; `bin/demo excel` converts Excel alone)
3. `bin/demo upload` (MinIO) and `bin/demo ingest --wait` (raw Iceberg tables)
4. Add the source in `01-dbt/models/bronze/bronze_sources.yml`, create `bronze_<entity>.sql` (type-cast +
   `_ingested_at`), `bin/demo dbt run --select bronze_<entity>`
5. Create `silver_<entity>.sql` (clean + enrich) and, if needed, a gold mart; document it in `schema.yml`
6. Add or update the governance CSVs in `governance/ikc/`, then `bin/demo governance`
7. `bin/demo catalog --run` (catalogue, enrich, document)

Or all of it: `bin/demo run-all` (`--resume` after a failure).

## Script organisation

`bin/demo` -> `scripts/cli/*.sh` (commands, `help.sh` = all usage text) -> the scripts below. All are invoked
through `bin/demo`; `bin/demo help <command>` documents each.

| Directory | Purpose |
|---|---|
| `scripts/lib/` | Shared code: `tls.py` (trust store), `oc_env.py` (private kubeconfig), `names.py` (CPD object names), `progress.py`/`progress.sh`, `runlog.py`, `health.py` |
| `scripts/setup/` | `prepare_env.py` (`.env` bootstrap), `build_presto_json.py` (connection JSONs), `get_token.py`, `preflight.py`, `status_dashboard.py`, `check_mcp_cluster.py`, `dbt_env.sh` |
| `scripts/data/` | `excel_to_csv.py`, `csv_to_seeds.py`, `upload_assets.py` |
| `scripts/ingest/` | `cpdctl_ingest.py` (raw ingestion via cpdctl) |
| `scripts/spark/` | `submit_job.py`, `check_status.py` (optional Spark medallion path) |
| `03-kafka/` | Optional Kafka add-on (like `01-dbt/`, `02-spark/`): `kafka-compose(.yml)`, `create_topics.sh`, `csv_to_kafka.py`, `deploy_connectors.sh`, `verify_kafka_landing.py`, `schemas.py`, `catalog_docs.yml` (docs for Kafka-only catalog objects), `connect-plugins/` (gitignored); driven by `bin/demo kafka` |
| `scripts/governance/` | `provision_ikc.py`, `provision_cpd_catalog.py`, `document_catalog.py`, `provision_reporting_pg.py`, `deploy_reporting_postgres.sh`, artifact builders/validators |
| `scripts/lineage/` | `emit_openlineage.py`, `seed_openmetadata.py` |
| `scripts/datastage/` | DataStage demo flow, `emit_datastage_lineage.py` (the opt-in workaround), `manta_data_lineage_scan.py` |
| `scripts/mcp/` | `watsonxdata-validator-mcp.py`, `launch-mcp`, `install-intelligence-venv` |
| `scripts/codex-mcp/` | Codex launchers (`codex-with-ibm-mcp`, `launch-ibm-mcp`) and its setup test |
| `scripts/ops/`, `scripts/analysis/` | `drop_schema.sh`, `check-wkc-lineage-config.sh`; graph/profile exports, `render_sql.py` |
| `ops/upgrade-premium/` | CPD upgrade runbook for a bastion host (run by hand, not through `bin/demo`; see `docs/upgrade/`) |

Local state lives in `.state/` (kubeconfig, `demo.lock`, `upload.json`, `ingest.json`, `reset.json`,
`lineage.json`, pinned OpenShift CA) and is gitignored.

## Quick Reference: bin/demo

| Command | Description |
|---------|-------------|
| `preflight` | Read-only readiness check (tools, files per stage, CPD, lineage routing, container runtime); `--stages`, `--strict`, `--plan`, `--doctor` |
| `status` | Live read-only dashboard + gap summary; exit 1 on a required gap; `--section`, `--no-live`, `--json`, `--strict`, `--timeout`, `--check-password`, `--require-runtime` |
| `run-all` | Full chain; `--from/--until/--only/--skip/--with/--redo`, `--resume`, `--keep-data`, `--force-data`, `-i`, `--plan`, `--rerun-ikc`, `--strict` |
| `menu` | Interactive menu (also plain `bin/demo` on a terminal) |
| `setup` / `env` | Input check -> `.venv` -> packages -> cpdctl -> seeds -> `.env` + connection JSONs from the cluster; `--cpd-password-stdin`; exit 4 = no working API key |
| `reset` | Gated wipe; `--keep-*`, `--soft`, `--dry-run`, `--wipe-venv` |
| `token` / `rotate` | Bearer token refresh (never mints unasked) / credential rotation + Metabase and OpenMetadata repair |
| `data status` | Read-only: would upload/ingest skip or redo? |
| `upload` / `ingest --wait` | Seeds + Spark app to MinIO / raw CSVs into Iceberg via cpdctl; `--check`, `--force`, `--keep-data` |
| `dbt <args>` | dbt with `.env` loaded, then lineage |
| `spark submit` | Spark medallion job, dry run unless `--submit` |
| `docker up/down` | Local Marquez + Metabase + OpenMetadata (127.0.0.1 only) |
| `om-ingest` | OpenMetadata ingestion passes (after `bin/demo dbt docs generate`) |
| `governance` | Import + publish IKC artifacts (`governance check` = read-only diff) |
| `catalog --run` | Connection -> project -> MDI -> enrichment -> terms (`--strict`, `--adopt-foreign`, `--mark-owned`, `--publish`, `--drop`) |
| `reporting-db` | Reporting PostgreSQL + CPD connection/DSD/roles + IKC reporting (`--strict`, `--drop`) |
| `mcp-check` | Which cluster each MCP server targets; `--fix` syncs credentials |
| `datastage-*` | `-demo`, `-export`, `-import`, `-lineage` (OpenLineage workaround), `-native-scan` (fails on this build) |
| `lint` | `bash -n` + shellcheck (what CI runs) |

Complete option documentation: `docs/reference/commands.md` and `bin/demo help <command>`.

---

## Skills available

Repo-local skills in `.claude/skills/` (also exposed to Codex as `.agents/skills`):

| Skill | Purpose |
|-------|---------|
| `ikc-governance` | CSV authoring rules, import order, error codes, MCP verification |
| `ikc-rest-api` | Verified v3 governance API, reporting, and the connection/project/MDI/MDE chain |
| `ibmas-dbt-medallion-modeling` | dbt model patterns, PARQUET config, schema naming |
| `ibmas-medallion-architecture` | Env var glossary, layer overview |
| `ibmas-watsonxdata-engine-control` | Engine sizing, Presto/Milvus lifecycle |
| `ibmas-watsonxdata-rest-api` | watsonx.data v3 REST API reference |
| `ibmas-cpd-cluster-ops-runbook` | CPD/OCP pod health, `oc` commands |
| `onboard-and-enrich` | 4-phase cataloguing workflow |
| `data-product-creation` | Data Product Hub publishing |
| `lineage` | Data lineage traversal |
