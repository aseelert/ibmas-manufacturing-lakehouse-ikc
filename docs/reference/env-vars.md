# Environment Variables

This page describes the environment variables of the demo one by one: what each does, its default and when to change it. It is for readers who need more than the generated tables on [Configure](../configure.md), for example the meaning of a variable that `bin/demo setup` fills in. Credentials are explained on [Credentials](../reference/credentials.md).

The settings used on this page live in `.env`; the complete file is in the [Full .env example](../configure.md#full-env-example).

## Quick Start

Assuming **nothing** is already configured — no `oc` session, no kubeconfig context,
no connection JSON — `bin/demo setup` needs **three variables** (plus `oc` and
Python ≥ 3.10):

```bash
WXD_OPENSHIFT_API=https://api.your-cluster.example.com:6443   # full server URL
WXD_OC_USER=kubeadmin                                          # cluster-admin account
WXD_OC_PASSWORD=<password>                                     # never discoverable
# WXD_CPD_PASSWORD=                                            # optional: else the platform secret
```

Everything else — 40+ variables and both `watsonx_data/*.json` files — is derived from
those. If `.env` is missing and setup runs in a terminal, a wizard asks for them. The
same contract is in `bin/demo help first-run` and `.env.example`.

---

## Required Variables

These three cannot be discovered. Everything else in this reference is marked
*auto-populated* and will be overwritten by setup. A value left as the `.env.example`
placeholder counts as unset (setup's input check and `bin/demo preflight` say so).

| What | Where | Why it cannot be derived |
|---|---|---|
| OpenShift API URL | `WXD_OPENSHIFT_API` | Only readable via `oc whoami --show-server`, which presupposes the login it is needed for |
| OpenShift username | `WXD_OC_USER` | An identity; defaults to `kubeadmin` |
| OpenShift password | `WXD_OC_PASSWORD` | bcrypt-hashed in OCP, cannot be reversed |

### WXD_OPENSHIFT_API

The **full [OpenShift](https://docs.redhat.com/en/documentation/openshift_container_platform) API server URL**, including scheme and port — the server
address, not a kubeconfig context name.

```bash
WXD_OPENSHIFT_API=https://api.your-cluster.example.com:6443
```

- **Required**: Yes, from a cold start
- **Used by**: the OpenShift OAuth login (verified TLS, no password in argv) into the
  private `.state/kubeconfig` — `scripts/lib/oc_env.py`, used by every `oc` call
- **How to get**: OCP console → **(?)** → **About**, or `oc whoami --show-server`

!!! warning "Your own `oc` context is never used"
    Nothing in this repo reads `~/.kube/config` or the current context — a stale
    context would silently point the whole run at the wrong cluster. Set the URL
    explicitly.

### WXD_OC_USER

The OpenShift account used for login. Needs cluster-admin, because setup reads
[MinIO](https://min.io/docs/minio/linux/index.html) credentials and the [Postgres](https://www.postgresql.org/docs/18/) password out of cluster secrets.

```bash
WXD_OC_USER=kubeadmin
```

- **Required**: Yes (defaults to `kubeadmin` if omitted)
- **How to get**: `kubeadmin` is the OCP built-in; any cluster-admin works

### WXD_OC_PASSWORD

The password for `WXD_OC_USER`.

```bash
WXD_OC_PASSWORD=your-kubeadmin-password
```

- **Required**: Yes — no default, no discovery path
- **Used by**: `bin/demo setup`, `bin/demo rotate`
- **How to get**: from whoever provisioned the cluster. It is stored
  bcrypt-hashed in the secret `kube-system/kubeadmin` and cannot be read back.
- **Alternative**: set `WXD_OC_TOKEN` instead (OCP console → your name →
  **Copy login command**); it takes precedence over user/password.

### Presto connection JSON

A **file**, not a variable: `watsonx_data/instance_details.json` (and
`spark_details.json` next to it).

- **Built by setup** on every run (`scripts/setup/build_presto_json.py --all`) from the
  zen-data service-instance list, the lakehouse engine API and the certificates the
  routes serve — on a blank system with a bearer token from the CPD password.
- **Derives**: `WXD_HOST`, `WXD_PORT`, `WXD_INSTANCE_ID`, `WXD_PRESTO_ENGINE_ID`,
  the CPD hostname (`WXD_CPD_HOST`), the cluster app domain, `WXD_CPD_AUTH_URL`,
  `WXD_OPENSHIFT_NAMESPACE`, `WXD_OPENSHIFT_CONSOLE`, the CA certificate and
  every MinIO endpoint
- **Fallback without `oc`**: export it from [watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata) UI → Infrastructure → Engines →
  your Presto engine → ⋮ → Connection info → Copy JSON, set `WXD_CPD_PASSWORD`, and run
  `bin/demo setup --no-oc`.

---

## Commonly Set, but Optional

| Variable | Default | Set it when |
|---|---|---|
| `WXD_CPD_USERNAME` | `<cpd-admin-user>` | Your CPD instance uses a different admin account. `WXD_USER` is derived as `ibmlhapikey_<this>`. |
| `WXD_OC_TOKEN` | *(unset)* | You prefer a token over a password for `oc login`. |
| `WXD_CPD_PASSWORD` | *(platform secret)* | The `platform-auth-idp-credentials` secret is not readable. |
| `WXD_OPENSHIFT_CA` | *(pinned on first contact)* | You want to supply the OpenShift API/OAuth CA bundle yourself. Without it the CA is pinned in `.state/ocp-ca.<api-host>.pem`; a changed certificate is refused until that file is deleted. |
| `WXD_SCHEMA` | `dbt_lh` | You want a unique namespace in a shared catalog. |
| `WXD_DATASTAGE_PROJECT_NAME` | the `WXD_CPD_PROJECT` value | DataStage runs in a different project. |
| `WXD_REPORTING_PG_PASSWORD` | generated into `.env` | You want to choose the reporting PostgreSQL password (never the CPD password). |
| `WXD_INGEST_SCHEMA` | `<WXD_SCHEMA>_raw` | The raw schema `bin/demo ingest` loads into differs from the default. |
| `DBT_THREADS` | `4` | dbt should run with a different thread count. |
| `LINEAGE_STRICT` | `0` | `1` makes `bin/demo dbt run\|build` fail when lineage was not delivered. |

---

## Schema Configuration

### WXD_SCHEMA

Schema prefix for all medallion layers.

```bash
WXD_SCHEMA=dbt_lh
```

- **Default**: `dbt_lh`
- **Creates schemas**: `dbt_lh_01_raw`, `dbt_lh_02_bronze`, `dbt_lh_03_silver`, `dbt_lh_04_gold`

### WXD_GOLD_MATERIALIZED

Gold layer materialization strategy.

```bash
WXD_GOLD_MATERIALIZED=view
```

- **Default**: `view`
- **Options**: `view` (fast), `table` (persistent)
- **Note**: it is only the folder default. A gold model that sets its own `materialized` wins: `gold_production_quality_kpi` is a table, `gold_complaint_analysis` and `gold_machine_availability` are views

---

## Presto Connection (Auto-populated)

These are auto-populated from the Presto connection JSON (`watsonx_data/instance_details.json`):

| Variable | Description | Example |
|----------|-------------|---------|
| `WXD_INSTANCE_ID` | watsonx.data instance ID | `1719407800...` |
| `WXD_HOST` | Presto gateway hostname | `cpd-cpd-instance.apps...` |
| `WXD_PORT` | Presto gateway port | `443` |
| `WXD_PRESTO_ENGINE_ID` | Presto engine ID (drifts on re-provision; setup re-discovers it) | `presto<NN>` |
| `WXD_USER` | Presto username | `ibmlhapikey_<cpd-admin-user>` |
| `WXD_CATALOG` | Iceberg catalog name | `iceberg_data` |
| `WXD_SSL_VERIFY` | Path to the CA bundle — the one trust decision of every script (`scripts/lib/tls.py`), the object store included. `false` opts out explicitly (one warning). Unset: `certs/watsonxdata-ca.pem`, else the OS trust store | `certs/watsonxdata-ca.pem` |
| `WXD_DSD_ID` | Presto Data Source Definition id; written back by `bin/demo catalog` (also `--dsd-only`). While it is missing and Manta is on, the `run-all` dbt stage creates the DSD first | — |

---

## Authentication (Auto-populated)

| Variable | Description | Used By |
|----------|-------------|---------|
| `WXD_API_KEY` | CPD API key | dbt, Presto, Metabase |
| `WXD_SPARK_BEARER_TOKEN` | Short-lived bearer token (refreshed by `bin/demo token`) | Fallback only: Spark submit/status use a `ZenApiKey` from `WXD_API_KEY` first; the governance/catalog `--auth auto` ladder tries it last |
| `WXD_CPD_PASSWORD` | CPD admin password | Token refresh |

### Refreshing Credentials

```bash
bin/demo token   # Refresh the bearer token; a rejected key stops (never mints silently)
bin/demo rotate  # New key only when the current one is rejected; repairs Metabase/OpenMetadata
```

See [Credentials](credentials.md).

---

## OpenShift Configuration (Auto-populated)

| Variable | Description | Example |
|----------|-------------|---------|
| `WXD_OPENSHIFT_API` | OpenShift API URL | `https://api.mycluster:6443` |
| `WXD_OPENSHIFT_NAMESPACE` | CPD namespace | `cpd-instance` |
| `WXD_OPENSHIFT_CONTEXT` | **retired** — no longer written or read (oc uses `.state/kubeconfig`); `reset` does not carry it into the minimal `.env` | — |
| `WXD_OPENSHIFT_CA` | CA bundle for the API server + OAuth route; unset = pinned on first contact in `.state/ocp-ca.<api-host>.pem` | — |
| `WXD_OC_TOKEN` | OpenShift token instead of `WXD_OC_USER`/`WXD_OC_PASSWORD` (takes precedence) | — |
| `WXD_OC_USER` | OpenShift user | `kubeadmin` |

---

## Spark Configuration (Auto-populated)

| Variable | Description | Default |
|----------|-------------|---------|
| `WXD_SPARK_ENGINE_ID` | Spark engine ID | Auto-discovered |
| `WXD_SPARK_ENGINE_IDS` | Every Spark engine of the instance (comma list; `bin/demo spark monitor`) | unset: the monitor asks the API |
| `WXD_SPARK_ENGINE_ENDPOINT` | Spark engine REST endpoint | Auto-derived (`https://<cpd_host>/lakehouse/api/v3/spark_engines/<id>`) |
| `WXD_SPARK_APPLICATIONS_ENDPOINT` | Spark REST endpoint | Auto-derived (`<engine endpoint>/applications`) |
| `WXD_SPARK_CATALOG` | Iceberg catalog the Spark job writes to | `iceberg_data` |
| `WXD_SPARK_SCHEMA` | Schema the Spark job writes to | `<WXD_SCHEMA without _demo>_spark` |
| `WXD_SPARK_APPLICATION` | Spark app on the object store | Auto-derived (`s3a://<bucket>/<prefix>/app/load_medallion.py`) |
| `WXD_SPARK_INPUT_BASE` | Raw CSV location the ingest reads | Auto-derived (`s3a://<bucket>/<prefix>/raw`) |
| `WXD_SPARK_DRY_RUN` | Dry run (setup writes `true`); `false` submits only when given on the command line — or use `spark submit --submit` | `true` |
| `WXD_SPARK_WAIT` | Wait for completion | `true` |

### Spark Sizing

| Variable | Description | Default |
|----------|-------------|---------|
| `WXD_SPARK_EXECUTOR_CORES` | Cores per executor | `1` |
| `WXD_SPARK_EXECUTOR_MEMORY` | Memory per executor | `2g` |
| `WXD_SPARK_DRIVER_CORES` | Driver cores | `1` |
| `WXD_SPARK_DRIVER_MEMORY` | Driver memory | `2g` |
| `WXD_SPARK_FORCE_SUBMIT` | `true` submits even while the previous application is still running | `false` |
| `WXD_SPARK_RELAY_RETRIES` / `WXD_SPARK_RELAY_WAIT` | `spark relay` waits for the COMPLETE event: tries / seconds between tries | `5` / `12` |
| `WXD_SPARK_SHUFFLE_PARTITIONS` | `spark.sql.shuffle.partitions` (about 76k rows: the default 200 only adds tiny tasks) | `8` |
| `WXD_SPARK_ANSI` | `spark.sql.ansi.enabled`; `false` makes a bad value NULL like dbt's `try_cast`, `true` fails the job | `false` |
| `WXD_SPARK_TIMEZONE` | `spark.sql.session.timeZone` (dbt timestamps carry no zone) | `UTC` |
| `WXD_SPARK_ALLOW_OTHER_SCHEMAS` | `true`: let `load_medallion.py` write into the dbt or Kafka schemas (refused by default) | unset |

---

## Object Store (Auto-populated)

| Variable | Description | Default |
|----------|-------------|---------|
| `WXD_OBJECT_STORE_ENDPOINT` | MinIO endpoint | `https://ibm-lh-minio-route-<ns>.<app_domain>`; `http://127.0.0.1:19000` (port-forward) only when the app domain is unknown |
| `WXD_OBJECT_STORE_INTERNAL_ENDPOINT` | Cluster-internal MinIO endpoint | `http://ibm-lh-lakehouse-minio-svc.<ns>.svc:9000` |
| `WXD_OBJECT_STORE_REGION` | S3 region | `us-east-1` |
| `WXD_OBJECT_STORE_ACCESS_KEY` | Access key | From OCP secret |
| `WXD_OBJECT_STORE_SECRET_KEY` | Secret key | From OCP secret |
| `WXD_OBJECT_STORE_AUTO_PORT_FORWARD` | Auto port-forward | `true` |
| `WXD_OBJECT_STORE_SSL_VERIFY` | **retired** — no longer written or read; object-store TLS follows `WXD_SSL_VERIFY` | — |
| `WXD_SPARK_ASSET_BUCKET` | Target bucket | `iceberg-bucket` |
| `WXD_SPARK_ASSET_PREFIX` | Key prefix | `lakehouse_demo` |

---

## OpenLineage / Marquez

| Variable | Description | Default |
|----------|-------------|---------|
| `OPENLINEAGE_URL` | Marquez API URL | `http://localhost:5020` |
| `OPENLINEAGE_SPARK_URL` | Spark's Marquez (a pod cannot reach your `localhost`). Spark sends to the OpenShift Marquez; `bin/demo spark relay` copies the captured events to Manta | in-cluster Marquez service if it exists |
| `OPENLINEAGE_OCP_URL` | OpenShift Marquez API route, used by dbt and the Kafka events | `https://marquez-api.<apps domain>` from `WXD_CPD_HOST` |
| `OPENLINEAGE_SPARK_PRIMARY` | When Manta and Marquez both answer for a Spark job, send to this one (`marquez` or `manta`) | `marquez` |
| `OPENLINEAGE_SPARK_COMPOSITE` | `true`: one job sends to Manta and Marquez (composite transport; delivered nothing to Marquez in three test runs) | unset |
| `OPENLINEAGE_KAFKA_NAMESPACE` | OpenLineage job namespace of the Kafka track (Spark: `OPENLINEAGE_SPARK_NAMESPACE`) | `kafka_lh` (`WXD_KAFKA_MERGE_SCHEMA`) |
| `OPENLINEAGE_MANTA_URL` | IBM Manta on CPD (`https://<cpd-host>`); setup writes it only when the gov_lineage scanner-service answers. dbt emits to it **and** to Marquez when both are up | unset |
| `OPENLINEAGE_MANTA_ENDPOINT` | Manta ingest path | `/gov_lineage/v2/lineage_events/openlineage` |
| `OPENLINEAGE_NAMESPACE` | Event namespace (setup writes `WXD_SCHEMA`) | the value of `WXD_SCHEMA` |
| `LINEAGE_STRICT` | `1`: `dbt run\|build` exits 1 when lineage was not delivered | `0` |
| `OPENLINEAGE_SPARK_ENABLED` | Enable for Spark | `true` (when URL set) |
| `OPENLINEAGE_SPARK_JAR_VERSION` | OpenLineage JAR (`latest` = newest on Maven Central) | `1.55.0` |
| `OPENLINEAGE_SPARK_SCALA` | Scala build of the JAR | `2.13` |

### Local vs OpenShift Marquez

```bash
# Local (dbt only)
OPENLINEAGE_URL=http://localhost:5020

# OpenShift (Spark workflows)
OPENLINEAGE_URL=https://marquez-route.apps.mycluster.example.org
```

---

## Metabase

| Variable | Description | Default |
|----------|-------------|---------|
| `MB_SETUP_EMAIL` | Admin email | `admin@admin.com` |
| `MB_SETUP_PASSWORD` | Admin password. Leave unset: the first `bin/demo docker up` of a **new** stack writes a random 24-character one here (never printed); a stack created earlier keeps its own | unset |
| `MB_URL` | Metabase URL | `http://localhost:3003` |
| `MB_DB_NAME` | Presto DB name | `watsonx.data (Presto)` |
| `MB_SITE_NAME` | Site title | `Medallion Lakehouse Demo` |
| `MB_USE_CASES` | Dashboard sets to build: `dbt`, `spark`, `kafka` (comma list). `run-all <use case>` sets it to that one; sets of use cases not listed are left alone (additive) | `dbt,spark,kafka` |
| `MB_ARCHIVE_UNSELECTED` | `true` archives the dashboard sets of use cases not in `MB_USE_CASES` (old behaviour) | unset |

---

## OpenMetadata

| Variable | Description | Default |
|----------|-------------|---------|
| `OPENMETADATA_URL` | OM API URL | `http://localhost:8595` |
| `OM_AUTO_INGEST` | Auto-run Pass 2 after dbt | `0` (disabled) |

---

## CPD object names

Every CPD artifact is looked up **by name** (never by a hard-coded id), and the provisioner adopts what
it finds. Changing a name therefore creates a new object. A **fresh** `.env` (no `WXD_INSTANCE_ID` yet)
gets `<DEMO_NAME>-<suffix>`; an older `.env` without these keys gets the names its objects already have;
a value you set is always kept. The "unset" column is what the scripts fall back to when `.env` has none.

| Variable | Fresh `.env` | Unset (script fallback) |
|---|---|---|
| `DEMO_NAME` | `ibmas-lakehouse-demo` | `ibmas-lakehouse-demo` — owner marker `[owner:<DEMO_NAME>]` on every object this demo creates, the DataStage probe DSD name `<DEMO_NAME> - DataStage Native Lineage Probe`; the drops (`catalog --drop`, `reset`) delete only marked objects |
| `WXD_CPD_PROJECT` | `<DEMO_NAME>-project` | `ibmas-dlh-medallion-project` |
| `WXD_CPD_CATALOG` | `<DEMO_NAME>-catalog` | `ibmas-dlh-medallion-catalog` |
| `WXD_CPD_CONNECTION` | `<DEMO_NAME>-presto-con` | `ibmas-watsonx-data-presto-con` |
| `WXD_CPD_DSD` | `<DEMO_NAME>-presto-dsd` | `ibmas-watsonx-data-presto-dsd` |
| `WXD_CPD_MDI` / `WXD_CPD_MDE` | `<DEMO_NAME>-mdi` / `-mde` | `ibmas-dlh-medallion-mdi` / `-mde` |
| `WXD_CPD_MDI_DBT` / `WXD_CPD_MDE_DBT` (and `_SPARK`, `_KAFKA`) | not written | `<WXD_CPD_MDI>-dbt` / `<WXD_CPD_MDE>-dbt` (`-spark`, `-kafka`) — each build path's own import and enrichment in the same project; `WXD_CPD_MDI` / `_MDE` are only the base names |
| `WXD_CPD_MDE_LLM_TERMS` | `true` | Enrichment setting `term_assignment.llm_based_assignments` (Gen AI based term assignment); `false` turns it off. Its suggestions stay below the 0.9 assign threshold, so class-based terms are what assign. Needs the platform AI service (behaviour without it `[unverified]`) |
| `WXD_CPD_PG_CONNECTION` / `WXD_CPD_PG_DSD` | `<DEMO_NAME>-reporting-pg-con` / `-dsd` | `ibmas-reporting-postgres-con` / `-dsd` |
| `WXD_DATASTAGE_PROJECT_NAME` | the `WXD_CPD_PROJECT` value (setup writes it) | `WXD_CPD_PROJECT`, else `ibmas-dlh-medallion-project` |
| `WXD_DATASTAGE_PROJECT_ID` / `WXD_DATASTAGE_CONNECTION_ID` | blank | resolved by name; an explicit value wins (with a warning if it differs from the project found by name) |
| `DEMO_GOVERNANCE_ROOT` | — | the first top-level category of `governance/ikc/01_categories.csv` (`Manufacturing Lakehouse`), else `DEMO_NAME` — the subtree `governance --drop` and `reset` remove. `build_artifacts.py` uses it as the root category too (design top-level category otherwise); it refuses to overwrite the CSVs without `--force-overwrite` |
| `DEMO_GOVERNANCE_CATEGORIES` | — | every category in `01_categories.csv`; comma-separated list that scopes term assignment in the enrichment |

---

## Reporting PostgreSQL

Used by the `reporting` stage / `bin/demo reporting-db` (see [Reporting database](../operations/reporting-database.md)).

| Variable | Default | Meaning |
|---|---|---|
| `WXD_REPORTING_PG_PASSWORD` | generated into `.env` when empty | Database role password — never the CPD admin password, never on a command line. `--skip-deploy` is refused while it is unset |
| `WXD_REPORTING_PG_ZONE_SCHEMA` | `manufacturing` | Schema name of the IKC reporting zone |
| `WXD_REPORTING_PG_HOST` | `reporting-postgres.cpd-postgres.svc.cluster.local` (the deploy script writes it) | Database host seen from inside the cluster |
| `WXD_REPORTING_PG_PORT` / `_DB` / `_USER` / `_SCHEMA` | `5432` / `ibmas_reporting` / `ibmas_reporting_user` / `ibmas_reporting` | Database port, name, role and schema |

---

## `bin/demo` behaviour switches

None of these is needed for a normal run; `bin/demo help options` lists them too.

| Variable | Default | Effect |
|---|---|---|
| `DEMO_DEBUG` / `DEMO_COLOR` / `DEMO_ASCII` / `DEMO_TIMESTAMPS` | auto / auto / auto / `1` | Output controls — `--debug`, `--no-color`, `--ascii`, `--no-timestamps`. `DEMO_TIMESTAMPS=elapsed` adds `+MM:SS` since the run started. See [Progress output](progress-output.md) |
| `DEMO_NO_LOG` / `DEMO_LOG` | — | Disable the run log / choose its path (`--no-log`, `--log FILE`) |
| `DEMO_NO_HISTORY` | — | `1`: record nothing in `logs/run-history.jsonl` (set by bin/demo itself for read-only forms) |
| `DEMO_SKIP_PREFLIGHT` | — | `1` = global `--skip-preflight`: no container-runtime gate, no preflight table, no CPD reachability probe, no setup input check |
| `DEMO_SKIP_CPD_CHECK` | — | `1`: skip only the CPD reachability probe |
| `DEMO_ASSUME_YES` | — | `1`: answer yes to rotate's question and to `token --refresh-key` (`run-all --yes` sets it). `reset` and `docker down -v` ignore it — they need their own `--yes` or a typed `DELETE` |
| `DEMO_UI` | `plain` | `none`: never prompt — the menu and the run-all dialog refuse, like with no terminal |
| `DEMO_CONTAINER_CLI` | auto | `docker` or `podman`; otherwise the first whose daemon answers |
| `DEMO_NO_ENV_BACKUP` | — | `1`: no `.env.backup.<ts>` (setup, env, token, rotate, `docker up`) |
| `DEMO_SKIP_VALIDATE` | — | `1`: bypass the option check — debugging only |
| `WXD_RA_FRESH_HOURS` | `24` | Freshness window of `run-all --resume` (`--max-age` overrides) |
| `WXD_UPLOAD_FORCE` / `WXD_INGEST_FORCE` | — | `1`: same as `upload --force` / `ingest --force` |
| `WXD_INGEST_BATCH_ID` | current Unix time | Batch id of an ingest run (`ingest --batch`) |
| `WXD_INGEST_ATTEMPTS` / `WXD_INGEST_RETRY_DELAY` | `2` / `30` s | Attempts per table and the pause between them |
| `IKC_PUBLISH_WAIT_SECONDS` | `300` | `bin/demo governance` publish gate: seconds to wait (poll 5 s) until every artifact of categories / classifications / terms is PUBLISHED; if not confirmed the run exits 1 before the next stage, also with `--keep-going` (re-run `governance --stage <name>`) |
| `IKC_DROP_WORKERS` | `4` | Parallel IKC deletes inside `reset` (`governance --drop-workers` defaults to 1) |
| `LINEAGE_STRICT` | `0` | `1`: `dbt run\|build` exits 1 when lineage was not delivered |
| `OM_AUTO_INGEST` | `0` | `1`: `dbt run\|build` also runs `dbt docs generate` and OpenMetadata Pass 2 |

---

## Variable Precedence

1. **Command-line** (for scripts that accept args)
2. **Environment** (current shell)
3. **`.env` file** (loaded by `bin/demo`)
4. **Defaults** (in scripts or `.env.example`)

## Debugging Variables

```bash
# Show current values
grep WXD .env

# Test Presto connection
bin/demo dbt debug

# Verify all credentials
bin/demo rotate
```

Product documentation: [Apache Spark](https://spark.apache.org/docs/latest/), [Apache Iceberg](https://iceberg.apache.org/docs/latest/), [dbt](https://docs.getdbt.com/), [Apache Kafka](https://kafka.apache.org/documentation/), [IBM Knowledge Catalog](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog), [IBM Manta Data Lineage](https://www.ibm.com/docs/en/manta-data-lineage), [OpenLineage](https://openlineage.io/docs/), [Marquez](https://marquezproject.ai/docs/quickstart), [OpenMetadata](https://docs.open-metadata.org/), [Metabase](https://www.metabase.com/docs/latest/).
