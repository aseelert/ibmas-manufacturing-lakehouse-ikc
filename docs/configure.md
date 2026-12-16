# Configure

The [Quick start](quickstart.md) runs with defaults. This page is for everything beyond that: where settings live, what each option does, **what it needs, what it creates by itself and what it cannot be combined with**, and what a change needs to take effect. When you are done here, [check that it works](verify.md).

## Where settings live

You change settings in three places. You do not need to edit most of them.

| Where | What it holds | Do you have to edit it? |
|---|---|---|
| `.env` (copy of `.env.example`, mode 0600, ignored by git) | The cluster login, every address and key that setup finds, schema prefixes, names of CPD objects, and the switches of the Spark, Kafka, lineage and Docker parts | Only three lines: `WXD_OPENSHIFT_API`, `WXD_OC_USER`, `WXD_OC_PASSWORD`. Setup fills about 40 more. A value already in `.env` always wins over what setup discovers |
| Words and flags of `bin/demo` | Which stages run: `run-all spark`, `run-all kafka`, `--enable-governance`, `--enable-docker`, `--from`, `--resume` and so on | No. You type them when you start a run. Every other command has its own flags; see the [command reference](reference/commands.md) |
| `.state/` (ignored by git) | What the tool remembers: the private `kubeconfig`, the pinned OpenShift CA, skip lists of finished uploads and ingests (`upload.json`, `ingest.json`), the run history, and the lock `demo.lock` | No. Do not edit it. `bin/demo reset` removes it |

`bin/demo` also reads a few switches from the shell, for example `DEMO_DEBUG=1`. They are listed in the group *Behaviour switches of bin/demo* below. Settings marked as not in `.env.example` are read by the code, but the example file does not list them; put them in `.env` yourself.

A line that starts with `#` in `.env` is switched off. Leave a value as the placeholder and the tool treats it as not set.

### Command switches that are not in the tables

The tables below hold the switches of `bin/demo run-all`. Other commands have flags that act as switches too. These are the ones that matter most; the rest is in `bin/demo help <command>`.

| Command | Switch | What it does |
|---|---|---|
| `bin/demo setup` | `--no-oc` | Works without the `oc` tool. You then need `WXD_CPD_PASSWORD` and `watsonx_data/instance_details.json` |
| `bin/demo setup` | `--only-env`, `--skip-pip`, `--no-backup` | Only rebuild `.env`; skip the package install; write no `.env.backup.<time>` file |
| `bin/demo ingest` | `--target spark` | Loads the raw tables for the Spark path instead of the dbt path |
| `bin/demo ingest` | `--force`, `--keep-data` | Load again, or never drop existing data. The two cannot be combined |
| `bin/demo spark submit` | `--submit` | Sends the job. Without it the command is a dry run |
| `bin/demo catalog` | `--run`, `--publish`, `--use-case dbt\|spark\|kafka\|all` | Without `--run` the command only shows its plan. `--publish` fills the governed catalog |
| `bin/demo docker up` | `--show-credentials` | Prints the local logins |
| `bin/demo reset` | `--dry-run`, `--keep-*` | Shows what would go; keeps parts. The real wipe asks you to type `DELETE` |

<!-- options:start (written by scripts/options-doc.py, do not edit by hand) -->
### The file .env { #full-env-example }

Copy the example once. Your copy is ignored by git.

```bash
cp .env.example .env
```

This is the whole file. A line that starts with `#` is switched off: remove the `#` to use it.

```bash title=".env.example"
# =============================================================================
#  .env.example — IBM watsonx.data Lakehouse demo  (BARE MINIMUM)
#
#  QUICK START   (the full story: bin/demo help first-run)
#  ───────────
#  1.  cp .env.example .env && chmod 600 .env
#      (.env holds passwords and the API key; bin/demo sets it to 0600 with a
#      warning whenever others can read it)
#  2.  Set the THREE values in the REQUIRED block below (WXD_CPD_PASSWORD is a
#      fourth, optional one). Needs the OpenShift CLI `oc` and Python >= 3.10.
#      (No .env at all and a terminal? `bin/demo setup` runs a wizard instead.)
#  3.  bin/demo preflight        ← what is missing, what setup will create
#  4.  bin/demo run-all          ← setup → upload → ingest → dbt  (run-all spark | kafka
#                                  for the other engines; --enable-governance adds
#                                  governance → catalog → reporting, the last one deploys
#                                  an in-cluster PostgreSQL)
#      setup logs in to OpenShift (into .state/kubeconfig only), finds the CPD
#      host and password, builds watsonx_data/*.json from the cluster API, writes
#      the CA cert, fills the 40+ remaining variables and fetches the API key.
#
#  Step by hand instead of run-all:
#    bin/demo setup · bin/demo dbt debug · bin/demo docker up (optional)
#    bin/demo upload · bin/demo ingest --wait · bin/demo dbt run
#    bin/demo governance · bin/demo catalog --run · bin/demo reporting-db
#
#  RESET (start from zero):
#    bin/demo reset          ← wipes schemas, IKC, CPD chain, reporting DB, Docker
#                              + volumes, certs, seeds; .env is backed up and
#                              rewritten minimal; venvs kept (--wipe-venv)
#    bin/demo run-all --from setup     ← reuses that minimal .env — do NOT copy
#                                        .env.example over it (only if no .env exists)
#
#  KEY  ── annotation
#  ★ REQUIRED  you MUST set this; the script cannot discover it
#  ✎ OPTIONAL  sensible default; change only if your setup differs
#  ✦ AUTO      written automatically by bin/demo setup — leave as placeholder or delete
#
#  NAMING
#  ──────
#  All CPD artifacts (project, catalog, connection, MDI, MDE, DSD) are named by
#  the WXD_CPD_* variables below. Every script looks names up via the API — no
#  GUIDs are ever hardcoded. Setup fills the ones you leave unset: a fresh .env
#  derives them from DEMO_NAME (<DEMO_NAME>-project, -catalog, -presto-con,
#  -presto-dsd, -mdi, -mde, -reporting-pg-con, -reporting-pg-dsd); objects this
#  demo creates carry "[owner:<DEMO_NAME>]" in their description, and the drops
#  (catalog --drop, reset) delete only those.
# =============================================================================


# ─────────────────────────────────────────────────────────────────────────────
#  REQUIRED — the bare minimum, assuming nothing is already configured
#
#  Three variables. Everything else in this repo is derived from them by
#  `bin/demo setup` (its input check lists anything still missing — a value
#  left as the placeholder below counts as unset).
# ─────────────────────────────────────────────────────────────────────────────

# ★ REQUIRED — full OpenShift API server URL, including scheme and port.
#   This is the server address, NOT a kubeconfig context name. Setup logs in
#   to it (OAuth, verified TLS) into the private .state/kubeconfig — your own
#   ~/.kube/config and current context are never used or changed.
#   Obtain: OCP console → (?) → About,  or  oc whoami --show-server
WXD_OPENSHIFT_API=<your value>

# ★ REQUIRED — OpenShift username with cluster-admin.
#   kubeadmin is the OCP built-in; any cluster-admin account works.
WXD_OC_USER=<your value>

# ★ REQUIRED — password for WXD_OC_USER.
#   Never auto-discoverable: OCP stores it bcrypt-hashed in the secret
#   kube-system/kubeadmin, which cannot be reversed.
WXD_OC_PASSWORD=<your value>

# ✎ OPTIONAL (the fourth key) — CPD admin password. Unset: setup reads it from
#   the platform-auth-idp-credentials secret through the oc login above.
# WXD_CPD_PASSWORD=<your value>

# ✎ OPTIONAL — CA bundle (PEM) for the OpenShift API server + OAuth route.
#   Unset: the CA is pinned on first contact in .state/ocp-ca.<api-host>.pem
#   (SHA-256 fingerprints are printed); a changed certificate is refused until
#   that file is deleted.
# WXD_OPENSHIFT_CA=<your value>

# FALLBACK without `oc` only — the Presto connection JSON as a FILE:
#       watsonx_data/instance_details.json
#   watsonx.data UI → Infrastructure → Engines → your Presto engine → ⋮ →
#   Connection info → Copy JSON. Then set WXD_CPD_PASSWORD and run
#   `bin/demo setup --no-oc`. With `oc`, setup builds this file itself.

# ✎ OPTIONAL — CPD admin account. Defaults to <cpd-admin-user>; WXD_USER is then
#   derived as ibmlhapikey_<this>. Set it only if your CPD instance uses a
#   different admin name.
# WXD_CPD_USERNAME=<your value>

# ✎ OPTIONAL — use a token instead of username/password for oc login.
#   If set, it replaces WXD_OC_USER/WXD_OC_PASSWORD.
#   Obtain: OCP console → your name → Copy login command
# WXD_OC_TOKEN=<your value>

# ✦ AUTO (a FILE) — Spark connection JSON:  watsonx_data/spark_details.json
#   Built by setup next to instance_details.json. Only the Spark path uses it.


# ─────────────────────────────────────────────────────────────────────────────
#  OPTIONAL OVERRIDES — change only if your environment differs
#  All values below are auto-filled by bin/demo setup; uncomment only to override.
# ─────────────────────────────────────────────────────────────────────────────

# ✎ CPD object names (adopted by name; changing one creates a new object).
#   Unset on a fresh .env: setup derives <DEMO_NAME>-<suffix> as shown. To reuse
#   the objects an older setup created, set the legacy names instead
#   (ibmas-dlh-medallion-project/-catalog/-mdi/-mde,
#    ibmas-watsonx-data-presto-con/-dsd, ibmas-reporting-postgres-con/-dsd).
# WXD_CPD_PROJECT=<DEMO_NAME>-project
# WXD_CPD_CATALOG=<DEMO_NAME>-catalog
# WXD_CPD_CONNECTION=<DEMO_NAME>-presto-con
# WXD_CPD_DSD=<DEMO_NAME>-presto-dsd
# WXD_CPD_MDI=<DEMO_NAME>-mdi
# WXD_CPD_MDE=<DEMO_NAME>-mde
#   Spark / Kafka build paths get their own import + enrichment in the same project
#   (bin/demo catalog --use-case dbt|spark|kafka); WXD_CPD_MDI / _MDE are BASE names and each path
#   appends its own suffix: <MDI>-dbt / -spark / -kafka, same for MDE:
# WXD_CPD_MDE_LLM_TERMS=true            # project enrichment settings: "Gen AI based term assignment" on (false = off)
# WXD_CPD_MDI_DBT=<WXD_CPD_MDI>-dbt
# WXD_CPD_MDE_DBT=<WXD_CPD_MDE>-dbt
# WXD_CPD_MDI_SPARK=<WXD_CPD_MDI>-spark
# WXD_CPD_MDE_SPARK=<WXD_CPD_MDE>-spark
# WXD_CPD_MDI_KAFKA=<WXD_CPD_MDI>-kafka
# WXD_CPD_MDE_KAFKA=<WXD_CPD_MDE>-kafka
# Optional reporting PostgreSQL (bin/demo reporting-db; docs/operations/reporting-database.md)
# WXD_CPD_PG_CONNECTION=<DEMO_NAME>-reporting-pg-con
# WXD_CPD_PG_DSD=<DEMO_NAME>-reporting-pg-dsd
# WXD_REPORTING_PG_PASSWORD=<your value>
# WXD_REPORTING_PG_ZONE_SCHEMA=manufacturing
# WXD_DATASTAGE_PROJECT_NAME=     # default (written by setup): the value of WXD_CPD_PROJECT
# Optional id overrides; blank = DataStage scripts resolve by name:
# WXD_DATASTAGE_PROJECT_ID=<your value>
# WXD_DATASTAGE_CONNECTION_ID=<your value>

# ✎ Demo identity: the owner marker [owner:<DEMO_NAME>] on every CPD object this
#   demo creates, the DataStage probe DSD name, and (fresh .env) the WXD_CPD_* names.
#   Pick a unique value when several demos share one cluster.
# DEMO_NAME=ibmas-lakehouse-demo

# ✎ dbt schema prefix — all layers derive from this:
#   <WXD_SCHEMA>_01_raw · _02_bronze · _03_silver · _04_gold   (the dbt use case)
#   The Spark use case uses WXD_SPARK_SCHEMA the same way (spark_lh_01_raw … _04_gold).
#   The optional Kafka use case has NO raw layer: kafka_lh_02_bronze (written by the Kafka Connect
#   sink), _03_silver, _04_gold (Spark merge). Table names are identical across the use cases.
#   Change this to give your demo run a unique namespace in the shared catalog.
# WXD_SCHEMA=dbt_lh

# ✎ gold layer materialisation: view (fast, default) or table (persistent)
# WXD_GOLD_MATERIALIZED=view

# ✎ Metabase admin credentials (auto-created on first boot; UI on 127.0.0.1:3003 only).
#   Leave MB_SETUP_PASSWORD unset: the first `bin/demo docker up` of a NEW stack
#   writes a random one here (never printed). A stack created before keeps its own
#   (admin12345, the compose default when this is empty).
# MB_SETUP_EMAIL=<your value>
# MB_SETUP_PASSWORD=<your value>

# ✎ Governance categories to scope term assignment in MDE (comma-separated).
#   Defaults to every category in governance/ikc/01_categories.csv. Set
#   explicitly only to restrict enrichment to specific branches.
# DEMO_GOVERNANCE_CATEGORIES=Manufacturing Lakehouse,Fertigung,Qualität,Anlagen und Maschinen,Stammdaten und Organisation,Kennzahlen,Data Governance

# ✎ OpenLineage — the two engines emit to DIFFERENT Marquez instances.
#
#   dbt runs on your workstation  → local Docker Marquez  (OPENLINEAGE_URL)
#   Spark runs inside cpd-instance → OCP Marquez           (OPENLINEAGE_SPARK_URL)
#
# A Spark executor pod cannot reach localhost:5020 on your laptop, so the Spark
# path needs the in-cluster ClusterIP service URL. Leave OPENLINEAGE_SPARK_URL
# unset and scripts/spark/submit_job.py substitutes it automatically; set it
# explicitly to make the split visible, or to point Spark elsewhere.
# Spark follows the same rule as dbt: send to every backend that is configured AND answers, skip the
# rest with a message. Manta (OPENLINEAGE_MANTA_URL) and an OpenShift Marquez are both used when both
# are up (OpenLineage composite transport; a Marquez outage never loses the Manta events). The local
# Docker Marquez is never a Spark target: a pod cannot reach your laptop.
# When Manta AND the OpenShift Marquez both answer, Spark sends to ONE (OPENLINEAGE_SPARK_PRIMARY=marquez|manta,
# default marquez): the composite transport that sends to both is not proven on this cluster. Try it with
# OPENLINEAGE_SPARK_COMPOSITE=true and check both ends. dbt and the Kafka events are not affected.
# The three use cases are listed apart by OpenLineage JOB namespace: dbt -> OPENLINEAGE_NAMESPACE (dbt_lh),
# Spark -> spark_lh (WXD_SPARK_SCHEMA), Kafka merge -> kafka_lh (WXD_KAFKA_MERGE_SCHEMA). Rename one with
# OPENLINEAGE_SPARK_NAMESPACE / OPENLINEAGE_KAFKA_NAMESPACE; never give two tracks the same value.
# The OpenShift Marquez is found automatically when the service marquez.cpd-instance exists
# (docker/ocp/install-marquez-ocp.sh); set the next line only for another address (a route or service).
# OPENLINEAGE_URL=http://localhost:5020
# OPENLINEAGE_SPARK_URL=<your value>
# OPENLINEAGE_NAMESPACE=dbt_lh
#
# OCP Marquez UI (browse Spark lineage): https://marquez-web.apps.<app-domain>
# Local Marquez UI (browse dbt lineage):  http://localhost:3002

# ✦ IBM Manta Data Lineage (CPD) — auto-filled by bin/demo setup ONLY when
#   the gov_lineage service is actually installed.  Setup probes:
#     GET https://<cpd-host>/gov_lineage/v2/scanner-service/api/docs/static/index.html
#   HTTP 200 → service present → OPENLINEAGE_MANTA_URL=https://<cpd-host> is written.
#   non-200 / timeout → service absent → variable is left unset (Marquez is used instead).
#   When set, emit_openlineage.py posts events to Manta's scanner-service (ZenApiKey auth).
#   The dataset namespace is presto:// (emitted by openlineage-dbt itself when it supports
#   watsonx_presto; otherwise emit_openlineage.py's fallback patch switches trino:// → presto://).
#   Override: uncomment to force a specific host, or remove to disable Manta entirely.
# OPENLINEAGE_MANTA_URL=<your value>
# OPENLINEAGE_MANTA_ENDPOINT=/gov_lineage/v2/lineage_events/openlineage

# ✎ Set to 1 to auto-run OpenMetadata Pass 2 after every dbt run (~75s extra)
# OM_AUTO_INGEST=0

# ✎ Spark dry-run. Setup writes true. `bin/demo spark submit` is a dry run
#   unless --submit (or WXD_SPARK_DRY_RUN=false on the command line); a false
#   stored here alone does NOT submit.
# WXD_SPARK_DRY_RUN=true

# ✎ Set to 1 to make `bin/demo dbt run|build` fail when lineage was not delivered
# LINEAGE_STRICT=0


# ─────────────────────────────────────────────────────────────────────────────
#  AUTO-FILLED BY bin/demo setup — NO ACTION NEEDED
#  These are shown so you know what will exist after setup completes.
#  Delete this entire section if it distracts — setup recreates them.
# ─────────────────────────────────────────────────────────────────────────────
# ✦ Auto-set from DEMO_NAME + WXD_SCHEMA at setup time (see above)
# DEMO_NAME=ibmas-lakehouse-demo

# ✦ From watsonx_data/instance_details.json (built by setup from the cluster API)
#   WXD_SSL_VERIFY is the one TLS decision of every script: a CA bundle path, or
#   false to opt out explicitly. WXD_DSD_ID is written by `bin/demo catalog`.
# WXD_INSTANCE_ID=<your value>
# WXD_HOST=<your value>
# WXD_PORT=443
# WXD_PRESTO_ENGINE_ID=<your value>
# WXD_USER=<your value>
# WXD_SSL_VERIFY=<your value>
# WXD_CATALOG=iceberg_data
# WXD_INGEST_SCHEMA=dbt_lh_01_raw          (= <WXD_SCHEMA>_01_raw)
# WXD_DSD_ID=<your value>

# ✦ From oc login / cluster discovery
# WXD_OPENSHIFT_API=<your value>
# WXD_OPENSHIFT_NAMESPACE=cpd-instance
# WXD_OPENSHIFT_CONSOLE=<your value>
# WXD_OPENSHIFT_CONTEXT=          (retired — no longer written or read; oc uses .state/kubeconfig)
# WXD_OC_USER=<your value>
# WXD_CPD_HOST=<your value>
# WXD_CPD_AUTH_URL=<your value>
# WXD_CPD_USERNAME=<your value>
# WXD_CPD_PASSWORD=<your value>

# ✦ API key (never expires; setup keeps a working one) + bearer token
#   (short-lived — `bin/demo token` refreshes it; it never mints a key by itself)
# WXD_API_KEY=<your value>
# WXD_SPARK_BEARER_TOKEN=<your value>

# ✦ Spark engine (auto-discovered from lakehouse REST API)
# WXD_SPARK_ENGINE_ID=<your value>
# WXD_SPARK_ENGINE_IDS=<your value>
#                                            shows all of them; unset = the monitor asks the API itself)
# WXD_SPARK_MONITOR_PORT=8791
# WXD_SPARK_ENGINE_ENDPOINT=<your value>
# WXD_SPARK_APPLICATIONS_ENDPOINT=<your value>
# WXD_SPARK_CATALOG=iceberg_data
# WXD_SPARK_SCHEMA=spark_lh                 (prefix: spark_lh_01_raw … spark_lh_04_gold)
# WXD_SPARK_ASSET_BUCKET=iceberg-bucket
# WXD_SPARK_ASSET_PREFIX=lakehouse_demo
# WXD_SPARK_APPLICATION=
# Optional Spark knobs:
# WXD_SPARK_WXD_APIKEY=<your value>
# WXD_SPARK_FORCE_SUBMIT=false     # true = submit even while the previous application is still running
# WXD_SPARK_RELAY_RETRIES=5        # relay waits for the COMPLETE event: tries ...
# WXD_SPARK_RELAY_WAIT=12          # ... and seconds between tries
# WXD_SPARK_INPUT_BASE=

# ✦ MinIO / object store (read from ibm-lh-minio-secret via oc)
# WXD_OBJECT_STORE_ENDPOINT=<your value>
# WXD_OBJECT_STORE_INTERNAL_ENDPOINT=<your value>
# WXD_OBJECT_STORE_ACCESS_KEY=<your value>
# WXD_OBJECT_STORE_SECRET_KEY=<your value>
# WXD_OBJECT_STORE_REGION=us-east-1
# (object-store TLS follows WXD_SSL_VERIFY — see scripts/lib/tls.py; the old
#  WXD_OBJECT_STORE_SSL_VERIFY is retired: no longer written or read)
# WXD_OBJECT_STORE_AUTO_PORT_FORWARD=true

# ✦ Misc — auto-derived from DEMO_NAME at setup time
# DBT_THREADS=4
# MB_SITE_NAME=ibmas Lakehouse Demo
# MB_DB_NAME=watsonx.data (Presto)

# ─────────────────────────────────────────────────────────────────────────────
#  OPTIONAL KAFKA ADD-ON — streaming shift-left track, no raw layer
#  Nothing here is needed for a normal run. The Connect sink writes straight into the
#  Kafka bronze schema; the Spark merge job builds silver/gold from it (docs/kafka.md).
# ─────────────────────────────────────────────────────────────────────────────
# WXD_KAFKA_SCHEMA=kafka_lh_02_bronze       # Kafka Connect sink target = Kafka bronze; tables bronze_<source>
# WXD_KAFKA_MERGE_SCHEMA=kafka_lh           # prefix of kafka_lh_02_bronze|03_silver|04_gold (also the catalog's Kafka path)
# KAFKA_BOOTSTRAP_SERVERS=localhost:39092    # broker as seen from the host (producer, topics)
# SCHEMA_REGISTRY_URL=http://localhost:38081 # Avro schema registry
# KAFKA_CONNECT_URL=http://localhost:38083   # Kafka Connect REST (connector deploy / status)
# WXD_MDS_REST_URI=<your value>
# WXD_ICEBERG_WAREHOUSE=iceberg_data         # catalog / warehouse name the sink targets

# ─────────────────────────────────────────────────────────────────────────────
#  BEHAVIOUR SWITCHES — all optional, none is needed for a normal run
#  (bin/demo help options · docs/reference/env-vars.md)
# ─────────────────────────────────────────────────────────────────────────────
# DEMO_CONTAINER_CLI=docker        # docker | podman; unset = the first whose daemon answers
# DEMO_UI=plain                    # none = never prompt (menu and run-all -i refuse)
# DEMO_SKIP_PREFLIGHT=1            # = global --skip-preflight (also skips setup's input check)
# DEMO_SKIP_CPD_CHECK=1            # skip only the CPD reachability probe
# DEMO_ASSUME_YES=1                # rotate / token --refresh-key without asking (reset and docker down -v ignore it)
# DEMO_NO_ENV_BACKUP=1             # no .env.backup.<ts>
# DEMO_GOVERNANCE_ROOT=            # the subtree governance --drop and reset remove; default: the first
#                                  # top-level category of governance/ikc/01_categories.csv
# WXD_RA_FRESH_HOURS=24            # run-all --resume freshness window
# WXD_UPLOAD_FORCE=1               # same as upload --force
# WXD_INGEST_FORCE=1               # same as ingest --force
# IKC_DROP_WORKERS=4               # parallel IKC deletes inside reset
# IKC_PUBLISH_WAIT_SECONDS=300     # governance publish gate: how long to wait for a stage's artifacts to be PUBLISHED
#                                  # (poll 5 s); not confirmed -> exit 1 before the next stage
```

### Try it: the configurator

Switch options on and off. It shows the `.env` lines and the start command, switches on what an option needs, lists what gets created for you, and warns about options that do not work together.

<div id="configurator" data-src="../assets/options.json">The configurator needs JavaScript. The tables below list every option.</div>

### Presets

Ready-made combinations. Each one lists what to set and the command to run.

=== "Core only (default)"

    Setup, upload, ingest and dbt. This is `bin/demo run-all` with nothing added, about 13 minutes on the author's cluster (an estimate, not a promise).

    ```bash
    bin/demo run-all
    ```

=== "With governance"

    Adds the IKC governance import, the catalog chain and the reporting database. Plan for more than an hour.

    ```bash
    --enable-governance=true
    ```

    ```bash
    bin/demo run-all --enable-governance
    ```

=== "With catalog and lineage"

    Governance and catalog, plus the local Docker stack so dbt lineage has a Marquez to go to. Manta lineage is added automatically when the cluster has it.

    ```bash
    --enable-governance=true
    --enable-docker=true
    ```

    ```bash
    bin/demo run-all --enable-governance --enable-docker
    ```

=== "With Docker UIs (Marquez, Metabase, OpenMetadata)"

    Starts the local Marquez, Metabase and OpenMetadata next to the core run.

    ```bash
    --enable-docker=true
    ```

    ```bash
    bin/demo run-all --enable-docker
    ```

=== "With Spark path"

    The Spark engine builds the medallion instead of dbt. A real submit is part of `run-all spark`.

    ```bash
    run-all spark=true
    ```

    ```bash
    bin/demo run-all spark
    ```

=== "With Kafka add-on"

    The Kafka path instead of dbt. The Kafka stack joins the Docker network of the first project, so the Docker stack must run too.

    ```bash
    run-all kafka=true
    --enable-docker=true
    ```

    ```bash
    bin/demo run-all kafka --enable-docker
    ```

=== "Full"

    The dbt path with governance, catalog, reporting and Docker UIs. The Spark and Kafka paths are separate runs (one engine per run); start them afterwards with `bin/demo run-all spark` or `bin/demo run-all kafka`.

    ```bash
    --enable-governance=true
    --enable-docker=true
    ```

    ```bash
    bin/demo run-all --enable-governance --enable-docker
    ```

### Every option, by topic

*Required* means the project does not work until you set it. *Default* is what runs when the line is missing or empty. *Relations* say what an option needs, what it creates for you and what it cannot be combined with.

#### Start here (the only settings you must make)

Three values are all a first run needs. Setup finds everything else on the cluster and writes it into `.env` for you. A value that still has the placeholder text counts as not set.

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `WXD_OPENSHIFT_API` | **required** | *your value* | `https://api.cluster.example.com:6443` | The full address of the OpenShift API server, with `https://` and the port. It is the server address, not the name of a kubeconfig context. Setup logs in to it and keeps the login in `.state/kubeconfig`, so your own `~/.kube/config` is never used or changed. | **Also needs** the `oc` command-line tool (not needed with `setup --no-oc`); a workstation that can reach the API on port 6443<br>**Creates** `.state/kubeconfig` (private, mode 0600); `.state/ocp-ca.<api-host>.pem` (the pinned CA of the API server) |
| `WXD_OC_USER` | **required** | *your value* | `kubeadmin` | An OpenShift user with the cluster-admin role. `kubeadmin` is the built-in one; any cluster-admin account works. If you set `WXD_OC_TOKEN`, the token is used instead of user and password. | **Needs** `WXD_OC_PASSWORD` |
| `WXD_OC_PASSWORD` | **required** | *your value* | `<your-password>` | The password of `WXD_OC_USER`. Setup cannot find it for you, because OpenShift stores it only as a hash. It is masked in logs and never put on a command line. |  |

#### Login and credentials

Optional ways to log in, and the keys that setup fetches for you. Do not copy keys from another machine; run `bin/demo setup` or `bin/demo token`.

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `WXD_OC_TOKEN` | optional | *your value* | `sha256~<your-token>` | Log in to OpenShift with a token instead of user and password. When set, it replaces `WXD_OC_USER` and `WXD_OC_PASSWORD`. Copy it from the OpenShift console (your name, then Copy login command). |  |
| `WXD_OPENSHIFT_CA` | optional | *your value* | `/path/to/openshift-ca.pem` | A CA bundle (PEM file) for the OpenShift API server and its login route. Unset, the certificate is pinned the first time setup connects. A changed certificate is then refused until you delete the pin file in `.state/`. |  |
| `WXD_CPD_PASSWORD` | optional | *your value* | `<cpd-admin-password>` | The password of the Cloud Pak for Data (CPD) admin user. Unset, setup reads it from the secret `platform-auth-idp-credentials` through your `oc` login. You need it yourself only with `setup --no-oc`, or to log in to governance and catalog with `--auth password`. | **Also needs** with `setup --no-oc` also the file `watsonx_data/instance_details.json` (copied from the watsonx.data UI) |
| `WXD_CPD_USERNAME` | optional | *your value* | `<cpd-admin-user>` | The name of the CPD admin user. `WXD_USER` is derived from it as `ibmlhapikey_<this>`. Set it only if your CPD uses a different admin name. |  |
| `WXD_API_KEY` | optional | *your value* | `<your-api-key>` | The long-lived CPD API key. Setup fetches it, and keeps a working one that is already in `.env`. Every Python script, the Metabase provisioning and the Kafka sink use it. Setup exits with code 4 when no working key can be found. | **Creates** a CPD API key for the admin user, only when none works (never minted by `bin/demo token` on its own) |
| `WXD_SPARK_BEARER_TOKEN` | optional | *your value* | `<bearer-token>` | A short-lived CPD token used to submit Spark applications and to upload to the object store. `bin/demo token` refreshes it. It never creates an API key by itself. |  |

#### Cluster and connection (written by setup)

Setup discovers these from the cluster. Override one only when your environment differs. A value already in `.env` always wins over discovery.

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `WXD_CPD_HOST` | optional | *your value* | `cpd-cpd-instance.apps.cluster.example.com` | The host name of the CPD web address (found from the `cpd` route). It is also the host of the connection created in the catalog and of the Manta lineage endpoint. |  |
| `WXD_CPD_AUTH_URL` | optional | *your value* | `https://cpd-cpd-instance.apps.cluster.example.com/icp4d-api/v1/authorize` | The CPD authorization address, derived from the host. Used to get a bearer token for governance and catalog calls. |  |
| `WXD_HOST` | optional | *your value* | `cpd-cpd-instance.apps.cluster.example.com` | The host of the Presto endpoint that dbt connects to. Read from `watsonx_data/instance_details.json`. |  |
| `WXD_PORT` | optional | `443` | `443` | The port of the Presto endpoint. dbt reaches it through the CPD host on 443. |  |
| `WXD_USER` | optional | *your value* | `ibmlhapikey_<cpd-admin-user>` | The user name of the dbt and JDBC connection. By default it is `ibmlhapikey_` plus `WXD_CPD_USERNAME`; the API key is the password. |  |
| `WXD_INSTANCE_ID` | optional | *your value* | `<instance-id>` | The id of your watsonx.data instance, sent as the `LhInstanceId` header. dbt and Spark submit need it. Its presence in `.env` also tells setup that this `.env` is not new, so the old CPD object names are kept (see the CPD object names group). |  |
| `WXD_PRESTO_ENGINE_ID` | optional | *your value* | `presto-01` | The id of the Presto engine. It can change when the engine is created again, so run `bin/demo setup` after a re-provision. |  |
| `WXD_SSL_VERIFY` | optional | *your value* | `/path/to/certs/watsonxdata-ca.pem` | The one TLS decision of every script. Either the path of a CA bundle (setup writes `certs/watsonxdata-ca.pem`), or `false` to switch verification off on purpose. The object store, dbt and Metabase follow it. | **Creates** `certs/watsonxdata-ca.pem` (written by setup) |
| `WXD_CATALOG` | optional | `iceberg_data` | `iceberg_data` | The Iceberg catalog in watsonx.data that holds all demo schemas. The Kafka sink warehouse and Metabase default to it. |  |
| `WXD_OPENSHIFT_NAMESPACE` | optional | `cpd-instance` | `cpd-instance` | The OpenShift namespace of CPD. Used for `oc` calls, to build the MDS and MinIO addresses and by `ru-metric`. |  |
| `WXD_OPENSHIFT_CONSOLE` | optional | *your value* | `https://console-openshift-console.apps.cluster.example.com` | The address of the OpenShift web console. Shown by `bin/demo status`. |  |
| `WXD_OPENSHIFT_CONTEXT` | optional | none | `unused` | Retired. It is no longer written or read; `oc` uses `.state/kubeconfig`. Delete it if you find it in an old `.env`. |  |
| `WXD_DSD_ID` | optional | *your value* | `<dsd-id>` | The id of the Presto data source definition (DSD). Written by `bin/demo catalog`. The Manta lineage emitter uses it to resolve datasets. |  |

#### Object store (MinIO)

MinIO holds the raw CSV files and the Spark application. Setup reads its keys from the secret `ibm-lh-minio-secret`.

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `WXD_OBJECT_STORE_ENDPOINT` | optional | *your value* | `https://ibm-lh-minio-route-cpd-instance.apps.cluster.example.com` | The MinIO address as your workstation sees it. Setup writes the HTTPS route; it falls back to the port-forward address `http://127.0.0.1:19000` when the route is not reachable. The MinIO route is HTTPS only. | **Also needs** a route or a working `oc port-forward` to MinIO |
| `WXD_OBJECT_STORE_INTERNAL_ENDPOINT` | optional | *your value* | `http://ibm-lh-lakehouse-minio-svc.cpd-instance.svc:9000` | The MinIO address inside the cluster. Spark jobs use it. |  |
| `WXD_OBJECT_STORE_ACCESS_KEY` | optional | *your value* | `<access-key>` | The MinIO access key, read from the secret `ibm-lh-minio-secret` through `oc`. |  |
| `WXD_OBJECT_STORE_SECRET_KEY` | optional | *your value* | `<secret-key>` | The MinIO secret key, read from the same secret. |  |
| `WXD_OBJECT_STORE_REGION` | optional | `us-east-1` | `us-east-1` | The S3 region name passed to the S3 client. MinIO ignores the value, but the client needs one. |  |
| `WXD_OBJECT_STORE_AUTO_PORT_FORWARD` | optional | `true` | `true` | Whether upload and ingest may start an `oc port-forward` to MinIO by themselves when the endpoint is not reachable. **On:** Upload and ingest open the port-forward (local port 19000) when needed and close it again. **Off:** Nothing is forwarded for you. A MinIO endpoint that does not answer makes the step fail. | **Also needs** a valid `oc` login in `.state/kubeconfig` |

#### Schemas, dbt and ingestion

Three families of schemas share one catalog: dbt (`<WXD_SCHEMA>_01_raw` to `_04_gold`), Spark (`<WXD_SPARK_SCHEMA>_...`) and Kafka (`<WXD_KAFKA_MERGE_SCHEMA>_02_bronze` to `_04_gold`). Table names are the same in all three.

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `WXD_SCHEMA` | optional | `dbt_lh` | `dbt_lh2` | The prefix of the dbt schemas. Every layer is derived from it, so a different value gives your run its own namespace in the shared catalog. | **Creates** schemas `<prefix>_01_raw`, `<prefix>_02_bronze`, `<prefix>_03_silver`, `<prefix>_04_gold` |
| `WXD_INGEST_SCHEMA` | optional | `<WXD_SCHEMA>_01_raw` | `dbt_lh_01_raw` | The schema where `bin/demo ingest` writes the raw tables. With `ingest --target spark` it is the Spark raw schema instead. | **Creates** the four raw Iceberg tables, loaded by cpdctl Spark jobs |
| `WXD_GOLD_MATERIALIZED` | optional | `view` | `table` | How the gold layer is built when a model does not say it itself. `view` is fast; `table` is stored. A model's own setting wins, so `gold_production_quality_kpi` stays a table. Materialized views are not supported. |  |
| `DBT_THREADS` | optional | `4` | `2` | The number of dbt threads in the profile. `run-all` passes `--threads 1` for its dbt stage on its own, so this applies to the dbt commands you start by hand. |  |
| `WXD_RAW_SCHEMA` | optional | none | `my_raw` | Overrides the name of the dbt raw schema for one layer. Normally the name comes from `WXD_SCHEMA`. |  |
| `WXD_BRONZE_SCHEMA` | optional | none | `my_bronze` | Overrides the name of the dbt bronze schema. |  |
| `WXD_SILVER_SCHEMA` | optional | none | `my_silver` | Overrides the name of the dbt silver schema. |  |
| `WXD_GOLD_SCHEMA` | optional | none | `my_gold` | Overrides the name of the dbt gold schema. |  |
| `WXD_METABASE_SCHEMA` | optional | none | `dbt_lh_04_gold` | Changes the schema that the Metabase dashboards read. | **Also needs** the local Docker stack (Metabase) |
| `WXD_INGEST_ATTEMPTS` | optional | `2` | `3` | How many times a failed ingest job is tried again. |  |
| `WXD_INGEST_RETRY_DELAY` | optional | `30` | `60` | The pause in seconds between ingest attempts. |  |
| `WXD_CPDCTL_PROFILE` | optional | `wxd-demo` | `wxd-demo-ikc` | The name of the cpdctl profile in `~/.cpdctl.config.json`. That file is shared by every project on your computer, so give each demo its own profile name when two demos run on one cluster. |  |
| `WXD_CPDCTL_USER` | optional | none | `wxd-demo-ikc_user` | The user entry that goes with the cpdctl profile. Set it together with `WXD_CPDCTL_PROFILE`. | **Needs** `WXD_CPDCTL_PROFILE` |

#### Spark path

The optional Spark path builds the same medallion with Spark jobs. A real submit needs the endpoint of the Spark applications API and the instance id; there are no built-in defaults for them.

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `WXD_SPARK_DRY_RUN` | optional | `true` | `true` | Whether `bin/demo spark submit` only shows what it would send. Setup writes `true`. A `false` stored in `.env` alone does not submit; you must pass `--submit` (or type `WXD_SPARK_DRY_RUN=false` on the command line). **On:** Spark submit is a dry run. It checks the configuration and sends nothing. **Off:** Spark submit sends the application, but only when you also pass `--submit` or set the variable on the command line. |  |
| `WXD_SPARK_SCHEMA` | optional | `spark_lh` | `spark_lh2` | The prefix of the Spark schemas (`spark_lh_01_raw` to `spark_lh_04_gold`). | **Creates** schemas `<prefix>_01_raw` to `<prefix>_04_gold` |
| `WXD_SPARK_CATALOG` | optional | `iceberg_data` | `iceberg_data` | The Iceberg catalog the Spark jobs write to. |  |
| `WXD_SPARK_ENGINE_ID` | optional | *your value* | `spark-01` | The id of the watsonx.data Spark engine. Discovered from `watsonx_data/spark_details.json`. | **Also needs** a Spark engine registered in watsonx.data |
| `WXD_SPARK_ENGINE_IDS` | optional | *your value* | `spark-01,spark-02` | Every Spark engine of the instance, as a comma list. `bin/demo spark monitor` shows all of them. Unset, the monitor asks the API itself. |  |
| `WXD_SPARK_ENGINE_ENDPOINT` | optional | *your value* | `https://cpd-cpd-instance.apps.cluster.example.com/lakehouse/api/v3/spark_engines/spark-01` | The address of the Spark engine. Discovered by setup. |  |
| `WXD_SPARK_APPLICATIONS_ENDPOINT` | optional | *your value* | `https://cpd-cpd-instance.apps.cluster.example.com/lakehouse/api/v3/spark_engines/spark-01/applications` | The address where Spark applications are submitted. A real submit fails without it. | **Needs** `WXD_INSTANCE_ID` |
| `WXD_SPARK_MONITOR_PORT` | optional | `8791` | `8791` | The local port of the Spark monitor page (`bin/demo spark monitor`, on 127.0.0.1). |  |
| `WXD_SPARK_ASSET_BUCKET` | optional | `iceberg-bucket` | `iceberg-bucket` | The MinIO bucket that holds the raw CSV files and the Spark application. |  |
| `WXD_SPARK_ASSET_PREFIX` | optional | `lakehouse_demo` | `lakehouse_demo` | The folder (prefix) inside the bucket. Give each demo its own prefix when two demos share a bucket. | **Creates** objects under `s3a://<bucket>/<prefix>/` (CSV files in `raw/`, the job in `app/`) |
| `WXD_SPARK_APPLICATION` | optional | `s3a://<bucket>/<prefix>/app/load_medallion.py` | `s3a://iceberg-bucket/lakehouse_demo/app/load_medallion.py` | The main script of the Spark job. Unset, it is built from the bucket and prefix. |  |
| `WXD_SPARK_INPUT_BASE` | optional | `s3a://<bucket>/<prefix>/raw` | `s3a://iceberg-bucket/lakehouse_demo/raw` | Where the Spark job reads the raw files. Unset, it is built from the bucket and prefix. |  |
| `WXD_SPARK_WXD_APIKEY` | optional | *your value* | `<encoded-api-key>` | A pre-encoded value for `spark.hadoop.wxd.apiKey`. Normally derived from `WXD_API_KEY`; set it only to override that. |  |
| `WXD_SPARK_FORCE_SUBMIT` | optional | `false` | `true` | Whether to submit even while the previous application is still running. **On:** A new application is submitted without waiting for the running one. **Off:** Submit refuses while a previous application of this demo is running. |  |
| `WXD_SPARK_RELAY_RETRIES` | optional | `5` | `10` | How many times the lineage relay checks for the COMPLETE event of a Spark application. |  |
| `WXD_SPARK_RELAY_WAIT` | optional | `12` | `20` | The seconds between those checks. |  |
| `WXD_SPARK_WAIT` | optional | none | `true` | Whether the submit waits for the final state. `false` is refused by `run-all spark` and `run-all kafka`, because the next stage needs the result. |  |
| `WXD_SPARK_MERGE_APPLICATION` | optional | none | `s3a://iceberg-bucket/lakehouse_demo/app/merge_medallion.py` | The main script of the Spark merge job of the Kafka path. |  |
| `WXD_SPARK_DRIVER_MEMORY` | optional | `2G` | `4G` | Memory of the Spark driver. |  |
| `WXD_SPARK_EXECUTOR_MEMORY` | optional | `2G` | `4G` | Memory of each Spark executor. |  |
| `WXD_SPARK_EXECUTOR_CORES` | optional | `1` | `2` | Cores of each executor. |  |
| `WXD_SPARK_DRIVER_CORES` | optional | `1` | `2` | Cores of the driver. |  |
| `WXD_SPARK_SHUFFLE_PARTITIONS` | optional | `8` | `16` | The number of shuffle partitions of the job. |  |
| `WXD_SPARK_TIMEZONE` | optional | `UTC` | `Europe/Berlin` | The session time zone of the Spark job. |  |
| `WXD_SPARK_ANSI` | optional | `false` | `true` | Whether Spark runs with ANSI SQL mode. **On:** Spark uses strict ANSI rules, so invalid casts fail instead of returning null. **Off:** Spark uses its default, lenient behaviour. |  |
| `WXD_SPARK_ALLOW_OTHER_SCHEMAS` | optional | none | `true` | Lets a Spark job write outside the `spark_lh` schemas. Off unless you set it. |  |
| `OPENLINEAGE_SPARK_JAR_VERSION` | optional | `1.55.0` | `latest` | The version of the OpenLineage Spark jar. `latest` asks Maven Central. | **Also needs** internet access to Maven Central when set to `latest` |
| `OPENLINEAGE_SPARK_JAR_SCALA` | optional | `2.13` | `2.13` | The Scala version of that jar. |  |

#### Kafka add-on

The optional Kafka track has no raw layer. A Kafka Connect sink writes the bronze schema straight into the watsonx.data Iceberg catalog; a Spark merge job builds silver and gold. Having any `KAFKA_*` key in `.env` makes status and preflight show the add-on.

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `WXD_KAFKA_SCHEMA` | optional | `kafka_lh_02_bronze` | `kafka_lh_02_bronze` | The bronze schema the Connect sink writes to. Its presence in `.env` marks the add-on as in use. | **Also needs** the Kafka add-on stack (`bin/demo kafka up`)<br>**Creates** schema `kafka_lh_02_bronze` with `bronze_<source>` tables |
| `WXD_KAFKA_MERGE_SCHEMA` | optional | `kafka_lh` | `kafka_lh` | The prefix of the Kafka schemas `kafka_lh_02_bronze`, `_03_silver` and `_04_gold`. The catalog's Kafka path uses it too. | **Creates** schemas `<prefix>_03_silver` and `<prefix>_04_gold` (written by the Spark merge) |
| `KAFKA_BOOTSTRAP_SERVERS` | optional | `localhost:39092` | `localhost:39092` | The Kafka broker as seen from your workstation (producer and topic commands). |  |
| `SCHEMA_REGISTRY_URL` | optional | `http://localhost:38081` | `http://localhost:38081` | The address of the Avro schema registry. |  |
| `KAFKA_CONNECT_URL` | optional | `http://localhost:38083` | `http://localhost:38083` | The Kafka Connect REST address, used to deploy and check the connectors. |  |
| `WXD_MDS_REST_URI` | optional | *your value* | `https://ibm-lh-lakehouse-mds-rest-cpd-instance.apps.cluster.example.com/mds/iceberg` | The address of the watsonx.data metadata service (Iceberg REST catalog) the Connect sink writes to. Derived from the namespace and the apps domain when unset. Your computer must resolve this host name (VPN or `/etc/hosts`). | **Also needs** a route to the MDS REST service that your workstation can resolve |
| `WXD_ICEBERG_WAREHOUSE` | optional | `iceberg_data` | `iceberg_data` | The catalog (warehouse) name the sink targets. Defaults to `WXD_CATALOG`. |  |
| `WXD_KAFKA_MERGE_SILVER_SCHEMA` | optional | none | `kafka_lh_03_silver` | Overrides the silver schema of the Spark merge job. |  |
| `WXD_KAFKA_MERGE_GOLD_SCHEMA` | optional | none | `kafka_lh_04_gold` | Overrides the gold schema of the Spark merge job. |  |
| `WXD_KAFKA_MERGE_GOLD_MODE` | optional | `merge` | `overwrite` | How the merge job writes gold, `merge` or `overwrite`. |  |
| `WXD_KAFKA_MERGE_ALLOW_DBT_SCHEMAS` | optional | `false` | `true` | Whether the merge job may write into the dbt or Spark schemas. **On:** The merge job may write into schemas of the other paths. Use with care. **Off:** The merge job refuses to write outside the Kafka schemas. |  |
| `KAFKA_PLATFORM` | optional | `linux/amd64` | `linux/arm64` | The container platform of the Kafka images. Use `linux/arm64` on Apple silicon. |  |
| `KAFKA_TRUSTSTORE_PASSWORD` | optional | *your value* | `<truststore-password>` | The password of the Java trust store `certs/cacerts.jks` that Kafka Connect uses to trust the cluster CA. A lab default is built in. |  |
| `KAFKA_SECRETS_DIR` | optional | `.state/kafka-secrets` | `.state/kafka-secrets` | The folder of private files that Kafka Connect reads secrets from (mode 600). |  |
| `KAFKA_ICEBERG_CONTROL_TOPIC` | optional | `mfg-iceberg-control` | `mfg-iceberg-control` | The control topic of the Iceberg sink. Two Kafka add-ons on one broker need different names. |  |
| `KAFKA_ICEBERG_COMMIT_INTERVAL_MS` | optional | `30000` | `10000` | How often the sink commits to Iceberg, in milliseconds. |  |
| `KAFKA_ICEBERG_COMMIT_TIMEOUT_MS` | optional | `60000` | `120000` | How long a sink commit may take, in milliseconds. |  |
| `KAFKA_TOPIC_PARTITIONS` | optional | `1` | `3` | The number of partitions of each data topic (`mfg.raw.<entity>`). | **Creates** four data topics `mfg.raw.<entity>` (topics are never created automatically by the broker) |
| `KAFKA_VERIFY_WAIT` | optional | `300` | `600` | Seconds that `bin/demo kafka run` waits until the data has landed in Iceberg. |  |

#### CPD object names, governance and catalog

The catalog, project, connection, metadata import (MDI), metadata enrichment (MDE) and data source definition (DSD) are found by name, never by id. A fresh `.env` derives all names from `DEMO_NAME`. Objects the demo creates carry `[owner:<DEMO_NAME>]` in their description, and drops delete only those.

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `DEMO_NAME` | optional | `ibmas-lakehouse-demo` | `ibmas-lakehouse-demo-b` | The identity of this demo. It is the owner marker on every CPD object, the prefix of the object names on a fresh `.env`, and the same string as the local Docker Compose project name. Pick a unique value when several demos share one cluster. | **Creates** the owner marker `[owner:<DEMO_NAME>]` in the description of every CPD object |
| `WXD_CPD_PROJECT` | optional | `<DEMO_NAME>-project` | `my-demo-project` | The CPD project that holds the metadata imports and enrichments. Adopted by name; a different name creates a new project. Older `.env` files keep `ibmas-dlh-medallion-project`. | **Creates** CPD project (also the DataStage project by default) |
| `WXD_CPD_CATALOG` | optional | `<DEMO_NAME>-catalog` | `my-demo-catalog` | The governed catalog that `bin/demo catalog --publish` fills. | **Creates** CPD catalog, only with `catalog --publish` |
| `WXD_CPD_CONNECTION` | optional | `<DEMO_NAME>-presto-con` | `my-demo-presto-con` | The platform connection to watsonx.data Presto. | **Creates** CPD platform connection |
| `WXD_CPD_DSD` | optional | `<DEMO_NAME>-presto-dsd` | `my-demo-presto-dsd` | The data source definition of the Presto engine. Manta lineage needs it to match datasets. | **Creates** Presto data source definition (also by `catalog --dsd-only`) |
| `WXD_CPD_MDI` | optional | `<DEMO_NAME>-mdi` | `my-demo-mdi` | The base name of the metadata imports. Each path appends its own suffix, so the base name alone is never used. |  |
| `WXD_CPD_MDE` | optional | `<DEMO_NAME>-mde` | `my-demo-mde` | The base name of the metadata enrichments. Each path appends its own suffix. |  |
| `WXD_CPD_MDI_DBT` | optional | `<WXD_CPD_MDI>-dbt` | `my-demo-mdi-dbt` | The metadata import of the dbt schemas. | **Creates** metadata import for the dbt use case |
| `WXD_CPD_MDE_DBT` | optional | `<WXD_CPD_MDE>-dbt` | `my-demo-mde-dbt` | The metadata enrichment of the dbt schemas. | **Creates** metadata enrichment for the dbt use case |
| `WXD_CPD_MDI_SPARK` | optional | `<WXD_CPD_MDI>-spark` | `my-demo-mdi-spark` | The metadata import of the Spark schemas. | **Creates** metadata import for the Spark use case |
| `WXD_CPD_MDE_SPARK` | optional | `<WXD_CPD_MDE>-spark` | `my-demo-mde-spark` | The metadata enrichment of the Spark schemas. | **Creates** metadata enrichment for the Spark use case |
| `WXD_CPD_MDI_KAFKA` | optional | `<WXD_CPD_MDI>-kafka` | `my-demo-mdi-kafka` | The metadata import of the Kafka schemas. | **Creates** metadata import for the Kafka use case |
| `WXD_CPD_MDE_KAFKA` | optional | `<WXD_CPD_MDE>-kafka` | `my-demo-mde-kafka` | The metadata enrichment of the Kafka schemas. | **Creates** metadata enrichment for the Kafka use case |
| `WXD_CPD_MDE_LLM_TERMS` | optional | `true` | `true` | The project setting "Gen AI based term assignment" of the metadata enrichment. **On:** The setting is switched on in the enrichment. It needs an AI service on the platform; the effect on a cluster without a foundation model is not verified. **Off:** Terms are assigned only by data classes and rules, without the Gen AI step. |  |
| `WXD_CPD_MDE_EXPAND` | optional | none | `true` | Adds the semantic expansion objective to the enrichment. Off by default, because it needs a foundation model that the cluster may not have. | **Also needs** a foundation model on the cluster |
| `DEMO_GOVERNANCE_CATEGORIES` | optional | `all categories in governance/ikc/01_categories.csv` | `Manufacturing Lakehouse,Qualität` | A comma list of governance categories that limits the term assignment in the enrichment. Unset, every category of the CSV is used. |  |
| `DEMO_GOVERNANCE_ROOT` | optional | `the first top-level category of 01_categories.csv` | `Manufacturing Lakehouse` | The glossary subtree that `bin/demo governance --drop` and `reset` remove. Nothing outside it is touched. |  |
| `IKC_PUBLISH_WAIT_SECONDS` | optional | `300` | `600` | How long the governance publish step waits (it polls every 5 seconds) until the artifacts of a stage are PUBLISHED. If they are not, the command exits with code 1 before the next stage. |  |
| `IKC_DROP_WORKERS` | optional | `4` | `2` | The number of parallel deletes inside `bin/demo reset`. `governance --drop-workers` has its own default of 1. |  |

#### Reporting database and DataStage

The optional reporting PostgreSQL runs inside the cluster (namespace `cpd-postgres`) and is registered in IKC as a reporting data mart. It is deployed by the `reporting` stage, which `run-all` runs only with `--enable-governance`.

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `WXD_CPD_PG_CONNECTION` | optional | `<DEMO_NAME>-reporting-pg-con` | `my-demo-reporting-pg-con` | The CPD connection to the reporting PostgreSQL. | **Creates** CPD connection to the reporting PostgreSQL |
| `WXD_CPD_PG_DSD` | optional | `<DEMO_NAME>-reporting-pg-dsd` | `my-demo-reporting-pg-dsd` | The data source definition of the reporting PostgreSQL. | **Creates** data source definition for the reporting PostgreSQL |
| `WXD_REPORTING_PG_PASSWORD` | optional | *your value* | `<reporting-db-password>` | The password of the reporting database user. Left empty, a random one is generated into `.env`. It is never the CPD password. | **Creates** a random password in `.env` when empty |
| `WXD_REPORTING_PG_ZONE_SCHEMA` | optional | `manufacturing` | `manufacturing` | The name of the IKC reporting zone that the data mart is registered under. |  |
| `WXD_DATASTAGE_PROJECT_NAME` | optional | `the value of WXD_CPD_PROJECT` | `my-demo-project` | The CPD project used by the optional DataStage commands. Written by setup. If it is missing, an old default name is used. |  |
| `WXD_DATASTAGE_PROJECT_ID` | optional | *your value* | `<project-id>` | The id of the DataStage project. Blank means the DataStage scripts look it up by name. |  |
| `WXD_DATASTAGE_CONNECTION_ID` | optional | *your value* | `<connection-id>` | The id of the DataStage connection. Blank means lookup by name. |  |

#### Lineage (OpenLineage, Marquez, Manta)

dbt runs on your workstation and sends lineage to the local Docker Marquez. Spark runs in the cluster and cannot reach your laptop, so it needs an address inside the cluster. If IBM Manta Data Lineage is installed, events go there too.

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `OPENLINEAGE_URL` | optional | `http://localhost:5020` | `http://localhost:5020` | The local Docker Marquez that dbt and Kafka events go to. Setup writes this address on every run. If the Docker stack is down, lineage to Marquez is skipped with a warning. | **Also needs** the local Docker stack (`bin/demo docker up`) |
| `OPENLINEAGE_NAMESPACE` | optional | `dbt_lh` | `dbt_lh` | The OpenLineage job namespace of dbt. It equals `WXD_SCHEMA` by default. The three paths must never share a namespace. | **Not together with** `OPENLINEAGE_SPARK_NAMESPACE` |
| `OPENLINEAGE_SPARK_URL` | optional | *your value* | `http://marquez.<namespace>.svc.cluster.local:5000` | Where Spark sends lineage. It must be an address that a pod inside the cluster can reach. Unset, `submit_job.py` fills it in by itself. | **Also needs** Marquez installed in the cluster (`docker/ocp/install-marquez-ocp.sh`, run by hand) |
| `OPENLINEAGE_SPARK_COMPOSITE` | optional | `false` | `true` | Whether Spark sends to Marquez and Manta at once through the OpenLineage composite transport. Not proven on this cluster. **On:** Spark tries to send to both backends. Check both ends yourself. **Off:** Spark sends to one backend only (see `OPENLINEAGE_SPARK_PRIMARY`). | **Not together with** `OPENLINEAGE_SPARK_PRIMARY` |
| `OPENLINEAGE_SPARK_PRIMARY` | optional | `marquez` | `manta` | Which single backend Spark sends to when both Marquez and Manta answer, `marquez` or `manta`. |  |
| `OPENLINEAGE_SPARK_ENABLED` | optional | `true` | `true` | Whether the OpenLineage listener is added to Spark applications. **On:** Spark applications send lineage events. **Off:** No Spark lineage is sent. |  |
| `OPENLINEAGE_SPARK_NAMESPACE` | optional | `spark_lh` | `spark_lh` | The OpenLineage job namespace of the Spark path. |  |
| `OPENLINEAGE_KAFKA_NAMESPACE` | optional | `kafka_lh` | `kafka_lh` | The OpenLineage job namespace of the Kafka merge job. |  |
| `OPENLINEAGE_OCP_URL` | optional | none | `https://marquez-api.apps.cluster.example.com` | The address of the OpenShift Marquez. Written only when a route `marquez-api` exists; otherwise derived from the CPD host. | **Also needs** Marquez installed in the cluster by hand (`docker/ocp/install-marquez-ocp.sh`) |
| `MARQUEZ_NAMESPACE` | optional | `lakehouse-marquez` | `lakehouse-marquez` | The OpenShift namespace of the in-cluster Marquez. It carries an owner label, and `bin/demo reset` deletes it. |  |
| `OPENLINEAGE_MANTA_URL` | optional | *your value* | `https://cpd-cpd-instance.apps.cluster.example.com` | The base address of the IBM Manta scanner service. Setup writes it only when the `gov_lineage` service answers with HTTP 200. Remove it to switch Manta off. | **Also needs** IBM Manta Data Lineage installed in CPD; a working `WXD_API_KEY`; the Presto DSD (`bin/demo catalog --dsd-only`) so datasets resolve |
| `OPENLINEAGE_MANTA_ENDPOINT` | optional | `/gov_lineage/v2/lineage_events/openlineage` | `/gov_lineage/v2/lineage_events/openlineage` | The path of the Manta lineage endpoint, added to `OPENLINEAGE_MANTA_URL`. | **Needs** `OPENLINEAGE_MANTA_URL` |
| `LINEAGE_STRICT` | optional | `0` | `1` | Set to `1` to make `bin/demo dbt run` and `dbt build` fail (exit 1) when lineage was not delivered. By default a lineage problem is only a warning. |  |

#### Local Docker services (Metabase, OpenMetadata)

The local stack (Marquez, Metabase, OpenMetadata) is started by `bin/demo docker up` or `--enable-docker`. Docker Compose does not read `.env` by itself in this project; `bin/demo docker` exports it. Changing one of these values recreates the affected containers on the next `docker up`.

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `MB_SETUP_EMAIL` | optional | *your value* | `<admin-email>` | The e-mail of the Metabase admin user, created on first start. The page is bound to 127.0.0.1:3003 only. | **Also needs** the local Docker stack |
| `MB_SETUP_PASSWORD` | optional | *your value* | `<metabase-admin-password>` | The Metabase admin password. Leave it unset: the first `bin/demo docker up` of a new stack writes a random one here and never prints it. A stack that was created earlier keeps its own password. | **Creates** a random password in `.env` on the first start of a new stack |
| `MB_SITE_NAME` | optional | `ibmas Lakehouse Demo` | `My Lakehouse Demo` | The site name shown in Metabase. |  |
| `MB_DB_NAME` | optional | `watsonx.data (Presto)` | `watsonx.data (Presto)` | The name of the Presto connection inside Metabase. |  |
| `MB_USE_CASES` | optional | `dbt,spark,kafka` | `dbt` | Which dashboards are built. Others are left alone (set `MB_ARCHIVE_UNSELECTED=true` to archive them). | **Needs** `--enable-docker` |
| `MB_ARCHIVE_UNSELECTED` | optional | `false` | `true` | Whether dashboards of use cases not in `MB_USE_CASES` are archived. **On:** Dashboards of the other use cases are archived in Metabase. **Off:** Dashboards of the other use cases stay as they are. |  |
| `OM_AUTO_INGEST` | optional | `0` | `1` | Set to `1` to run OpenMetadata pass 2 after every dbt run (also `dbt docs generate`; about 75 seconds more). | **Needs** `--enable-docker`<br>**Also needs** the OpenMetadata containers running |
| `OM_FERNET_KEY` | optional | *your value* | `<fernet-key>` | The key OpenMetadata uses for its stored secrets. It is generated once per machine. If you lose it, the OpenMetadata database cannot be read any more. | **Creates** a key in `.env`, once per machine |
| `OPENMETADATA_URL` | optional | `http://localhost:8595` | `http://localhost:8595` | The OpenMetadata API address used by the seed scripts. |  |
| `DEMO_CONTAINER_CLI` | optional | `the first runtime whose daemon answers` | `podman` | Which container runtime to use, `docker` or `podman`. Unset, the first one that answers is used. | **Also needs** Docker (OrbStack) or Podman with `compose` |

#### Behaviour switches of bin/demo

All optional. None is needed for a normal run. Most are `1` for on.

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `DEMO_UI` | optional | none | `plain` | `plain` uses plain output. `none` never asks anything; the menu and `run-all -i` then refuse to start. |  |
| `DEMO_SKIP_PREFLIGHT` | optional | none | `1` | Same as the global `--skip-preflight`. It also skips the input check of `setup`. |  |
| `DEMO_SKIP_CPD_CHECK` | optional | none | `1` | Skips only the CPD reachability probe (about 8 seconds). |  |
| `DEMO_ASSUME_YES` | optional | none | `1` | Lets `rotate` and `token --refresh-key` run without asking. `reset` and `docker down -v` ignore it and still ask. |  |
| `DEMO_NO_ENV_BACKUP` | optional | none | `1` | Do not write `.env.backup.<timestamp>` before changing `.env`. Without this, the newest 5 backups are kept. |  |
| `WXD_RA_FRESH_HOURS` | optional | `24` | `48` | How old a finished stage may be for `run-all --resume` to skip it, in hours. |  |
| `WXD_UPLOAD_FORCE` | optional | none | `1` | Same as `upload --force`: upload again even if the files are unchanged. |  |
| `WXD_INGEST_FORCE` | optional | none | `1` | Same as `ingest --force`: load the raw tables again. |  |
| `DEMO_DEBUG` | optional | none | `1` | Same as the global `--debug`. More output. |  |
| `DEMO_COLOR` | optional | none | `0` | Colour in the output. The global `--no-color` switches it off. Exact values are not verified. |  |
| `DEMO_ASCII` | optional | none | `1` | Plain ASCII characters instead of symbols (same as `--ascii`). |  |
| `DEMO_TIMESTAMPS` | optional | none | `elapsed` | Timestamps in the output, `1`, `0` or `elapsed`. The global `--no-timestamps` switches them off. |  |
| `DEMO_LOG` | optional | none | `/path/to/demo.log` | Where the log of a command is written (same as `--log FILE`). |  |
| `DEMO_NO_LOG` | optional | none | `1` | Write no log file (same as `--no-log`). |  |
| `DEMO_NO_HISTORY` | optional | none | `1` | Do not record the run history. |  |
| `DEMO_SKIP_VALIDATE` | optional | none | `1` | Skips the check of command options. Unknown options are then not rejected up front. |  |
| `WXD_PYTHON` | optional | none | `/path/to/python3` | The Python the scripts use instead of the one in `.venv`. |  |
| `DBT_PROFILES_DIR` | optional | `01-dbt/profiles` | `01-dbt/profiles` | The folder of the dbt profile. |  |
| `DBT_TARGET_PATH` | optional | `<repo>/target` | `target` | Where dbt writes its `target` folder, including the manifest. |  |

#### Switches of bin/demo run-all

These are words and flags of the start command, not lines in `.env`. The base command is `bin/demo run-all`. Without any of them, `run-all` runs setup, upload, ingest and dbt. Other commands and their flags are listed in the [command reference](reference/commands.md).

| Setting | Required? | Default | Example | What it changes | Relations |
|---|---|---|---|---|---|
| `spark` | optional | none | `true` | Runs the Spark path instead of dbt. One engine per run; naming two engines exits with code 2. **On:** `run-all` runs upload, `ingest --target spark`, `spark submit --submit` and the lineage relay. **Off:** The dbt path runs. | **Also needs** a Spark engine registered in watsonx.data; `WXD_SPARK_APPLICATIONS_ENDPOINT` and `WXD_INSTANCE_ID` (setup fills them)<br>**Creates** schemas `spark_lh_01_raw` to `spark_lh_04_gold`; the Spark application and CSV files in MinIO<br>**Not together with** `run-all kafka` |
| `kafka` | optional | none | `true` | Runs the Kafka path instead of dbt. One engine per run. **On:** `run-all` runs `kafka run` (produce, Connect sink, verify) and then the Spark merge job and the lineage relay. **Off:** The dbt path runs. | **Needs** `--enable-docker`<br>**Also needs** the Docker network `ibmas-lakehouse-demo_lakehouse` of the first project (the Kafka stack joins it); a route to the MDS REST service and to MinIO that your computer can resolve; about 160 MB download of the Iceberg sink plugin on first start<br>**Creates** compose project `ibmas-lakehouse-demo-kafka-addon` (Kafka, Schema Registry, Connect, kafbat UI); volume `mfg-kafka-data`; topics `mfg.raw.<entity>` (4); schemas `kafka_lh_02_bronze`, `kafka_lh_03_silver`, `kafka_lh_04_gold`<br>**Not together with** `run-all spark` |
| `--enable-governance` | optional | none | `true` | Adds the stages governance, catalog and reporting. **On:** Adds about an hour: the IKC governance CSV import and publish, the catalog chain (connection, project, import, enrichment, data source definition) and the reporting database. **Off:** The data pipeline runs alone. No glossary, no enrichment, no terms on columns, no reporting database. | **Also needs** IBM Knowledge Catalog with a governance tenant that is READY; a CPD user with the rights `author_governance_artifacts` and `manage_governance_workflow`; the watsonx.data Presto engine<br>**Creates** categories, terms, classifications, data classes and rules in IKC; CPD project, platform connection, metadata imports and enrichments, Presto data source definition; in-cluster PostgreSQL (namespace `cpd-postgres`, deployment `reporting-postgres`, 5 Gi volume) and the group `ibmas-demo-reporting` |
| `--enable-docker` | optional | none | `true` | Adds the stage docker. `--enable-docker=metabase,marquez,openmetadata` starts only the named parts. **On:** The local stack (Marquez, Metabase, OpenMetadata) starts. Everything is bound to 127.0.0.1. **Off:** No local containers. dbt lineage to the local Marquez is skipped with a warning, and there are no Metabase dashboards. | **Also needs** Docker (OrbStack) or Podman with `compose`; free local ports 5020, 5022, 3002, 3003, 8595, 8596, 8097, 9230 and 9330<br>**Creates** compose project `ibmas-lakehouse-demo` and its network `ibmas-lakehouse-demo_lakehouse`; volumes `marquez-db-data`, `metabase-db-data`, `om-mysql-data`, `om-es-data`, `om-ingestion-*` |
| `--resume` | optional | none | `true` | Skips stages that finished fresh in an earlier run. The window is `WXD_RA_FRESH_HOURS` (or `--max-age H`). Alias `--skip-done`. **On:** Finished, fresh stages are skipped. Use it after a failure. **Off:** Every selected stage runs. |  |
| `--from` | optional | none | `ingest` | Start at this stage and run the rest. Stages are setup, docker, upload, ingest, dbt, spark, kafka, governance, catalog, reporting. |  |
| `--until` | optional | none | `dbt` | Stop after this stage. |  |
| `--only` | optional | none | `ingest,dbt` | Run only these stages (comma list). |  |
| `--skip` | optional | none | `upload` | Leave these stages out (comma list). |  |
| `--plan` | optional | none | `true` | Shows the stage table with time estimates and runs nothing. Same as `--list` and `--dry-run`. It takes no lock and writes no log. **On:** Only the plan is printed. **Off:** The stages run. |  |
| `--strict` | optional | none | `true` | Exit code 3 when work is still pending. **On:** `run-all` exits with 3 if a check finds pending work. **Off:** Pending work is only reported. |  |
| `--rerun-ikc` | optional | none | `true` | Runs the governance and catalog stages again even if they look done. **On:** The IKC stages run again. **Off:** The IKC stages are skipped when they are fresh. |  |
| `--rerun-data` | optional | none | `true` | Runs upload and ingest again even if they look done. **On:** Upload and ingest run again (same as `--force-data`). **Off:** Upload and ingest are skipped when nothing changed. |  |
| `--rerun-dbt` | optional | none | `true` | Runs the dbt stage again even if it looks done. **On:** dbt runs again. **Off:** dbt is skipped when it is fresh. |  |
| `--keep-data` | optional | none | `true` | Keeps the existing raw tables when ingest runs. It cannot be combined with ingest `--force`. **On:** Ingest does not drop or reload tables that already hold data. **Off:** Ingest follows its own rules. |  |
| `--skip-preflight` | optional | none | `true` | Skips the readiness check before the run (also `--no-preflight`). **On:** The run starts without the preflight check. **Off:** Preflight runs first and stops the run on a hard problem. |  |
| `--yes` | optional | none | `true` | Answers the questions of the run with yes (also `-y`). **On:** No questions are asked. **Off:** The run asks when it needs a decision. |  |

### How the options relate

An arrow means *needs* or *creates*; a dotted line means *not together*.

```mermaid
graph LR
  WXD_OPENSHIFT_API["WXD_OPENSHIFT_API"] -->|creates| c1(["`.state/kubeconfig` (private, mode 0600)"])
  WXD_OPENSHIFT_API["WXD_OPENSHIFT_API"] -->|creates| c2(["`.state/ocp-ca.<api-host>.pem` (the pinned CA of the API server)"])
  WXD_OC_USER["WXD_OC_USER"] -->|needs| WXD_OC_PASSWORD["WXD_OC_PASSWORD"]
  WXD_API_KEY["WXD_API_KEY"] -->|creates| c3(["a CPD API key for the admin user, only when none works (never minted by `bin/demo token` on its own)"])
  WXD_SSL_VERIFY["WXD_SSL_VERIFY"] -->|creates| c4(["`certs/watsonxdata-ca.pem` (written by setup)"])
  WXD_SCHEMA["WXD_SCHEMA"] -->|creates| c5(["schemas `<prefix>_01_raw`, `<prefix>_02_bronze`, `<prefix>_03_silver`, `<prefix>_04_gold`"])
  WXD_INGEST_SCHEMA["WXD_INGEST_SCHEMA"] -->|creates| c6(["the four raw Iceberg tables, loaded by cpdctl Spark jobs"])
  WXD_CPDCTL_USER["WXD_CPDCTL_USER"] -->|needs| WXD_CPDCTL_PROFILE["WXD_CPDCTL_PROFILE"]
  WXD_SPARK_SCHEMA["WXD_SPARK_SCHEMA"] -->|creates| c7(["schemas `<prefix>_01_raw` to `<prefix>_04_gold`"])
  WXD_SPARK_APPLICATIONS_ENDPOINT["WXD_SPARK_APPLICATIONS_ENDPOINT"] -->|needs| WXD_INSTANCE_ID["WXD_INSTANCE_ID"]
  WXD_SPARK_ASSET_PREFIX["WXD_SPARK_ASSET_PREFIX"] -->|creates| c8(["objects under `s3a://<bucket>/<prefix>/` (CSV files in `raw/`, the job in `app/`)"])
  WXD_KAFKA_SCHEMA["WXD_KAFKA_SCHEMA"] -->|creates| c9(["schema `kafka_lh_02_bronze` with `bronze_<source>` tables"])
  WXD_KAFKA_MERGE_SCHEMA["WXD_KAFKA_MERGE_SCHEMA"] -->|creates| c10(["schemas `<prefix>_03_silver` and `<prefix>_04_gold` (written by the Spark merge)"])
  KAFKA_TOPIC_PARTITIONS["KAFKA_TOPIC_PARTITIONS"] -->|creates| c11(["four data topics `mfg.raw.<entity>` (topics are never created automatically by the broker)"])
  DEMO_NAME["DEMO_NAME"] -->|creates| c12(["the owner marker `[owner:<DEMO_NAME>]` in the description of every CPD object"])
  WXD_CPD_PROJECT["WXD_CPD_PROJECT"] -->|creates| c13(["CPD project (also the DataStage project by default)"])
  WXD_CPD_CATALOG["WXD_CPD_CATALOG"] -->|creates| c14(["CPD catalog, only with `catalog --publish`"])
  WXD_CPD_CONNECTION["WXD_CPD_CONNECTION"] -->|creates| c15(["CPD platform connection"])
  WXD_CPD_DSD["WXD_CPD_DSD"] -->|creates| c16(["Presto data source definition (also by `catalog --dsd-only`)"])
  WXD_CPD_MDI_DBT["WXD_CPD_MDI_DBT"] -->|creates| c17(["metadata import for the dbt use case"])
  WXD_CPD_MDE_DBT["WXD_CPD_MDE_DBT"] -->|creates| c18(["metadata enrichment for the dbt use case"])
  WXD_CPD_MDI_SPARK["WXD_CPD_MDI_SPARK"] -->|creates| c19(["metadata import for the Spark use case"])
  WXD_CPD_MDE_SPARK["WXD_CPD_MDE_SPARK"] -->|creates| c20(["metadata enrichment for the Spark use case"])
  WXD_CPD_MDI_KAFKA["WXD_CPD_MDI_KAFKA"] -->|creates| c21(["metadata import for the Kafka use case"])
  WXD_CPD_MDE_KAFKA["WXD_CPD_MDE_KAFKA"] -->|creates| c22(["metadata enrichment for the Kafka use case"])
  WXD_CPD_PG_CONNECTION["WXD_CPD_PG_CONNECTION"] -->|creates| c23(["CPD connection to the reporting PostgreSQL"])
  WXD_CPD_PG_DSD["WXD_CPD_PG_DSD"] -->|creates| c24(["data source definition for the reporting PostgreSQL"])
  WXD_REPORTING_PG_PASSWORD["WXD_REPORTING_PG_PASSWORD"] -->|creates| c25(["a random password in `.env` when empty"])
  OPENLINEAGE_NAMESPACE["OPENLINEAGE_NAMESPACE"] -.-|not together| OPENLINEAGE_SPARK_NAMESPACE["OPENLINEAGE_SPARK_NAMESPACE"]
  OPENLINEAGE_SPARK_COMPOSITE["OPENLINEAGE_SPARK_COMPOSITE"] -.-|not together| OPENLINEAGE_SPARK_PRIMARY["OPENLINEAGE_SPARK_PRIMARY"]
  OPENLINEAGE_MANTA_ENDPOINT["OPENLINEAGE_MANTA_ENDPOINT"] -->|needs| OPENLINEAGE_MANTA_URL["OPENLINEAGE_MANTA_URL"]
  MB_SETUP_PASSWORD["MB_SETUP_PASSWORD"] -->|creates| c26(["a random password in `.env` on the first start of a new stack"])
  MB_USE_CASES["MB_USE_CASES"] -->|needs| __enable_docker["--enable-docker"]
  OM_AUTO_INGEST["OM_AUTO_INGEST"] -->|needs| __enable_docker["--enable-docker"]
  OM_FERNET_KEY["OM_FERNET_KEY"] -->|creates| c27(["a key in `.env`, once per machine"])
  run_all_spark["run-all spark"] -->|creates| c28(["schemas `spark_lh_01_raw` to `spark_lh_04_gold`"])
  run_all_spark["run-all spark"] -->|creates| c29(["the Spark application and CSV files in MinIO"])
  run_all_kafka["run-all kafka"] -->|needs| __enable_docker["--enable-docker"]
  run_all_kafka["run-all kafka"] -->|creates| c30(["compose project `ibmas-lakehouse-demo-kafka-addon` (Kafka, Schema Registry, Connect, kafbat UI)"])
  run_all_kafka["run-all kafka"] -->|creates| c31(["volume `mfg-kafka-data`"])
  run_all_kafka["run-all kafka"] -->|creates| c32(["topics `mfg.raw.<entity>` (4)"])
  run_all_kafka["run-all kafka"] -->|creates| c33(["schemas `kafka_lh_02_bronze`, `kafka_lh_03_silver`, `kafka_lh_04_gold`"])
  run_all_kafka["run-all kafka"] -.-|not together| run_all_spark["run-all spark"]
  __enable_governance["--enable-governance"] -->|creates| c34(["categories, terms, classifications, data classes and rules in IKC"])
  __enable_governance["--enable-governance"] -->|creates| c35(["CPD project, platform connection, metadata imports and enrichments, Presto data source definition"])
  __enable_governance["--enable-governance"] -->|creates| c36(["in-cluster PostgreSQL (namespace `cpd-postgres`, deployment `reporting-postgres`, 5 Gi volume) and the group `ibmas-demo-reporting`"])
  __enable_docker["--enable-docker"] -->|creates| c37(["compose project `ibmas-lakehouse-demo` and its network `ibmas-lakehouse-demo_lakehouse`"])
  __enable_docker["--enable-docker"] -->|creates| c38(["volumes `marquez-db-data`, `metabase-db-data`, `om-mysql-data`, `om-es-data`, `om-ingestion-*`"])
```


**Product documentation:** [IBM watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata), [Presto](https://www.ibm.com/docs/en/watsonx/watsonxdata), [Apache Spark](https://spark.apache.org/docs/latest/), [Apache Iceberg](https://iceberg.apache.org/docs/latest/), [MinIO](https://min.io/docs/minio/linux/index.html), [dbt](https://docs.getdbt.com/), [cpdctl](https://github.com/IBM/cpdctl), [Apache Kafka](https://kafka.apache.org/documentation/), [Schema Registry](https://docs.confluent.io/platform/current/schema-registry/index.html), [Kafka Connect](https://iceberg.apache.org/docs/latest/kafka-connect/), [IBM Knowledge Catalog](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog), [IBM Manta Data Lineage](https://www.ibm.com/docs/en/manta-data-lineage), [OpenLineage](https://openlineage.io/docs/), [Marquez](https://marquezproject.ai/docs/quickstart), [OpenMetadata](https://docs.open-metadata.org/), [Metabase](https://www.metabase.com/docs/latest/), [Kafka UI](https://github.com/kafbat/kafka-ui), [PostgreSQL](https://www.postgresql.org/docs/18/), [Red Hat OpenShift](https://docs.redhat.com/en/documentation/openshift_container_platform).
<!-- options:end -->

## After you change a setting

A change does nothing until the step that reads it runs again. Use this table.

| You changed | What to do |
|---|---|
| A value in `.env` that one stage reads (for example `WXD_SCHEMA`, `WXD_SPARK_ASSET_PREFIX`) | Run that stage again: `bin/demo run-all --from <stage>`, or the single command such as `bin/demo ingest --wait` |
| The cluster, a route, or a re-provisioned engine | `bin/demo setup`. It finds the new engine ids and rewrites the connection files. Engine ids drift when an engine is created again |
| Something in the Docker section (`MB_*`, `OM_*`, `DEMO_NAME`) | `bin/demo docker up`. It compares a fingerprint of `.env` and recreates Metabase, its provisioning, OpenMetadata and its ingestion container when it changed |
| The API key or a token | `bin/demo token` for the short-lived token. A new API key breaks every other holder; use `bin/demo rotate` and then `bin/demo catalog --refresh-credentials` |
| A flag of `run-all` | Nothing is stored. The flag applies to that run only. After a failure, `--resume` skips the stages that finished |

### Settings that are stored once

Some values are decided on the first run and then kept. Changing the setting later does not move what already exists.

- **CPD object names.** A fresh `.env` derives the project, catalog, connection, import and enrichment names from `DEMO_NAME`. An older `.env` that already has `WXD_INSTANCE_ID` keeps the old `ibmas-dlh-medallion-*` names. A changed name creates a new object and leaves the old one behind. Remove the old one with `bin/demo catalog --drop` before you rename, or run `bin/demo reset`.
- **Schema prefixes.** `WXD_SCHEMA`, `WXD_SPARK_SCHEMA` and `WXD_KAFKA_MERGE_SCHEMA` name the schemas in the catalog. Another value creates new schemas next to the old ones. The old ones are removed only by `bin/demo reset` or `scripts/ops/drop_schema.sh`.
- **Passwords.** `MB_SETUP_PASSWORD` is created once for a new Metabase stack. `WXD_REPORTING_PG_PASSWORD` is created once as a random value. `OM_FERNET_KEY` is created once per machine; losing it makes the OpenMetadata database unreadable. Changing a stored password in `.env` alone does not change it inside the running service.
- **The pinned OpenShift CA.** The certificate is pinned on first contact in `.state/ocp-ca.<api-host>.pem`. A renewed certificate is refused until you delete that file or set `WXD_OPENSHIFT_CA`.
- **`WXD_SPARK_DRY_RUN`.** Setup writes `true`. A `false` stored in `.env` does not make `spark submit` send anything. Use `--submit`.
- **`OPENLINEAGE_URL`.** Setup writes `http://localhost:5020` on every run. A run without the Docker stack then warns that Marquez is unreachable. dbt itself is not affected unless `LINEAGE_STRICT=1`.
- **Enrichment objectives.** The enrichment settings are written when the object is created. A later change needs `bin/demo catalog --run --recreate-enrichment`, which is also needed after governance artifacts were deleted and created again (they get new ids).

### Order that matters

Three orders in the pipeline are fixed by the code.

- Governance before catalog, so the terms are published before they are assigned.
- `docker up` before `kafka up`, because the Kafka stack joins the Docker network of the first project.
- `bin/demo dbt docs generate` before `bin/demo om-ingest`.

## Two demos on one cluster

You can run this demo and the [sibling watsonx.data dbt demo](https://aseelert.github.io/ibmas-watsonxdata-dbt/) against the same cluster. Schemas, topics and ports already differ. [Running both demos](parallel-demos.md) lists everything in detail. These shared names must stay different, or one demo changes the other:

| Shared thing | Setting here | Why it must differ |
|---|---|---|
| The cpdctl profile in `~/.cpdctl.config.json` | `WXD_CPDCTL_PROFILE`, `WXD_CPDCTL_USER` | Both demos use the profile `wxd-demo` by default. The last ingest wins |
| Names of CPD objects (project, catalog, connection, DSD, import, enrichment) | `DEMO_NAME` and the `WXD_CPD_*` names | The code defaults of the two demos are identical. Keep the `<DEMO_NAME>-*` names. The owner marker protects drops, but only for objects this demo created |
| OpenShift Marquez route host names | `MARQUEZ_NAMESPACE` does not help: the routes `marquez-api` and `marquez-web` have the same host in both demos | A second route with the same host is refused. Install the in-cluster Marquez in only one demo |
| MinIO folder and schema prefixes | `WXD_SPARK_ASSET_PREFIX`, `WXD_SCHEMA`, `WXD_SPARK_SCHEMA` | Disjoint by default; keep them that way |
| The CPD admin API key | `WXD_API_KEY` | A key belongs to the user. Rotating it in one demo breaks the `.env` of the other |
| Docker project, volumes, ports | Compose project `ibmas-lakehouse-demo` | Different by default; no change needed. Do not export one demo's `OPENLINEAGE_URL` in a shell used for the other |

Next: [Check that it works](verify.md), or read [Running both demos](parallel-demos.md).
