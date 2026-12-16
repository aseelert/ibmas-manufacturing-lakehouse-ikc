# Full Clean Run

Every action needed to take this demo from a wiped state to a fully populated
lakehouse, with the data each step produces and what happens inside it.

The settings used on this page live in `.env`; the complete file is in the [Full .env example](../configure.md#full-env-example).

For the condensed reference and the failure modes, see the
[End-to-End Runbook](runbook.md); for the one-command route see
[Your first pipeline run](../quickstart.md). This page is the walkthrough.

!!! tip "The same thing in two commands"
    ```bash
    bin/demo reset            # preview with --dry-run first; type DELETE
    bin/demo run-all --with docker
    ```
    Phases 1 and 2 below are `reset` and the `setup` stage; phase 3 is the rest of `run-all`,
    one stage at a time.

!!! warning "What reset keeps, and what it cannot"
    `bin/demo reset` copies `.env` to `.env.backup.<timestamp>` (mode 0600; if that fails,
    `.env` stays) and rewrites a minimal `.env` that carries every durable value: the
    [OpenShift](https://docs.redhat.com/en/documentation/openshift_container_platform) and CPD logins (`WXD_OPENSHIFT_API`, `WXD_OC_USER`, `WXD_OC_PASSWORD`,
    `WXD_OC_TOKEN`, `WXD_OPENSHIFT_CA`), the API key, host, schema prefixes, object-store
    settings, the `WXD_CPD_*` object names and `MB_SETUP_PASSWORD`. Only the short-lived
    bearer token is dropped. `bin/demo setup` then runs on it. The OpenShift login must be
    real: if `WXD_OC_PASSWORD` is still the `.env.example` placeholder, restore the backup.

    ```bash
    cp .env.backup.<timestamp> .env      # only if the password is a placeholder
    ```

    Never copy `.env.example` over the minimal `.env`.

---

## Phase 0 - Pre-flight

| # | Action | What it does |
|---|---|---|
| 0.1 | `bin/demo status --no-live` | What exists locally before you wipe it |
| 0.2 | Confirm `data/input/` holds the source files | Reset deletes the generated seeds but keeps these originals |
| 0.3 | `grep '^WXD_OC_PASSWORD=' .env` | A real value, not the placeholder |
| 0.4 | Decide what to keep | `--keep-data` keeps the uploads **and** the ingested raw tables, which are the slow part |

Optionally copy `.env` and `certs/` aside. The reset backup already covers `.env`.

### What `.env` needs

| Variable | Purpose | Recoverable without the cluster? |
|---|---|---|
| `WXD_OPENSHIFT_API` | `oc login` target | yes, it is a URL |
| `WXD_OC_USER` | cluster admin account | yes, normally `kubeadmin` |
| `WXD_OC_PASSWORD` (or `WXD_OC_TOKEN`) | `oc login` credential | **no**, bcrypt-hashed in OCP |
| `WXD_API_KEY` | every Presto call | kept by reset; otherwise only via `oc` |
| `WXD_CPD_PASSWORD` | CPD APIs | read from the platform secret by setup |
| `WXD_OBJECT_STORE_ACCESS_KEY` / `_SECRET_KEY` | MinIO upload | read from a cluster secret by setup |

---

## Phase 1 - Reset

| # | Action | Effect |
|---|---|---|
| 1.1 | `bin/demo reset --dry-run` | Inventory: "Will delete", "Will keep", "Not removed by reset". Deletes nothing |
| 1.2 | `bin/demo reset` | You type `DELETE` once. `--yes` skips the prompt; non-interactive input without it is refused |

On a terminal with no `--keep-*`, `--soft` or `--yes` flag, a checklist comes first ([dbt](https://docs.getdbt.com/), spark,
ikc, cpd, docker, local files and `.env` are ticked; upload and venv are not). Cancel deletes
nothing.

**What it removes** (unless kept). Only objects carrying this demo's `[owner:<DEMO_NAME>]`
marker are deleted.

=== "watsonx.data"

    The dbt and [Spark](https://spark.apache.org/docs/latest/) [Iceberg](https://iceberg.apache.org/docs/latest/) schemas, dropped with `CASCADE`:

    ```text
    iceberg_data.dbt_lh   _01_raw   _02_bronze   _03_silver   _04_gold
    iceberg_data.spark_lh_02_bronze   _silver   _gold
    ```

    `--keep-wxd` keeps **only** the dbt schemas; `--keep-data` keeps `_raw` and the ingest
    schema too. A failed dbt drop is a warning and is not recorded as wiped.

=== "Docker"

    Containers and the named volumes, so [Metabase](https://www.metabase.com/docs/latest/) dashboards, [Marquez](https://marquezproject.ai/docs/quickstart) events and the
    [OpenMetadata](https://docs.open-metadata.org/) catalog go with them:

    ```text
    marquez-db-data      metabase-db-data     om-mysql-data
    om-es-data           om-ingestion-dags    om-ingestion-tmp
    om-ingestion-dag-airflow
    ```

=== "CPD"

    The governed catalog, the project and everything it owns (data assets, jobs, metadata
    import, enrichment, DataStage flows), the platform connection and the Presto DSD, and the
    DataStage probe DSD. Before the project delete, `drop_cpd_chain()` clears every
    `job`/`data_intg_flow` asset in the project, cancelling any non-terminal run first (a live
    reset once failed with `HTTP 500: Cannot delete the project due to active jobs`; see
    [lineage options](../governance/lineage-options.md#reset-safety-bindemo-reset-did-not-tear-this-down-cleanly-at-first)).

=== "Reporting"

    `bin/demo reporting-db --drop`: the IKC reporting registration (only when it uses our
    connection), the [PostgreSQL](https://www.postgresql.org/docs/18/) connection and its project reference, the DSD, and the
    `cpd-postgres` namespace (only with the label `app.kubernetes.io/part-of=ibmas-lakehouse-demo`).

=== "Local files"

    ```text
    certs/              01-dbt/seeds/raw_*.csv    bin/cpdctl
    target/ 01-dbt/logs/   01-dbt/profiles/.user.yml   __pycache__
    .env  (backed up, rewritten minimal)    own temp files in /tmp and $TMPDIR
    ```

    `.venv` and `.venv-intelligence` stay unless `--wipe-venv`.

**Kept:** `data/input/`, `governance/`, all source code, `.venv`, `.state/` (including the
pinned OpenShift CA). **Never removed**, and listed as such: [MinIO](https://min.io/docs/minio/linux/index.html) objects, running Spark
applications, [Manta](https://www.ibm.com/docs/en/manta-data-lineage) lineage, the `ibmas-demo-reporting` group and `<cpd-admin-user>`'s added roles, a
separate DataStage project.

**Verify.** After the drops reset reads everything back (Iceberg schemas via a read-only
`SHOW SCHEMAS`, CPD and [IKC](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog) objects, the `cpd-postgres` namespace) and prints **CLEAN**,
**LEFT** or **UNKNOWN**. LEFT and UNKNOWN end the reset *not clean* (`.state/reset.json` has
`clean: false`, `logs/last-status.json` `ok=0`), and `run-all --resume` re-runs what was wiped.
Same-named objects without the owner marker show as "kept, not ours" and do not count.

---

## Phase 2 - Rebuild

| # | Action | What happens |
|---|---|---|
| 2.1 | `bin/demo run-all --from setup --until setup` (or `bin/demo setup`) | step 0 input check, `.venv`, packages, `cpdctl`, seeds, then `.env` from the cluster |
| 2.2 | `bin/demo dbt debug` | Gate: must connect before continuing |

```text
Step 0    setup inputs      Python, .env, oc, Presto JSON      ~1 s, offline
Step 1/6  Python virtual environment   (kept when >= 3.10 with pip)
Step 2/6  pip install -r requirements.txt
Step 3/6  cpdctl                       -> bin/cpdctl, SHA-256 checked
Step 4/6  Excel -> CSV
Step 5/6  CSV -> seeds                 -> 01-dbt/seeds/raw_*.csv
Step 6/6  bootstrap .env               -> oc login (.state/kubeconfig), connection JSONs,
                                          certs/watsonxdata-ca.pem, API key kept, token
```

`certs/` was removed, so the CA bundle and `watsonx_data/*.json` are rebuilt from the cluster.
For a rebuild that touches no cluster, `bin/demo setup --no-oc --no-fetch-tokens` redoes the
venv only (it needs the JSON and a filled `.env`).

---

## Phase 3 — The pipeline

### 3.1 Start local services

```bash
bin/demo docker up        # or: bin/demo run-all --with docker
```

Every port is bound to 127.0.0.1. Needs a running container daemon with `compose`. Nine containers: Marquez + Postgres, Metabase + Postgres, OpenMetadata +
MySQL + [Elasticsearch](https://www.elastic.co/docs/solutions/search) + ingestion.

| Service | URL | Login |
|---|---|---|
| Marquez | [:3002](http://localhost:3002) | none |
| Metabase | [:3003](http://localhost:3003) | `admin@admin.com` / `MB_SETUP_PASSWORD` from `.env` |
| OpenMetadata | [:8595](http://localhost:8595) | `admin@open-metadata.org` / `admin` |

**Verify:** `docker ps | grep -c lakehouse` → `9`

### 3.2 Upload to object storage

```bash
bin/demo upload
```

Pushes the seeds and the PySpark application to MinIO. Both the ingest jobs and
the Spark job read from there — never from your laptop.

```text
overwrote s3://iceberg-bucket/lakehouse_demo/app/load_medallion.py  (37371 bytes, verified)
overwrote s3://iceberg-bucket/lakehouse_demo/raw/raw_babtec_complaints.csv  (572755 bytes, verified)
overwrote s3://iceberg-bucket/lakehouse_demo/raw/raw_component_state.csv  (93477 bytes, verified)
overwrote s3://iceberg-bucket/lakehouse_demo/raw/raw_sap_operations.csv  (9223679 bytes, verified)
overwrote s3://iceberg-bucket/lakehouse_demo/raw/raw_sap_production_orders.csv  (798456 bytes, verified)
```

### 3.3 Ingest into Iceberg

```bash
bin/demo ingest --wait     # 10-30 minutes
```

Submits four [cpdctl](https://github.com/IBM/cpdctl) jobs, each a Spark application that reads a CSV from MinIO
and writes a PARQUET Iceberg table into `dbt_lh_01_raw`. Each job drops its
target table first, so re-running is safe.

```text
Ingestion status:
  finished     ingest-raw_component_state-1788429596
  finished     ingest-raw_sap_production_orders-1788429596
  finished     ingest-raw_babtec_complaints-1788429596
  finished     ingest-raw_sap_operations-1788429596

  All 4 job(s) finished successfully.
```

**Verify with row counts, not the exit code:**

```sql
SELECT count(*) FROM iceberg_data.dbt_lh_01_raw.raw_sap_production_orders;  -- 5552
SELECT count(*) FROM iceberg_data.dbt_lh_01_raw.raw_sap_operations;         -- 66496
SELECT count(*) FROM iceberg_data.dbt_lh_01_raw.raw_babtec_complaints;      -- 2329
SELECT count(*) FROM iceberg_data.dbt_lh_01_raw.raw_opcua_component_states;        -- 1000
```

!!! warning "The least reliable step in the pipeline"
    A job can die 2 seconds after starting while the other three succeed — seen
    with `raw_sap_operations`, the largest table. A re-run ten minutes later
    loaded all four. That is cluster instability, not your data. Re-run it.

### 3.4 Transform

```bash
bin/demo dbt run           # ~1 minute
```

12 models. Bronze and Silver preserve every row; only Gold aggregates.

| Layer | Table | Rows | What changed |
|---|---|---|---|
| Raw | `raw_sap_production_orders` | 5552 | as delivered — German names, dates as `varchar` |
| Bronze | `bronze_sap_production_orders` | 5552 | 5 unused columns dropped, 3 audit columns added |
| Silver | `silver_sap_production_orders` | 5552 | English names, real `date` types, 5 derived measures |
| Gold | `gold_production_quality_kpi` | **240** | grouped by plant, month, order type |

`5552 → 5552 → 5552 → 240`. Equal counts through Silver are the check; Gold is
smaller *because* it aggregates. Full detail in
[Column Mapping](../architecture/column-mapping.md).

### 3.5 Test

```bash
bin/demo dbt test          # ~2 minutes
```

```text
Done. PASS=<n> WARN=1 ERROR=0 SKIP=0 TOTAL=<n+1>
```

The single warning is intentional. `assert_operation_dates_valid` finds **21,713
of 66,496 operations** with an end before their start — and it is the *scheduled*
dates that are mostly wrong (18,682), not the actual ones (3,031). That is a real
defect in the SAP extract, so it is recorded as a warning and as the IKC rule
*Operation Date Window*, rather than blocking every build.

**Any `ERROR` is a real regression — stop there.**

### 3.6 Governance

```bash
bin/demo governance --dry-run     # preview every write
bin/demo governance               # ~16 minutes
bin/demo governance --verify-only
```

Each stage is published before the next runs, because IKC resolves a reference
only against an artifact that is already published. After categories, classifications and terms
the run waits for the artifacts to be PUBLISHED (`IKC_PUBLISH_WAIT_SECONDS`, default 300); if
that is not confirmed it stops with exit 1 before the next stage - re-run
`bin/demo governance --stage <name>`. After the data classes every class is read back and its
classification and term links are checked (one repair pass). The term relationships go in as one
bulk request. Afterwards `bin/demo governance check` must report 0 differences.

!!! warning "After a reset, recreate the enrichments"
    Re-created terms and classes get new ids and the catalog assets keep the old ones. After
    a reset or `governance --drop` run `bin/demo catalog --run --recreate-enrichment`.

```text
category             published=...  draft=  0
classification       published=...  draft=  0
glossary_term        published=...  draft=  0
data_class           published=...  draft=  0
rule                 published=...  draft=  0
```

| Artifact type | This repo's CSV | Note |
|---|---|---|
| Categories | 7 | `Manufacturing Lakehouse` + 6 children |
| Classifications | 4 | `03_classifications.csv`, imported before the terms |
| Business terms | 100 | `02_business_terms.csv` |
| Data classes | 96 | all prefixed `MFG ` to avoid IBM built-in collisions; 22 carry a classification (full `>>` path) |
| Rules | 19 | `06_rules.csv` |

`bin/demo status` shows the same counts per name, published against the CSVs. The cluster
totals are higher because the instance also holds IBM built-in data classes and, here, another
demo's glossary. **`draft=0` on every row is the pass condition.**

### 3.7 Spark (optional)

```bash
bin/demo spark submit             # dry run: prints the payload
bin/demo spark submit --submit    # ~10 minutes
```

A dry run is the default; `--submit` really submits. Builds
`spark_lh_02_bronze/silver/gold` from the **same** raw tables.

```text
state: ACCEPTED -> STARTING -> RUNNING -> FINISHED
[OK] Spark medallion app FINISHED.
```

**Verify parity — row counts alone prove nothing:**

```sql
WITH d AS (SELECT plant_id, reporting_month, order_type, total_orders
           FROM iceberg_data.dbt_lh_04_gold.gold_production_quality_kpi),
     s AS (SELECT plant_id, reporting_month, order_type, total_orders
           FROM iceberg_data.spark_lh_04_gold.spark_gold_production_quality_kpi)
SELECT (SELECT count(*) FROM (SELECT * FROM d EXCEPT SELECT * FROM s)) AS only_in_dbt,
       (SELECT count(*) FROM (SELECT * FROM s EXCEPT SELECT * FROM d)) AS only_in_spark;
```

Both must be `0`. During development every layer had identical row counts while
**473 of 1,000 rows held different values** — only a two-way `EXCEPT` caught it.

### 3.8 Catalog and lineage

```bash
bin/demo dbt docs generate        # required first
bin/demo om-ingest                # ~8 minutes, 4 passes
```

`docs generate` is not a website step: it queries Presto for the real column
types and writes `catalog.json`, which OpenMetadata Pass 2 reads. Skip it and
the catalog shows models with no columns.

---

## Phase 4 — Verify the result

| # | Check | Expected |
|---|---|---|
| 4.1 | Gold parity, two-way `EXCEPT` | `0` and `0` |
| 4.2 | Local Marquez [:3002](http://localhost:3002) | **13** dbt jobs |
| 4.3 | OCP Marquez `marquez-web.apps.<domain>` | **23** Spark jobs |
| 4.4 | Metabase [:3003](http://localhost:3003) | 5 boards, each opening with its panel |
| 4.5 | OpenMetadata [:8595](http://localhost:8595) | 16 tables with columns and lineage |
| 4.6 | IKC governance | `draft=0` on every artifact type |

### Where lineage lands

The two engines report to **different** Marquez instances, deliberately.

| Engine | Runs on | Marquez |
|---|---|---|
| dbt | your workstation | local Docker, `localhost:5020` |
| Spark | inside `cpd-instance` | in-cluster service |

A Spark executor cannot reach your laptop's `localhost`. Finding no Spark jobs
in the local Marquez is expected, not a fault.

---

## Timing

| Phase | Duration |
|---|---|
| 0 — Pre-flight | 2 min |
| 1 — Reset | 7–8 min (full, with Docker 7m47s; IKC + CPD scope 6m30s) |
| 2 — Rebuild | under 1 min with an existing `.venv` (a first run adds package installs) |
| 3 — Pipeline, dbt path only | about 11 min data (ingest 9m47s + dbt about 1 min) |
| 3 — plus governance and catalog (dbt path) | about 16 min governance + about 17 min catalog (one import and enrichment) |
| 3 — plus Spark and Kafka | +9m39s Spark, +7m00s Kafka; the catalog then covers three paths: **44m10s** |
| 4 — Verify | 5 min |
| **Total, dbt only (no governance/catalog)** | **about 25 min** |
| **Total, dbt + governance + catalog** | **about 60 min** |
| **Total, all three paths + governance + catalog** | **about 100 min** |

Totals are sums of the measured steps in [durations](../reference/durations.md#reference-runs-2026-11)
(2026-11 reference runs); the dbt-path catalog figure (15m30s enrichment plus import and
documentation) and the three totals are estimates derived from them, not separately measured
runs. Governance and catalog are off by default (`--enable-governance`), and the catalog alone is
about 44 min with the three paths. Steps 3.6, 3.7 and 3.8 are independent of each other once
3.5 passes. `ingest` dominates the data load and is the step most worth starting first.

Product documentation: [IBM watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata), [Apache Kafka](https://kafka.apache.org/documentation/).
