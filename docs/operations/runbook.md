# End-to-End Runbook

How to take this demo from nothing to a fully populated lakehouse with
governance, dashboards and lineage — and what actually goes wrong on the way.

The settings used on this page live in `.env`; the complete file is in the [Full .env example](../configure.md#full-env-example).

Everything below has been run against this cluster. Where a step is unproven,
it says so.

!!! tip "Starting from a wiped state?"
    [Full Clean Run](clean-run.md) walks the same sequence from `bin/demo reset`
    onward, with the output each step produces. This page is the reference; that
    one is the walkthrough.

## Before you start

Three values cannot be derived and must exist in `.env`; the rest is generated.

| Needed | Why | If missing |
|---|---|---|
| `WXD_OPENSHIFT_API` | the cluster API URL `oc` logs in to | setup's input check lists it |
| `WXD_OC_USER` / `WXD_OC_PASSWORD` (or `WXD_OC_TOKEN`) | a cluster admin, for discovery | **see the note below** |
| Python >= 3.10, `oc`, `curl` | setup builds `.venv`, logs in, downloads `cpdctl` | listed at step 0, nothing installed yet |

`watsonx_data/instance_details.json` and `spark_details.json` are **built by setup** from the
cluster API; exporting them from the [watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata) UI is only the fallback without `oc` (see
[Installation](../requirements.md)). `bin/demo preflight` lists anything missing.

!!! tip "The short route"
    `bin/demo run-all` runs steps 1 and 3 to 7 below in order, skips what is unchanged, and
    stops with the `--from` command at the first failure. Read
    [Your first pipeline run](../quickstart.md) first; this page is the
    step-by-step reference with the verification of each step. `docker` (step 2) is off in
    `run-all` unless you pass `--with docker`.

!!! warning "Reset keeps what setup cannot rediscover"
    `bin/demo reset` backs `.env` up to `.env.backup.<timestamp>` (mode 0600) and rewrites a
    minimal one that carries every durable value: the [OpenShift](https://docs.redhat.com/en/documentation/openshift_container_platform) and CPD logins, the API key,
    host, schema prefixes, object-store settings, the `WXD_CPD_*` object names and
    `MB_SETUP_PASSWORD`. Only the short-lived bearer token is dropped. Run `bin/demo setup`
    (or `run-all --from setup`) on it; do **not** copy `.env.example` over it.

    The login values must be real: with the placeholder password still in `.env`, restore the
    backup instead. Check before you reset:

    ```bash
    grep '^WXD_OC_PASSWORD=' .env
    ```

    To clear only the lakehouse schemas and keep everything else, use
    `bin/demo reset --skip-local --keep-governance --keep-docker` (add `--keep-spark` to keep
    the [Spark](https://spark.apache.org/docs/latest/) schemas too). `--keep-wxd` / `--skip-wxd` does the opposite of what its name
    suggests here: it keeps the [dbt](https://docs.getdbt.com/) schemas and nothing else.

## The sequence

--8<-- "docs/snippets/runbook-chain.html"

| # | Command | Time | Touches the cluster |
|---|---|---|---|
| 1 | `bin/demo setup` | ~3 min | oc login, reads secrets |
| 2 | `bin/demo docker up` | ~2 min | no — local containers |
| 3 | `bin/demo upload` | ~1 min | writes to MinIO |
| 4 | `bin/demo ingest --wait` | **~10 min** (up to 30 on a busy engine) | 4 Spark jobs |
| 5 | `bin/demo dbt run` | ~1 min | writes 12 models |
| 6 | `bin/demo dbt test` | ~2 min | reads |
| 7 | `bin/demo governance` | ~16 min | IKC REST |
| 8 | `bin/demo spark submit --submit` | ~10 min | 1 Spark job |
| 9 | `bin/demo dbt docs generate && bin/demo om-ingest` | ~8 min | catalog query |

Budget **45–75 minutes** for a clean run. Steps 7, 8 and 9 are independent of
each other and can be run in any order once step 6 passes.

---

### 1. Setup

```bash
cp .env.example .env && chmod 600 .env   # first time only (or let the wizard ask)
# edit .env: WXD_OPENSHIFT_API, WXD_OC_USER, WXD_OC_PASSWORD
bin/demo setup
```

Checks the inputs (step 0), creates `.venv`, installs the packages, downloads `cpdctl`
(SHA-256 checked), converts `data/input/` into `01-dbt/seeds/raw_*.csv`, then logs in with
`oc` into `.state/kubeconfig`, builds the connection JSONs and discovers ~40 `.env` variables,
writes `certs/watsonxdata-ca.pem` and fetches the API key (an existing working one is kept).

If only the venv is missing and `.env` is already populated:

```bash
bin/demo setup --no-oc --no-fetch-tokens
```

**Verify:** `bin/demo dbt debug` connects.

### 2. Local services

```bash
bin/demo docker up
```

Nine long-running containers: [Marquez](https://marquezproject.ai/docs/quickstart) (lineage), [Metabase](https://www.metabase.com/docs/latest/) (BI), [OpenMetadata](https://docs.open-metadata.org/) (catalog) and
their databases, all on 127.0.0.1. Needs a running Docker, OrbStack or podman daemon with
`compose`; otherwise it stops with the reason.

**Verify:** `docker ps | grep -c lakehouse` returns 9.

### 3. Upload

```bash
bin/demo upload
```

Pushes the four seed CSVs and the PySpark application to [MinIO](https://min.io/docs/minio/linux/index.html). Both the
ingest jobs and the Spark job read from there, not from your laptop.

**Verify:** the output prints a byte count per file, each marked `verified`.

### 4. Ingest

```bash
bin/demo ingest --wait
```

Submits four [cpdctl](https://github.com/IBM/cpdctl) jobs that write [Iceberg](https://iceberg.apache.org/docs/latest/) tables into `dbt_lh_01_raw`.

**Verify — and do this rather than trusting the exit code:**

```sql
SELECT count(*) FROM iceberg_data.dbt_lh_01_raw.raw_sap_production_orders;  -- 5552
SELECT count(*) FROM iceberg_data.dbt_lh_01_raw.raw_sap_operations;         -- 66496
SELECT count(*) FROM iceberg_data.dbt_lh_01_raw.raw_babtec_complaints;      -- 2329
SELECT count(*) FROM iceberg_data.dbt_lh_01_raw.raw_opcua_component_states;        -- 1000
```

!!! warning "This step is the least reliable in the whole pipeline"
    Two distinct failure modes, both seen:

    **A job dies seconds after starting.** `raw_sap_operations` — the largest
    table — failed 2s in while the other three succeeded. A re-run 10 minutes
    later loaded all four. This tracks cluster instability, not the data. Just
    re-run; ingestion is idempotent (each job drops its target table first).

    **The step reports failure when everything worked.** `cpdctl ingestion
    create` blocks while the job runs, so a table whose Spark job outlives its
    submit timeout raises a client-side timeout even though the server completes
    it. This is fixed — the exit code now follows the job status, not the submit
    call — but it is why the row counts above are the real check.

### 5. Transform

```bash
bin/demo dbt run
```

12 models: 4 Bronze, 4 Silver (+ a time spine), 3 Gold. Bronze and Silver are
row-preserving; only Gold aggregates.

**Verify:** `5552 → 5552 → 5552 → 240` for the production chain. See
[Column Mapping](../architecture/column-mapping.md) for what changes at each
layer.

### 6. Test

```bash
bin/demo dbt test
```

**Expect `ERROR=0` and `WARN=1`** (`bin/demo dbt ls --resource-type test` lists the tests; the count grows with the models). The warning is intentional:
`assert_operation_dates_valid` finds 21,713 of 66,496 operations with an end
before their start. That is a real defect in the SAP extract — mostly the
*scheduled* dates (18,682), not the actual ones (3,031) — so it is recorded as
a warning and as the [IKC](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog) rule *Operation Date Window*, rather than blocking
every build.

Any `ERROR` is a genuine regression. Stop and investigate.

### 7. Governance

```bash
bin/demo governance --dry-run   # preview every write
bin/demo governance             # import + publish + verify
bin/demo governance --verify-only
```

Publishes 7 categories, 4 classifications, 100 business terms, 96 data classes
and 19 rules (plus 105 term-relationship rows in one bulk request). Each stage is published before the next runs, because IKC resolves
a reference only against an artifact that is already published. Categories,
classifications and terms are confirmed PUBLISHED before the next stage starts
(`IKC_PUBLISH_WAIT_SECONDS`, default 300; otherwise exit 1, re-run with `--stage <name>`).
`bin/demo governance check` must then report 0 differences. After a reset or drop, run
`bin/demo catalog --run --recreate-enrichment`.

**Verify:** `--verify-only` shows `draft=0` on every row.

!!! note "If one artifact stays in draft"
    `WKCBG5003E ... was modified in the meantime` means a second draft was made
    of an already-published artifact. The artifact is fine; the draft is
    orphaned. The script now discards it automatically. If that guard declines —
    it refuses when no published copy exists — cancel the task in the IKC UI;
    the REST workflow delete is restricted (`WFM10314E`).

### 8. Spark (optional)

```bash
bin/demo spark submit            # dry run: prints the payload
bin/demo spark submit --submit   # really submits
```

A dry run is the default. `--submit` is the only way to submit, apart from
`WXD_SPARK_DRY_RUN=false` given on the command line; the same value stored in `.env` alone
still gives a dry run plus a warning.

Builds `spark_lh_02_bronze/silver/gold` from the **same** raw tables. Its Gold
output must match dbt's exactly:

```sql
WITH d AS (SELECT plant_id, reporting_month, order_type, total_orders
           FROM iceberg_data.dbt_lh_04_gold.gold_production_quality_kpi),
     s AS (SELECT plant_id, reporting_month, order_type, total_orders
           FROM iceberg_data.spark_lh_04_gold.spark_gold_production_quality_kpi)
SELECT (SELECT count(*) FROM (SELECT * FROM d EXCEPT SELECT * FROM s)) AS only_in_dbt,
       (SELECT count(*) FROM (SELECT * FROM s EXCEPT SELECT * FROM d)) AS only_in_spark;
```

Both must be `0`. Row counts alone prove nothing — during development every
layer had identical counts while 473 of 1,000 rows held different values.

!!! warning "Changing a Gold column type needs a manual drop"
    Iceberg has no `timestamptz → date` promotion and `REPLACE` keeps the old
    partition spec, so the job dies at that one table's write while Bronze and
    Silver succeed. Drop it once and re-run. Diagnose *which* step failed from
    the OCP Marquez job list — the Spark REST API returns only `user_error`
    with no stack trace.

### 9. Catalog and lineage

```bash
bin/demo dbt docs generate    # required — writes catalog.json
bin/demo om-ingest            # 4 ingestion passes
```

`docs generate` is not a website step: it queries Presto for real column types
and writes `catalog.json`, which OpenMetadata Pass 2 reads. Skip it and the
catalog shows models with no columns.

## Where lineage lands

The two engines report to **different** Marquez instances, by design.

| Engine | Runs on | Marquez | UI |
|---|---|---|---|
| dbt | your workstation | `localhost:5020` | [:3002](http://localhost:3002) |
| Spark | inside `cpd-instance` | in-cluster service | `marquez-web.apps.<domain>` |

A Spark executor cannot reach your laptop's `localhost`, so
`scripts/spark/submit_job.py` substitutes the in-cluster URL. Finding no Spark
jobs in the local Marquez is expected.

Expect 13 dbt jobs and 23 Spark jobs.

## What each stage proves

| Stage | Check | Expected |
|---|---|---|
| setup | `bin/demo dbt debug` | `adapter type: watsonx_presto`, `Connection test: OK`, `All checks passed!` |
| upload | `bin/demo upload --check` | the four CSVs match the recorded manifest |
| ingest | row counts, not the exit code | `raw_sap_production_orders` 5552 · `raw_sap_operations` 66496 · `raw_babtec_complaints` 2329 · `raw_opcua_component_states` 1000 |
| dbt | `bin/demo dbt test` | `ERROR=0`, `WARN=1`; the one warning is a real SAP defect (operation end before start) |
| governance | `bin/demo governance --verify-only` | `draft=0` on every artifact type |
| catalog | `bin/demo catalog --status` | project, connection, MDI, MDE exist and terms are assigned (a green job over an empty scope proves nothing) |
| reporting | `bin/demo reporting-db --dry-run` | read-only plan; the deploy itself is idempotent |

Spark gold must equal dbt gold: compare with a two-way `EXCEPT`, because equal row counts
proved nothing during development.

## Reviewing the result

Metabase at [:3003](http://localhost:3003) (`admin@admin.com`; the password is
`MB_SETUP_PASSWORD` in `.env` for a stack created by this version and the password it was created with for an older one)
has five boards, each opening with a panel explaining how to read it. Start
with **Pipeline Health and Data Quality** — it says whether the other four can
be trusted.

The headline finding in the current data: **plant 4000 runs 10.9% unplanned
scrap, 3.6× the next worst plant**, while having the *best* on-time delivery.
Not a contradiction — a plant can hit its dates by running material twice.

## When things go wrong

| Symptom | Cause | Action |
|---|---|---|
| `503` / `502` from Presto | engine restarting | wait; it has recovered in ~60s |
| `authenticator was not loaded` | coordinator still booting | wait, then retry |
| `401` on any cluster call | token expired (or the key was rotated elsewhere) | `bin/demo token`; a rejected key → copy the current one, or `bin/demo token --allow-rotate` / `bin/demo rotate` |
| exit `75` | another `bin/demo` run holds `.state/demo.lock` | wait; `bin/demo status` shows the holder |
| `catalog` exit `3` / `4` | CPD job unfinished / finished with problems | `bin/demo catalog --status`, then `run-all --resume` |
| An ingest job fails in seconds | cluster instability | re-run; it is idempotent |
| `Multiple entries with same key: AccessControlInfo` | query resolves **two Presto views** | rewrite off a CTE; a view plus base tables is fine |
| dbt `ERROR` after a schema change | Iceberg type promotion | drop the table, re-run |
| Metabase shows a password error | key rotated | `bin/demo rotate` |

!!! tip "Presto is the flakiest dependency"
    Most one-off failures here are the engine, not your command. Before
    debugging anything, confirm it is up:

    ```bash
    curl -sk -o /dev/null -w '%{http_code}\n' "https://$WXD_HOST/v1/info"
    ```

    `401` means healthy — reachable and asking for auth. `503` means down.

## What has and has not been proven

Stated plainly, so nobody demos on an assumption:

- **A full `bin/demo run-all` has completed** on this cluster (the last one is in
  `bin/demo status` under "last full run-all", about an hour end to end). The numbered
  steps above are the same chain run by hand.
- **`bin/demo reset` has been run live** (2026-09-18, see
  [lineage options](../governance/lineage-options.md#reset-safety-bindemo-reset-did-not-tear-this-down-cleanly-at-first)).
  It has since gained a read-back (CLEAN / LEFT / UNKNOWN), the owner-marker rule and the
  `--keep-*` options; the read-back itself has not been exercised against a cluster that
  leaves objects behind.
- **The wedged-draft auto-recovery has not been exercised end to end.** Clearing
  the one real occurrence by hand removed the only way to trigger it.

## File reference

| File | Purpose |
|---|---|
| `bin/demo`, `scripts/cli/*.sh` | entry point and commands; all usage text in `scripts/cli/help.sh` |
| `scripts/setup/prepare_env.py` | `.env` bootstrap from the cluster; `build_presto_json.py` builds the connection JSONs |
| `scripts/setup/get_token.py` | token refresh (`bin/demo token`) |
| `scripts/setup/preflight.py`, `status_dashboard.py` | `bin/demo preflight`, `bin/demo status` |
| `scripts/lib/tls.py`, `oc_env.py` | shared TLS trust; `oc` through the private kubeconfig |
| `scripts/data/upload_assets.py` | MinIO upload |
| `scripts/ingest/cpdctl_ingest.py` | raw ingestion |
| `scripts/lineage/emit_openlineage.py` | post-dbt OpenLineage emitter (Manta, Marquez) |
| `scripts/spark/submit_job.py`, `check_status.py` | Spark submit (dry run by default) and status |
| `scripts/governance/` | `provision_ikc.py`, `provision_cpd_catalog.py`, `provision_reporting_pg.py`, `document_catalog.py` |
| `.state/` | private kubeconfig, `demo.lock`, skip manifests, `lineage.json`, `reset.json` |
| `logs/` | one log per run, `last-status.json`, `run-history.jsonl` |

Product documentation: [IBM Manta Data Lineage](https://www.ibm.com/docs/en/manta-data-lineage), [OpenLineage](https://openlineage.io/docs/).
