# Your First Pipeline Run

From a blank checkout to a populated lakehouse with `bin/demo run-all`, how to read
`bin/demo status`, and how to re-run, reset and troubleshoot. The one-time machine and
`.env` preparation is in [Prerequisites and installation](installation.md); the same chain
in numbered, hand-run steps is the [End-to-end runbook](../operations/runbook.md).

## Before you run

- You did the [installation steps](installation.md): `.env` holds `WXD_OPENSHIFT_API`,
  `WXD_OC_USER` and `WXD_OC_PASSWORD` (or the first-run wizard will ask for them).
- Python >= 3.10, `curl` and `oc` are on the PATH. A container runtime is **not** needed
  for the default chain.
- Nothing else is required in advance: no connection JSON, no certificate, no API key.
  `setup` discovers and builds them.

```bash
bin/demo preflight        # read-only: what is present, what setup will create, what blocks
bin/demo run-all --plan   # the stage table: state, age, estimate, action, why
```

## The chain

```mermaid
flowchart LR
    S[setup] --> U[upload] --> I[ingest] --> D[dbt]
    D --> G[governance] --> C[catalog] --> R[reporting]
    DK[docker<br/>off by default] -.-> D
```

| # | Stage | What it does | Default |
|---|---|---|---|
| 1 | `setup` | `.venv`, packages, `cpdctl`, seeds, then `.env` from the cluster | on |
| 2 | `docker` | local Marquez + Metabase + OpenMetadata | **off** (`--with docker`) |
| 3 | `upload` | CSVs + Spark app to MinIO (unchanged files are skipped) | on |
| 4 | `ingest` | raw CSVs into `dbt_lh_01_raw.*` via cpdctl (matching tables are skipped) | on |
| 5 | `dbt` | bronze, silver, gold, then OpenLineage to every configured backend | on |
| 6 | `governance` | import and publish the IKC glossary, one artifact type at a time | **off** (`--enable-governance`) |
| 7 | `catalog` | connection, project, metadata import, enrichment, terms on columns | **off** (`--enable-governance`) |
| 8 | `reporting` | PostgreSQL in namespace `cpd-postgres`, registered in CPD and IKC reporting | with `--enable-governance`, never fatal |

`catalog` runs with `--strict`: a CPD job still running (exit 3) or a run that finished with
problems (exit 4) is recorded as `warn`, so `--resume` revisits it, and the run goes on. Any
other failure stops the chain. `reporting` deploys a database into the cluster and needs a
cluster-admin login; it only runs with `--enable-governance`.

## What `setup` does on a blank system

`bin/demo setup` is the first stage. In order:

0. **Input check** (about 1 s, offline, before anything is installed): Python >= 3.10, `.env`
   and its three login keys (an `.env.example` placeholder counts as unset), `oc`, and a way
   to get the connection JSON. Every gap is listed at once with its fix. `--skip-preflight`
   (a global option, before the command word) skips it. With no `.env` at all **and** a
   terminal, a wizard asks for the OpenShift URL, user and password instead.
1. **`.venv`**: kept only when it runs Python >= 3.10 with pip; otherwise rebuilt with the
   newest `python3.13` ... `python3.10`.
2. **`pip install`**: skipped while `requirements.txt` is unchanged.
3. **`cpdctl`** into `bin/`: the download is checked against a pinned SHA-256 and refused on a
   mismatch. A `cpdctl` already on the PATH is reused. Nothing is written to `/usr/local/bin`.
4. **Excel and CSV to seeds**: `01-dbt/seeds/raw_*.csv`.
5. **`.env` from the cluster**: `oc login` into the private `.state/kubeconfig` (never your own
   kubeconfig), CPD host, CPD password from the platform secret, the connection JSONs
   `watsonx_data/instance_details.json` and `spark_details.json` built from the cluster API,
   the CA bundle `certs/watsonxdata-ca.pem`, engines, MinIO keys, the API key and bearer
   token. An existing API key that still authenticates is **kept**.

The step is safe to repeat. `.env` is backed up (`.env.backup.<ts>`, newest 5) and written
atomically with mode 0600. Exit 4 means `.env` was written but no working API key was
obtained.

## First run

```bash
bin/demo run-all
```

- Before any stage a plan table prints (stage, state, age, estimate, action, what) and a
  preflight list. Without `.env` the run stops before the banner, unless `setup` is selected
  and you are on a terminal (then the wizard runs).
- After `setup` has filled `.env`, the remaining stages are validated again.
- A failed stage stops the chain and prints the `--from`, `--only` and `--resume` commands
  that continue it. `docker` and `reporting` failures are `warn` and never stop it.
- Budget about an hour on a fresh cluster; `ingest` dominates
  ([durations](../reference/durations.md)).

Prefer to choose interactively? `bin/demo` opens a menu, and `bin/demo run-all -i` opens a
dialog that lists every stage with its state, age and estimate, pre-ticks the failed, never-run
and stale ones, asks whether unchanged data should be skipped, prints the equivalent command
line and asks `go?`. Nothing runs on cancel.

## Reading `bin/demo status`

```bash
bin/demo status             # live: runtime, credentials, endpoints, files, IKC, cluster data, last runs
bin/demo status --no-live   # local files only, offline
bin/demo status --json      # for scripts: verdict, exit_code, gaps
```

It is read-only and ends in a **GAP SUMMARY**: what is missing or stale, in `run-all` stage
order, each with the exact command that fixes it.

```
  7. Last runs — recorded results per stage (not a live check)
  ✓ ingest      ok 6h ago (1032s)   redo: bin/demo run-all --only ingest
  ...
  GAP SUMMARY — what is missing or stale, in run-all stage order
  ✓ no gaps     every checked requirement exists
```

- Exit 0: no required gap (optional ones are only warnings). Exit 1: a required gap
  (`--strict`: any gap). Required means the chain cannot run without it; optional covers local
  services, lineage backends, a stale token and a failed earlier run.
- A `RUNNING` line at the top means another `bin/demo` command holds the run lock.
- `API key REJECTED` is a credential problem; see the table below.
- Related: `preflight` (is the chain ready to *start*), `catalog --status` (the CPD side in
  depth; read it rather than the job state, because an enrichment over an empty scope
  "succeeds" and assigns nothing).

## Re-running

| You want | Command |
|---|---|
| Continue after a failure | `bin/demo run-all --from <stage>` (printed by the failure) |
| Redo only what is stale or failed | `bin/demo run-all --resume` |
| Redo one stage regardless | `bin/demo run-all --redo dbt` (alone it means "only dbt") |
| Run just these | `bin/demo run-all --only dbt,governance` |
| Leave stages out | `bin/demo run-all --skip upload,ingest` |
| Keep the slow data work | `bin/demo run-all --keep-data` (= `--skip upload,ingest`; warns if the raw tables look incomplete) |
| Force the data work | `--force-upload`, `--force-ingest`, `--force-data` |
| Redo governance + catalog | `bin/demo run-all --rerun-ikc` |
| Add the local services | `bin/demo run-all --with docker` |

`--resume` drops stages whose last run was `ok` and fresher than `--max-age` (24 h by
default), **except** a stage whose upstream re-runs (`ingest` after `upload`, `dbt` after
`ingest`, `catalog` after `dbt` or `governance`) or whose inputs changed (`data/input`, seeds,
dbt models, macros, `dbt_project.yml`, `governance/ikc/*.csv`); the plan says why. A `reset`
invalidates what it wiped. Partial runs are not recorded as a full run.

**One run at a time.** Commands that change something take `.state/demo.lock`. A second one
exits **75** with the holder's pid, start time and stage and writes no log. A lock whose pid
is gone is taken over with a warning. Read-only forms (`--plan`, `--check`, `--status`,
`--dry-run`, `status`, `preflight`) never lock. Ctrl-C, TERM and HUP exit 130, 143 and 129 and
record the running stage as failed.

## Reset

```bash
bin/demo reset --dry-run     # the inventory: Will delete / Will keep / Not removed by reset
bin/demo reset               # you type DELETE once
```

Reset removes (unless kept): the dbt and Spark Iceberg schemas, the IKC governance subtree, the
CPD catalog and project with the Presto connection and DSD, the reporting PostgreSQL
(registration, connection, DSD, `cpd-postgres` namespace), the Docker containers and volumes,
and the generated local files (`certs/`, seeds, `bin/cpdctl`, `target/`). `.env` is backed up
to `.env.backup.<ts>` and rewritten minimal with mode 0600; `.venv` stays unless
`--wipe-venv`. Only objects carrying this demo's owner marker are deleted.

| Keep | Option |
|---|---|
| Only the dbt schemas | `--keep-wxd` (not a local-only reset) |
| Spark, IKC, CPD, Docker | `--keep-spark`, `--keep-ikc`, `--keep-cpd`, `--keep-docker` (`--keep-governance` = ikc + cpd) |
| Everything on the cluster | `--keep-remote` (Docker volumes still go) |
| `.env`, certs, target | `--keep-env`, `--keep-certs`, `--keep-target` |
| Uploaded inputs | `--keep-upload` (seeds, `bin/cpdctl`, `.env`) |
| Inputs **and** the ingested raw tables | `--keep-data` |
| Wipe remote and Docker only | `--soft` |
| Nothing on the cluster, no volumes | `--keep-remote --keep-docker` |

After the drops it reads everything back and reports **CLEAN**, **LEFT** or **UNKNOWN**. LEFT
or UNKNOWN (an answer other than 2xx/404, `oc` missing) ends the reset *not clean*. Same-named
objects without the owner marker are listed as "kept, not ours", not as leftovers.

Never removed, with the way to remove each, listed under "Not removed by reset": MinIO objects,
running Spark applications, Manta lineage, the `ibmas-demo-reporting` group and `cpadmin`'s
added roles, a separate DataStage project. Rebuild afterwards with
`bin/demo run-all --from setup` (add `--skip upload --skip ingest` after `--keep-data`). Do
**not** copy `.env.example` over the minimal `.env`.

## Lineage backends and their order

After every successful `bin/demo dbt run|build` the wrapper sends OpenLineage events to each
configured backend that is up, one after the other: **Manta** (`OPENLINEAGE_MANTA_URL`, IBM
Manta on CPD), then **Marquez** (`OPENLINEAGE_URL`). The result is one
`lineage: manta=... marquez=...` line, recorded per backend in `.state/lineage.json`.

- Manta needs the Presto DSD that the `catalog` stage creates. `run-all` handles the first run:
  with Manta configured and no `WXD_DSD_ID` it runs `catalog --dsd-only` before `dbt`, and after
  `catalog` it re-sends the last dbt events. Not delivered is a warning; `LINEAGE_STRICT=1`
  makes `dbt run` exit 1 for it.
- Marquez is local (`bin/demo docker up`, UI [:3002](http://localhost:3002)) or remote.
- **OpenMetadata** is not fed by those events: `bin/demo dbt docs generate && bin/demo om-ingest`
  reads `catalog.json` and `manifest.json` into the local OpenMetadata.

Details: [OpenLineage and Marquez](../lineage/openlineage.md),
[OpenLineage and Manta](../governance/lineage-options.md),
[OpenMetadata](../lineage/openmetadata.md).

## dbt path or Spark path

The **dbt** path above is the reference. The **Spark** path is an alternative that builds
`spark_lh_02_bronze|silver|gold` from the same raw tables
([Spark batch alternative](../transform/spark.md)):

```bash
bin/demo upload                 # the Spark app is uploaded together with the CSVs
bin/demo spark submit           # DRY RUN: prints the payload
bin/demo spark submit --submit  # really submits
bin/demo spark status <app-id>
```

A `WXD_SPARK_DRY_RUN=false` stored in `.env` alone still gives a dry run plus a warning. Its
gold output must equal dbt's: compare with a two-way `EXCEPT`; row counts prove nothing.

## Hands-on stage notes

These are the manual forms of the stages, for when you run one by itself.

**Upload and ingest.** `bin/demo upload` starts an `oc port-forward` to MinIO if the endpoint
is local and tears it down afterwards. `bin/demo ingest --wait` submits one cpdctl Spark job per
table; `--check` and `--status` are read-only. Verify by row count, not exit code:
`raw_sap_production_orders` 5552, `raw_sap_operations` 66496, `raw_babtec_complaints` 2329,
`raw_component_state` 1000. Never use `dbt seed` here: Presto OOMs on the large CSVs.

**dbt.**

```bash
bin/demo dbt debug             # Presto connection test
bin/demo dbt run --threads 1   # 12 models: 4 bronze, 4 silver, 3 gold (+ time spine)
bin/demo dbt test
```

`bin/demo dbt <verb> --help` reaches dbt itself; only a *first* argument `--help` shows
bin/demo's page. Sample queries are in [SQL queries](../consume/queries.md) and the
[query catalogue](../consume/query-catalog.md).

**Metabase.** `bin/demo docker up` prints the logins only on first creation or with
`--show-credentials`. A new stack gets a random admin password, written to `.env` as
`MB_SETUP_PASSWORD` (`--show-credentials` prints it); older stacks keep `admin@admin.com` / `admin12345`.

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `setup` stops at "input(s) missing" | step 0 found gaps | read the list; fix `.env` / install Python or `oc`; re-run |
| Docker stage stops in ~1 s | daemon not running or no `compose` | start OrbStack / Docker / `podman machine start`, check `bin/demo status --require-runtime`; or drop the stage, it is off by default |
| `bin/demo` exits **75** | another run holds `.state/demo.lock` | wait; `bin/demo status` shows the holder. A dead pid's lock is taken over automatically |
| API key `REJECTED` / `401` | the key was rotated elsewhere or expired | `bin/demo token` stops with a hint and leaves `.env` alone. Copy the current key into `.env`, or `bin/demo token --allow-rotate` / `bin/demo rotate`; then `bin/demo catalog --refresh-credentials` (the CPD connection holds a copy) |
| Bearer token expired | tokens are short-lived | `bin/demo token` (never mints a key) |
| `TLS failure` in preflight | CA bundle missing or wrong | `bin/demo env` rebuilds `certs/watsonxdata-ca.pem`; `WXD_SSL_VERIFY=false` is the only way to go unverified and must be explicit |
| "OpenShift CA changed" | the pinned CA in `.state/ocp-ca.<host>.pem` no longer matches | compare the printed fingerprints, then delete that file (or set `WXD_OPENSHIFT_CA`) |
| `oc` timed out | VPN or `WXD_OPENSHIFT_API` | check both; every `oc` call has a 10 s request timeout |
| `catalog` refuses the project | a same-named project without this demo's owner marker | pick another `WXD_CPD_PROJECT`, or `catalog --adopt-foreign` to take it over (or `--mark-owned`, then `--drop` and `reset` will delete it) |
| `catalog` exits 3 or 4 | a CPD job is still running (3) or the run finished with problems (4) | `bin/demo catalog --status`, then `run-all --resume` |
| Presto `503` / "authenticator was not loaded" | engine restarting | wait about a minute and retry |
| `Multiple entries with same key: AccessControlInfo` | a query resolves two Presto views | rewrite it off a CTE |
| An ingest job dies in seconds | cluster instability | re-run; each job drops its target table first |

More: [Troubleshooting](../operations/troubleshooting.md), [Known issues](../operations/known-issues.md),
[FAQ](../operations/faq.md).

## Next steps

- [Quick reference](quick-reference.md)
- [Data ingestion guide](../pipeline.md)
- [dbt models](../transform/models.md)
- [Governance](../governance/ikc.md) and [the CPD catalogue](../governance/cpd-demo.md)
