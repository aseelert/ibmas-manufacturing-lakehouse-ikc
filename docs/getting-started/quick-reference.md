# Quick Reference

Essential commands and patterns for the Medallion Lakehouse demo.

## Command Cheat Sheet

### Whole chain

| Command | Purpose |
|---------|---------|
| `bin/demo preflight` | Read-only readiness: tools, `.env`, CPD, lineage, what setup will create |
| `bin/demo run-all --plan` | The stage table (state, age, estimate, action); runs nothing |
| `bin/demo run-all` | setup, upload, ingest, dbt, governance, catalog, reporting |
| `bin/demo run-all --resume` | Skip stages that are `ok` and fresh; redo failed, stale or changed |
| `bin/demo run-all --keep-data` | Skip upload and ingest, redo the rest |
| `bin/demo run-all --from dbt` | Continue from a stage (printed after a failure) |
| `bin/demo run-all --with docker` | Also start the local Marquez, Metabase, OpenMetadata |
| `bin/demo run-all -i` / `bin/demo` | Guided dialog / numbered menu |
| `bin/demo status` | Required vs existing, ending in a gap summary with the fixing command |
| `bin/demo status --no-live` | The same from local files only |

A second mutating command while one runs exits **75** (`.state/demo.lock`).

### Daily Workflow

```bash
# Credentials: bearer token only (never mints an API key)
bin/demo token
# Key rejected? bin/demo rotate, then bin/demo catalog --refresh-credentials

# Re-run the transforms
bin/demo dbt run --threads 1

# Run tests
bin/demo dbt test

# Check service status
bin/demo docker ps
```

### Setup Commands

| Command | Purpose |
|---------|---------|
| `bin/demo setup` | Bootstrap environment (venv, packages, .env, cpdctl) |
| `bin/demo rotate` | Refresh all credentials and propagate to services |
| `bin/demo docker up` | Start Marquez + Metabase + OpenMetadata |

### Data Pipeline Commands

| Command | Purpose |
|---------|---------|
| `bin/demo upload` | Upload CSVs to MinIO |
| `bin/demo ingest --wait` | Load raw tables via cpdctl |
| `bin/demo dbt run` | Run all dbt models |
| `bin/demo dbt run --select bronze` | Run only bronze layer |
| `bin/demo dbt test` | Run all data quality tests |

### Governance Commands

| Command | Purpose |
|---------|---------|
| `bin/demo om-ingest` | Run all OpenMetadata ingestion passes |
| `bin/demo dbt docs generate` | Generate dbt documentation |

### Spark Commands

| Command | Purpose |
|---------|---------|
| `bin/demo spark submit` | Dry run (prints the payload); `--submit` really submits |
| `bin/demo spark status <id>` | Check Spark application status |

### Reset Commands

| Command | Purpose |
|---------|---------|
| `bin/demo reset --dry-run` | Preview what would be deleted |
| `bin/demo reset` | Full cleanup: dbt + Spark schemas, IKC subtree, CPD chain, reporting PostgreSQL, Docker volumes, generated files (asks for `DELETE`) |
| `bin/demo reset --keep-remote --keep-docker` | Local cleanup only (nothing on the cluster, Docker volumes kept) |
| `bin/demo reset --keep-data` | Keep the uploaded inputs **and** the ingested raw tables; rebuild with `run-all --from setup --skip upload --skip ingest` |
| `bin/demo reset --soft` | Wipe remote and Docker only; keep `.env`, seeds, certs, `target/` |

Reset ends with a read-back: CLEAN, LEFT or UNKNOWN (the last two mean *not clean*).

---

## Environment Variables

### Required (must set before `bin/demo setup`)

```bash
WXD_OPENSHIFT_API=https://api.your-cluster.example.com:6443   # full server URL
WXD_OC_USER=kubeadmin                                          # cluster-admin account
WXD_OC_PASSWORD=<kubeadmin-password>                           # no default, not discoverable
```

Plus `oc` on the PATH and Python >= 3.10. `WXD_CPD_PASSWORD` (or `WXD_OC_TOKEN` instead of
user and password) is optional; the CPD password is otherwise read from the platform secret.
Setup builds `watsonx_data/instance_details.json` and `spark_details.json` from the cluster;
the UI export is only the fallback without `oc` (`bin/demo help first-run`). With no `.env` and
a terminal, `bin/demo setup` asks for the three values. They are the whole minimum; the other
40+ variables are derived.

### Optional Overrides

```bash
WXD_SCHEMA=dbt_lh          # Schema prefix (default: dbt_lh)
WXD_GOLD_MATERIALIZED=view     # Gold layer: view or table
WXD_SPARK_DRY_RUN=true         # setup writes true; submitting needs `spark submit --submit`
LINEAGE_STRICT=0               # 1: `dbt run` exits 1 when lineage was not delivered
MB_SETUP_PASSWORD=             # Metabase admin password, generated on the first `docker up`
```

### Auto-Populated by Setup

All other variables are auto-populated by `bin/demo setup`:
- `WXD_HOST`, `WXD_PORT`, `WXD_INSTANCE_ID` — from the Presto connection JSON setup builds
- `WXD_API_KEY`, `WXD_SPARK_BEARER_TOKEN` — fetched from CPD
- `WXD_OBJECT_STORE_*` — MinIO credentials from OpenShift secret

---

## Access Points

| Service | URL | Credentials |
|---------|-----|-------------|
| Metabase | [localhost:3003](http://localhost:3003) | admin@admin.com / `MB_SETUP_PASSWORD` from `.env` (older stacks: admin12345) |
| Marquez | [localhost:3002](http://localhost:3002) | — |
| OpenMetadata | [localhost:8595](http://localhost:8595) | admin@open-metadata.org / admin |
| OpenMetadata Airflow | [localhost:8097](http://localhost:8097) | admin / admin |

All local ports are bound to 127.0.0.1.

---

## Common Patterns

### Full Pipeline (First Run)

```bash
cp .env.example .env && chmod 600 .env
# Edit .env: set WXD_OPENSHIFT_API, WXD_OC_USER, WXD_OC_PASSWORD
# (no connection JSON to save: setup builds it from the cluster)

bin/demo preflight
bin/demo run-all --with docker      # setup ... reporting, plus the local services
bin/demo status

# or by hand:
bin/demo setup && bin/demo docker up && bin/demo upload && bin/demo ingest --wait
bin/demo dbt run --threads 1 && bin/demo dbt test
bin/demo governance && bin/demo catalog --run
bin/demo dbt docs generate && bin/demo om-ingest
```

### After Code Changes

```bash
bin/demo dbt run --select <model>+
bin/demo dbt test --select <model>+
```

### Debug Connection Issues

```bash
bin/demo dbt debug
bin/demo token   # if the bearer token expired (never mints a key)
bin/demo rotate  # only if the API key itself is rejected
```

### Spark Alternative Path

```bash
bin/demo upload
bin/demo spark submit --submit     # without --submit it is a dry run
bin/demo spark status <app-id>
```
