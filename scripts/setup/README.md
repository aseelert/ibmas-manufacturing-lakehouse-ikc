# Setup Scripts

Environment configuration, credential management and connection bootstrapping for
the CPD watsonx.data cluster. These scripts discover cluster endpoints via
OpenShift, extract SSL certificates, rotate API keys, and propagate connection
parameters into `.env` so downstream tools (dbt, cpdctl, Spark, governance
workflows) can authenticate without manual configuration.

## Scripts

| Script | Purpose | Usage |
|--------|---------|-------|
| `prepare_env.py` | Derive all 40+ `.env` variables: oc login → connection JSONs built from the cluster → `oc` discovery → tokens | `bin/demo setup` or `bin/demo env` |
| `build_presto_json.py` | Build `watsonx_data/instance_details.json` / `spark_details.json` from the cluster API | run by `prepare_env.py` |
| `get_token.py` | Refresh the CPD bearer token, validate the instance; mints a key only with `--allow-rotate` / `--refresh-key` | `bin/demo token` |
| `preflight.py` | Read-only readiness check; `--setup-gate` is setup's step-0 input check | `bin/demo preflight` |
| `status_dashboard.py` | Read-only dashboard: required vs existing | `bin/demo status` |
| `dbt_env.sh` | Launch dbt with `.env` loaded and post-run lineage hooks | `bin/demo dbt <args>` |

## Quick Start

```bash
# First run — bootstrap the environment from scratch (bin/demo help first-run)
cp .env.example .env && chmod 600 .env
# Edit .env → WXD_OPENSHIFT_API, WXD_OC_USER, WXD_OC_PASSWORD
bin/demo setup                     # input check + venv + packages + cpdctl + prepare_env.py

# Day-to-day refresh (after cluster restart)
bin/demo env                       # re-discover endpoints; a working API key is kept
bin/demo token                     # quick bearer token refresh only (never mints a key)

# Run dbt with lineage capture
bin/demo dbt run --select bronze
bin/demo dbt test
```

## Why This Order Matters

`prepare_env.py` must run before `get_token.py` because it writes the
connection parameters (`WXD_CPD_HOST`, `WXD_CPD_AUTH_URL`, `WXD_INSTANCE_ID`)
that `get_token.py` needs to authenticate. The typical flow is:

1. **prepare_env.py** — oc login (private `.state/kubeconfig`) → build the connection
   JSONs from the cluster → discover cluster state via `oc` → write 40+ `.env`
   variables (host, port, catalog, MinIO endpoints, etc.) → API key + bearer token
2. **get_token.py** — read `.env` → authenticate with the API key → validate the
   instance ID → write bearer token (a rejected key stops; see below)
3. **dbt_env.sh** — load `.env` → run dbt → emit OpenLineage events to Manta and/or
   Marquez (post-run hook) → optionally trigger OpenMetadata auto-ingest

All three are invoked by `bin/demo` subcommands (never run bare); `dbt_env.sh`
is the only one that launches dbt itself, and it sources `.env` before every
invocation so credential rotations are picked up immediately.

---

## prepare_env.py

Bootstrap `.env` from the Presto connection JSON (built from the cluster by
`build_presto_json.py`) and OpenShift cluster discovery. Derives every watsonx.data connection parameter (host, port, catalog,
MinIO S3 endpoint, SSL cert, Spark engine ID, PostgreSQL password) and writes
them into `.env` as key=value pairs with inline comments. Extracts the embedded
SSL certificate chain from the JSON and writes it to `certs/watsonxdata-ca.pem`.

### What It Reads

- `watsonx_data/instance_details.json` / `spark_details.json` — rebuilt from the cluster on
  every run by `build_presto_json.py --all`. A UI export (watsonx.data UI → Infrastructure →
  Engines → ⋮ → Connection info) is only the fallback without `oc` (`--no-oc`)
- `.env` — existing values are preserved unless `--overwrite` is given
- OpenShift secrets — `ibm-lh-minio-secret` (MinIO S3 creds),
  `platform-auth-idp-credentials` (CPD admin password) via `oc get secret`

### What It Writes

- `.env` — all 40+ watsonx.data connection variables, grouped into sections:
  - OpenShift / CPD (host, namespace, console URL, username, password)
  - Presto Engine (host, port, engine ID, instance ID, API key, SSL verify path)
  - Spark Engine (engine ID, applications endpoint, bearer token)
  - MinIO / Object Store (endpoint, internal endpoint, access key, secret key)
  - dbt / Catalog (catalog, schema prefix, gold materialization strategy)
  - OpenLineage (Marquez URL, namespace)
- `certs/watsonxdata-ca.pem` — cluster CA certificate chain (PEM format)

Variables that are never auto-written without explicit opt-in:

- `WXD_OC_PASSWORD` — kubeadmin password (bcrypt hash in OCP, cannot decode)
- `WXD_API_KEY` — requires `--fetch-tokens` (generates a live credential)
- `WXD_SPARK_BEARER_TOKEN` — requires `--fetch-tokens` (short-lived token)

### Options

| Option | Meaning |
|--------|---------|
| `--presto-json PATH` | Presto connection JSON path (default: `watsonx_data/instance_details.json`) |
| `--spark-json PATH` | Spark connection JSON path (optional) |
| `--env-file PATH` | Target `.env` file (default: `.env`) |
| `--cert-file PATH` | CA cert output path (default: `certs/watsonxdata-ca.pem`) |
| `--dry-run` | Show diff of what would change, write nothing |
| `--overwrite` | Replace existing non-secret values (default: only fill missing/placeholder) |
| `--no-oc` | Skip all `oc`-based discovery (Spark engine ID, MinIO creds, PG password) |
| `--oc-login` | Log in to `.state/kubeconfig` (never `~/.kube/config`) with `WXD_OPENSHIFT_API`, `WXD_OC_USER`, `WXD_OC_PASSWORD` (or `WXD_OC_TOKEN`) before discovery (DEFAULT: on) |
| `--no-oc-login` | Skip the login: use `.state/kubeconfig` as it is (never `~/.kube/config` or the current context) |
| `--cpd-password PASSWORD` | CPD password for this run (else `.env`, else the platform secret). Visible in argv - warns |
| `--cpd-password-stdin` | Read the CPD password from the first stdin line, or prompt without echo on a terminal. Excludes `--cpd-password` |
| `--rotate-api-key` | Mint a NEW `WXD_API_KEY` (asks; `--yes`) — otherwise a working key is kept |
| `--fetch-tokens` | Derive `WXD_API_KEY` and `WXD_SPARK_BEARER_TOKEN` automatically (DEFAULT: on). A working key is kept; exit 4 when no working key was obtained |
| `--no-fetch-tokens` | Skip token derivation (keep existing values in `.env`) |
| `--yes`, `-y` | No prompt (for `--rotate-api-key` in scripts/CI) |
| `--no-backup` | No `.env.backup.<ts>` before the update |
| `-v`, `--verbose` | Enable DEBUG logging |

### Usage

```bash
# Interactive first run with no .env (wizard asks for the OpenShift URL, user, password)
bin/demo setup

# Automated (all values in .env already set)
bin/demo env

# Show what would change without writing
bin/demo env --dry-run

# Force overwrite of all non-secret values
bin/demo env --overwrite

# Use different connection JSON files
.venv/bin/python scripts/setup/prepare_env.py \
  --presto-json /path/to/export.json \
  --spark-json /path/to/spark.json
```

### Prerequisites

- `.env` with `WXD_OPENSHIFT_API`, `WXD_OC_USER`, `WXD_OC_PASSWORD` (or `WXD_OC_TOKEN`), or no
  `.env` and a terminal (the wizard asks)
- `oc` binary on PATH (unless `--no-oc`, which then needs the UI-exported JSON and
  `WXD_CPD_PASSWORD`)
- Python packages: `requests`, `python-dotenv` (installed by `bin/demo setup`)

### How It Works

1. **oc login** with the `.env` credentials into `.state/kubeconfig` (`scripts/lib/oc_env.py`:
   OpenShift OAuth challenge flow, verified TLS — CA from `WXD_OPENSHIFT_CA`, else pinned on
   first contact in `.state/ocp-ca.<api-host>.pem`; a changed certificate is refused).
   `~/.kube/config` is never read or written; `WXD_OPENSHIFT_CONTEXT` is no longer used.
2. **Connection JSONs** — `build_presto_json.py --all` rebuilds `instance_details.json` and
   `spark_details.json` from the cluster. On a blank system (no API key yet) the CPD host
   comes from the `cpd` route and a short-lived bearer token from `WXD_CPD_PASSWORD` or the
   `platform-auth-idp-credentials` secret — no key is minted for this. Engine values come
   only from these files.
3. Parse the Presto JSON → host, port, engine ID, instance ID, SSL chain → write
   `certs/watsonxdata-ca.pem`
4. Derive every URL that can be computed (CPD auth URL, OpenShift console, Spark endpoints,
   MinIO route, S3 paths)
5. Read `ibm-lh-minio-secret` (S3 keys) and `platform-auth-idp-credentials` (CPD password)
6. Reachability checks (informational, non-fatal)
7. Tokens: keep `WXD_API_KEY` while it authenticates, else mint one; derive the bearer token.
   When the first run had no key, the JSONs are rebuilt once more with it.
8. Write `.env` in one pass (mode 0600), preserving comments and layout. New `.env` files get
   `WXD_SPARK_DRY_RUN=true` (an existing `false` is kept with a notice) and
   `WXD_DATASTAGE_PROJECT_NAME` = `WXD_CPD_PROJECT`. Values with `$`, a backtick, a backslash
   or whitespace are warned about by key name. Response bodies in the log are masked.

Exit **4**: token fetching was on but no working `WXD_API_KEY` was obtained (`.env` is still
written).

Steps 5-6 are non-fatal — the script skips them with a warning when `oc` is not
logged in or a secret is missing.

### Gotchas

| Issue | Cause | Fix |
|-------|-------|-----|
| Script imports fail (`ModuleNotFoundError`) | `.venv` not created | Run `bin/demo setup` first |
| `oc get secret` fails (not found) | The `.env` login failed or lacks rights | Check `WXD_OPENSHIFT_API` / `WXD_OC_PASSWORD`; never `oc login` by hand — your own kubeconfig is not used |
| OpenShift CA "changed" | The API/OAuth certificate differs from `.state/ocp-ca.<host>.pem` | Verify it, then delete that file (or set `WXD_OPENSHIFT_CA`) |
| `Spark engine ID not found` | Spark engine not provisioned, or auth header wrong | Manually set `WXD_SPARK_ENGINE_ID` in `.env` |
| `Could not obtain API key` | CPD version uses a non-standard endpoint | Generate API key in CPD UI → Profile → API key, paste into `.env` |
| `.env` values not updated despite `--overwrite` | Protected secrets guard active | Only `--fetch-tokens` overrides secrets; or delete `.env` value first |

**Repo root resolution**: This script lives in `scripts/setup/`, so
`Path(__file__).resolve().parents[2]` climbs two levels up to find the repo
root (`.parents[0]` → `scripts/setup/`, `.parents[1]` → `scripts/`,
`.parents[2]` → repo root).

---

## get_token.py

Fetch a CPD bearer token and validate the watsonx.data connection. This is the
connectivity smoke-test for the demo — it authenticates against CPD, obtains a
short-lived bearer token, optionally rotates the long-lived API key, and
confirms the configured instance ID is reachable. Run it after `prepare_env.py`
and before any dbt/Presto/Spark step so a broken credential surfaces here with
a clear message instead of deep inside a dbt run.

### Auth Strategy

`WXD_API_KEY` → `POST /icp4d-api/v1/authorize` with `api_key`. A plain run never touches
the key.

### API key rotation is opt-in

On CPD 5.3 the only way to obtain a key (`GET /usermgmt/v1/user/apiKey`) **mints** a new one
and invalidates the old one for every holder. So:

- key rejected (401) or not set: **stop** with a hint and leave `.env` alone — unless
  `--allow-rotate`, then password login (`WXD_CPD_PASSWORD` or a prompt) and a new key
- `--refresh-key`: rotate even though the key works; asks first, refused non-interactively
  without `--yes` (or `DEMO_ASSUME_YES=1`)

### What It Reads

- `.env` — `WXD_CPD_AUTH_URL`, `WXD_CPD_HOST`, `WXD_CPD_USERNAME`,
  `WXD_INSTANCE_ID`, `WXD_API_KEY`, `WXD_CPD_PASSWORD`, `WXD_SSL_VERIFY`

### What It Writes

- `.env` — `WXD_API_KEY` (only with `--allow-rotate` on a rejected key, or `--refresh-key`)
- `.env` — `WXD_SPARK_BEARER_TOKEN` (when `--export` given)

### Options

| Option | Meaning |
|--------|---------|
| `--export` | Write bearer token to `WXD_SPARK_BEARER_TOKEN` in `.env` |
| `--allow-rotate` | On a rejected/missing key: password login and a NEW key into `.env` |
| `--refresh-key` | Mint a NEW key even though the current one works (asks first) |
| `--yes`, `-y` | Confirm `--refresh-key` without a prompt |
| `--no-backup` | No `.env.backup.<ts>` before the first write |
| `--env-file PATH` | Path to `.env` (default: repo root `.env`) |

### Usage

```bash
# Validate credentials and print bearer token
bin/demo token

# Validate + write bearer token to .env for Spark
bin/demo token --export

# The key is dead: mint a new one (then bin/demo catalog --refresh-credentials)
bin/demo token --allow-rotate

# Force API key rotation even though it works (asks first)
bin/demo token --refresh-key

# Direct invocation with custom .env path
.venv/bin/python scripts/setup/get_token.py --env-file /path/to/.env
```

### Prerequisites

- `.env` with `WXD_CPD_AUTH_URL`, `WXD_CPD_HOST`, `WXD_CPD_USERNAME`,
  `WXD_INSTANCE_ID`, and one of `WXD_API_KEY` / `WXD_CPD_PASSWORD`
- Network access to the CPD host (no `oc` or `cpdctl` required)
- Python packages: `requests`, `python-dotenv` (installed by `bin/demo setup`)

### Validation Steps

1. Try API key auth — if HTTP 200, done; a 401 or no key stops here unless
   `--allow-rotate`
2. With `--allow-rotate` / `--refresh-key`: password login (may prompt), then a new
   key (`prepare_env.py:_cpd_fetch_tokens()`)
3. Validate the instance: `GET /zen-data/v3/service_instances/{id}` (404 = stale
   `WXD_INSTANCE_ID`), then `GET /lakehouse/api/v3/presto_engines` with `AuthInstanceId`
   (400/401/403/404 = rejected; also warns when `WXD_PRESTO_ENGINE_ID` is not an engine of
   that instance). 5xx / no answer is tolerated with a warning.
   (`/lakehouse/api/v2/lhinstances/{id}` answers 502 on this build and is not used.)

### Gotchas

| Issue | Cause | Fix |
|-------|-------|-----|
| `Missing dependency 'requests'` | `.venv` not created or incomplete | Run `bin/demo setup` |
| `Missing required env var: WXD_CPD_AUTH_URL` | `.env` not bootstrapped | Run `bin/demo env` first |
| `Password login failed` | Wrong `WXD_CPD_PASSWORD` or username | Check `.env`, or re-run `prepare_env.py` to auto-discover password |
| `Could not obtain an API key` | CPD version uses non-standard endpoint | Generate API key in CPD UI → Profile → API key, paste into `.env` |
| `Instance ID not found: <id>` | Instance ID is stale (cluster reprovisioned) | Re-run `prepare_env.py` to refresh `WXD_INSTANCE_ID` |
| Bearer token written with quotes | `set_key()` default wraps value in quotes | Script uses `quote_mode="never"` to avoid this (line 323, 336) |

**Repo root resolution**: `Path(__file__).resolve().parents[2]` climbs two
levels up from `scripts/setup/` to the repo root.

---

## build_presto_json.py

Builds `watsonx_data/instance_details.json` (Presto) and `spark_details.json` (Spark) from the
cluster. Sources: `GET /zen-data/v3/service_instances?fetch_all_instances=true` (only
`addon_type: watsonx-data`; the list also carries `spark`, `volumes`, `datastage` instances, which
are ignored), `GET /lakehouse/api/v3/presto_engines` / `spark_engines` with `AuthInstanceId`, the
certificate chains the routes serve, and the engine secret when `oc` is logged in (`wxd` /
`wxdengine` CRs are only the fallback when the API is down). `bin/demo setup` runs it with `--all`.

| Option | Meaning |
|--------|---------|
| `--spark` / `--all` | Spark file instead of Presto / both |
| `--engine-id ID` | Engine id or display name; strict (no fallback) |
| `--instance-id ID` | Instance id or name; strict |
| `--out PATH` | Output file (default: the standard path of the kind) |
| `--check` | Compare with the existing file, write nothing; exit **3** = stale |
| `--stdout` | Print the JSON, write nothing |

Selection is sticky: the engine the existing file names stays while it exists and runs, then
`WXD_PRESTO_ENGINE_ID` / `WXD_SPARK_ENGINE_ID` from `.env`; with several running engines and no
pin, the lowest id wins with a warning. Importing the module or `--help` never logs in.

---

## preflight.py and status_dashboard.py

Both read-only. `bin/demo preflight` options: `--stages a,b`, `--only prereq|cpd|lineage|docker|plan|state`,
`--plan`, `--doctor`, `--strict` (a down lineage backend blocks only when `dbt` is in the stages).
Python is judged by `.venv` (>= 3.10 with pip) or by the interpreter setup would build it with. The
setup bootstrap keys are `WXD_OPENSHIFT_API`, `WXD_OC_USER`, `WXD_OC_PASSWORD`; placeholders count as
unset. `preflight.py --setup-gate` is internal (setup step 0), not a `bin/demo preflight` flag.

`bin/demo status`: `--section`, `--no-live` (local files only), `--json`, `--strict`, `--timeout`,
`--check-password`, `--require-runtime` (the gate `run-all` runs first). A live run lock shows as
RUNNING; exit 1 on a required gap.

---

## dbt_env.sh

Thin wrapper around the `dbt` CLI that loads `.env` and post-run lineage hooks.
Exports `WXD_*` connection variables so the dbt-watsonx-presto adapter and
`profiles.yml` env_var() lookups can read them. Prefers the shared `.venv` from
the reference project (`../ibmas-watsonxdata-dbt/.venv`) to avoid maintaining a
separate virtualenv.

### What Fires Automatically After a Successful dbt run/build

**Hook 1 — OpenLineage (if `OPENLINEAGE_MANTA_URL` and/or `OPENLINEAGE_URL` is set)**

One call to `emit_openlineage.py --backend auto`: Manta first (scanner reachable, API key
accepted, Presto DSD present), then Marquez (`/api/v1/namespaces` answers), each with the
repo TLS trust store. Prints one `lineage: manta=… marquez=…` line and records
`.state/lineage.json`. Emitter exit: 0 ok · 1 artifacts/library missing · 2 a backend did
not get the events · 3 Manta skipped because the Presto DSD does not exist yet (created by
`bin/demo catalog`; re-emit afterwards). Non-fatal unless `LINEAGE_STRICT=1`, which makes
the command exit 1 for 1/2.

Disable: unset both URLs in `.env`

**Hook 2 — OpenMetadata (OPT-IN: set `OM_AUTO_INGEST=1` in `.env`)**

Runs `dbt docs generate` (keeping the run's own `run_results.json`), then Pass 2 of the
OpenMetadata ingestion workflow (dbt connector — tables + columns + descriptions +
lineage) inside the `lakehouse-om-ingestion` container. Skipped with a reason when
`catalog.json` was not refreshed; on failure the last 5 lines are shown.
Takes ~45 seconds. No separate table-discovery step needed; the dbt connector
reads `catalog.json` and creates/updates all entities in one workflow run.

Enable: `OM_AUTO_INGEST=1` (in `.env`, or as a one-off prefix)
Disable: `OM_AUTO_INGEST=0` (default)

For full refresh (service register + BI lineage + profiler): `bin/demo om-ingest`

### Environment Variables Set by This Wrapper

- `DBT_PROFILES_DIR` — pinned to `01-dbt/profiles` (repo-local profiles)
- `DBT_TARGET_PATH` — pinned to `target/` (repo root, not `~/.dbt/`)
- All `WXD_*` variables from `.env` — sourced with `set -a; source .env; set +a`

### Usage

```bash
# Always invoke via bin/demo dbt (never run dbt bare)
bin/demo dbt debug
bin/demo dbt run --select bronze
bin/demo dbt run --select silver+
bin/demo dbt test
bin/demo dbt run --threads 2     # lighter on a busy cluster
bin/demo dbt docs generate

# One-off OpenMetadata auto-ingest after this run only
OM_AUTO_INGEST=1 bin/demo dbt run
```

### Prerequisites

- `.env` with all `WXD_*` connection variables (created by `prepare_env.py`)
- `.venv` with `dbt-core` and `dbt-watsonx-presto` adapter installed
- `01-dbt/profiles/profiles.yml` configured with `env_var()` lookups
- For OpenMetadata hook: Docker containers running (`bin/demo docker up`)

### How It Works

1. Load `.env` into the shell environment (`set -a; source .env; set +a`)
2. Resolve dbt binary — prefers local `.venv/bin/dbt`, falls back to
   `../ibmas-watsonxdata-dbt/.venv/bin/dbt`, then PATH
3. Run dbt with `--project-dir 01-dbt`
4. If the command is `run` or `build` and dbt exited 0:
   - Hook 1: emit OpenLineage events (if `OPENLINEAGE_MANTA_URL` and/or `OPENLINEAGE_URL` is set)
   - Hook 2: run OM Pass 2 (only if `OM_AUTO_INGEST=1`)
5. Return dbt's exit code verbatim (this wrapper never masks failures)

### Gotchas

| Issue | Cause | Fix |
|-------|-------|-----|
| `dbt not found in .venv` | `.venv` not created | Run `bin/demo setup` |
| `profiles.yml: Env var "WXD_HOST" not found` | `.env` not loaded, or missing variable | Check `.env`, re-run `prepare_env.py` |
| OpenLineage hook fails | Marquez not running or `OPENLINEAGE_URL` wrong | Run `bin/demo docker up`, or check `.env` |
| OM auto-ingest skipped | `OM_AUTO_INGEST=1` set but OM not reachable | Start OM with `bin/demo docker up` |

**Wrapper design**: Always exits with dbt's own exit code (line 167) so CI/CD
workflows can trust the wrapper's success/failure status.
