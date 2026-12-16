#!/usr/bin/env bash
# =============================================================================
#  run-ingestion.sh — push Medallion tables, dbt lineage, Metabase BI
#  lineage, profiler stats, sample data, and PII tags into OpenMetadata.
#
#  Location  : docker/openmetadata/ingestion/run-ingestion.sh
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : Medallion Lakehouse — dbt + IKC demo
#  Author    : Alexander Seelert
#
#  HOW IT WORKS  (three passes)
#  ──────────────────────────────────────────────────────────────────────────
#  Pass 1 — dbt CONNECTOR (metadata-ingestion.yaml, type: presto)
#    Registers the "lakehouse-watsonxdata-presto" DatabaseService in OM so that
#    the profiler (Pass 3) and Metabase BI lineage (Pass 2) have a service
#    to reference. Non-fatal: warnings on Presto 502 (AMS token-refresh bug).
#
#  Pass 2 — dbt INGEST  ← THE CANONICAL dbt AUTO-INGEST PASS
#    source.type: dbt  (per docs.open-metadata.org/connectors/database/dbt)
#    Reads target/manifest.json + catalog.json from the dbt artifact directory.
#    In a SINGLE workflow run this connector:
#      • Creates/updates the DatabaseService + Database + Schema + Table entities
#        from catalog.json — NO separate Presto SHOW COLUMNS crawl needed
#      • Populates all column names, types, and descriptions
#      • Attaches model descriptions + dbt tags from schema.yml
#      • Builds Bronze→Silver→Gold lineage from depends_on.nodes
#    This is the official "Auto Ingest dbt Core" approach described at:
#      https://docs.open-metadata.org/v2.0.x/connectors/database/dbt/auto-ingest-dbt-core
#    Fatal: exits non-zero if artifacts are missing.
#
#  Pass 3 — BI LINEAGE (metabase-ingestion.yaml)
#    Ingests the local Metabase instance as a Dashboard service and resolves
#    chart-SQL → Presto table lineage.
#    Non-fatal: skipped if Metabase is unreachable.
#
#  Pass 4 — PROFILER + SAMPLE DATA + PII (profiler-ingestion.yaml,
#                                    autoclassification-ingestion.yaml)
#    On OM 2.0.5 the profiler (`metadata profile`) only computes stats; sample
#    data + PII tags come from `metadata classify` run right after it.
#    Populates: Profiler & Data Quality tab (min/max/nulls/distinct/rowCount)
#               Sample Data tab (50 real rows per table)
#               PII.Sensitive / NonSensitive column auto-tags
#    Non-fatal: launched in the background by default so slow profiling does not
#               block dbt/BI lineage readiness.
#    CLI verb:  metadata profile  (NOT metadata ingest)
#
#  COMPOSE-NATIVE
#    The stack pins no container names, so this script never says
#    `docker exec <container>`.  It resolves containers through
#    `<runtime> compose -f docker/docker-compose.yml exec <service>` and gates on
#    compose health (wait_ready) instead of sleeping.  On-network checks use the
#    service name and the internal port (metabase:3000), not a published port.
#
#  CONTAINER RUNTIME
#    CTR_BIN (passed by bin/demo), else DEMO_CONTAINER_CLI, else the first of
#    docker / podman whose daemon answers (each probe capped at 6 s) — the same
#    choice bin/demo makes in scripts/cli/runtime.sh.
#
#  SECRETS
#    Rendered recipes carry the API key, the Metabase password and the OM JWT.
#    They live in a private mktemp -d work dir (umask 077) that is removed on
#    exit, and placeholders are substituted in Python from the environment, so
#    no secret ever appears on a command line (ps) or in a predictable /tmp file.
#
#  PREREQUISITES
#    1. Stack running:
#         bin/demo docker up
#    2. dbt has run AND docs generated (generates target/manifest.json + catalog.json):
#         bin/demo dbt run
#         bin/demo dbt docs generate
#
#  ENVIRONMENT (loaded from <repo>/.env)
#    WXD_HOST / WXD_PORT / WXD_USER / WXD_API_KEY / WXD_CATALOG
#    WXD_SSL_VERIFY        path to watsonx CA cert
#    WXD_SCHEMA            schema prefix, default dbt_lh
#    MB_SETUP_EMAIL        Metabase admin email,    default admin@admin.com
#    MB_SETUP_PASSWORD     Metabase admin password, default admin12345
#
#  USAGE
#    bash docker/openmetadata/ingestion/run-ingestion.sh
#
#  MODE FLAGS (env vars)
#    ROTATE_MODE=1            → Pass 1 only (service connection upsert, ~30s)
#    OM_PASS2_ONLY=1          → Pass 2 only (dbt ingest from artifacts, ~30s)
#    OM_PROFILE_BACKGROUND=0  → run Pass 4 synchronously and fail/warn inline
#
#  OM 2.0.x COMPATIBILITY SWITCHES  (all [unverified] against the live stack —
#  the 1.3.4 workarounds below are OFF by default; flip them on if Pass 2 fails)
#    OM_MANIFEST_DOWNGRADE=1  → rewrite manifest.json v12 → v11, keep only model
#                               nodes, strip v12-only fields (OM 1.3.4's
#                               dbt_artifacts_parser only knew up to v11).
#                               Default 0: manifest is staged as-is, like the
#                               reference repo does on 2.0.5.
#    OM_INCLUDE_RUN_RESULTS=0 → do not stage run_results.json (1.3.4 parser
#                               rejected dbt's v6). Default 1: staged if present.
#    OM_PIP_INSTALL=1|0|auto  → ensure openmetadata-ingestion[dbt,presto,
#                               pii-processor]==2.0.7.0 in the ingestion
#                               container (fallback: unpinned). auto (default)
#                               installs only if presidio_analyzer is missing.
#    OM_TOKEN_MODE=admin      → get_om_token.py uses the admin accessToken
#                               (1.3.4 bot-JWT workaround). Default: bot JWT,
#                               falling back to admin if the bot path fails.
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
ING_DIR="${SCRIPT_DIR}"
DBT_ARTIFACT_DIR="${REPO_ROOT}/target"

# ── Compose-native addressing ─────────────────────────────────────────────────
# The stack pins no `container_name:`, so nothing here may name a container.
# Containers are reached through compose by SERVICE name;
# services reach each other over the "lakehouse" network by SERVICE name and
# INTERNAL port (metabase:3000, openmetadata-server:8585) — never localhost.
COMPOSE_FILE="${COMPOSE_FILE:-${REPO_ROOT}/docker/docker-compose.yml}"
ING_SVC="om-ingestion"          # compose service that runs `metadata ingest`
OM_SVC="openmetadata-server"    # compose service that serves the OM API
MB_SVC_URL="http://metabase:3000"   # on-network Metabase URL used by Pass 3
OM_READY_TIMEOUT="${OM_READY_TIMEOUT:-600}"

# Container runtime: the one bin/demo chose (CTR_BIN), else DEMO_CONTAINER_CLI,
# else the first of docker/podman whose daemon answers. Probes are capped at 6 s
# with a watchdog fork, as in scripts/cli/runtime.sh — not `alarm; exec`: docker
# and podman are Go programs, and Go ignores an inherited SIGALRM, so a wedged
# daemon would hang `docker info` forever.
_ctr_try() {
  if command -v perl >/dev/null 2>&1; then
    perl -e '
      my $t = shift; my $p = fork; exit 127 unless defined $p;
      if (!$p) { exec @ARGV; exit 127 }
      $SIG{ALRM} = sub { kill "TERM", $p; sleep 1; kill "KILL", $p; waitpid($p, 0); exit 124 };
      alarm $t; waitpid($p, 0); alarm 0;
      exit(($? & 127) ? 128 + ($? & 127) : $? >> 8);' 6 "$@"
  else
    "$@"
  fi
}
CTR="${CTR_BIN:-${DEMO_CONTAINER_CLI:-}}"
if [[ -z "${CTR}" ]]; then
  for _cand in docker podman; do
    command -v "${_cand}" >/dev/null 2>&1 || continue
    if _ctr_try "${_cand}" info >/dev/null 2>&1; then CTR="${_cand}"; break; fi
  done
fi
if [[ -z "${CTR}" ]]; then
  echo "[ingest] ERROR: no container runtime is running (docker / podman)." >&2
  echo "[ingest]        Start OrbStack / Docker Desktop / podman machine, then: bin/demo docker up" >&2
  exit 1
fi

dc() { "${CTR}" compose -f "${COMPOSE_FILE}" "$@"; }

# dc_exec <service> <cmd...> — `compose exec -T` with NO stdin. exec forwards stdin by
# default even with -T, so every call would otherwise read (and swallow) whatever this
# script was given: a caller's pipe, a `while read` loop's input, the terminal.
# Only put() below feeds stdin on purpose.
dc_exec() { dc exec -T "$@" </dev/null; }

# Container id for a compose service, resolved through compose — never a name.
svc_cid() { dc ps -q "$1" 2>/dev/null | head -1 || true; }

# put <host file> <container path> — write a host file into the ingestion
# container AS the container's own user. `compose cp` would keep the host's mode
# (0600 under umask 077 below, or a user's own umask on target/) but make the
# copy root-owned, which the image's non-root user then cannot read.
# It relies on `compose exec -T` passing stdin through (Docker Compose v2 does;
# podman-compose is expected to) — so the size is read back, and a copy that
# arrived empty or short fails here instead of as a baffling parse error later.
put() {
  local want got
  want="$(wc -c < "$1" | tr -d ' ')"
  dc exec -T "${ING_SVC}" sh -c 'cat > "$1"' put "$2" < "$1" || return 1
  got="$(dc_exec "${ING_SVC}" sh -c 'wc -c < "$1"' put "$2" 2>/dev/null | tr -d ' \r')" || got=""
  if [[ "${got}" != "${want}" ]]; then
    echo "[ingest] ERROR: copying $(basename "$1") into ${ING_SVC} gave ${got:-?} of ${want} bytes —" >&2
    echo "[ingest]        '${CTR} compose exec -T' did not pass stdin through (compose provider?)" >&2
    return 1
  fi
}

# health (or plain state, for services without a healthcheck) of a service
svc_state() {
  local cid; cid="$(svc_cid "$1")"
  [[ -z "${cid}" ]] && { echo "absent"; return; }
  "${CTR}" inspect --format \
    '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' \
    "${cid}" 2>/dev/null || echo "absent"
}

# Gate on readiness instead of sleeping: poll until the service reports
# healthy (or running, when it declares no healthcheck).
wait_ready() {
  local svc="$1" timeout="${2:-${OM_READY_TIMEOUT}}" waited=0 state
  while true; do
    state="$(svc_state "${svc}")"
    case "${state}" in
      healthy|running) echo "[ingest] ${svc}: ${state}"; return 0 ;;
      absent)
        echo "[ingest] ERROR: compose service '${svc}' is not running." >&2
        echo "[ingest]        Start the stack: bin/demo docker up" >&2
        return 1 ;;
      exited|dead)
        echo "[ingest] ERROR: compose service '${svc}' is ${state}." >&2
        echo "[ingest]        Logs: bin/demo docker logs ${svc}" >&2
        return 1 ;;
    esac
    if (( waited >= timeout )); then
      echo "[ingest] ERROR: '${svc}' still ${state} after ${timeout}s." >&2
      return 1
    fi
    [[ ${waited} -eq 0 ]] && echo "[ingest] waiting for ${svc} (currently ${state}) ..."
    sleep 5; waited=$(( waited + 5 ))
  done
}

# Is an HTTP endpoint reachable FROM the compose network (service-name DNS)?
# Run from inside the ingestion container so the check tests the same URL the
# ingestion workflow will use, not a host-published port.
net_http_ok() {
  dc_exec "${ING_SVC}" python -c \
    "import sys,urllib.request; urllib.request.urlopen('$1', timeout=5)" >/dev/null 2>&1
}

RUN_RESULTS_STAGED=0
ROTATE_MODE="${ROTATE_MODE:-0}"
OM_PASS2_ONLY="${OM_PASS2_ONLY:-0}"
OM_PROFILE_BACKGROUND="${OM_PROFILE_BACKGROUND:-1}"   # 1 = background (default), 0 = wait for it, skip = off (Pass 5 profiles through Presto anyway)
OM_MANIFEST_DOWNGRADE="${OM_MANIFEST_DOWNGRADE:-0}"
OM_INCLUDE_RUN_RESULTS="${OM_INCLUDE_RUN_RESULTS:-1}"
OM_PIP_INSTALL="${OM_PIP_INSTALL:-auto}"
OM_INGESTION_VERSION="${OM_INGESTION_VERSION:-2.0.7.0}"

echo "[ingest] ═══════════════════════════════════════════════════════"
if [[ "${ROTATE_MODE}" == "1" ]]; then
  echo "[ingest]  Medallion OpenMetadata — ROTATE MODE (Pass 1 only)"
elif [[ "${OM_PASS2_ONLY}" == "1" ]]; then
  echo "[ingest]  Medallion OpenMetadata — PASS 2 ONLY (dbt ingest)"
else
  echo "[ingest]  Medallion OpenMetadata ingestion — 5-pass (OM 2.0.7)"
fi
echo "[ingest]  repo:      ${REPO_ROOT}"
echo "[ingest]  artifacts: ${DBT_ARTIFACT_DIR}"
echo "[ingest] ═══════════════════════════════════════════════════════"

# ── Load .env ──────────────────────────────────────────────────────────────────
if [[ -f "${REPO_ROOT}/.env" ]]; then
  set -a; source "${REPO_ROOT}/.env"; set +a
else
  echo "[ingest] WARNING: .env not found — WXD_* vars must already be in environment."
fi

# ── Derive schema names ────────────────────────────────────────────────────────
PREFIX="${WXD_SCHEMA:-dbt_lh}"
RAW="${PREFIX}_01_raw"
BRONZE="${PREFIX}_02_bronze"
SILVER="${PREFIX}_03_silver"
GOLD="${PREFIX}_04_gold"
# Every build path that exists gets ingested: dbt (WXD_SCHEMA), Spark (WXD_SPARK_SCHEMA),
# Kafka (WXD_KAFKA_SCHEMA is the BRONZE schema; its prefix is what is left without _02_bronze).
SPARK_PREFIX="${WXD_SPARK_SCHEMA:-spark_lh}"
KAFKA_PREFIX="${WXD_KAFKA_SCHEMA:-kafka_lh_02_bronze}"; KAFKA_PREFIX="${KAFKA_PREFIX%_02_bronze}"
# one regex over the layer schemas of all paths; a schema that does not exist simply matches nothing
SCHEMA_REGEX="^(${PREFIX}|${SPARK_PREFIX}|${KAFKA_PREFIX})_0[1-4]_(raw|bronze|silver|gold)$"
export RAW BRONZE SILVER GOLD MB_SVC_URL SCHEMA_REGEX PREFIX SPARK_PREFIX KAFKA_PREFIX
echo "[ingest] schemas: ${RAW} | ${BRONZE} | ${SILVER} | ${GOLD}  (+ Spark ${SPARK_PREFIX}_*, Kafka ${KAFKA_PREFIX}_*)"

# ── Resolve CA cert ────────────────────────────────────────────────────────────
CA_ABS=""
if [[ -n "${WXD_SSL_VERIFY:-}" ]] && [[ -f "${WXD_SSL_VERIFY}" ]]; then
  CA_ABS="$(cd "$(dirname "${WXD_SSL_VERIFY}")" && pwd)/$(basename "${WXD_SSL_VERIFY}")"
elif [[ -f "${REPO_ROOT}/certs/watsonxdata-ca.pem" ]]; then
  CA_ABS="${REPO_ROOT}/certs/watsonxdata-ca.pem"
fi
echo "[ingest] CA cert: ${CA_ABS:-NOT FOUND (will use system trust)}"

# ── Gate on stack readiness (no sleeps, no hardcoded container names) ─────────
wait_ready "${OM_SVC}"  || exit 1
wait_ready "${ING_SVC}" || exit 1

# ── Ensure the ingestion package in the container matches the server ─────────
# The om-ingestion image (docker.getcollate.io/openmetadata/ingestion:2.0.7)
# ships openmetadata-ingestion, but the [pii-processor] extra (Microsoft
# presidio-analyzer, needed by Pass 4's PII auto-tagging) may be absent.
# Pinned to the server version, falling back to unpinned. [unverified]
if [[ "${OM_PIP_INSTALL}" == "1" ]] || { [[ "${OM_PIP_INSTALL}" == "auto" ]] && \
     ! dc_exec "${ING_SVC}" python -c "import presidio_analyzer" >/dev/null 2>&1; }; then
  echo "[ingest] installing openmetadata-ingestion[dbt,presto,pii-processor]==${OM_INGESTION_VERSION} in ${ING_SVC}..."
  if ! dc_exec "${ING_SVC}" bash -c \
      "pip install -q 'openmetadata-ingestion[dbt,presto,pii-processor]==${OM_INGESTION_VERSION}' 2>&1 | tail -3"; then
    echo "[ingest] pinned version failed, trying latest..." >&2
    dc_exec "${ING_SVC}" bash -c \
      "pip install -q 'openmetadata-ingestion[dbt,presto,pii-processor]' 2>&1 | tail -3" \
      || echo "[ingest] WARNING: pip install failed — continuing with the image's packages." >&2
  fi
else
  echo "[ingest] ingestion package check: skipped (OM_PIP_INSTALL=${OM_PIP_INSTALL}, presidio present)."
fi

# ── Private host work dir (secrets inside; removed on any exit) ───────────────
# Files from here reach the container through put(), never `compose cp`.
umask 077
WORK="$(mktemp -d "${TMPDIR:-/tmp}/om-ingest.XXXXXX")"
trap 'rm -rf "${WORK}"' EXIT

# ── Get OM JWT (from host — uses localhost:8595) ───────────────────────────────
echo "[ingest] fetching OM JWT token..."
TOKEN=$(python3 "${ING_DIR}/get_om_token.py")
echo "[ingest] token acquired (${#TOKEN} chars)."

TOKEN_FILE="${WORK}/om-jwt.txt"
echo -n "${TOKEN}" > "${TOKEN_FILE}"

# render <template> <outfile> <container CA> [<container artifact dir>]
# Every __PLACEHOLDER__ is substituted in Python, from the environment and the
# token file: secrets never reach a command line (ps shows sed's argv), and a
# `|` or `&` in a password cannot corrupt the recipe the way a sed expression did.
# Without a staged run_results.json the dbtRunResultsFilePath line is dropped.
render() {
  R_TEMPLATE="$1" R_OUT="$2" R_CA="$3" R_WORK="${4:-}" R_TOKEN_FILE="${TOKEN_FILE}" \
  R_RUN_RESULTS="${RUN_RESULTS_STAGED}" python3 - <<'PYEOF'
import os, re
e = os.environ.get
values = {
    "__WXD_HOST__": e("WXD_HOST") or "",
    "__WXD_PORT__": e("WXD_PORT") or "443",
    "__WXD_USER__": e("WXD_USER") or "",
    "__WXD_API_KEY__": e("WXD_API_KEY") or "",
    "__WXD_CATALOG__": e("WXD_CATALOG") or "iceberg_data",
    "__WXD_CA_PEM__": e("R_CA") or "true",
    "__RAW__": e("RAW", ""), "__BRONZE__": e("BRONZE", ""),
    "__SILVER__": e("SILVER", ""), "__GOLD__": e("GOLD", ""),
    "__SCHEMA_REGEX__": e("SCHEMA_REGEX", ""),
    "__DBT_ARTIFACT_DIR__": e("R_WORK") or "",
    "__MB_HOST__": e("MB_SVC_URL") or "",
    "__MB_EMAIL__": e("MB_SETUP_EMAIL") or "admin@admin.com",
    "__MB_PASSWORD__": e("MB_SETUP_PASSWORD") or "admin12345",
}
src = open(e("R_TEMPLATE")).read()
if e("R_RUN_RESULTS") != "1":
    src = re.sub(r"(?m)^[ \t]*dbtRunResultsFilePath:.*\n?", "", src)
for key, val in values.items():
    src = src.replace(key, val)
src = src.replace("__JWT_TOKEN__", open(e("R_TOKEN_FILE")).read())
fd = os.open(e("R_OUT"), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
with os.fdopen(fd, "w") as out:
    out.write(src)
PYEOF
}

# ── Prepare a per-run work dir inside the container ───────────────────────────
CONTAINER_WORK="/tmp/om-ingest-$$"
dc_exec "${ING_SVC}" bash -c "mkdir -p ${CONTAINER_WORK}"

# ── Check dbt artifacts (required for Pass 2; skipped in ROTATE_MODE) ─────────
if [[ "${ROTATE_MODE}" != "1" ]]; then
  if [[ ! -f "${DBT_ARTIFACT_DIR}/manifest.json" ]]; then
    echo "[ingest] ERROR: dbt artifacts not found at ${DBT_ARTIFACT_DIR}/"
    echo "[ingest]        Run: bin/demo dbt run"
    echo "[ingest]        Then: bin/demo dbt docs generate"
    exit 1
  fi
  if [[ ! -f "${DBT_ARTIFACT_DIR}/catalog.json" ]]; then
    echo "[ingest] ERROR: catalog.json not found at ${DBT_ARTIFACT_DIR}/"
    echo "[ingest]        Run: bin/demo dbt docs generate"
    exit 1
  fi
fi

# ── Prepare dbt artifacts (skipped in ROTATE_MODE) ────────────────────────────
if [[ "${ROTATE_MODE}" != "1" ]]; then
  # Strip catalog.json: remove metadata.invocation_started_at (dbt 1.9+, OM rejects)
  python3 -c "
import json, sys
with open('${DBT_ARTIFACT_DIR}/catalog.json') as f:
    d = json.load(f)
d.get('metadata', {}).pop('invocation_started_at', None)
json.dump(d, sys.stdout)
" > "${WORK}/catalog-stripped.json"

  # Manifest staging.
  # OM 2.0.5 parses dbt schema v12 natively [unverified], so by default the
  # manifest is copied untouched (as in the reference repo).  The OM 1.3.4
  # downgrade is kept behind OM_MANIFEST_DOWNGRADE=1:
  #   1. dbt_schema_version: v12 → v11  (1.3.4 dbt_artifacts_parser knew v1-v11)
  #   2. Remove non-model nodes (test/snapshot/seed) — v11 ResourceType enum only has 'model'
  #   3. Strip v12-only node fields that break pydantic ManifestV11 validation
  if [[ "${OM_MANIFEST_DOWNGRADE}" != "1" ]]; then
    cp "${DBT_ARTIFACT_DIR}/manifest.json" "${WORK}/manifest-patched.json"
    echo "[ingest] manifest staged as-is (OM_MANIFEST_DOWNGRADE=0)."
  else
  python3 << PYEOF 2>"${WORK}/manifest-patch.log"
import json, re, sys

V12_NODE_FIELDS = {
    'doc_blocks', 'functions', 'primary_key', 'time_spine',
}
V12_SOURCE_FIELDS = {
    'doc_blocks', 'loaded_at_query', 'unrendered_database', 'unrendered_schema',
}
META_V12_FIELDS = {'invocation_started_at', 'quoting', 'run_started_at'}

with open('${DBT_ARTIFACT_DIR}/manifest.json') as f:
    m = json.load(f)

# 1. Downgrade schema version
ver = m.get('metadata', {}).get('dbt_schema_version', '')
match = re.search(r'/v(\d+)\.json', ver)
if match:
    v = int(match.group(1))
    if v > 11:
        m['metadata']['dbt_schema_version'] = re.sub(r'/v\d+\.json', '/v11.json', ver)
        print(f'[ingest] manifest schema: v{v} -> v11', file=sys.stderr)

# 2. Strip v12 metadata fields + top-level keys
for field in META_V12_FIELDS:
    m.get('metadata', {}).pop(field, None)
for tl_field in ('functions', 'unit_tests'):
    m.pop(tl_field, None)

# 3. Empty sections the v11 parser doesn't need
for section in ('macros', 'docs', 'exposures', 'metrics', 'groups', 'selectors',
                'disabled', 'semantic_models', 'saved_queries'):
    if section in m:
        m[section] = {} if isinstance(m[section], dict) else []

# 4. Keep only model nodes
original = len(m.get('nodes', {}))
m['nodes'] = {k: v for k, v in m.get('nodes', {}).items()
              if v.get('resource_type', '') == 'model'}
removed = original - len(m['nodes'])
if removed:
    print(f'[ingest] manifest: removed {removed} non-model nodes', file=sys.stderr)

# 5. Strip v12-only fields from model nodes and sources
for node in m['nodes'].values():
    for field in V12_NODE_FIELDS:
        node.pop(field, None)
for source in m.get('sources', {}).values():
    for field in V12_SOURCE_FIELDS:
        source.pop(field, None)

print(f'[ingest] manifest: {len(m["nodes"])} model nodes, {len(m.get("sources",{}))} sources — downgraded for the v11 parser', file=sys.stderr)
with open('${WORK}/manifest-patched.json', 'w') as out:
    json.dump(m, out)
PYEOF
  cat "${WORK}/manifest-patch.log" >&2
  fi

  put "${WORK}/manifest-patched.json" "${CONTAINER_WORK}/manifest.json"
  put "${WORK}/catalog-stripped.json" "${CONTAINER_WORK}/catalog.json"
  # run_results.json: omitted on OM 1.3.4 (dbt 1.9 writes schema v6, its parser
  # only knew up to v5 → ValueError).  The reference repo ships it on 2.0.5, so
  # it is staged when present unless OM_INCLUDE_RUN_RESULTS=0. [unverified]
  RUN_RESULTS_STAGED=0
  if [[ "${OM_INCLUDE_RUN_RESULTS}" == "1" ]] && [[ -f "${DBT_ARTIFACT_DIR}/run_results.json" ]]; then
    put "${DBT_ARTIFACT_DIR}/run_results.json" "${CONTAINER_WORK}/run_results.json"
    RUN_RESULTS_STAGED=1
    echo "[ingest] run_results.json staged."
  fi
fi

# Copy CA cert into container
if [[ -n "${CA_ABS}" ]] && [[ -f "${CA_ABS}" ]]; then
  # A STABLE path (om-ingestion-tmp volume), not the per-run work dir: OpenMetadata stores the service
  # connection with this path and later steps (`metadata classify`, the profiler) resolve it server-side
  # after the work dir is gone ("Could not find a suitable TLS CA certificate bundle").
  dc_exec "${ING_SVC}" bash -c "mkdir -p /tmp/om-ca"
  put "${CA_ABS}" "/tmp/om-ca/watsonxdata-ca.pem"
  CONTAINER_CA="/tmp/om-ca/watsonxdata-ca.pem"
  echo "[ingest] CA cert copied into container: ${CONTAINER_CA}"
else
  CONTAINER_CA="true"
fi

# ── Helper: render + copy + run a metadata ingest pass ────────────────────────
run_ingest() {
  local label="$1" template="$2"
  local outfile
  outfile="${WORK}/$(basename "${template}" .yaml)-rendered.yaml"
  echo "[ingest] ${label}..."
  render "${template}" "${outfile}" "${CONTAINER_CA}" "${CONTAINER_WORK}"
  put "${outfile}" "${CONTAINER_WORK}/workflow.yaml"
  dc_exec "${ING_SVC}" bash -c "metadata ingest -c ${CONTAINER_WORK}/workflow.yaml"
}

# ── Helper: render + run a metadata profile pass ──────────────────────────────
run_profile() {
  local label="$1" template="$2"
  local outfile
  outfile="${WORK}/$(basename "${template}" .yaml)-rendered.yaml"
  echo "[ingest] ${label}..."
  render "${template}" "${outfile}" "${CONTAINER_CA}"
  put "${outfile}" "${CONTAINER_WORK}/workflow.yaml"
  dc_exec "${ING_SVC}" bash -c "metadata profile -c ${CONTAINER_WORK}/workflow.yaml"
  # sample data + PII tags (separate workflow on 2.0.5); non-fatal
  render_classify "${ING_DIR}/autoclassification-ingestion.yaml" "${CONTAINER_WORK}" "${CONTAINER_CA}"
  dc_exec "${ING_SVC}" bash -c "metadata classify -c ${CONTAINER_WORK}/classify.yaml" \
    || echo "[ingest] WARNING: AutoClassification (sample data/PII) failed." >&2
}

# AutoClassification (sample data + PII tags): on OM 2.0.5 this is a separate
# workflow from the profiler (`metadata classify`). Renders the recipe into
# $2 (a dir in the container) as classify.yaml. [unverified] on this stack.
render_classify() {
  local template="$1" work="$2" ca="$3"
  local outfile
  outfile="${WORK}/$(basename "${template}" .yaml)-rendered.yaml"
  render "${template}" "${outfile}" "${ca}"
  put "${outfile}" "${work}/classify.yaml"
}

run_profile_background() {
  local label="$1" template="$2"
  local outfile
  outfile="${WORK}/$(basename "${template}" .yaml)-rendered.yaml"
  local profile_work
  profile_work="/tmp/om-profile-$(date +%Y%m%d%H%M%S)-$$"
  local profile_ca="true"
  echo "[ingest] ${label}..."
  dc_exec "${ING_SVC}" bash -c "mkdir -p ${profile_work}"
  if [[ -n "${CA_ABS}" ]] && [[ -f "${CA_ABS}" ]]; then
    put "${CA_ABS}" "${profile_work}/watsonxdata-ca.pem"
    profile_ca="${profile_work}/watsonxdata-ca.pem"
  fi
  render "${template}" "${outfile}" "${profile_ca}"
  put "${outfile}" "${profile_work}/workflow.yaml"
  render_classify "${ING_DIR}/autoclassification-ingestion.yaml" "${profile_work}" "${profile_ca}"
  dc_exec -d "${ING_SVC}" bash -lc \
    "metadata profile -c ${profile_work}/workflow.yaml > ${profile_work}/profile.log 2>&1; echo \$? > ${profile_work}/exit.code; metadata classify -c ${profile_work}/classify.yaml > ${profile_work}/classify.log 2>&1; echo \$? > ${profile_work}/classify.exit.code"
  echo "[ingest] Pass 4 launched in background."
  echo "[ingest]   log:  ${CTR} compose -f docker/docker-compose.yml exec ${ING_SVC} tail -f ${profile_work}/profile.log"
  echo "[ingest]   exit: ${CTR} compose -f docker/docker-compose.yml exec ${ING_SVC} cat ${profile_work}/exit.code"
}

# ═══════════════════════════════════════════════════════════════════════════════
# Pass 1 — SERVICE CONNECTION REGISTER (optional — for ROTATE_MODE key rotation)
#
# Registers / updates the "lakehouse-watsonxdata-presto" DatabaseService entry in OM
# so the stored API key stays current after a key rotation.  Also fires when
# OM_PASS2_ONLY=0 (full run) to ensure the service exists before Pass 3 (profiler)
# which resolves its connection server-side.
#
# Note: Pass 1 uses the Presto connector which calls SHOW COLUMNS via pyhive.
# This triggers the AMS token-refresh bug and returns 502 on SHOW COLUMNS.
# Tables are NOT created here — that is handled by Pass 2 (dbt connector).
# Treat as non-fatal: the service registration succeeds even when SHOW COLUMNS fails.
# ═══════════════════════════════════════════════════════════════════════════════
if [[ "${OM_PASS2_ONLY}" != "1" ]]; then
  echo ""
  echo "[ingest] --- Pass 1: service connection register ---"
  # The service is created through the REST API, NOT through the Presto metadata workflow: that workflow
  # runs a test connection (CheckAccess / GetDatabases / GetSchemas / GetTables) against Presto first and
  # a slow or flapping engine (a GetSchemas timeout after 100 s was seen) aborts it BEFORE the service is
  # created, which left OpenMetadata without the service every later pass needs. The REST call has no such
  # dependency, is idempotent (PUT) and always stores the current key, which is what a rotation needs.
  # The tables themselves come from Pass 2 (dbt) and Pass 5 (Presto, then seed_om_all.py).
  if [[ -n "${CA_ABS}" ]] && [[ -f "${CA_ABS}" ]]; then SVC_CA="${CONTAINER_CA}"; else SVC_CA="true"; fi
  if SVC_CA="${SVC_CA}" python3 - <<'PYEOF'
import base64, os, sys, requests
base = os.environ.get("OM_BASE", "http://localhost:8595") + "/api/v1"
e = os.environ.get
tok = requests.post(f"{base}/users/login", timeout=30, json={
    "email": "admin@open-metadata.org", "password": base64.b64encode(b"admin").decode()}).json()["accessToken"]
r = requests.put(f"{base}/services/databaseServices", timeout=60, headers={"Authorization": f"Bearer {tok}"}, json={
    "name": "lakehouse-watsonxdata-presto", "serviceType": "Presto",
    "description": "watsonx.data Presto (Iceberg): dbt, Spark and Kafka medallion schemas.",
    "connection": {"config": {"type": "Presto", "hostPort": f"{e('WXD_HOST')}:{e('WXD_PORT') or '443'}",
                              "username": e("WXD_USER"), "password": e("WXD_API_KEY"),
                              "catalog": e("WXD_CATALOG") or "iceberg_data",
                              "connectionArguments": {"protocol": "https",
                                                      "requests_kwargs": {"verify": e("SVC_CA") or "true"}}}}})
if r.status_code not in (200, 201):
    sys.exit(f"service PUT failed ({r.status_code}): {r.text[:300]}")
PYEOF
  then
    echo "[ingest] Pass 1 OK — Presto service registered in OM (CA: ${SVC_CA})."
    # Pass 1b: the tables. Pass 2 (dbt) only decorates tables that already exist, so they are created
    # first, from Presto, for every dbt / Spark / Kafka schema that exists (non-fatal: Pass 5 repeats it).
    if "${REPO_ROOT}/.venv/bin/python" "${REPO_ROOT}/scripts/lineage/seed_om_all.py" --only tables; then
      echo "[ingest] Pass 1b OK — tables and columns created from Presto."
    else
      echo "[ingest] WARNING: Pass 1b (tables from Presto) failed — Pass 2 will find no tables to decorate." >&2
    fi
  else
    echo "[ingest] ERROR: Pass 1 failed — the Presto service could not be created in OpenMetadata." >&2
    exit 1
  fi
fi

# ROTATE_MODE: stop after Pass 1 — passes 2-4 not needed for a key rotation
if [[ "${ROTATE_MODE}" == "1" ]]; then
  echo "[ingest] ROTATE_MODE=1 — stopping after Pass 1 (key rotation complete)."

else

# ═══════════════════════════════════════════════════════════════════════════════
# Pass 2 — dbt INGEST  ← CANONICAL AUTO-INGEST (official OM dbt connector)
#
# source.type: dbt — per https://docs.open-metadata.org/v2.0.x/connectors/database/dbt/auto-ingest-dbt-core
#
# Uses target/manifest.json + catalog.json to:
#   • Create/update Database + Schema + Table entities (from catalog.json sources/nodes)
#   • Populate all column names, types, and descriptions — no SHOW COLUMNS needed
#   • Attach model descriptions from schema.yml  (dbtUpdateDescriptions: true)
#   • Attach dbt tags as OM classification tags  (dbtClassificationName: dbtTags)
#   • Build Bronze→Silver→Gold column-level lineage (depends_on.nodes)
#
# This is the PRIMARY table-creation and column-population mechanism.
# Fatal: exits non-zero if artifacts are missing (checked above).
# ═══════════════════════════════════════════════════════════════════════════════
echo ""
echo "[ingest] ── Pass 2: dbt auto-ingest (tables + columns + lineage) ─"
# (one bot token for the whole run: each get_om_token.py call REGENERATES the bot JWT and
# invalidates the previous one - the background Pass 4 would fail "token does not match")
if run_ingest "Pass 2: dbt connector (catalog + manifest)" "${ING_DIR}/dbt-ingestion.yaml"; then
  echo "[ingest] Pass 2 OK — tables, columns, descriptions, tags, and lineage ingested."
else
  echo "[ingest] ERROR: Pass 2 failed — dbt ingest did not complete." >&2
  echo "[ingest]        Check: ${CTR} compose -f docker/docker-compose.yml exec ${ING_SVC} metadata ingest -c ... (verbose)" >&2
  exit 1
fi

if [[ "${OM_PASS2_ONLY}" != "1" ]]; then

# ═══════════════════════════════════════════════════════════════════════════════
# Pass 3 — BI LINEAGE from Metabase (non-fatal)
# ═══════════════════════════════════════════════════════════════════════════════
echo ""
echo "[ingest] ── Pass 3: Metabase BI lineage ───────────────────────"
if net_http_ok "${MB_SVC_URL}/api/health"; then
  # (one bot token for the whole run: each get_om_token.py call REGENERATES the bot JWT and
# invalidates the previous one - the background Pass 4 would fail "token does not match")
  if ! run_ingest "Pass 3: Metabase dashboards + BI lineage" \
       "${ING_DIR}/metabase-ingestion.yaml"; then
    echo "[ingest] WARNING: Metabase ingestion failed — continuing without BI lineage." >&2
  else
    echo "[ingest] Pass 3 OK — BI lineage attached."
  fi
else
  echo "[ingest] Pass 3 SKIPPED — Metabase not reachable at ${MB_SVC_URL} from the compose network." >&2
fi

# ═══════════════════════════════════════════════════════════════════════════════
# Pass 4 — PROFILER + SAMPLE DATA + PII TAGGING (non-fatal)
# ═══════════════════════════════════════════════════════════════════════════════
echo ""
echo "[ingest] ── Pass 4: profiler stats + sample data + PII ────────"
# (one bot token for the whole run: each get_om_token.py call REGENERATES the bot JWT and
# invalidates the previous one - the background Pass 4 would fail "token does not match")
if [[ "${OM_PROFILE_BACKGROUND}" == "skip" ]]; then
  echo "[ingest] Pass 4 skipped — OM_PROFILE_BACKGROUND=skip (Pass 5 profiles through Presto directly)."
elif [[ "${OM_PROFILE_BACKGROUND}" == "1" ]]; then
  if ! run_profile_background "Pass 4: profiler + sample data + PII" "${ING_DIR}/profiler-ingestion.yaml"; then
    echo "[ingest] WARNING: Profiler launch failed — continuing without stats/sample data." >&2
  fi
else
  if ! run_profile "Pass 4: profiler + sample data + PII" "${ING_DIR}/profiler-ingestion.yaml"; then
    echo "[ingest] WARNING: Profiler run failed — continuing without stats/sample data." >&2
  else
    echo "[ingest] Pass 4 OK — stats, sample data, and PII tags populated."
  fi
fi


# ═════════════════════════════════════════════════════════
# Pass 5 — SEED EVERYTHING THAT EXISTS (host side, non-fatal)
#
# The container profiler cannot profile this Presto (permission errors on the sampled
# queries, "No implementation found for presto"), and the dbt pass knows only the dbt
# models. scripts/lineage/seed_om_all.py asks Presto which of the dbt / Spark / Kafka
# schemas exist and fills OpenMetadata for those only: descriptions, lineage (incl. Kafka
# topics), profiles, sample data, data quality test cases + results, domains.
# seed_om_glossary.py mirrors the IKC glossary (terms, relations, column assignments).
# ═════════════════════════════════════════════════════════
echo ""
echo "[ingest] ── Pass 5: seed every existing build path (profile, lineage, DQ, glossary) ──"
if "${REPO_ROOT}/.venv/bin/python" "${REPO_ROOT}/scripts/lineage/seed_om_all.py"; then
  echo "[ingest] Pass 5 OK — all existing paths seeded."
else
  echo "[ingest] WARNING: seed_om_all.py failed — OpenMetadata is only partly filled." >&2
fi
if "${REPO_ROOT}/.venv/bin/python" "${REPO_ROOT}/scripts/lineage/seed_om_glossary.py" --columns; then
  echo "[ingest] Glossary OK — IKC terms mirrored into OpenMetadata."
  # the confidentiality tags come from the glossary terms on the columns, so they run after it
  "${REPO_ROOT}/.venv/bin/python" "${REPO_ROOT}/scripts/lineage/seed_om_all.py" --only metadata \
    || echo "[ingest] WARNING: metadata pass after the glossary failed." >&2
else
  echo "[ingest] WARNING: glossary mirror failed (CPD project missing? run bin/demo catalog --run)." >&2
fi

fi  # end OM_PASS2_ONLY guard
fi  # end ROTATE_MODE guard

# ── Cleanup ────────────────────────────────────────────────────────────────────
dc_exec "${ING_SVC}" bash -c "rm -rf ${CONTAINER_WORK}" 2>/dev/null || true
# The host work dir (rendered recipes, token) goes with the EXIT trap. Files an
# older version left in /tmp under predictable names are swept here too.
rm -f /tmp/om-jwt-*.txt /tmp/*-ingestion-presub.yaml /tmp/*-ingestion-rendered.yaml 2>/dev/null || true

echo ""
echo "[ingest] ═══════════════════════════════════════════════════════"
echo "[ingest]  Done.  Browse OpenMetadata at http://localhost:8595"
echo "[ingest]    email:    admin@open-metadata.org"
echo "[ingest]    password: admin"
echo "[ingest] ═══════════════════════════════════════════════════════"
