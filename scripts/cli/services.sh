#!/usr/bin/env bash
# shellcheck shell=bash
# scripts/cli/services.sh — bin/demo module: Metabase repair + OpenMetadata ingest.
# Sourced by bin/demo (shares its shell, globals and `set -euo pipefail`); never run directly.

# ---------------------------------------------------------------------------
# Command: metabase-repair
# ---------------------------------------------------------------------------
# WHAT IT FIXES
#   1. **MetabasePass** sentinel — Metabase never returns the real password in
#      GET /api/database; if anything submits that sentinel back it gets stored
#      literally and the Presto JDBC driver sends it as the API key → AMS 401.
#      FIX: detects sentinel, pushes real WXD_API_KEY from .env.
#
#   2. JKS truststore stale — the /tmp/wxd-truststore.jks built by entrypoint.sh
#      survives container restarts because /tmp is inside the container, but if
#      the cluster CA cert rotates and a NEW certs/watsonxdata-ca.pem is written
#      by prepare_env.py, the running Metabase JVM still trusts the
#      OLD cert. FIX: compare CA cert mtime vs container start time; if newer,
#      `docker compose restart metabase` so entrypoint.sh rebuilds the JKS from
#      the new PEM.
#
#   Called automatically by `bin/demo env` and `bin/demo token`.
cmd_metabase_repair() {
  _reject_args "metabase-repair" "$@"
  _require_venv
  _require_env
  _load_env

  local MB_URL="${MB_URL:-http://localhost:3003}"
  local MB_EMAIL="${MB_SETUP_EMAIL:-admin@admin.com}"
  local MB_PASS="${MB_SETUP_PASSWORD:-admin12345}"

  # Check if Metabase is actually running before attempting the repair
  if ! curl -sf --max-time 5 "${MB_URL}/api/health" >/dev/null 2>&1; then
    info "Metabase is not reachable at ${MB_URL} — skipping credential repair."
    info "Start it with:  bin/demo docker up"
    return 0
  fi

  info "Repairing Metabase Presto credentials (pushing current WXD_API_KEY) ..."
  # The python repair's exit status is kept and returned at the end: callers
  # (rotate) use `if cmd_metabase_repair`, where set -e is off, so a failed
  # repair used to be swallowed and reported as success.
  local _repair_rc=0
  MB_URL="${MB_URL}" \
  MB_SETUP_EMAIL="${MB_EMAIL}" \
  MB_SETUP_PASSWORD="${MB_PASS}" \
    "${PYTHON}" - <<'PYEOF' || _repair_rc=$?
import os, sys
import json, urllib.error, urllib.parse, urllib.request

MB       = os.environ.get("MB_URL", "http://localhost:3003")
EMAIL    = os.environ.get("MB_SETUP_EMAIL", "admin@admin.com")
DB_NAME  = os.environ.get("MB_DB_NAME", "watsonx.data (Presto)")
API_KEY  = os.environ.get("WXD_API_KEY", "").strip()
SENTINEL = "**MetabasePass**"

# Password candidates: .env value first, then both known defaults.
# Tries MB_SETUP_PASSWORD first, then both known defaults, so repair works
# on both old and new installations.
_PW_CANDIDATES = list(dict.fromkeys(filter(None, [
    os.environ.get("MB_SETUP_PASSWORD", "").strip(),
    "admin12345",
])))

def _req(path, data=None, headers=None, method=None):
    url  = MB + path
    body = json.dumps(data).encode() if data is not None else None
    hdrs = {"Content-Type": "application/json"}
    if headers: hdrs.update(headers)
    req = urllib.request.Request(url, data=body, headers=hdrs, method=method)
    with urllib.request.urlopen(req, timeout=15) as r:
        raw = r.read().decode()
        return json.loads(raw) if raw else {}

if not API_KEY:
    print("[metabase-repair] ERROR: WXD_API_KEY is not set in .env — cannot repair.")
    sys.exit(1)

# Login — try each password candidate until one works
session = None
for _pw in _PW_CANDIDATES:
    try:
        session = _req("/api/session", {"username": EMAIL, "password": _pw}).get("id")
        if session:
            break
    except urllib.error.HTTPError:
        continue

if not session:
    print(f"[metabase-repair] Login failed for {EMAIL} with all known passwords.")
    print(f"[metabase-repair] Set MB_SETUP_PASSWORD in .env to the correct value.")
    sys.exit(1)

hdrs = {"X-Metabase-Session": session}

# Find the Presto DB
resp = _req("/api/database", headers=hdrs)
databases = resp.get("data", resp) if isinstance(resp, dict) else resp
target = next((db for db in databases if db.get("name") == DB_NAME), None)
if not target:
    print(f"[metabase-repair] DB '{DB_NAME}' not found — nothing to repair.")
    sys.exit(0)

details = target.get("details", {})
if details.get("password") != SENTINEL:
    print(f"[metabase-repair] Credentials OK — password is not the sentinel, no repair needed.")
    sys.exit(0)

print(f"[metabase-repair] DETECTED **MetabasePass** sentinel in '{DB_NAME}' — patching ...")
instance_id = os.environ.get("WXD_INSTANCE_ID", "").strip()
# Truststore field names come from the shipped driver's own schema, not
# guesswork — from metabase/presto-jdbc/metabase-plugin.yaml inside
# metabase.jar. "ssl-truststore" is NOT the toggle (it's the secret/file
# field); the edit form's actual boolean is "ssl-use-truststore". Path and
# password must match entrypoint.sh's TRUSTSTORE/STOREPASS, which trusts the
# cluster CA JVM-wide via JAVA_TOOL_OPTIONS — that works but is invisible in
# the connection's own details, so setting these first-class fields too makes
# it explicit and auditable via the Metabase UI/API instead of a hidden
# JVM-wide side effect.
new_details = {
    "host":     os.environ.get("WXD_HOST", details.get("host", "")),
    "port":     int(os.environ.get("WXD_PORT", details.get("port", 443))),
    "catalog":  os.environ.get("WXD_CATALOG", details.get("catalog", "iceberg_data")),
    "user":     os.environ.get("WXD_USER", details.get("user", "ibmlhapikey_cpadmin")),
    "password": API_KEY,
    "ssl":      True,
    "ssl-use-keystore": False,
    "ssl-use-truststore": True,
    "ssl-truststore-options": "local",
    "ssl-truststore-path": "/tmp/wxd-truststore.jks",
    "ssl-truststore-password": {"value": "changeit"},
}
if instance_id:
    hdr = urllib.parse.quote(f"LhInstanceId:{instance_id}", safe="")
    new_details["additional-options"] = f"customHeaders={hdr}"
schema = os.environ.get("WXD_METABASE_SCHEMA", "").strip()
if schema:
    new_details["schema"] = schema

try:
    _req(f"/api/database/{target['id']}", {"engine": "presto-jdbc", "name": DB_NAME, "details": new_details}, headers=hdrs, method="PUT")
    print(f"[metabase-repair] Credentials repaired for '{DB_NAME}'. [OK]")
except urllib.error.HTTPError as exc:
    print(f"[metabase-repair] Repair PUT failed: {exc.read().decode()[:300]}")
    sys.exit(1)
PYEOF
  # ── JKS truststore check ──────────────────────────────────────────────────
  # If the cluster CA cert was re-extracted by prepare_env.py and
  # is NEWER than when the Metabase container started, the running JVM still
  # trusts the OLD cert chain.  Restart Metabase so entrypoint.sh rebuilds the
  # JKS from the new PEM.
  local CA_PEM="${WXD_SSL_VERIFY:-${REPO_ROOT}/certs/watsonxdata-ca.pem}"
  # Resolve relative path
  [[ "${CA_PEM}" != /* ]] && CA_PEM="${REPO_ROOT}/${CA_PEM}"

  # Resolve the Metabase container through compose — the stack pins no
  # container_name, so "lakehouse-metabase" does not exist any more.
  local MB_CID
  MB_CID="$(_dc_cid metabase)"
  if [[ -f "${CA_PEM}" ]] && [[ -n "${MB_CID}" ]]; then
    # Container start time (ISO 8601) → epoch seconds
    local CONTAINER_STARTED
    CONTAINER_STARTED=$(_cx inspect --format '{{.State.StartedAt}}' "${MB_CID}" 2>/dev/null || echo "")
    if [[ -n "${CONTAINER_STARTED}" ]]; then
      local STARTED_EPOCH CA_EPOCH
      # StartedAt is UTC ("…Z"): BSD date must parse it as UTC, not local time
      STARTED_EPOCH=$(TZ=UTC date -j -f "%Y-%m-%dT%H:%M:%S" "${CONTAINER_STARTED%%.*}" "+%s" 2>/dev/null \
                      || date -d "${CONTAINER_STARTED}" "+%s" 2>/dev/null || echo 0)
      CA_EPOCH="$(_mtime "${CA_PEM}")"
      # digits only reach the comparison: under `set -u` a stray word aborts the command
      _is_uint "${STARTED_EPOCH}" || STARTED_EPOCH=0
      _is_uint "${CA_EPOCH}" || CA_EPOCH=0
      if [[ "${CA_EPOCH}" -gt "${STARTED_EPOCH}" ]]; then
        info "CA cert is newer than the running Metabase container (cert: ${CA_EPOCH} > started: ${STARTED_EPOCH})"
        info "Restarting the metabase service so entrypoint.sh rebuilds the JKS truststore ..."
        _dc restart metabase >/dev/null
        # Wait for Metabase to become healthy again before the API repair below
        local WAIT=0
        while ! curl -sf --max-time 5 "${MB_URL}/api/health" >/dev/null 2>&1; do
          sleep 5; WAIT=$((WAIT + 5))
          [[ ${WAIT} -ge 120 ]] && { info "WARNING: Metabase did not restart within 120s"; break; }
        done
        ok "JKS truststore rebuilt. [OK]"
      else
        info "JKS truststore is current — CA cert not newer than running container."
      fi
    fi
  fi
  if [[ "${_repair_rc}" != "0" ]]; then
    info "Metabase credential repair failed (exit ${_repair_rc}) — see the output above."
    return "${_repair_rc}"
  fi
  return 0
}

# ---------------------------------------------------------------------------
# Command: om-ingest
# ---------------------------------------------------------------------------
# Runs all four OpenMetadata ingestion passes against the running OM server.
# OpenMetadata reads .env live via run-ingestion.sh — no credential repair
# needed, but the dbt artifacts must exist (bin/demo dbt docs generate first).
cmd_om_ingest() {
  _reject_args "om-ingest" "$@"
  _require_env
  _load_env     # OPENMETADATA_URL and the rest may be set in .env
  local OM_URL="${OPENMETADATA_URL:-http://localhost:8595}"
  local tgt="${REPO_ROOT}/target"
  # Pass 2 reads target/catalog.json, which `dbt run` never writes: say so before
  # any container work, not after Pass 1.
  if [[ ! -f "${tgt}/manifest.json" ]]; then
    err "no dbt artifacts in target/ — run:  bin/demo dbt run  then  bin/demo dbt docs generate"
  fi
  if [[ ! -f "${tgt}/catalog.json" ]]; then
    err "target/catalog.json not found (dbt run does not write it) — run:  bin/demo dbt docs generate"
  fi
  if [[ "${tgt}/catalog.json" -ot "${tgt}/manifest.json" ]]; then
    warn "target/catalog.json is older than manifest.json — columns may be stale; refresh: bin/demo dbt docs generate"
  fi
  # The same runtime bin/demo chose (runtime.sh does not export CTR_BIN), with compose.
  _ctr_ok || err "${CTR_WHY:-no container runtime is running (docker / podman)} — start it, then: bin/demo docker up"
  _ctr_compose_ok || err "\`${CTR_BIN} compose\` is not available — install the compose plugin"
  if ! curl -sf --max-time 5 "${OM_URL}/api/v1/system/version" >/dev/null 2>&1; then
    err "OpenMetadata is not reachable at ${OM_URL} — start it with:  bin/demo docker up"
  fi
  info "Running OpenMetadata ingestion (4 passes, ${CTR_LABEL:-${CTR_BIN}}) ..."
  CTR_BIN="${CTR_BIN}" bash "${REPO_ROOT}/docker/openmetadata/ingestion/run-ingestion.sh" </dev/null
}
