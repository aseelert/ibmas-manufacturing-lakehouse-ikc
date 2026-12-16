#!/usr/bin/env bash
# shellcheck shell=bash
# scripts/cli/datastage.sh — bin/demo module: DataStage demo, export/import, lineage, native scan.
# Sourced by bin/demo (shares its shell, globals and `set -euo pipefail`); never run directly.

# ---------------------------------------------------------------------------
# Command: datastage-demo
# ---------------------------------------------------------------------------
# Optional demo extension: a real IBM DataStage flow (source -> a
# CTransformerStage -> target, not just a SQL pushdown) reading the dbt-built
# bronze_babtec_complaints table and writing a small aggregated silver table, then
# importing just that target table (a dedicated, table-scoped metadata
# import, not the shared silver+gold one) so it becomes a browsable CPD
# asset without waiting on a full medallion rescan. Requires `bin/demo dbt
# run` (the source table) and `bin/demo catalog` (the project + connection
# this depends on) to have run first — the script checks both and fails
# with a clear message if not.
#
# After a successful run this also emits OpenLineage events via
# emit_datastage_lineage.py (the push/runtime workaround path) so the
# DataStage job appears in the CPD lineage graph alongside the dbt chain:
#   bronze_babtec_complaints → [DataStage Job] → silver_complaints_status_summary
#
# For the NATIVE DataStage pull/design-time lineage (flow definitions +
# job-run logs, no OpenLineage), run: bin/demo datastage-native-scan
# That path uses manta_data_lineage_scan.py with import_type=lineage and
# a DataStage connector — completely separate from the OpenLineage path here.
# See docs/governance/lineage-options.md for the full two-path architecture.
#
# Idempotent like everything else here: re-running deletes and recreates the
# flow/job assets by name rather than duplicating them.
cmd_datastage_demo() {
  _require_venv
  _require_env
  _load_env

  # ── DataStage pre-req guard ──────────────────────────────────────────────
  # DataStage is fully optional. Before attempting to build or run a flow,
  # verify that:
  #   1. WXD_CPD_HOST is set (CPD reachable — already checked by _preflight_cpd)
  #   2. the DataStage project name: WXD_DATASTAGE_PROJECT_NAME, the one value
  #      every DataStage script reads (default: the CPD project, WXD_CPD_PROJECT)
  #   3. The DataStage project actually exists on the cluster (API lookup)
  # None of these are assumed — every check goes via the REST API.
  local ds_project="${WXD_DATASTAGE_PROJECT_NAME:-${WXD_CPD_PROJECT:-ibmas-dlh-medallion-project}}"
  if [[ -z "${WXD_DATASTAGE_PROJECT_NAME:-}" ]]; then
    info "WXD_DATASTAGE_PROJECT_NAME not set — using the CPD project: '${ds_project}'"
  fi

  local cpd_host="${WXD_CPD_HOST:-}"
  if [[ -z "${cpd_host}" ]]; then
    err "WXD_CPD_HOST is not set in .env — run:  bin/demo setup"
  fi

  _preflight_cpd

  # Look up the project ID by name via the CPD Projects API before proceeding.
  info "Checking DataStage project exists: '${ds_project}' ..."
  local _ds_check_result
  # One TLS trust store (scripts/lib/tls.py): this request carries the durable
  # API key, so there is no unverified retry — a TLS failure says how to fix it.
  _ds_check_result=$(
    "${PYTHON}" - "${cpd_host}" "${ds_project}" "${REPO_ROOT}/scripts" <<'PYEOF' 2>&1
import sys, os, base64, ssl, urllib.request, urllib.error, json
host, proj_name = sys.argv[1], sys.argv[2]
sys.path.insert(0, sys.argv[3])
from lib import tls, health
ctx = health.ssl_context(tls.verify(label="datastage"))
api_key  = os.environ.get("WXD_API_KEY", "")
username = os.environ.get("WXD_CPD_USERNAME", "cpadmin")
token    = base64.b64encode(f"{username}:{api_key}".encode()).decode()
headers  = {"Authorization": f"ZenApiKey {token}", "Content-Type": "application/json"}
try:
    req = urllib.request.Request(
        f"https://{host}/v2/projects?limit=100", headers=headers)   # 200 answers HTTP 400
    with urllib.request.urlopen(req, timeout=15, context=ctx) as r:
        projects = json.loads(r.read()).get("resources", [])
except (ssl.SSLError, urllib.error.URLError) as exc:
    if isinstance(exc, ssl.SSLError) or isinstance(getattr(exc, "reason", None), ssl.SSLError):
        print("TLS: certificate not trusted — bin/demo setup writes certs/watsonxdata-ca.pem "
              "(or set WXD_SSL_VERIFY=false to opt out explicitly)")
    else:
        print(f"ERROR: {exc}")
    sys.exit(0)
match = next((p for p in projects if p.get("entity",{}).get("name","") == proj_name), None)
if match:
    print("FOUND:" + match["metadata"]["guid"])
else:
    names = [p.get("entity",{}).get("name","?") for p in projects[:10]]
    print("MISSING:" + ", ".join(names))
PYEOF
  )
  # The verdict is the LAST line: stderr is merged in, and tls.verify() prints a
  # "[tls] WARN ... OFF" line first on an explicit WXD_SSL_VERIFY=false.
  local _ds_status="${_ds_check_result##*$'\n'}"
  if [[ "${_ds_status}" == FOUND:* ]]; then
    local _ds_proj_id="${_ds_status#FOUND:}"
    ok "DataStage project found (id=${_ds_proj_id})"
    # The id the flow script reads (create_complaints_status_summary_flow.py), so it acts
    # on exactly the project checked here. An explicit WXD_DATASTAGE_PROJECT_ID override wins.
    if [[ -n "${WXD_DATASTAGE_PROJECT_ID:-}" && "${WXD_DATASTAGE_PROJECT_ID}" != "${_ds_proj_id}" ]]; then
      warn "WXD_DATASTAGE_PROJECT_ID=${WXD_DATASTAGE_PROJECT_ID} overrides the project found by name (${_ds_proj_id})"
    fi
    export WXD_DATASTAGE_PROJECT_ID="${WXD_DATASTAGE_PROJECT_ID:-${_ds_proj_id}}"
  elif [[ "${_ds_status}" != MISSING:* ]]; then
    err "DataStage pre-req check FAILED: could not list projects on ${cpd_host}: ${_ds_check_result}"
  else
    local _known="${_ds_status#MISSING:}"
    err "DataStage pre-req check FAILED: project '${ds_project}' not found on ${cpd_host}.
       Run 'bin/demo catalog --run' first to create the project.
       Known projects (first 10): ${_known}"
  fi
  # ── end pre-req guard ────────────────────────────────────────────────────

  info "Building + running the DataStage lineage demo flow ..."
  "${REPO_ROOT}/.venv/bin/python3" \
    "${REPO_ROOT}/scripts/datastage/create_complaints_status_summary_flow.py" \
    --create --run --verify "$@"
}

# ---------------------------------------------------------------------------
# Command: datastage-lineage
# ---------------------------------------------------------------------------
# Re-emit the OpenLineage events for the DataStage demo flow without
# re-running the flow.  Useful when:
#   - the flow already ran and wrote real data, but lineage wasn't emitted
#   - you want to refresh the lineage after a Manta graph wipe
#   - you are testing the combined graph view without waiting for a full run
#
# Requires OPENLINEAGE_MANTA_URL to be set in .env.
cmd_datastage_lineage() {
  _require_venv
  _require_env
  info "Emitting OpenLineage events for the DataStage demo flow ..."
  "${REPO_ROOT}/.venv/bin/python3" \
    "${REPO_ROOT}/scripts/datastage/emit_datastage_lineage.py" "$@"
}

# ---------------------------------------------------------------------------
# Command: datastage-export
# ---------------------------------------------------------------------------
# Download the live DataStage flow definition from CPD and save it to
# scripts/datastage/flows/ directory (name is schema-derived).
#
# Use this to capture what the flow looks like on CPD after edits were made
# in the DataStage Designer UI, so the JSON stays in sync with the repo.
# The saved file can then be re-deployed with: bin/demo datastage-import
#
# Requires the flow to already exist in the project (run bin/demo
# datastage-demo first if it doesn't).
cmd_datastage_export() {
  _require_venv
  _require_env
  info "Exporting DataStage flow from CPD to flows/ JSON ..."
  "${REPO_ROOT}/.venv/bin/python3" \
    "${REPO_ROOT}/scripts/datastage/create_complaints_status_summary_flow.py" \
    --export "$@"
}

# ---------------------------------------------------------------------------
# Command: datastage-import
# ---------------------------------------------------------------------------
# Upload the version-controlled flow JSON back to CPD.
#
# This is the re-deployment path: take the flow saved by --export (or built
# from source by --build), POST it to CPD, compile, and run it.
#
#   bin/demo datastage-import          — POST + compile only
#   bin/demo datastage-import --run    — POST + compile + run + lineage emit
#
# Requires the schema-derived flow JSON under flows/ to exist.
# Create it with: bin/demo datastage-demo (first run) or datastage-export.
cmd_datastage_import() {
  _require_venv
  _require_env
  info "Importing DataStage flow from flows/ JSON to CPD ..."
  "${REPO_ROOT}/.venv/bin/python3" \
    "${REPO_ROOT}/scripts/datastage/create_complaints_status_summary_flow.py" \
    --import "$@"
}

# ---------------------------------------------------------------------------
# Command: datastage-native-scan
# ---------------------------------------------------------------------------
# Native DataStage Manta lineage import per IBM CPD 5.3 docs:
# https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x?topic=import-datastage-cloud-pak-data-lineage-configuration
#
# Creates three artefacts then runs the MDI job:
#   Step 1 — DataStage connection (IBM DataStage for CPD, on_prem,
#             username+password, SSL cert, CPD API gateway host:443)
#   Step 2 — DataStage DSD ("<DEMO_NAME> - DataStage Native Lineage Probe",
#             adopted by name, created if missing)
#   Step 3 — Lineage MDI (import_type=lineage, unified_lineage=true,
#             data_source_definition_id=DSD, scope=project/flow,
#             advanced_options: analyze_job_runs, analyze_jobs_separately,
#             analyze_flows_without_jobs, job_run_since)
#   Step 4 — POST /v2/jobs/{id}/runs  (NOT scan_executions)
#   Step 5 — Poll run state
#
# --force-recreate deletes + recreates connection & MDI with the
# doc-conformant shape.  Safe to run repeatedly (idempotent).
# KNOWN: on this CPD build the lineage import reaches WKC and fails with
# `getDatasourceDefinitionInfo() is null` (any connector type);
# datastage-lineage (OpenLineage push) is the working path for the graph.
cmd_datastage_native_scan() {
  _require_venv
  _require_env
  info "Triggering native DataStage Manta lineage scan ..."
  "${REPO_ROOT}/.venv/bin/python3" \
    "${REPO_ROOT}/scripts/datastage/manta_data_lineage_scan.py" "$@"
}
