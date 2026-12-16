#!/usr/bin/env bash
# shellcheck shell=bash
# scripts/cli/rotate.sh — bin/demo module: credential rotation + status table.
# Sourced by bin/demo (shares its shell, globals and `set -euo pipefail`); never run directly.

# ---------------------------------------------------------------------------
# Command: rotate  ★ THE ONE COMMAND ★
# ---------------------------------------------------------------------------
# Fetches fresh credentials, writes .env, and propagates the new key to every
# downstream service that stores it — so nothing breaks after a key rotation.
#
# SERVICE MAP (what gets updated and how):
#
#   SERVICE           STORED WHERE       HOW UPDATED
#   ─────────────────────────────────────────────────────────────────────
#   Metabase Presto   MB app DB          PUT /api/database/<id>  (instant)
#   Metabase TLS JKS  /tmp in container  compose restart if CA cert newer (fast)
#   OpenMetadata      OM MySQL           metadata ingest Pass 1  (~30 s)
#   dbt profiles      reads .env live    no action needed
#   Spark scripts     reads .env live    no action needed
#   ─────────────────────────────────────────────────────────────────────
cmd_rotate() {
  local assume_yes=0 dry_run=0 skip_mb=0 skip_om=0 status_only=0 no_backup=0
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --yes|-y)       assume_yes=1 ;;
      --dry-run)      dry_run=1 ;;
      --skip-metabase) skip_mb=1 ;;
      --skip-om)      skip_om=1 ;;
      --status-only)  status_only=1 ;;
      --no-backup)    no_backup=1 ;;
      *) err "rotate: unknown option '$1' — see: bin/demo help rotate" ;;
    esac
    shift
  done

  _require_venv
  _require_env

  # ── --status-only: R4 alone, read-only (no token fetch, no backup, no writes)
  if [[ "${status_only}" == "1" ]]; then
    demo_banner "Medallion Lakehouse — rotate · status only (read-only)"
    step_start R4 rotate "verify all connections" 1 1
    _rotate_status_report
    step_ok R4
    return 0
  fi

  demo_banner "Medallion Lakehouse — rotate · refresh ALL credentials + downstream services"

  # ── --dry-run: say what would happen, touch nothing ───────────────────────
  if [[ "${dry_run}" == "1" ]]; then
    info "dry run — nothing will be fetched, written or restarted:"
    if [[ "${no_backup}" == "1" ]]; then
      info "  R0 .env backup        : skipped (--no-backup)"
    else
      info "  R0 .env backup        : .env.backup.<timestamp> (0600, newest 5 kept)"
    fi
    info "  R1 fetch tokens       : get_token.py --export --allow-rotate (mints a NEW API key only if the current one is rejected or missing)"
    if [[ "${skip_mb}" == "1" ]]; then info "  R2 repair metabase    : skipped (--skip-metabase)"
    else info "  R2 repair metabase    : push WXD_API_KEY into Metabase if it holds the sentinel"; fi
    if [[ "${skip_om}" == "1" ]]; then info "  R3 openmetadata pass 1: skipped (--skip-om)"
    else info "  R3 openmetadata pass 1: update the stored Presto connection (only if OM is reachable)"; fi
    info "  R4 verify             : read-only status table + bin/demo mcp-check"
    ok "dry run complete — re-run without --dry-run to apply."
    return 0
  fi

  # ── Confirmation: a rotation can invalidate keys held elsewhere ───────────
  local _confirmed=0
  [[ "${assume_yes}" == "1" ]] && _confirmed=1
  if [[ "${_confirmed}" == "0" ]] && declare -F _assume_yes >/dev/null && _assume_yes; then
    _confirmed=1
  fi
  if [[ "${_confirmed}" == "0" ]]; then
    {
      echo ""
      echo "  rotate refreshes WXD_API_KEY / WXD_SPARK_BEARER_TOKEN in .env. If the API key"
      echo "  is rejected a NEW one is minted and the old one dies everywhere it is stored:"
      echo "    - other checkouts of this project (their .env keeps the dead key)"
      echo "    - running MCP servers (restart them; check with: bin/demo mcp-check --fix)"
      echo "    - Metabase / OpenMetadata are repaired by this command"
      echo ""
    } >&2
    if [[ -t 0 && -t 2 ]]; then
      local _ans=""
      printf "  Continue? [y/N] " >&2
      read -r _ans || _ans=""
      case "${_ans}" in
        y|Y|yes|YES) ;;
        *) info "aborted — nothing changed."; return 1 ;;
      esac
    else
      err "rotate: refusing to mint credentials non-interactively without --yes"
    fi
  fi

  # ── R0: back up .env (holds secrets: path only is printed) ────────────────
  if [[ "${no_backup}" == "1" ]]; then
    export DEMO_NO_ENV_BACKUP=1
  elif declare -F _env_backup >/dev/null; then
    _env_backup rotate || true
  fi
  # --allow-rotate: get_token.py on its own never mints a key (a rejected one STOPS with a
  # hint); rotate is the command that may, and only after the confirmation above (or --yes).
  local -a _tok_args=(--export --allow-rotate)
  [[ "${no_backup}" == "1" ]] && _tok_args+=(--no-backup)

  # ── Step 1: fetch new WXD_API_KEY + WXD_SPARK_BEARER_TOKEN from CPD ──────
  step_start R1 rotate "fetch tokens" 1 4
  if ! "${PYTHON}" "${REPO_ROOT}/scripts/setup/get_token.py" "${_tok_args[@]}"; then
    step_fail R1 "token fetch failed — .env unchanged or partly updated; backup: ls .env.backup.*"
    echo "  retry: bin/demo rotate --yes     (status only: bin/demo rotate --status-only)" >&2
    return 1
  fi
  step_ok R1 "tokens written to .env"

  # ── Reload .env so new values are in scope for all repair steps ───────────
  _load_env

  # ── Step 2: Metabase — API key sentinel + JKS cert ───────────────────────
  step_start R2 rotate "repair metabase" 2 4
  if [[ "${skip_mb}" == "1" ]]; then
    step_skip R2 "--skip-metabase"
  elif cmd_metabase_repair; then
    step_ok R2
  else
    step_warn R2 "metabase repair failed — run: bin/demo metabase-repair"
  fi

  # ── Step 3: OpenMetadata — Pass 1 only (update stored Presto connection) ──
  step_start R3 rotate "openmetadata pass 1" 3 4
  local OM_URL="${OPENMETADATA_URL:-http://localhost:8595}"
  if [[ "${skip_om}" == "1" ]]; then
    step_skip R3 "--skip-om"
  elif ! curl -sf --max-time 5 "${OM_URL}/api/v1/system/version" >/dev/null 2>&1; then
    step_skip R3 "OpenMetadata not reachable at ${OM_URL} — start it with: bin/demo docker up"
  else
    local ING_DIR="${REPO_ROOT}/docker/openmetadata/ingestion"
    # Run only Pass 1 (table discovery + service connection upsert) — ~30 s.
    # ROTATE_MODE=1 makes run-ingestion.sh stop after Pass 1. The exit status is
    # captured from the script itself: in a pipeline it would be grep's.
    local _om_out="" _om_rc=0
    # the runtime bin/demo chose (CTR_BIN is not exported); no stdin for compose exec
    _ctr_ok >/dev/null 2>&1 || true
    _om_out="$(CTR_BIN="${CTR_BIN}" ROTATE_MODE=1 bash "${ING_DIR}/run-ingestion.sh" </dev/null 2>&1)" || _om_rc=$?
    { printf '%s\n' "${_om_out}" | grep -E "^\[ingest\]" | grep -v "Pass [234]" || true; } >&2
    if [[ "${_om_rc}" == "0" ]]; then
      step_ok R3 "Presto service connection updated"
    else
      step_warn R3 "OM Pass 1 exited ${_om_rc} — connection may not have updated (retry: bin/demo om-ingest)"
    fi
  fi

  # ── Step 4: status report ─────────────────────────────────────────────────
  step_start R4 rotate "verify all connections" 4 4
  _rotate_status_report
  step_ok R4

  # Read-only: shows which cluster each MCP server targets and whether its key
  # still matches .env. Never --fix here (that edits MCP configs).
  if declare -F cmd_mcp_check >/dev/null; then
    cmd_mcp_check || info "mcp-check reported drift — run: bin/demo mcp-check --fix"
  fi

  ok "rotate complete — all reachable services updated."
  echo "" >&2
  echo "  Restart your MCP servers / reload the MCP client so they pick up the new key." >&2
  echo "  If OpenMetadata was skipped, run:  bin/demo om-ingest" >&2
  echo "  For full lineage refresh:          bin/demo om-ingest" >&2
}

# OpenMetadata DatabaseService name for the Presto connection. Single source of
# truth is the ingestion YAML that registers it (run-ingestion.sh), not a name
# rebuilt from WXD_SCHEMA — that gave "lakehouse_demo-watsonxdata-presto", which
# never existed. Override: OM_SERVICE_NAME.
_om_service_name() {
  local y="${REPO_ROOT}/docker/openmetadata/ingestion/metadata-ingestion.yaml" n=""
  if [[ -n "${OM_SERVICE_NAME:-}" ]]; then printf '%s\n' "${OM_SERVICE_NAME}"; return 0; fi
  if [[ -f "${y}" ]]; then
    n="$(grep -E '^[[:space:]]*serviceName:' "${y}" 2>/dev/null | head -1 | sed -E 's/^[^:]*:[[:space:]]*//; s/[[:space:]]+#.*$//; s/["'"'"']//g' || true)"
  fi
  printf '%s\n' "${n:-lakehouse-watsonxdata-presto}"
}

# Print a ✓/✗ status table for every credential-bearing service.
_rotate_status_report() {
  # Reload .env one final time so we compare against the just-written values
  _load_env

  local MB_URL="${MB_URL:-http://localhost:3003}"
  local OM_URL="${OPENMETADATA_URL:-http://localhost:8595}"

  echo "" >&2
  printf "  %-36s %s\n" "SERVICE" "STATUS" >&2
  printf "  %-36s %s\n" "──────────────────────────────────" "──────────────────────────────────" >&2

  # ── Metabase health ───────────────────────────────────────────────────────
  if curl -sf --max-time 5 "${MB_URL}/api/health" >/dev/null 2>&1; then
    printf "  %-36s %s\n" "Metabase UI  (${MB_URL})" "✓  healthy" >&2

    # Login + check Presto DB password
    local _MB_STATUS
    _MB_STATUS=$("${PYTHON}" - <<'PYEOF'
import os, sys, json, urllib.error, urllib.request

MB      = os.environ.get("MB_URL", "http://localhost:3003")
EMAIL   = os.environ.get("MB_SETUP_EMAIL", "admin@admin.com")
DB_NAME = os.environ.get("MB_DB_NAME", "watsonx.data (Presto)")
SENTINEL= "**MetabasePass**"
for _pw in [os.environ.get("MB_SETUP_PASSWORD",""), "admin12345"]:
    if not _pw: continue
    try:
        req = urllib.request.Request(MB+"/api/session",
              json.dumps({"username":EMAIL,"password":_pw}).encode(),
              {"Content-Type":"application/json"})
        with urllib.request.urlopen(req, timeout=10) as r:
            sid = json.loads(r.read()).get("id","")
        if not sid: continue
        req2 = urllib.request.Request(MB+"/api/database",
               headers={"X-Metabase-Session":sid})
        with urllib.request.urlopen(req2, timeout=10) as r:
            dbs = json.loads(r.read())
        dbs = dbs.get("data", dbs) if isinstance(dbs, dict) else dbs
        db  = next((d for d in dbs if d.get("name")==DB_NAME), None)
        if not db:
            print("✗  Presto DB not found"); sys.exit(0)
        pw = db.get("details",{}).get("password","")
        if pw == SENTINEL:
            print(f"✗  Presto password = SENTINEL (repair failed)")
        else:
            print(f"✓  Presto password = real key ({len(pw)} chars)")
        # Quick healthcheck
        req3 = urllib.request.Request(f"{MB}/api/database/{db['id']}/healthcheck",
               headers={"X-Metabase-Session":sid})
        try:
            with urllib.request.urlopen(req3, timeout=15) as r:
                hc = json.loads(r.read())
            print(f"✓  Presto connection health = {hc.get('status','?')}")
        except Exception as e:
            print(f"✗  Presto healthcheck error: {e}")
        sys.exit(0)
    except urllib.error.HTTPError:
        continue
print("✗  login failed — check MB_SETUP_PASSWORD in .env")
PYEOF
    )
    while IFS= read -r line; do
      printf "  %-36s %s\n" "  └─ Presto DB" "$line" >&2
    done <<< "$_MB_STATUS"
  else
    printf "  %-36s %s\n" "Metabase UI  (${MB_URL})" "✗  not reachable" >&2
  fi

  # ── OpenMetadata health ───────────────────────────────────────────────────
  if curl -sf --max-time 5 "${OM_URL}/api/v1/system/version" >/dev/null 2>&1; then
    printf "  %-36s %s\n" "OpenMetadata (${OM_URL})" "✓  healthy" >&2

    local _OM_STATUS
    _OM_STATUS=$(OM_SERVICE="$(_om_service_name)" "${PYTHON}" - <<'PYEOF'
import os, sys, json, base64, urllib.error, urllib.request

OM = os.environ.get("OPENMETADATA_URL", "http://localhost:8595")
pw_b64 = base64.b64encode(b"admin").decode()
try:
    req = urllib.request.Request(OM+"/api/v1/users/login",
          json.dumps({"email":"admin@open-metadata.org","password":pw_b64}).encode(),
          {"Content-Type":"application/json"})
    with urllib.request.urlopen(req, timeout=10) as r:
        tok = json.loads(r.read()).get("accessToken","")
    req2 = urllib.request.Request(
        OM+f"/api/v1/services/databaseServices/name/{os.environ.get('OM_SERVICE', 'lakehouse-watsonxdata-presto')}",
        headers={"Authorization":f"Bearer {tok}"})
    with urllib.request.urlopen(req2, timeout=10) as r:
        svc = json.loads(r.read())
    conn = svc.get("connection",{}).get("config",{})
    host = conn.get("hostPort","?")
    pw   = conn.get("password","")
    ver  = svc.get("version","?")
    upd  = svc.get("updatedAt",0)
    import datetime
    ts = datetime.datetime.utcfromtimestamp(upd/1000).strftime("%Y-%m-%d %H:%M UTC") if upd else "?"
    if pw and pw != "":
        print(f"✓  Presto service v{ver} — host={host}")
        print(f"✓  password set ({len(pw)} chars masked by OM) — updated {ts}")
    else:
        print(f"✗  Presto service found but password empty — re-run:  bin/demo om-ingest")
except urllib.error.HTTPError as e:
    if e.code == 404:
        print("✗  Presto service not found — run:  bin/demo om-ingest")
    else:
        print(f"✗  OM API error {e.code}: {e.read().decode()[:80]}")
except Exception as e:
    print(f"✗  error: {e}")
PYEOF
    )
    while IFS= read -r line; do
      printf "  %-36s %s\n" "  └─ Presto service" "$line" >&2
    done <<< "$_OM_STATUS"
  else
    printf "  %-36s %s\n" "OpenMetadata (${OM_URL})" "✗  not reachable" >&2
  fi

  # ── dbt / Spark — read .env live, no stored credentials ───────────────────
  # lengths only, never values; `${#VAR}` of an unset VAR is fatal under `set -u`
  local _k="${WXD_API_KEY:-}" _t="${WXD_SPARK_BEARER_TOKEN:-}"
  local API_KEY_LEN="${#_k}"
  local TOKEN_LEN="${#_t}"
  printf "  %-36s %s\n" "dbt Presto profile" "✓  reads .env live — WXD_API_KEY=${API_KEY_LEN} chars" >&2
  printf "  %-36s %s\n" "Spark bearer token" "✓  reads .env live — WXD_SPARK_BEARER_TOKEN=${TOKEN_LEN} chars" >&2
  echo "" >&2
}
