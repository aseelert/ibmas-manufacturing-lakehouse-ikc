#!/usr/bin/env bash
# -----------------------------------------------------------------------------
#  dbt_env.sh — dbt launcher that loads .env and the shared virtualenv.
#
#  Location  : scripts/setup/dbt_env.sh
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : Medallion Lakehouse — dbt + IKC demo
#  Author    : Alexander Seelert
#
#  WHAT / WHY
#    Thin wrapper around the `dbt` CLI.  Exports .env so WXD_* connection vars
#    are visible to the dbt-watsonx-presto adapter and to profiles.yml's
#    env_var() lookups.  Prefers the shared .venv from the reference project
#    (../ibmas-watsonxdata-dbt/.venv) to avoid maintaining a separate venv.
#
#  USAGE
#    bin/demo dbt debug
#    bin/demo dbt run  --select bronze
#    bin/demo dbt run  --select silver+
#    bin/demo dbt test
#    bin/demo dbt run --threads 2    # lighter on a busy cluster
#
#  WHAT FIRES AUTOMATICALLY AFTER A SUCCESSFUL dbt run/build
#  ──────────────────────────────────────────────────────────────
#  Hook 1 — OpenLineage emission (ALWAYS if either URL is set in .env)
#    emit_openlineage.py → POST OpenLineage events to Marquez and/or IBM Manta;
#    prints one `lineage: manta=… marquez=…` line and records .state/lineage.json.
#    Manta is skipped (not failed) while the Presto DSD does not exist yet — the
#    catalog stage creates it. LINEAGE_STRICT=1 makes an undelivered emission fail
#    the command; by default it is a loud WARNING only.
#    Backend is selected automatically:
#      OPENLINEAGE_MANTA_URL set → IBM Manta Data Lineage (CPD), presto:// ns
#      OPENLINEAGE_URL set       → Marquez (local Docker or OCP route), presto:// ns
#        (presto:// for both with a library that supports watsonx_presto natively —
#         OpenLineage #4978; the fallback patch emits trino:// for Marquez-only setups)
#    Both are optional; if neither is set the hook is skipped entirely.
#    ~6s, Bronze→Silver→Gold job graph in Marquez UI (http://localhost:3002)
#         or CPD Lineage UI when targeting Manta.
#    Disable: unset both OPENLINEAGE_MANTA_URL and OPENLINEAGE_URL in .env
#
#  Hook 2 — OpenMetadata (OPT-IN: set OM_AUTO_INGEST=1 in .env)
#    Runs `dbt docs generate` (catalog.json), then Pass 2 of run-ingestion.sh
#    (OM_PASS2_ONLY=1) inside the om-ingestion compose service.
#    Pass 2: dbt connector — tables + columns + descriptions + lineage (~45s)
#    No separate table-discovery or seed step needed: the dbt connector reads
#    catalog.json and creates/updates all entities in one workflow run.
#    Enable:  OM_AUTO_INGEST=1   (in .env, or as a one-off prefix)
#    Disable: OM_AUTO_INGEST=0   (default)
#    For full refresh (+ service register + BI lineage + profiler): bin/demo om-ingest
#
#  SIDE EFFECTS
#    dbt's exit code is always returned verbatim — this wrapper never masks it.
# -----------------------------------------------------------------------------
set -uo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
project_dir="${repo_root}/01-dbt"

# ---------------------------------------------------------------------------
# Load .env
# ---------------------------------------------------------------------------
if [[ -f "${repo_root}/.env" ]]; then
  echo "[dbt_env] loading environment from ${repo_root}/.env" >&2
  set -a
  # shellcheck disable=SC1091
  source "${repo_root}/.env"
  set +a
else
  echo "[dbt_env] no .env at ${repo_root}/.env — using the ambient environment" >&2
  echo "[dbt_env]   → cp .env.example .env && chmod 600 .env, then: bin/demo setup" >&2
fi

# ---------------------------------------------------------------------------
# Pin DBT_PROFILES_DIR to the repo's own profiles/ directory
# ---------------------------------------------------------------------------
if [[ -z "${DBT_PROFILES_DIR:-}" ]]; then
  export DBT_PROFILES_DIR="${project_dir}/profiles"
  echo "[dbt_env] DBT_PROFILES_DIR=${DBT_PROFILES_DIR}" >&2
fi

# ---------------------------------------------------------------------------
# Pin DBT_TARGET_PATH so artefacts land in repo root /target (not ~/.dbt/)
# ---------------------------------------------------------------------------
if [[ -z "${DBT_TARGET_PATH:-}" ]]; then
  export DBT_TARGET_PATH="${repo_root}/target"
fi

# ---------------------------------------------------------------------------
# Resolve dbt binary
# Priority:
#   1. This repo's own .venv (created with: python -m venv .venv && pip install ...)
#   2. Reference project's venv (shares all deps — dbt, openlineage, etc.)
#   3. PATH fallback
# ---------------------------------------------------------------------------
if [[ -x "${repo_root}/.venv/bin/dbt" ]]; then
  dbt_bin="${repo_root}/.venv/bin/dbt"
  python_bin="${repo_root}/.venv/bin/python3"
  echo "[dbt_env] using local venv: ${dbt_bin}" >&2
elif [[ -x "${repo_root}/../ibmas-watsonxdata-dbt/.venv/bin/dbt" ]]; then
  dbt_bin="${repo_root}/../ibmas-watsonxdata-dbt/.venv/bin/dbt"
  python_bin="${repo_root}/../ibmas-watsonxdata-dbt/.venv/bin/python3"
  echo "[dbt_env] using shared venv from ibmas-watsonxdata-dbt: ${dbt_bin}" >&2
else
  dbt_bin="dbt"
  python_bin="python3"
  echo "[dbt_env] dbt not found in .venv — using PATH: $(command -v dbt 2>/dev/null || echo 'not found')" >&2
fi

# ---------------------------------------------------------------------------
# OpenLineage status
# ---------------------------------------------------------------------------
if [[ -n "${OPENLINEAGE_MANTA_URL:-}" ]]; then
  echo "[dbt_env] OPENLINEAGE_MANTA_URL=${OPENLINEAGE_MANTA_URL} — lineage events → IBM Manta Data Lineage (CPD)" >&2
elif [[ -n "${OPENLINEAGE_URL:-}" ]]; then
  echo "[dbt_env] OPENLINEAGE_URL=${OPENLINEAGE_URL} — lineage events → Marquez" >&2
  echo "[dbt_env]   Marquez UI → http://localhost:3002" >&2
else
  echo "[dbt_env] OPENLINEAGE_MANTA_URL and OPENLINEAGE_URL not set — running plain dbt (no lineage emission)" >&2
fi

# ---------------------------------------------------------------------------
# Run dbt
# ---------------------------------------------------------------------------
if "${dbt_bin}" "$@" --project-dir "${project_dir}"; then
  dbt_exit=0
else
  dbt_exit=$?
fi

# ---------------------------------------------------------------------------
# Post-run hooks (run | build only)
# ---------------------------------------------------------------------------
case "${1:-}" in
  run|build)

    # ── Hook 1: OpenLineage emission — one call, every configured backend
    # emit_openlineage.py: openlineage-common may already recognise watsonx_presto
    # (OpenLineage #4978); if not, it patches the Adapter enum at runtime.
    #
    # The script does its own checks per backend, with the repo's TLS trust store
    # (scripts/lib/tls.py) — no `curl -k` here any more:
    #   Manta   : scanner-service reachable → API key accepted → Presto DSD exists,
    #             then send; any "no" sends nothing (the unreachable check prevents
    #             the measured 4-minute retry hang per event × 12 models).
    #   Marquez : /api/v1/namespaces answers, then send.
    # The outcome is one `lineage: manta=… marquez=…` line plus .state/lineage.json.
    # Exit: 0 ok · 1 artifacts/library missing · 2 a backend did not get the events
    #       · 3 Manta skipped because the Presto DSD does not exist yet.
    # Non-fatal unless LINEAGE_STRICT=1: then 1/2 fail this command (dbt's own
    # exit code is still returned whenever dbt itself failed).
    if [[ "${dbt_exit}" -eq 0 ]] && [[ -n "${OPENLINEAGE_MANTA_URL:-}${OPENLINEAGE_URL:-}" ]]; then
      _ol_rc=0
      "${python_bin}" "${repo_root}/scripts/lineage/emit_openlineage.py" \
          --project-dir "${project_dir}" \
          --target-path "${repo_root}/target" \
          --backend auto || _ol_rc=$?
      case "${_ol_rc}" in
        0) echo "[dbt_env] lineage: emitted (details above, .state/lineage.json)" >&2 ;;
        3) echo "[dbt_env] lineage: Manta skipped — the Presto DSD is created by the catalog stage;" >&2
           echo "[dbt_env]   re-emit afterwards (command above). Not an error." >&2 ;;
        *) echo "[dbt_env] WARNING: lineage NOT delivered (exit ${_ol_rc}) — see the 'lineage:' lines above" >&2
           if [[ "${LINEAGE_STRICT:-0}" == "1" ]]; then
             echo "[dbt_env] LINEAGE_STRICT=1 — failing this command" >&2
             exit 1
           fi ;;
      esac
    fi

    # ── Hook 2: OpenMetadata — fires only when OM_AUTO_INGEST=1 ──────────────────
    # Skipped by default (adds ~75s). Enable per-run:  OM_AUTO_INGEST=1 bin/demo dbt run
    # or permanently in .env:  OM_AUTO_INGEST=1
    if [[ "${OM_AUTO_INGEST:-0}" == "1" ]] && [[ "${dbt_exit}" -eq 0 ]]; then
      local_om_url="${OPENMETADATA_URL:-http://localhost:8595}"
      if curl -sf --max-time 5 "${local_om_url}/api/v1/system/version" >/dev/null 2>&1; then
        echo "[dbt_env] → OpenMetadata: running Pass 2 dbt auto-ingest (OM_AUTO_INGEST=1) ..." >&2
        # Pass 2 only: dbt connector reads catalog.json + manifest.json and
        # creates/updates all table entities, columns, descriptions, tags, and lineage.
        # `dbt run` does not write catalog.json, so `docs generate` refreshes it
        # first (dbt directly — the hooks only fire for run|build, no recursion).
        # A catalog.json that docs generate did not just write is never ingested.
        # docs generate also rewrites run_results.json; the run's own copy is put
        # back, since it is what a later lineage re-emit reads.
        # (Passes 1/3/4: service register + BI lineage + profiler — run bin/demo om-ingest for full)
        _om_stamp="$(mktemp "${TMPDIR:-/tmp}/dbt-om.XXXXXX")"   # "before docs generate"
        _om_log="${_om_stamp}.log"
        _om_rr="${_om_stamp}.run_results.json"
        cp -p "${repo_root}/target/run_results.json" "${_om_rr}" 2>/dev/null || _om_rr=""
        _om_docs=0
        "${dbt_bin}" docs generate --project-dir "${project_dir}" >"${_om_log}" 2>&1 || _om_docs=$?
        if [[ -n "${_om_rr}" ]]; then mv -f "${_om_rr}" "${repo_root}/target/run_results.json"; fi
        if [[ "${_om_docs}" -ne 0 ]]; then
          echo "[dbt_env] WARNING: dbt docs generate failed — OM Pass 2 skipped (non-fatal):" >&2
          tail -n 5 "${_om_log}" | sed 's/^/[dbt_env]   /' >&2
        elif [[ ! -f "${repo_root}/target/catalog.json" ]] || \
             [[ "${repo_root}/target/catalog.json" -ot "${_om_stamp}" ]]; then
          echo "[dbt_env] WARNING: target/catalog.json was not refreshed — OM Pass 2 skipped (stale catalog)" >&2
        elif CTR_BIN="${CTR_BIN:-}" OM_PASS2_ONLY=1 \
               bash "${repo_root}/docker/openmetadata/ingestion/run-ingestion.sh" </dev/null >"${_om_log}" 2>&1; then
          echo "[dbt_env]   Pass 2 OK (dbt tables + columns + lineage)" >&2
        else
          echo "[dbt_env] WARNING: OM Pass 2 failed (non-fatal) — last lines:" >&2
          tail -n 5 "${_om_log}" | sed 's/^/[dbt_env]   /' >&2
          echo "[dbt_env]   retry: bin/demo dbt docs generate && bin/demo om-ingest" >&2
        fi
        rm -f "${_om_stamp}" "${_om_log}"
      else
        echo "[dbt_env] WARNING: OM_AUTO_INGEST=1 but OpenMetadata not reachable at ${local_om_url} — skipping." >&2
      fi
    fi

    ;;
esac

exit "${dbt_exit}"
