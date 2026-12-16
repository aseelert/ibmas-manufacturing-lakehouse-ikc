#!/usr/bin/env bash
# shellcheck shell=bash
# scripts/cli/run_all.sh — bin/demo module: run-all pipeline + delete-all.
# Sourced by bin/demo (shares its shell, globals and `set -euo pipefail`); never run directly.

# ---------------------------------------------------------------------------
# Command: reset  (100% clean wipe — no leftovers)
# ---------------------------------------------------------------------------
# WHAT GETS REMOVED
#   watsonx.data: DROP SCHEMA … CASCADE for every ${WXD_SCHEMA}_* schema in iceberg_data
#                 (raw / bronze / silver / gold + the base schema)
#   Docker:       all containers from docker-compose (down --volumes --remove-orphans)
#   Docker:       named volumes (Marquez DB, Metabase DB, OM MySQL, Elasticsearch, Airflow)
#   Generated:    target/, 01-dbt/logs/, certs/, .env  (venvs kept — see --wipe-venv)
#   dbt artefacts: target/ (manifest.json, catalog.json, run_results.json, partial_parse.msgpack)
#   tmp files:    /tmp/om-jwt-*.txt /tmp/om-ingest-* /tmp/manifest-p*.json /tmp/catalog-*.json
#
# WHAT IS KEPT (safe — source files and raw input data)
#   .env.example    — template, not generated
#   data/input/     — raw CSV + Excel source files
#   bin/            — scripts (including this one)
#   scripts/        — all Python/bash scripts
#   01-dbt/         — dbt project models, seeds, profiles
#   governance/     — IKC governance CSVs
#   docker/         — docker-compose + ingestion configs
#   docs/           — documentation
#   watsonx_data/   — connection JSON exports (gitignored)
#
# MODES
#   default              — interactive: prints the inventory, requires the word
#                          DELETE, then asks per step so you can keep the IKC
#                          glossary, the CPD chain, Spark tables or Docker
#   --dry-run            — print what would be deleted, do nothing
#   --yes                — skip the confirmation prompt (for CI / runbook)
#   --confirm-delete-all — explicit alias for --yes; same effect, louder name
#   --skip-wxd           — skip the watsonx.data schema drop (local reset only)
#   --skip-ikc           — skip dropping the IKC governance artifacts
#   --skip-cpd           — skip dropping the CPD catalog / project / connection
#   --skip-spark         — keep the ${WXD_SPARK_SCHEMA}_* schemas (wipe only the dbt ones)
#   --skip-docker        — leave the containers and volumes alone
#   --skip-local         — keep target/, certs/, seeds and .env
#   --wipe-venv          — also remove .venv/ and .venv-intelligence/ (kept by
#                          default: they are installed prerequisites, not demo
#                          state, and .venv-intelligence needs its patches reapplied)
#
# Without --yes / --confirm-delete-all this command refuses to run when stdin is
# not a terminal, rather than wiping a cluster because it was piped somewhere.
# Ask about ONE destructive step. Returns 0 to proceed, 1 to skip.
#   --yes / --<skip flag>  decide without asking
#   interactive            y/N per step, so a reset can keep the IKC glossary
#                          while wiping Iceberg, or keep Spark while wiping dbt
#   non-interactive        refuses rather than assuming consent
_confirm_step() {
  local label="$1" detail="$2" forced_skip="$3"
  if [[ "${forced_skip}" == "true" ]]; then
    info "  ${label}: skipped (flag)"
    return 1
  fi
  if [[ "${DRY_RUN}" == "true" || "${YES}" == "true" ]]; then
    return 0
  fi
  echo "" >&2
  info "  ${label}"
  [[ -n "${detail}" ]] && info "    ${detail}"
  if [[ ! -t 0 ]]; then
    info "    refusing to decide non-interactively — pass --yes, or the matching --skip-* flag"
    return 1
  fi
  local reply
  printf "    Delete this? [y/N]: " >&2
  read -r reply
  case "${reply}" in
    y|Y|yes|YES) return 0 ;;
    *) info "    kept."; return 1 ;;
  esac
}

# ---------------------------------------------------------------------------
# Command: run-all / delete-all  — the whole pipeline in one call
# ---------------------------------------------------------------------------
# These only chain the existing sub-commands. Every guard, prompt and
# verification below belongs to the step itself, so a stage that fails stops the
# chain instead of letting the next one build on a broken state.
#
# THE STAGE TABLE — one source of truth. `_ra_stages` prints one line per stage:
#   name|description|default(on|off)|preflight-known(1|0)
# Everything else (selection, plan table, --list-stages, the dialog, preflight's
# --stages list, the summary) is derived from it. preflight-known=0 stages are
# never passed to preflight.py. docker and reporting are known to it (EXTRA_STAGES):
# nothing is checked for them, but a selected docker stage tells preflight that the
# run itself will start a local Marquez, so --strict does not stop on "Marquez down".
_ra_stages() {
  cat <<'EOF'
setup|bootstrap .env, venv, certs, cpdctl|on|1
docker|OPTIONAL local services: Marquez + Metabase + OpenMetadata (--enable-docker[=metabase,marquez,openmetadata])|off|1
upload|CSVs + Spark app to object storage|on|1
ingest|raw CSVs into Iceberg via cpdctl (run-all spark: into the Spark raw schema)|on|1
dbt|bronze → silver → gold, then OpenLineage to Manta/Marquez (if configured + up)|on|1
spark|OPTIONAL Spark medallion job, raw → gold (run-all spark)|off|1
kafka|OPTIONAL Kafka landing + Spark MERGE to silver and gold (run-all kafka)|off|1
governance|OPTIONAL import + publish the IKC glossary (--enable-governance)|off|1
catalog|OPTIONAL connection → project → MDI → MDE → enrich (--enable-governance)|off|1
reporting|OPTIONAL reporting PostgreSQL on OpenShift + CPD connection/DSD + roles (--enable-governance; non-fatal)|off|1
EOF
}

# What a stage that RE-RUNS invalidates downstream (--resume turns those stages'
# ok record into `stale`). Only real data dependencies:
#   ingest  <- upload            new objects in object storage must be loaded
#   dbt     <- ingest            bronze/silver/gold are built from the raw tables
#   catalog <- <engine>, governance   MDI/MDE read the selected engine's tables (dbt_lh_*, spark_lh_*,
#                                kafka_lh_*; _RA_ENGINE, set by cmd_run_all) and their schema.yml
#                                docs; term assignment needs the published glossary
# setup, docker and reporting propagate nothing: setup's own staleness comes from
# the same input files that make upload stale, and docker/reporting feed no stage.
_ra_upstream() {
  case "$1" in
    ingest)  echo "upload" ;;
    dbt|spark|kafka) echo "ingest" ;;
    catalog) echo "${_RA_ENGINE:-dbt} governance" ;;
  esac
}

# _ra_inputs <stage> — the files whose change makes a stage's ok record stale
# (one path per line). No globstar: macOS bash 3.2 has none.
_ra_inputs() {
  local d="${REPO_ROOT}" f
  case "$1" in
    setup|upload|ingest)
      for f in "${d}"/data/input/csv/*.csv "${d}"/data/input/excel/*.xls*; do
        [[ -f "${f}" ]] && printf '%s\n' "${f}"
      done
      # setup produces the seeds, so only its own inputs count for it
      if [[ "$1" != "setup" ]]; then
        for f in "${d}"/01-dbt/seeds/raw_*.csv; do [[ -f "${f}" ]] && printf '%s\n' "${f}"; done
      fi
      # upload also ships the Spark application files
      if [[ "$1" == "upload" ]]; then
        for f in "${d}"/02-spark/spark/*.py; do [[ -f "${f}" ]] && printf '%s\n' "${f}"; done
      fi ;;
    spark)
      for f in "${d}"/02-spark/spark/*.py "${d}/scripts/spark/submit_job.py"; do
        [[ -f "${f}" ]] && printf '%s\n' "${f}"
      done ;;
    kafka)
      for f in "${d}"/03-kafka/*.py "${d}"/03-kafka/*.sh "${d}/03-kafka/kafka-compose.yml" \
               "${d}/02-spark/spark/merge_medallion.py" "${d}/scripts/spark/submit_job.py"; do
        [[ -f "${f}" ]] && printf '%s\n' "${f}"
      done ;;
    dbt)
      find "${d}/01-dbt/models" "${d}/01-dbt/macros" -type f \
        \( -name '*.sql' -o -name '*.yml' -o -name '*.yaml' \) 2>/dev/null || true
      [[ -f "${d}/01-dbt/dbt_project.yml" ]] && printf '%s\n' "${d}/01-dbt/dbt_project.yml" ;;
    governance)
      for f in "${d}"/governance/ikc/*.csv; do [[ -f "${f}" ]] && printf '%s\n' "${f}"; done ;;
  esac
  return 0
}

# _ra_check_stage_names <name...> — every name must be a real stage: a typo in
# --skip would otherwise silently run the stage it was meant to leave out.
# bin/demo calls it too, before the run-all -i dialog spends minutes on probes.
_ra_check_stage_names() {
  local nm known=" "
  while IFS='|' read -r nm _; do known+="${nm} "; done < <(_ra_stages)
  for nm in "$@"; do
    [[ -n "${nm}" ]] || continue
    if [[ "${known}" != *" ${nm} "* ]]; then   # a bad option value: exit 2, like _bad_arg
      echo "  [demo] ✗  run-all: unknown stage '${nm}' — stages:${known}" >&2
      echo "  [demo]    nothing was run.  Options: bin/demo run-all --help" >&2
      exit 2
    fi
  done
  return 0
}

# _ra_stage_state <stage> -> "<state>\t<age_seconds>\t<est_seconds>"
#   state: ok | failed | never | stale   (est empty when there is no history)
# Read from logs/run-history.jsonl (`stage:<name>` rows) by scripts/lib/runlog.py,
# one Python start for all stages (cached until a stage finishes). `stale` = the
# last ok record is older than --max-age / WXD_RA_FRESH_HOURS, or older than the
# .state/reset.json marker and not covered by its kept list. Anything unreadable
# answers `never` — "unknown" must never mean "safe to skip".
_RA_STATE_CACHE=""
_ra_state_load() {
  local py names
  _RA_STATE_CACHE=""
  py="$(_demo_python)" || return 0
  names="$(_ra_stages | cut -d'|' -f1 | tr '\n' ' ')ingest:spark"
  # shellcheck disable=SC2086  # stage names, word-split on purpose
  _RA_STATE_CACHE="$("${py}" "${REPO_ROOT}/scripts/lib/runlog.py" stage-states \
      --max-age "${RA_MAX_AGE:-${WXD_RA_FRESH_HOURS:-24}}" ${names} 2>/dev/null)" || _RA_STATE_CACHE=""
}
_ra_stage_state() {
  local st="$1" line=""
  [[ -n "${_RA_STATE_CACHE}" ]] || _ra_state_load
  line="$(printf '%s\n' "${_RA_STATE_CACHE}" | awk -F'\t' -v s="${st}" '$1 == s { print $2 "\t" $3 "\t" $4; exit }')" || true
  if [[ -n "${line}" ]]; then printf '%s\n' "${line}"; else printf 'never\t\t\n'; fi
}

# ---- per-stage result rows (DEMO_RA_ROWS) ---------------------------------
# One line per stage: name|status|start HH:MM:SS|duration seconds|estimate seconds
# status: ok | ok-unchanged | skipped-flag | skipped-done | failed | not-run | warn
# A global (not a local) because the single EXIT handler in runtime.sh prints the
# same summary when a stage dies.
_ra_row_set() {
  local name="$1" status="$2" start="${3:-}" dur="${4:-}" out="" n s st d e
  while IFS='|' read -r n s st d e; do
    [[ -n "${n}" ]] || continue
    if [[ "${n}" == "${name}" ]]; then
      [[ -n "${start}" ]] || start="${st}"
      out+="${n}|${status}|${start}|${dur}|${e}"$'\n'
    else
      out+="${n}|${s}|${st}|${d}|${e}"$'\n'
    fi
  done <<<"${DEMO_RA_ROWS}"
  DEMO_RA_ROWS="${out}"
}

# One table for the normal end AND the failure path (runtime.sh calls it too).
_ra_summary() {
  local n s st d e dur vs ptr any=false
  echo "" >&2
  printf '  %-12s %-14s %-9s %-9s %s\n' stage status start duration "vs estimate" >&2
  while IFS='|' read -r n s st d e; do
    [[ -n "${n}" ]] || continue
    [[ "${s}" == "skipped-flag" && "${WXD_RA_SHOW_ALL:-0}" != "1" ]] && continue
    any=true
    dur="-"; vs="-"; ptr=""
    _is_uint "${d}" || d=""
    _is_uint "${e}" || e=""
    if [[ -n "${d}" ]]; then
      dur="$(_fmt_duration "${d}")"
      if [[ -n "${e}" && "${e}" -gt 0 ]]; then
        if [[ "${d}" -ge "${e}" ]]; then
          vs="est $(_fmt_duration "${e}") (+$(( (d - e) * 100 / e ))%)"
        else
          vs="est $(_fmt_duration "${e}") (-$(( (e - d) * 100 / e ))%)"
        fi
      fi
    elif [[ -n "${e}" ]]; then
      vs="est ~$(_fmt_duration "${e}")"
    fi
    if [[ "${s}" == "failed" && -n "${DEMO_LOG:-}" ]]; then ptr="  log: ${DEMO_LOG#"${REPO_ROOT}"/}"; fi
    printf '  %-12s %-14s %-9s %-9s %s%s\n' "${n}" "${s}" "${st:--}" "${dur}" "${vs}" "${ptr}" >&2
  done <<<"${DEMO_RA_ROWS}"
  [[ "${any}" == "true" ]] || return 0
  printf '  %-12s %-14s %-9s %-9s\n' total "" "" "$(_fmt_duration "$(( $(date +%s) - DEMO_STARTED_EPOCH ))")" >&2
  _ra_links
}

# _ra_hkey <stage> - the run-history key (stage:<key>) of a stage. ingest loads a different schema family per
# engine, so a Spark raw load is its own key (ingest:spark); older history files only know `ingest`.
_ra_hkey() {
  if [[ "$1" == "ingest" && "${_RA_ENGINE:-dbt}" == "spark" ]]; then echo "ingest:spark"; else echo "$1"; fi
}

# _ra_dsd_precreate - Manta resolves presto:// only through the Presto DSD, which the catalog stage creates
# (after the engine). Create (or adopt) just the DSD first so the engine's lineage is not sent before it
# exists (dbt emits it itself, spark/kafka through the relay). Only while .env has no WXD_DSD_ID; optional.
_ra_dsd_precreate() {
  if [[ -n "${OPENLINEAGE_MANTA_URL:-}" ]] && ! _env_has WXD_DSD_ID; then
    detail demo "Manta lineage is on - making sure the Presto DSD exists before the $1 lineage is sent"
    ( cmd_catalog --dsd-only ) \
      || warn "Presto DSD pre-create failed - Manta may skip this run's events; the catalog stage creates the DSD and re-sends them"
  fi
  return 0
}

# _ra_relay_stage <spark|kafka> - the Spark lineage relay (bin/demo spark relay). Exit codes:
# 0 relayed or off by choice, 2 Manta rejected, 3 nothing relayed although expected, 1 failed.
# Returns non-zero (and sets warn_msg of the calling stage) when the stage must be recorded as warn.
_ra_relay_stage() {
  local rc=0
  ( cmd_spark relay --use-case "$1" ) || rc=$?
  case "${rc}" in
    0) return 0 ;;
    2) warn_msg="the lineage relay: Manta rejected the events - recorded as warn; retry: bin/demo spark relay --use-case $1" ;;
    3) warn_msg="the lineage relay sent nothing although events were expected - recorded as warn; retry: bin/demo spark relay --use-case $1" ;;
    *) warn_msg="the lineage relay did not complete (exit ${rc}) - recorded as warn; retry: bin/demo spark relay --use-case $1" ;;
  esac
  return 1
}

# _ra_mtime <file...> — the newest mtime among the files (common.sh _mtime: GNU and
# BSD stat, digits only, empty when none is readable).
_ra_mtime() { _mtime "$@"; }

# did upload/ingest finish this run with "nothing to do"? (.state/<stage>.json
# last_result, written by the stage itself; only trusted when written since t0)
_ra_unchanged() {
  local f="${REPO_ROOT}/.state/$1.json" t0="$2" mt
  [[ -f "${f}" ]] || return 1
  mt="$(_ra_mtime "${f}")"
  _is_uint "${mt}" && _is_uint "${t0}" || return 1
  [[ "${mt}" -ge "${t0}" ]] || return 1
  grep -Eq '"last_result"[[:space:]]*:[[:space:]]*"skipped"' "${f}" 2>/dev/null
}

# _ra_plan_table <plan-rows>   rows: name|sel|action|state|age|est|desc|default
# Shows only what is related to this run: the stages that run (RUN / FORCE) and the ones --resume found
# fresh (SKIP-done). Stages left out by the use case or because they are off by default are NOT listed;
# the run card names them once, with the reason. WXD_RA_SHOW_ALL=1 lists every stage.
_ra_plan_table() {
  local plan="$1" k=0 n sel act st age est desc dflt a e
  echo "" >&2
  printf '  %2s  %-11s %-7s %-8s %-7s %-10s %s\n' "#" stage state age est action "what" >&2
  while IFS='|' read -r n sel act st age est desc dflt; do
    [[ -n "${n}" ]] || continue
    if [[ "${act}" == "SKIP-flag" && "${WXD_RA_SHOW_ALL:-0}" != "1" ]]; then continue; fi
    k=$((k + 1))
    a="-"; e="-"
    [[ -n "${age}" ]] && a="$(_fmt_duration "${age}")"
    [[ -n "${est}" ]] && e="$(_fmt_duration "${est}")"
    printf '  %2d  %-11s %-7s %-8s %-7s %-10s %s\n' "${k}" "${n}" "${st}" "${a}" "${e}" "${act}" "${desc}" >&2
  done <<<"${plan}"
}

# _ra_card <use-case> <stages-csv> <skipped "stage:reason,..."> - the run card (scripts/setup/run_card.py):
# options given, inputs (three typed values, the rest from .env or written by setup), schemas written,
# and where lineage goes (each target probed). Read-only; it never blocks the run.
_ra_card() {
  local uc="${1:-dbt}" stages="$2" skipped="$3" py
  py="$(_demo_python)" || return 0
  "${py}" "${REPO_ROOT}/scripts/setup/run_card.py" --use-case "${uc}" --stages "${stages}" \
    --skipped="${skipped}" --options="${DEMO_RA_ARGS:-}" || true   # "=" form: a lone "--flag" value would be read as an option
}

# _ra_skip_reasons <plan> - "stage:reason,..." for the stages the plan leaves out.
_ra_skip_reasons() {
  local plan="$1" n sel act st age est desc dflt out="" why
  while IFS='|' read -r n sel act st age est desc dflt; do
    [[ -n "${n}" && "${act}" == "SKIP-flag" ]] || continue
    case "${n}" in
      dbt|spark|kafka) why="other use case" ;;
      docker|governance|catalog|reporting) why="off by default" ;;
      *) why="skipped by option" ;;
    esac
    out+="${n}:${why},"
  done <<<"${plan}"
  printf '%s' "${out%,}"
}

# _ra_links - the clickable results of this run, only what exists (.state/spark-last.json is written by
# scripts/spark/submit_job.py after a real submit).
_ra_links() {
  local f="${REPO_ROOT}/.state/spark-last.json" py ui
  [[ -f "${f}" ]] || return 0
  py="$(_demo_python)" || return 0
  # only a submit made during THIS run (a link from an earlier run would point at the wrong application)
  ui="$("${py}" -c 'import json,sys;d=json.load(open(sys.argv[1]));print(d.get("ui","") if d.get("ts",0)>=int(sys.argv[2]) else "")' "${f}" "${DEMO_STARTED_EPOCH:-0}" 2>/dev/null || true)"
  [[ -n "${ui}" ]] && printf '  Spark UI   %s   (answers while the application runs; afterwards use the Console)\n' "${ui}" >&2
  return 0
}

# _ra_print_why <lines> — why --resume re-runs a stage whose last run was ok.
_ra_print_why() {
  local l
  while IFS= read -r l; do [[ -n "${l}" ]] && info "resume: ${l}"; done <<<"$1"
  return 0
}

# Interactive selection — the dialog lives in menu.sh (_dialog_run_all). It prints
# one run-all argument per line on stdout (UI on stderr), rc 0 = go, rc 3 = cancelled.
# Result: _RA_EXPANDED = the caller's args minus -i, plus the dialog's. bin/demo
# calls this BEFORE logging starts (stderr is a TTY then; once logging tees it
# through a pipe the dialog would see "no terminal").
_RA_EXPANDED=()
_ra_interactive_expand() {
  local a tmp line rc=0 q cmdline=""
  local -a base=() dlg=()
  for a in "$@"; do
    case "${a}" in -i|--interactive) ;; *) base+=("${a}") ;; esac
  done
  declare -F _dialog_run_all >/dev/null 2>&1 \
    || err "run-all --interactive: the dialog (scripts/cli/menu.sh) is not available in this build"
  [[ "${DEMO_UI:-plain}" != "none" && -t 0 && -t 2 ]] \
    || err "run-all --interactive needs a terminal (and DEMO_UI is not 'none') — pass the flags directly instead"
  tmp="$(mktemp "${TMPDIR:-/tmp}/demo-ra-dialog.XXXXXX")"
  _dialog_run_all >"${tmp}" || rc=$?
  while IFS= read -r line || [[ -n "${line}" ]]; do
    [[ -n "${line}" ]] && dlg+=("${line}")
  done <"${tmp}"
  rm -f "${tmp}"
  if [[ ${rc} -eq 3 ]]; then info "cancelled — nothing was run"; return 3; fi
  [[ ${rc} -eq 0 ]] || err "run-all dialog failed (exit ${rc})"
  _RA_EXPANDED=("${base[@]+"${base[@]}"}" "${dlg[@]+"${dlg[@]}"}")
  for a in "${_RA_EXPANDED[@]+"${_RA_EXPANDED[@]}"}"; do
    if [[ "${a}" =~ ^[A-Za-z0-9_@%+=:,./-]+$ ]]; then q="${a}"; else printf -v q '%q' "${a}"; fi
    cmdline+=" ${q}"
  done
  info "running:  bin/demo run-all${cmdline}"
  return 0
}

# _ra_gate_runtime <stage_csv> — run-all's FIRST check, before any stage.
# A selected `docker` stage needs a container runtime whose daemon answers (and
# compose): fail in ~1s with the reason and the fix, not minutes in. The probe is
# scripts/setup/status_dashboard.py --require-runtime (bounded `info` calls, so a
# wedged daemon cannot hang the run). With dbt + a LOCAL OpenLineage URL the run
# degrades by design (Marquez emission is skipped) — that only warns.
_ra_gate_runtime() {
  local stages=",$1," py rc=0
  py="$(_demo_python)" || py="$(command -v python3 || true)"
  [[ -n "${py}" ]] || return 0
  if [[ "${stages}" == *",docker,"* ]]; then
    "${py}" "${REPO_ROOT}/scripts/setup/status_dashboard.py" --require-runtime || rc=$?
    [[ ${rc} -eq 0 ]] || err "run-all stopped before any stage: the 'docker' stage needs a running container runtime.
       Start it and retry, or drop the stage (--skip docker), or bypass with --skip-preflight."
  elif [[ "${stages}" == *",dbt,"* ]]; then
    case "${OPENLINEAGE_URL:-}" in
      *localhost*|*127.0.0.1*|*host.docker.internal*)
        "${py}" "${REPO_ROOT}/scripts/setup/status_dashboard.py" --require-runtime >/dev/null 2>&1 || \
          warn "OPENLINEAGE_URL is local (${OPENLINEAGE_URL}) but no container runtime answers — dbt will skip Marquez emission.
       To include it: start OrbStack/Docker and re-run with --with docker (this run holds the run lock,
       so a separate 'bin/demo docker up' has to wait until it ends)" ;;
    esac
  fi
}

# _ra_manta_not_ok — true when Manta lineage is configured and the last recorded dbt
# emission to it (.state/lineage.json, written by emit_openlineage.py) did not succeed:
# a run-all that skips dbt (--resume, --from catalog) still repairs a first run whose
# events went out before the DSD existed. False when unknown or not configured.
# _ra_manta_not_ok [backend] - backend `manta` (dbt, default) or `spark-relay` (the Spark/Kafka relay).
_ra_manta_not_ok() {
  [[ -n "${OPENLINEAGE_MANTA_URL:-}" && -f "${REPO_ROOT}/.state/lineage.json" ]] || return 1
  local py
  py="$(_demo_python)" || return 1
  "${py}" - "${REPO_ROOT}/.state/lineage.json" "${1:-manta}" <<'PYEOF' 2>/dev/null
import json, sys
try:
    rec = (json.load(open(sys.argv[1])).get("backends") or {}).get(sys.argv[2]) or {}
except (OSError, ValueError, AttributeError):
    sys.exit(1)
sys.exit(0 if rec.get("outcome") and rec.get("outcome") != "ok" else 1)
PYEOF
}

# _ra_lineage_reemit — send the last dbt run's OpenLineage events to Manta again,
# after the catalog stage: now the Presto DSD exists and the metadata import has
# created the catalog assets the nodes link to. Never fails the stage: the outcome
# is one line (and .state/lineage.json), the fix a command to re-run.
_ra_lineage_reemit() {
  [[ -n "${OPENLINEAGE_MANTA_URL:-}" ]] || return 0
  local py="${REPO_ROOT}/.venv/bin/python" rr="${REPO_ROOT}/target/run_results.json" rc=0
  local again=".venv/bin/python scripts/lineage/emit_openlineage.py --project-dir 01-dbt --target-path target --backend manta"
  if [[ ! -f "${rr}" ]]; then
    detail demo "lineage re-send skipped — no target/run_results.json (run dbt first)" SKIP
    return 0
  fi
  [[ -x "${py}" ]] || { warn "lineage re-send skipped — .venv missing"; return 0; }
  info "Re-sending the dbt lineage to Manta (the DSD and the catalog assets exist now) ..."
  "${py}" "${REPO_ROOT}/scripts/lineage/emit_openlineage.py" --project-dir "${REPO_ROOT}/01-dbt" \
    --target-path "${REPO_ROOT}/target" --backend manta </dev/null || rc=$?
  case "${rc}" in
    0) ok "lineage: dbt events re-sent to Manta" ;;
    3) info "lineage: Manta still sees no Presto DSD — not re-sent (search index lag?); later: ${again}" ;;
    *) warn "lineage: re-send to Manta did not complete (exit ${rc}) — see the 'lineage:' line above; retry: ${again}" ;;
  esac
  return 0
}

# _ra_relay_resend - after the catalog stage: relay the engine's captured events to Manta again (events
# already accepted are skipped by the relay's own state). Never fails the stage.
_ra_relay_resend() {
  [[ -n "${OPENLINEAGE_MANTA_URL:-}" && "${_RA_ENGINE:-dbt}" != "dbt" ]] || return 0
  local rc=0
  info "Re-sending the ${_RA_ENGINE} lineage relay to Manta (the DSD and the catalog assets exist now) ..."
  ( cmd_spark relay --use-case "${_RA_ENGINE}" ) || rc=$?
  [[ ${rc} -eq 0 ]] || warn "lineage: relay to Manta did not complete (exit ${rc}) - retry: bin/demo spark relay --use-case ${_RA_ENGINE}"
  return 0
}

cmd_run_all() {
  # Options: see `bin/demo help run-all`.
  local YES_ARG="" FROM="" UNTIL="" ONLY="" SKIP="" REDO="" WITH="" STRICT=false NO_PREFLIGHT=false LIST=false
  local RESUME=false KEEP_DATA=false FORCE_UP=false FORCE_IN=false LIST_STAGES=false INTERACTIVE=false
  local SKIP_PREFLIGHT=false SKIP_CPD=false
  local USE_CASE="" ENABLE_GOV=false ENABLE_DOCKER=false DOCKER_SVCS=""
  local DBT_ARGS="" INGEST_ARGS="" UPLOAD_ARGS="" CATALOG_ARGS="" SPARK_ARGS=""
  # the selected engine (dbt | spark | kafka): read by _ra_upstream / _ra_hkey (dynamic scope)
  local _RA_ENGINE="dbt"
  # read by _ra_state_load / _ra_stage_state (dynamic scope)
  local RA_MAX_AGE="${WXD_RA_FRESH_HOURS:-24}"
  [[ "${DEMO_SKIP_PREFLIGHT:-0}" == "1" ]] && SKIP_PREFLIGHT=true
  # --opt=value is accepted for the value options (same as the validator allows)
  local -a _norm=()
  local _w
  for _w in "$@"; do
    case "${_w}" in
      --from=*|--until=*|--only=*|--redo=*|--skip=*|--with=*|--max-age=*|--dbt-args=*|--ingest-args=*|--upload-args=*|--catalog-args=*|--spark-args=*)
        _norm+=("${_w%%=*}" "${_w#*=}") ;;
      *) _norm+=("${_w}") ;;
    esac
  done
  set -- "${_norm[@]+"${_norm[@]}"}"
  # What a resume must carry over: the args minus everything that SELECTS stages
  # or only prints a plan, so --skip/--until/--yes/--dbt-args survive.
  local _ra_args="" _skipnext=false _q
  for _w in "$@"; do
    if [[ "${_skipnext}" == "true" ]]; then _skipnext=false; continue; fi
    case "${_w}" in
      --from|--only|--redo) _skipnext=true; continue ;;
      --list|--dry-run|--plan|--list-stages|--interactive|-i) continue ;;
      --rerun-ikc|--re-run-ikc|--rerun-data|--re-run-data|--rerun-dbt|--re-run-dbt) continue ;;
      --force-upload|--force-ingest|--force-data) continue ;;
    esac
    # plain words stay readable in the hint; anything else is shell-quoted
    if [[ "${_w}" =~ ^[A-Za-z0-9_@%+=:,./-]+$ ]]; then _q="${_w}"; else printf -v _q '%q' "${_w}"; fi
    _ra_args+="${_ra_args:+ }${_q}"
  done
  DEMO_RA_ARGS="${_ra_args}"
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --yes|-y)            YES_ARG="--yes" ;;
      dbt|spark|kafka)
        [[ -z "${USE_CASE}" || "${USE_CASE}" == "$1" ]] || err "run-all: one use case at a time (got '${USE_CASE}' and '$1')"
        USE_CASE="$1" ;;
      --enable-governance) ENABLE_GOV=true ;;
      --enable-docker)     ENABLE_DOCKER=true ;;
      --enable-docker=*)   ENABLE_DOCKER=true; DOCKER_SVCS="${1#*=}" ;;
      --from)              FROM="${2:?--from needs a stage name}"; shift ;;
      --until)             UNTIL="${2:?--until needs a stage name}"; shift ;;
      --only)              ONLY="${ONLY},${2:?--only needs a stage list}"; shift ;;
      --redo)              REDO="${REDO},${2:?--redo needs a stage list}"; shift ;;
      --skip)              SKIP="${SKIP},${2:?--skip needs a stage list}"; shift ;;
      --with)              WITH="${WITH},${2:?--with needs a stage list}"; shift ;;
      --resume|--skip-done) RESUME=true ;;
      --max-age)           RA_MAX_AGE="${2:?--max-age needs hours}"; shift ;;
      --keep-data)         KEEP_DATA=true; SKIP="${SKIP},upload,ingest" ;;
      --force-upload)      FORCE_UP=true ;;
      --force-ingest)      FORCE_IN=true ;;
      --force-data)        FORCE_UP=true; FORCE_IN=true ;;
      --rerun-ikc|--re-run-ikc) ONLY="${ONLY},governance,catalog"; REDO="${REDO},governance,catalog" ;;
      --rerun-data|--re-run-data) ONLY="${ONLY},upload,ingest,dbt"; REDO="${REDO},upload,ingest,dbt"; FORCE_UP=true; FORCE_IN=true ;;
      --rerun-dbt|--re-run-dbt)   ONLY="${ONLY},dbt"; REDO="${REDO},dbt" ;;
      --dbt-args)          DBT_ARGS="${2?--dbt-args needs a value}"; shift ;;
      --ingest-args)       INGEST_ARGS="${2?--ingest-args needs a value}"; shift ;;
      --upload-args)       UPLOAD_ARGS="${2?--upload-args needs a value}"; shift ;;
      --catalog-args)      CATALOG_ARGS="${2?--catalog-args needs a value}"; shift ;;
      --spark-args)        SPARK_ARGS="${2?--spark-args needs a value}"; shift ;;
      --strict)            STRICT=true ;;
      --no-preflight)      NO_PREFLIGHT=true ;;
      --skip-preflight)    SKIP_PREFLIGHT=true ;;
      --skip-cpd-check)    SKIP_CPD=true ;;
      --list|--dry-run|--plan) LIST=true ;;
      --list-stages)       LIST_STAGES=true ;;
      -i|--interactive)    INTERACTIVE=true ;;
      *) err "run-all: unknown option '$1' — see: bin/demo run-all --help" ;;
    esac
    shift
  done
  [[ "${RA_MAX_AGE}" =~ ^[0-9]+(\.[0-9]+)?$ ]] || err "run-all: --max-age needs a number of hours, got '${RA_MAX_AGE}'"

  # ---- use case and --enable-* -> the stage selection below -------------------------------
  # The chain is setup -> upload -> ingest -> <engine>. `run-all` alone = `run-all dbt`.
  #   dbt    engine stage: dbt        spark  engine stage: spark (ingest loads the Spark raw schema)
  #   kafka  engine stage: kafka      (ingest still runs: `kafka verify` compares against raw)
  # IKC governance (governance, catalog, reporting) and the local docker services are off unless asked.
  case "${USE_CASE}" in
    spark) SKIP="${SKIP},dbt";   WITH="${WITH},spark" ;;
    kafka) SKIP="${SKIP},dbt";   WITH="${WITH},kafka" ;;
  esac
  [[ "${ENABLE_GOV}" == "true" ]] && WITH="${WITH},governance,catalog,reporting"
  if [[ "${ENABLE_DOCKER}" == "true" ]]; then
    WITH="${WITH},docker"
    local _svc _known_svc=" metabase marquez openmetadata all "
    for _svc in ${DOCKER_SVCS//,/ }; do
      [[ "${_known_svc}" == *" ${_svc} "* ]] || err "run-all: --enable-docker=${DOCKER_SVCS}: unknown service '${_svc}' (metabase | marquez | openmetadata | all)"
    done
  fi
  # the engine of this run: the use case word, else whichever engine stage --with/--only names
  # (`run-all --with spark --skip dbt`); it decides the ingest target, the history key and catalog's upstream
  if [[ -n "${USE_CASE}" ]]; then _RA_ENGINE="${USE_CASE}"
  elif [[ ",${WITH},${ONLY}," == *",spark,"* ]]; then _RA_ENGINE="spark"
  elif [[ ",${WITH},${ONLY}," == *",kafka,"* ]]; then _RA_ENGINE="kafka"
  fi
  # the Metabase provisioner builds one dashboard set per use case; a use case run builds only its own
  # (additive: it leaves the other use cases' dashboards alone)
  [[ -n "${USE_CASE}" || "${_RA_ENGINE}" != "dbt" ]] && export MB_USE_CASES="${_RA_ENGINE}"

  # -i when called in-process (bin/demo normally expands it before logging starts)
  if [[ "${INTERACTIVE}" == "true" ]]; then
    local _irc=0
    _ra_interactive_expand "${_norm[@]+"${_norm[@]}"}" || _irc=$?
    [[ ${_irc} -eq 3 ]] && return 0
    [[ ${_irc} -eq 0 ]] || return "${_irc}"
    cmd_run_all "${_RA_EXPANDED[@]+"${_RA_EXPANDED[@]}"}"
    return $?
  fi

  [[ "${SKIP_PREFLIGHT}" == "true" ]] && export DEMO_SKIP_PREFLIGHT=1
  [[ "${SKIP_CPD}" == "true" ]] && export DEMO_SKIP_CPD_CHECK=1

  local nm
  # shellcheck disable=SC2086  # stage lists, word-split on purpose
  _ra_check_stage_names ${FROM} ${UNTIL} ${ONLY//,/ } ${SKIP//,/ } ${REDO//,/ } ${WITH//,/ }

  if [[ "${LIST_STAGES}" == "true" ]]; then
    local _ldesc _ldef _lpf
    while IFS='|' read -r nm _ldesc _ldef _lpf; do
      printf '%s\t%s\t%s\t%s\n' "${nm}" "${_ldesc}" "${_ldef}" "$(_ra_stage_state "${nm}")"
    done < <(_ra_stages)
    return 0
  fi

  # Legacy: --redo a,b with no --resume and no other selection flag still means
  # "run only a,b". With --resume (or any other selection) it only FORCES.
  if [[ -n "${REDO//,/}" && "${RESUME}" == "false" && -z "${ONLY//,/}${FROM}${UNTIL}${SKIP//,/}" ]]; then
    ONLY="${ONLY},${REDO}"
  fi
  [[ ",${REDO}," == *",upload,"* ]] && FORCE_UP=true
  [[ ",${REDO}," == *",ingest,"* ]] && FORCE_IN=true

  # ---- selection: flags first, then --resume -------------------------------
  # PLAN rows: name|sel|action|state|age|est|desc|default
  # One use case per run: dbt, spark and kafka are alternative engines that write different schemas
  # (dbt_lh, spark_lh, kafka_lh). `--with spark,kafka` would run all of them, one after the other.
  # Run them one at a time:  bin/demo run-all dbt | spark | kafka.
  # (resolved after the stage table loop below; see _ra_one_engine)
  local PLAN="" started=false stopped=false
  local nm2 desc dflt pfk sel act forced stl st age est enabled
  local -a RUN_NAMES=() RUN_DESCS=()
  local pf_csv="" stage_csv="" skipped_csv="" est_sum=0 est_unknown=0 partial=false
  # --resume: stages that will (re)run, so their consumers are invalidated too
  # (_ra_upstream), and one line per stage that turned stale and why.
  local ran_csv="," why_lines="" why up _rec_ts _dm
  local -a _in=()
  while IFS='|' read -r nm2 desc dflt pfk; do
    [[ -z "${FROM}" || "${nm2}" == "${FROM}" ]] && started=true
    sel=true
    if [[ "${started}" == "false" || "${stopped}" == "true" ]]; then sel=false; fi
    if [[ "${sel}" == "true" && -n "${UNTIL}" && "${nm2}" == "${UNTIL}" ]]; then stopped=true; fi
    enabled=false
    if [[ "${dflt}" == "on" || ",${WITH}," == *",${nm2},"* || ",${ONLY}," == *",${nm2},"* \
          || ",${REDO}," == *",${nm2},"* ]]; then enabled=true; fi
    [[ "${enabled}" == "true" ]] || sel=false
    [[ -n "${ONLY//,/}" && ",${ONLY}," != *",${nm2},"* ]] && sel=false
    [[ ",${SKIP}," == *",${nm2},"* ]] && sel=false
    forced=false
    if [[ ",${REDO}," == *",${nm2},"* || ( "${nm2}" == "upload" && "${FORCE_UP}" == "true" ) \
          || ( "${nm2}" == "ingest" && "${FORCE_IN}" == "true" ) ]]; then forced=true; fi
    stl="$(_ra_stage_state "$(_ra_hkey "${nm2}")")"
    st="${stl%%$'\t'*}"; stl="${stl#*$'\t'}"; age="${stl%%$'\t'*}"; est="${stl#*$'\t'}"
    # --resume must not skip a stage whose inputs changed after its ok record
    # (data files, models/macros, governance CSVs — _ra_inputs), nor one whose
    # upstream stage re-runs in this plan (_ra_upstream).
    why=""
    _is_uint "${age}" || age=""
    _is_uint "${est}" || est=""
    if [[ "${st}" == "ok" && -n "${age}" ]]; then
      _rec_ts=$(( $(date +%s) - age ))
      _in=()
      while IFS= read -r _dm; do [[ -n "${_dm}" ]] && _in+=("${_dm}"); done < <(_ra_inputs "${nm2}")
      if [[ ${#_in[@]} -gt 0 ]]; then
        _dm="$(_ra_mtime "${_in[@]}")"
        if _is_uint "${_dm}" && [[ "${_dm}" -gt "${_rec_ts}" ]]; then st="stale"; why="inputs changed since its last ok run"; fi
      fi
    fi
    # a Spark raw load is only as fresh as the Spark raw tables: ask the cluster (read-only, no lock)
    if [[ "${RESUME}" == "true" && "${LIST}" != "true" && "${st}" == "ok" && "${sel}" == "true" && "${nm2}" == "ingest" \
          && "${_RA_ENGINE}" == "spark" && -f "${REPO_ROOT}/.env" ]]; then
      _dm=0
      DEMO_NO_LOG=1 DEMO_SKIP_VALIDATE=1 "${DEMO_SELF}" ingest --target spark --check </dev/null >/dev/null 2>&1 || _dm=$?
      if [[ "${_dm}" -ne 0 ]]; then st="stale"; why="'ingest --target spark --check' says the Spark raw tables are missing or out of date"; fi
    fi
    if [[ "${st}" == "ok" && "${sel}" == "true" ]]; then
      for up in $(_ra_upstream "${nm2}"); do
        if [[ "${ran_csv}" == *",${up},"* ]]; then st="stale"; why="upstream '${up}' re-runs"; break; fi
      done
    fi
    if [[ "${sel}" == "false" ]]; then
      act="SKIP-flag"
    elif [[ "${forced}" == "true" ]]; then
      act="FORCE"
    elif [[ "${RESUME}" == "true" && "${st}" == "ok" ]]; then
      act="SKIP-done"
    else
      act="RUN"
    fi
    PLAN+="${nm2}|${sel}|${act}|${st}|${age}|${est}|${desc}|${dflt}"$'\n'
    if [[ "${act}" == "RUN" || "${act}" == "FORCE" ]]; then
      ran_csv+="${nm2},"
      [[ "${RESUME}" == "true" && -n "${why}" ]] && why_lines+="${nm2} re-runs: ${why}"$'\n'
      RUN_NAMES+=("${nm2}"); RUN_DESCS+=("${desc}")
      stage_csv+="${nm2},"
      [[ "${pfk}" == "1" ]] && pf_csv+="${nm2},"
      if [[ -n "${est}" ]]; then est_sum=$(( est_sum + est )); else est_unknown=$((est_unknown + 1)); fi
      [[ "${dflt}" == "off" ]] && partial=true
    else
      skipped_csv+="${nm2}(${act#SKIP-}),"
      [[ "${dflt}" == "on" ]] && partial=true
    fi
  done < <(_ra_stages)
  stage_csv="${stage_csv%,}"; pf_csv="${pf_csv%,}"; skipped_csv="${skipped_csv%,}"
  local _engines="" _e
  for _e in dbt spark kafka; do
    [[ ",${stage_csv}," == *",${_e},"* ]] && _engines+="${_e} "
  done
  if [[ "$(wc -w <<<"${_engines}")" -gt 1 ]]; then
    err "run-all: more than one engine selected (${_engines% }) - they are alternative use cases that write different schemas. Run one at a time: bin/demo run-all dbt | spark | kafka   (nothing was run)"
  fi
  local total=${#RUN_NAMES[@]}

  if [[ ${total} -eq 0 ]]; then
    if [[ "${RESUME}" == "true" ]]; then
      _ra_plan_table "${PLAN}"
      ok "run-all --resume: every selected stage is already ok and fresh (< ${RA_MAX_AGE}h) — nothing to do"
      info "force one:  bin/demo run-all --only <stage>   ·   everything:  bin/demo run-all"
      return 0
    fi
    err "run-all: no stages selected"
  fi

  # .env values feed preflight and the probes. No oc login here (_load_env is lazy):
  # a plan never logs in, and a real run logs in further down, after the fast CPD
  # probe, and only when a stage that runs `oc` itself (setup, upload) is selected.
  if [[ -f "${REPO_ROOT}/.env" ]]; then _load_env; fi

  if [[ "${LIST}" == "true" ]]; then
    if [[ ! -f "${REPO_ROOT}/.env" ]]; then
      warn "no .env yet — a real run starts with setup's first-run wizard (needs a terminal), or: cp .env.example .env && chmod 600 .env, then set WXD_OPENSHIFT_API, WXD_OC_USER, WXD_OC_PASSWORD"
    fi
    _ra_card "${_RA_ENGINE}" "${stage_csv}" "$(_ra_skip_reasons "${PLAN}")"
    _ra_plan_table "${PLAN}"
    _ra_print_why "${why_lines}"
    local _unk=""
    [[ ${est_unknown} -gt 0 ]] && _unk=" · ${est_unknown} stage(s) without history (?)"
    if [[ ${est_sum} -gt 0 ]]; then
      info "to run: ${total} stage(s) · est ~$(_fmt_duration "${est_sum}")${_unk}"
    else
      info "to run: ${total} stage(s) · no run history yet — no estimate"
    fi
    # The plan before the run: where lineage goes and what is missing — no stage runs.
    if [[ "${SKIP_PREFLIGHT}" == "false" ]]; then
      cmd_preflight --stages "${pf_csv:-setup}" --plan || true
    fi
    info "nothing was run (list/plan only). Start it with:  bin/demo run-all${DEMO_RA_ARGS:+ ${DEMO_RA_ARGS}}"
    return 0
  fi

  # run-all needs the job's final state (ingest --wait, the relay and the next stage read its result):
  # a submit that does not wait would leave every later stage racing the running application.
  case "$(printf '%s' "${WXD_SPARK_WAIT:-}" | tr '[:upper:]' '[:lower:]')" in
    0|false|no)
      if [[ ",${stage_csv}," == *",spark,"* || ",${stage_csv}," == *",kafka,"* ]]; then
        err "run-all: WXD_SPARK_WAIT=${WXD_SPARK_WAIT} - run-all needs the Spark job to finish before the next stage. Unset it (or set true), or submit by hand: bin/demo spark submit --submit   (nothing was run)"
      fi ;;
  esac

  # --yes means "no questions" for the duration of this run (rotate, docker down
  # gates read it via _assume_yes). It is never forwarded to reset.
  if [[ -n "${YES_ARG}" ]]; then export DEMO_ASSUME_YES=1; fi

  # First check of the run: the container runtime, when a selected stage needs it.
  if [[ "${SKIP_PREFLIGHT}" == "false" ]]; then _ra_gate_runtime "${stage_csv}"; fi

  # No .env. Only the setup stage can create one, and only by asking (its first-run
  # wizard needs a terminal on stdin). Everything else stops HERE, before the banner,
  # after preflight has listed what is missing — not after setup spent minutes on
  # the venv and pip.
  local _have_env=true
  [[ -f "${REPO_ROOT}/.env" ]] || _have_env=false
  if [[ "${_have_env}" == "false" ]]; then
    warn "run-all: no .env in this checkout — checking what a first run needs before anything runs"
    if [[ "${NO_PREFLIGHT}" == "false" && "${SKIP_PREFLIGHT}" == "false" ]]; then
      cmd_preflight --stages "${pf_csv:-setup}" || true
    fi
    if [[ ",${stage_csv}," == *",setup,"* && -t 0 ]]; then
      info "no .env yet — the setup stage starts with its first-run wizard (OpenShift API URL, user, password)"
    elif [[ ",${stage_csv}," == *",setup,"* ]]; then
      err "run-all: .env not found and no terminal for setup's first-run wizard — cp .env.example .env && chmod 600 .env, then set WXD_OPENSHIFT_API, WXD_OC_USER, WXD_OC_PASSWORD (nothing was run)"
    else
      err "run-all: .env not found — the selected stages need it and only the setup stage creates it: bin/demo run-all --from setup   (nothing was run)"
    fi
  fi

  # See _preflight_cpd's own comment for why this runs before the banner even
  # prints a stage list: fail in ~8s, not ten minutes into stage 4.
  if [[ "${_have_env}" == "true" ]]; then
    _preflight_cpd
    if [[ "${NO_PREFLIGHT}" == "false" && "${SKIP_PREFLIGHT}" == "false" ]]; then
      # Informational by default: on a first run the missing items are exactly
      # what the `setup` stage creates (preflight knows and says so). --strict
      # makes it a gate.
      if [[ "${STRICT}" == "true" ]]; then
        cmd_preflight --strict --stages "${pf_csv:-setup}" || err "preflight --strict failed — fix the items above, or drop --strict"
      else
        cmd_preflight --stages "${pf_csv:-setup}" || info "preflight reported blocking items — see above (the setup stage may fix them)"
      fi
    fi
  fi
  # setup's own input check (the same rules, ~1 s + one TCP connect), BEFORE the oc
  # login below, which spends a minute on an unreachable API: a run that the setup stage
  # would stop at its first step stops here instead. --skip-preflight skips it. Without
  # .env it is the check that decides whether the wizard can run.
  if [[ ",${stage_csv}," == *",setup,"* && "${SKIP_PREFLIGHT}" == "false" ]]; then
    local -a _gate_args=()
    if _env_has WXD_CPD_HOST && _env_has WXD_API_KEY; then _gate_args=(--no-oc-login); fi
    _setup_inputs_gate ${_gate_args[@]+"${_gate_args[@]}"} \
      || err "run-all: the setup stage would stop at its input check (above) — nothing was run"
  fi
  # The .env oc login, early, for upload (it needs oc for the MinIO secret / port-forward)
  # — not when setup runs: setup logs in itself (prepare_env.py) and re-derives the
  # kubeconfig afterwards, so a login here would only be a second one.
  if [[ "${_have_env}" == "true" && ",${stage_csv}," == *",upload,"* && ",${stage_csv}," != *",setup,"* ]]; then
    _oc_env_export
  fi

  # --keep-data leaves the raw tables as they are: say so when they look absent.
  if [[ "${KEEP_DATA}" == "true" && ( ",${stage_csv}," == *",dbt,"* || ",${stage_csv}," == *",spark,"* ) \
        && -f "${REPO_ROOT}/.env" ]]; then
    local _krc=0
    local -a _kt=()
    [[ "${_RA_ENGINE}" == "spark" ]] && _kt=(--target spark)
    DEMO_NO_LOG=1 DEMO_SKIP_VALIDATE=1 "${DEMO_SELF}" ingest --check ${_kt[@]+"${_kt[@]}"} </dev/null >/dev/null 2>&1 || _krc=$?
    if [[ ${_krc} -eq 3 ]]; then
      warn "--keep-data: 'bin/demo ingest --check${_kt[*]:+ ${_kt[*]}}' says the raw tables are missing or out of date — the ${_RA_ENGINE} engine will read what exists (reload: --force-ingest)"
    fi
  fi

  _ra_card "${_RA_ENGINE}" "${stage_csv}" "$(_ra_skip_reasons "${PLAN}")"
  _ra_plan_table "${PLAN}"
  _ra_print_why "${why_lines}"

  # The runtime is probed only when the docker stage runs (_ra_gate_runtime has
  # already checked it, bounded): a wedged daemon must not freeze the banner of a
  # run that needs no container.
  local _rs_seed _log_shown="disabled (--no-log)" _rt="not checked (docker stage off)"
  if [[ ",${stage_csv}," == *",docker,"* ]]; then
    _rt="none running (docker/podman) — local services unavailable"
    if _ctr_ok; then _rt="${CTR_LABEL}"; fi
  fi
  [[ -n "${DEMO_LOG}" ]] && _log_shown="${DEMO_LOG#"${REPO_ROOT}"/}"
  _rs_seed="$(_demo_estimate_seconds run-all)"
  local expected="no estimate yet"
  if [[ ${est_sum} -gt 0 ]]; then
    expected="~$(_fmt_duration "${est_sum}") (sum of per-stage history"
    [[ ${est_unknown} -gt 0 ]] && expected+=", ${est_unknown} stage(s) without: ?"
    expected+=")"
  fi
  [[ "${partial}" == "false" && -n "${_rs_seed}" ]] && expected="$(_fmt_duration "${_rs_seed}")"
  local -a _brows=(
    "Repo|${REPO_ROOT}"
    "Started|$(date '+%Y-%m-%d %H:%M:%S')"
    "Use case|${_RA_ENGINE}"
    "Stages|${stage_csv//,/ → }"
  )
  [[ -n "${DEMO_RA_ARGS:-}" ]] && _brows+=("Options|${DEMO_RA_ARGS}")
  _brows+=("Runtime|${_rt}" "Log|${_log_shown}" "Expected|${expected}")
  demo_banner "Medallion Lakehouse — run-all · ${total} stages" "${_brows[@]}"

  # result rows for the summary: skipped ones are known now, the rest start as not-run
  DEMO_RA_ROWS=""
  local _pn _psel _pact _pst _page _pest _pdesc _pdflt
  while IFS='|' read -r _pn _psel _pact _pst _page _pest _pdesc _pdflt; do
    [[ -n "${_pn}" ]] || continue
    case "${_pact}" in
      SKIP-flag) if [[ "${_pdflt}" == "on" ]]; then DEMO_RA_ROWS+="${_pn}|skipped-flag|||${_pest}"$'\n'; fi ;;
      SKIP-done) DEMO_RA_ROWS+="${_pn}|skipped-done|||${_pest}"$'\n' ;;
      *)         DEMO_RA_ROWS+="${_pn}|not-run|||${_pest}"$'\n' ;;
    esac
  done <<<"${PLAN}"
  DEMO_RA_DONE=0

  # Extra per-stage arguments, appended after the stage defaults (the stage's own
  # parser validates them).
  local -a _xu=() _xi=() _xd=() _xc=() _fu=() _fi=() _xs=()
  read -r -a _xs <<<"${SPARK_ARGS}" || true
  read -r -a _xu <<<"${UPLOAD_ARGS}" || true
  read -r -a _xi <<<"${INGEST_ARGS}" || true
  read -r -a _xd <<<"${DBT_ARGS}" || true
  read -r -a _xc <<<"${CATALOG_ARGS}" || true
  [[ "${_RA_ENGINE}" == "spark" ]] && _xi=(--target spark ${_xi[@]+"${_xi[@]}"})
  if [[ "${FORCE_UP}" == "true" ]]; then _fu=(--force); fi
  if [[ "${FORCE_IN}" == "true" ]]; then _fi=(--force); fi

  local _run_all_started
  _run_all_started="$(date +%s)"
  # No `case … || { … }` around the stages: a function called on the left of
  # `||` runs with errexit disabled, so a failing command mid-stage was
  # ignored and the stage reported OK. Stages run under plain `set -e`; the
  # single EXIT handler (runtime.sh) reports the failure from DEMO_RA_STAGE.
  local i=0 t0 dt name desc_i status rec_ok clock warn_msg=""
  for name in "${RUN_NAMES[@]}"; do
    desc_i="${RUN_DESCS[${i}]}"
    i=$((i + 1))
    # shellcheck disable=SC2034  # read by the EXIT handler in runtime.sh
    DEMO_RA_STAGE="${name}"
    t0="$(date +%s)"
    # shellcheck disable=SC2034  # read by the EXIT handler in runtime.sh
    DEMO_RA_T0="${t0}"
    _demo_lock_note stage "${name}"
    clock="$(date +%H:%M:%S)"
    status="ok"; rec_ok=1; warn_msg=""
    _ra_row_set "${name}" running "${clock}" ""
    step_start RA demo "${name} — ${desc_i}" "${i}" "${total}"
    case "${name}" in
      setup)
        # oc login derives the CPD host, password and instance id from the
        # cluster. When .env already carries them, skip it: on this cluster the
        # stored kubeadmin password 401s, and prepare_env aborts the whole run
        # over a step whose output is already present.
        if _env_has WXD_CPD_HOST && _env_has WXD_API_KEY; then
          detail demo ".env already has the derived credentials — skipping oc login"
          cmd_setup --no-oc-login
        else
          cmd_setup
        fi
        ;;
      # Optional stages: an error is reported but must not end the run. They run
      # in a subshell because a stage's own err() calls `exit`, which `||` cannot catch.
      docker)
        if _ctr_ok; then
          # --enable-docker=metabase,marquez names what to start; compose pulls in each one's dependencies
          local -a _dsv=() _d
          for _d in ${DOCKER_SVCS//,/ }; do
            case "${_d}" in
              metabase)     _dsv+=(metabase-provision) ;;
              marquez)      _dsv+=(marquez-web) ;;
              openmetadata) _dsv+=(openmetadata-server om-ingestion) ;;
            esac
          done
          ( cmd_docker up ${_dsv[@]+"${_dsv[@]}"} ) || status="warn"
        else
          warn "no container runtime (docker/podman) is running — docker stage skipped"
          status="warn"
        fi
        ;;
      upload)     cmd_upload "${_fu[@]+"${_fu[@]}"}" "${_xu[@]+"${_xu[@]}"}" ;;
      ingest)
        # the Spark raw load has its own history key; a failure is recorded by the EXIT handler under
        # stage:ingest, so pre-record this key as failed and let the success below overwrite it
        if [[ "${_RA_ENGINE}" == "spark" ]]; then _demo_record "stage:ingest:spark" 0 0 || true; fi
        cmd_ingest --wait "${_fi[@]+"${_fi[@]}"}" "${_xi[@]+"${_xi[@]}"}" ;;
      dbt)
        # Manta resolves presto:// only through the Presto DSD, which the catalog stage
        # creates — after dbt. Create (or adopt) just the DSD first, so this run's
        # events are not sent before it exists. Optional: a failure only warns.
        # Only while .env has no WXD_DSD_ID (first run, after a reset): afterwards the
        # emitter's own DSD check covers it without a CPD write on every run.
        _ra_dsd_precreate dbt
        cmd_dbt run --threads 1 "${_xd[@]+"${_xd[@]}"}" ;;
      spark)
        _ra_dsd_precreate spark
        cmd_spark submit --submit ${_xs[@]+"${_xs[@]}"}
        # events the job sent to Marquez -> Manta too (optional: a failure is recorded as warn, not ok)
        _ra_relay_stage spark || status="warn" ;;
      kafka)
        _ra_dsd_precreate kafka
        # landing + verify, then the incremental MERGE job that builds kafka silver and gold
        cmd_kafka run
        cmd_spark submit --mode merge --submit ${_xs[@]+"${_xs[@]}"}
        _ra_relay_stage kafka || status="warn" ;;
      governance) cmd_governance ;;
      catalog)
        # --strict tells "a CPD job is still running" (3) and "finished with problems"
        # (4) apart from success; anything else is a real failure that stops the run
        # (the EXIT handler records it). 3 and 4 are recorded as warn, not ok, so
        # --resume revisits the stage. `|| _crc=$?` only captures the code: the stage
        # is a single Python call, and its own err() paths still exit the run.
        local _crc=0
        cmd_catalog --strict --run --no-deep-keys --refresh-credentials ${YES_ARG} "${_xc[@]+"${_xc[@]}"}" || _crc=$?
        case "${_crc}" in
          0) ;;
          3) status="warn"; warn_msg="a CPD import/enrichment job is still running — recorded as warn; --resume (or bin/demo catalog --run) waits on it" ;;
          4) status="warn"; warn_msg="catalog finished with problems (listed above) — recorded as warn; fix the cause, then bin/demo catalog --run" ;;
          *) exit "${_crc}" ;;
        esac
        # dbt's events reach Manta before this stage created the import's assets (and,
        # on a first run, the DSD): send them again now that both exist.
        if [[ ",${ran_csv}," == *",dbt,"* ]] || _ra_manta_not_ok; then _ra_lineage_reemit; fi
        # Spark/Kafka: the relay may have run before the DSD and the catalog assets existed
        if [[ ",${ran_csv}," == *",spark,"* || ",${ran_csv}," == *",kafka,"* ]] || _ra_manta_not_ok spark-relay; then
          _ra_relay_resend
        fi
        ;;
      # --strict: a failed step exits non-zero, so it is recorded as warn (not ok)
      reporting)  ( cmd_reporting_db --strict ) || status="warn" ;;
    esac
    dt=$(( $(date +%s) - t0 ))
    case "${name}" in
      upload|ingest) if [[ "${status}" == "ok" ]] && _ra_unchanged "${name}" "${t0}"; then status="ok-unchanged"; fi ;;
    esac
    case "${status}" in
      warn)
        rec_ok=0
        step_warn RA "${warn_msg:-optional stage did not complete — run continues, recorded as warn}" ;;
      ok-unchanged) step_ok RA "(unchanged — nothing to do)" ;;
      *)            step_ok RA ;;
    esac
    # per-stage history: what `bin/demo status`, --resume and the resume hint read.
    # An unchanged stage is filed under sub="unchanged": it still counts as fresh
    # but cannot drag the duration estimate of a real run toward zero.
    if [[ "${status}" == "ok-unchanged" ]]; then
      DEMO_RECORD_SUB=unchanged _demo_record "stage:$(_ra_hkey "${name}")" "${dt}" 1 || true
    else
      _demo_record "stage:$(_ra_hkey "${name}")" "${dt}" "${rec_ok}" || true
    fi
    _ra_row_set "${name}" "${status}" "${clock}" "${dt}"
    DEMO_RA_DONE=$((DEMO_RA_DONE + 1))
    _RA_STATE_CACHE=""
    # setup may have rewritten .env — later stages and probes need its values, and
    # what preflight had to call "setup will create it" is now a real requirement:
    # re-check the remaining stages (honouring --strict) before they run.
    if [[ "${name}" == "setup" && -f "${REPO_ROOT}/.env" ]]; then
      _load_env
      if [[ ${i} -lt ${total} ]]; then
        # shellcheck disable=SC2034  # read by the EXIT handler: setup is done and recorded
        DEMO_RA_STAGE=""
        _preflight_cpd
        local _pf_rest="${pf_csv#setup}"; _pf_rest="${_pf_rest#,}"
        if [[ -n "${_pf_rest}" && "${NO_PREFLIGHT}" == "false" && "${SKIP_PREFLIGHT}" == "false" ]]; then
          if [[ "${STRICT}" == "true" ]]; then
            cmd_preflight --strict --stages "${_pf_rest}" || err "preflight --strict (after setup) failed — fix the items above, or drop --strict"
          else
            cmd_preflight --stages "${_pf_rest}" || info "preflight (after setup) reported blocking items — see above"
          fi
        fi
      fi
    fi
  done
  # shellcheck disable=SC2034  # read by the EXIT handler in runtime.sh
  DEMO_RA_STAGE=""
  _demo_lock_note stage ""
  local total_s=$(( $(date +%s) - _run_all_started ))
  _ra_summary
  # A partial run would skew the estimate the next full run is judged against.
  [[ "${partial}" == "true" ]] || _demo_record run-all "${total_s}" 1
  if [[ -n "${YES_ARG}" ]]; then unset DEMO_ASSUME_YES; fi
  if [[ "${DEMO_RA_ROWS}" == *"|warn|"* ]]; then
    warn "run-all finished with warnings (optional stage) — see the summary above"
  fi
  ok "run-all complete — verify with:  bin/demo status   ·   bin/demo catalog --status"
}

cmd_delete_all() {
  sep; info "▶  delete-all — full stack teardown"; sep
  info "  This is bin/demo reset: it asks per step, so you can keep the IKC"
  info "  glossary, the CPD chain, the Spark tables or Docker."
  info "  Non-interactive callers must pass --yes."
  echo "" >&2
  cmd_reset "$@"
}
