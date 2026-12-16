#!/usr/bin/env bash
# shellcheck shell=bash
# scripts/cli/data.sh — bin/demo module: excel, dbt, docker, ingest, upload, data, spark.
# Sourced by bin/demo (shares its shell, globals and `set -euo pipefail`); never run directly.

# ---------------------------------------------------------------------------
# Command: excel (inner + public wrapper)
# ---------------------------------------------------------------------------
_cmd_excel_inner() {
  local xlsx_dir="${REPO_ROOT}/data/input/excel"
  local found=0
  shopt -s nullglob
  for f in "${xlsx_dir}"/*.xlsx "${xlsx_dir}"/*.xls; do
    found=1
    info "Converting: $(basename "${f}")"
    # Derive a clean seed name from the file stem, stripping leading date prefixes
    # and splitting CamelCase — e.g. "20260526_ComponentState - generated" → "component_state"
    stem="$(basename "${f%.*}")"
    # Split CamelCase: insert _ before each uppercase letter that follows a lowercase
    slug="$(printf '%s' "${stem}" | sed 's/\([a-z]\)\([A-Z]\)/\1_\2/g' | tr '[:upper:]' '[:lower:]')"  # lowercase (bash 3.2 safe)
    slug="${slug// /_}"                       # spaces → _
    slug="${slug//-/_}"                       # hyphens → _
    slug="$(printf '%s' "${slug}" | sed -e 's/^[0-9]*_*//' -e 's/_generated$//' -e 's/__*/_/g' -e 's/^_//;s/_$//')"  # strip date prefix + _generated, normalise
    if [[ -n "${slug}" ]]; then
      "${PYTHON}" "${REPO_ROOT}/scripts/data/excel_to_csv.py" "${f}" --name "${slug}"
    else
      "${PYTHON}" "${REPO_ROOT}/scripts/data/excel_to_csv.py" "${f}"
    fi
  done
  shopt -u nullglob
  [[ $found -eq 1 ]]
}

cmd_excel() {
  _reject_args "excel" "$@"
  _require_venv
  _cmd_excel_inner || info "No Excel files found in data/input/excel/"
}

# ---------------------------------------------------------------------------
# Command: dbt
# ---------------------------------------------------------------------------
cmd_dbt() {
  _require_venv
  _require_env
  # Only the verbs that actually query Presto pay the preflight's latency —
  # `bin/demo dbt --help`/`list`/`deps` have no reason to wait on a network
  # probe first, and `debug` already IS a connectivity check. A help flag anywhere
  # (`bin/demo dbt run --help`) is dbt's own help: no probe either.
  local _dbt_help=false _a
  for _a in "$@"; do
    case "${_a}" in --help|-h) _dbt_help=true; break ;; esac
  done
  if [[ "${_dbt_help}" == "false" ]]; then
    case "${1:-}" in
      run|build|test|seed|snapshot|compile)
        _load_env
        _preflight_cpd
        ;;
    esac
  fi
  # NOT `exec`. This used to exec dbt_env.sh, which replaces the entire
  # bin/demo PROCESS — harmless when `bin/demo dbt ...` is the whole
  # invocation, but fatal from inside cmd_run_all's loop: the exec would
  # terminate bin/demo itself mid-loop, so run-all could never reach
  # governance or catalog after the dbt stage. A plain call with the exit
  # code forwarded behaves identically for the standalone case and correctly
  # for the run-all case.
  # OM_AUTO_INGEST=1: the OpenMetadata hook runs run-ingestion.sh, which should use the
  # container runtime bin/demo chose (CTR_BIN is not exported by runtime.sh).
  local _ctr=""
  if [[ "${OM_AUTO_INGEST:-0}" == "1" ]] && _ctr_ok; then _ctr="${CTR_BIN}"; fi
  CTR_BIN="${_ctr}" "${REPO_ROOT}/scripts/setup/dbt_env.sh" "$@"
}

# ---------------------------------------------------------------------------
# Command: docker
# ---------------------------------------------------------------------------
# Long-running services of the stack (restart: unless-stopped). The one-shot
# jobs (metabase-provision, om-execute-migrate-all) exit by design, so "not
# running" is their normal state and must not count as "needs starting".
_DOCKER_LONG_SERVICES="marquez-db marquez-api marquez-web metabase-db metabase om-mysql om-elasticsearch openmetadata-server om-ingestion"
# Services that read the stack .env values at start — recreated when those change.
_DOCKER_ENV_SERVICES="metabase metabase-provision openmetadata-server om-ingestion"
_DOCKER_FP_FILE="${REPO_ROOT}/.state/stack-env-fp"

_docker_fp_now() {  # fingerprint of the .env keys the stack reads ("" when unavailable)
  declare -F _env_fp >/dev/null 2>&1 || return 0
  # shellcheck disable=SC2086  # _SETUP_STACK_KEYS is a word list by design
  _env_fp ${_SETUP_STACK_KEYS:-} 2>/dev/null || true
}

_docker_fp_stamp() {  # _docker_fp_stamp <fp> — remember what the running stack was started with
  [[ -n "$1" ]] || return 0
  mkdir -p "${REPO_ROOT}/.state" 2>/dev/null || return 0
  { printf '%s\n' "$1" > "${_DOCKER_FP_FILE}.tmp$$" \
      && mv -f "${_DOCKER_FP_FILE}.tmp$$" "${_DOCKER_FP_FILE}"; } 2>/dev/null || true
}

# long-running services that are not (running AND healthy-or-no-healthcheck)
_docker_not_ready() {
  local rows svc state health out=""
  rows="$(_dc ps -a --format '{{.Service}} {{.State}} {{.Health}}' 2>/dev/null || true)"
  for svc in ${_DOCKER_LONG_SERVICES}; do
    state="$(printf '%s\n' "${rows}" | awk -v s="${svc}" '$1==s {print $2; exit}')"
    health="$(printf '%s\n' "${rows}" | awk -v s="${svc}" '$1==s {print $3; exit}')"
    if [[ "${state}" != "running" ]] || { [[ -n "${health}" ]] && [[ "${health}" != "healthy" ]]; }; then
      out="${out}${out:+ }${svc}"
    fi
  done
  printf '%s' "${out}"
}

_docker_wait_healthy() {  # _docker_wait_healthy <secs>
  local limit="$1" waited=0 unhealthy=""
  info "Waiting for services to report healthy (up to ${limit}s) ..."
  while (( waited < limit )); do
    unhealthy="$(_dc ps --format '{{.Name}} {{.Health}}' 2>/dev/null \
                  | awk '$2 != "healthy" && $2 != "" {print $1}')"
    [[ -z "${unhealthy}" ]] && return 0
    sleep 3; waited=$((waited + 3))
  done
  info "still starting after ${waited}s: ${unhealthy//$'\n'/, } — not fatal, check with: bin/demo docker ps"
}

# Published endpoints of the local stacks, one per line:
#   label | compose project | service | container port | default host port | http path ("-" = tcp only)
# The host port is read from the running container (`<runtime> port`); the default is only the fallback
# when the container is not running (the left side of the compose `ports:` mapping).
_docker_endpoint_rows() {
  cat <<'ROWS'
Marquez web UI|main|marquez-web|3000|3002|/
Marquez API|main|marquez-api|5020|5020|/api/v1/namespaces
Marquez admin|main|marquez-api|5022|5022|/healthcheck
Metabase|main|metabase|3000|3003|/api/health
OpenMetadata UI+API|main|openmetadata-server|8585|8595|/api/v1/system/version
OpenMetadata admin|main|openmetadata-server|8586|8596|/healthcheck
OpenMetadata Airflow|main|om-ingestion|8080|8097|/
Elasticsearch|main|om-elasticsearch|9200|9230|/
Elasticsearch transport|main|om-elasticsearch|9300|9330|-
Kafka broker (host listener)|kafka|kafka|29092|39092|-
Kafka schema-registry|kafka|schema-registry|8081|38081|/subjects
Kafka UI (kafbat)|kafka|kafbat-ui|8080|38080|/
Kafka Connect|kafka|kafka-connect|8083|38083|/
ROWS
}

# _docker_host_port <main|kafka> <service> <container port> <default> - the published 127.0.0.1 port
_docker_host_port() {
  local proj="$1" svc="$2" cport="$3" def="$4" cid="" hp="" pname="${COMPOSE_PROJECT}"
  [[ "${proj}" == "kafka" ]] && pname="${KAFKA_PROJECT:-ibmas-lakehouse-demo-kafka-addon}"
  if _ctr_ok; then
    cid="$(_ctr_try "${CTR_BIN}" ps -q --filter "label=com.docker.compose.project=${pname}" \
             --filter "label=com.docker.compose.service=${svc}" 2>/dev/null | head -1)" || cid=""
    if [[ -n "${cid}" ]]; then
      hp="$(_ctr_try "${CTR_BIN}" port "${cid}" "${cport}/tcp" 2>/dev/null | head -1)" || hp=""
      hp="${hp##*:}"
    fi
  fi
  if [[ "${hp}" =~ ^[0-9]+$ ]]; then printf '%s' "${hp}"; else printf '%s' "${def}"; fi
}

# _docker_show_urls - read-only table of every published endpoint. STDOUT: it is data, not progress.
_docker_show_urls() {
  local label proj svc cport def path hp url code netnote up=0 total=0
  printf '\n  %-28s %-26s %-14s %-36s %s\n' "SERVICE" "URL (host)" "HOST->CONT" "IN-NETWORK (containers)" "ANSWERS"
  printf '  %s\n' "$(printf '%.0s-' {1..115})"
  while IFS='|' read -r label proj svc cport def path; do
    [[ -n "${label}" ]] || continue
    hp="$(_docker_host_port "${proj}" "${svc}" "${cport}" "${def}")"
    netnote=""; [[ "${proj}" == "kafka" ]] && netnote=" [kafka net]"
    if [[ "${path}" == "-" ]]; then
      url="127.0.0.1:${hp} (tcp)"
      if (exec 3<>"/dev/tcp/127.0.0.1/${hp}") 2>/dev/null; then code="open"; else code="closed"; fi
    else
      url="http://localhost:${hp}"
      code="$(curl -s -o /dev/null -m 3 -w '%{http_code}' "http://127.0.0.1:${hp}${path}" 2>/dev/null)" || true
      if [[ -z "${code}" || "${code}" == "000" ]]; then code="no answer"; fi
    fi
    total=$((total + 1))
    case "${code}" in 2*|3*|401|403|open) up=$((up + 1)) ;; esac
    printf '  %-28s %-26s %-14s %-36s %s\n' "${label}" "${url}" "${hp}->${cport}" "${svc}:${cport}${netnote}" "${code}"
  done < <(_docker_endpoint_rows)
  printf '\n  %s of %s endpoints answer. All bound to 127.0.0.1. Logins: bin/demo docker urls --show-credentials\n\n' "${up}" "${total}"
}

# _docker_show_credentials - the login of every service with a UI, printed to STDOUT only.
# bin/demo logs STDERR (secrets masked) and never stdout, so the password stays out of logs/.
# Values come from .env through _env_get (inline "# comment" stripped), else the compose defaults.
_docker_show_credentials() {
  local mb_email mb_pw mb_src="from .env: MB_SETUP_PASSWORD"
  mb_email="$(_env_get MB_SETUP_EMAIL 2>/dev/null || true)"; mb_email="${mb_email:-admin@admin.com}"
  mb_pw="$(_env_get MB_SETUP_PASSWORD 2>/dev/null || true)"
  if [[ -z "${mb_pw}" ]]; then mb_pw="admin12345"; mb_src="compose default, MB_SETUP_PASSWORD not set in .env"; fi
  local f="%-24s %-28s %-24s %s\n"
  printf '\n  Logins (explicitly requested: terminal only, never written to logs/)\n'
  printf "  ${f}" "SERVICE" "URL" "USERNAME" "PASSWORD"
  printf '  %s\n' "$(printf '%.0s-' {1..115})"
  printf "  ${f}" "Metabase" "http://localhost:$(_docker_host_port main metabase 3000 3003)" "${mb_email}" "${mb_pw}  (${mb_src})"
  printf "  ${f}" "OpenMetadata" "http://localhost:$(_docker_host_port main openmetadata-server 8585 8595)" "admin@open-metadata.org" "admin  (OpenMetadata default)"
  printf "  ${f}" "OpenMetadata Airflow" "http://localhost:$(_docker_host_port main om-ingestion 8080 8097)" "admin" "admin  (ingestion image default AIRFLOW_ADMIN_USER/PASSWORD)"
  printf "  ${f}" "Marquez UI" "http://localhost:$(_docker_host_port main marquez-web 3000 3002)" "no login" "-"
  printf "  ${f}" "Marquez API" "http://localhost:$(_docker_host_port main marquez-api 5020 5020)" "no login" "-"
  printf "  ${f}" "Elasticsearch" "http://localhost:$(_docker_host_port main om-elasticsearch 9200 9230)" "no login" "- (xpack security off)"
  printf "  ${f}" "Kafka UI (kafbat)" "http://localhost:$(_docker_host_port kafka kafbat-ui 8080 38080)" "no login" "-"
  printf "  ${f}" "Schema registry" "http://localhost:$(_docker_host_port kafka schema-registry 8081 38081)" "no login" "-"
  printf "  ${f}" "Kafka Connect" "http://localhost:$(_docker_host_port kafka kafka-connect 8083 38083)" "no login" "-"
  printf "  ${f}" "Kafka broker" "127.0.0.1:$(_docker_host_port kafka kafka 29092 39092)" "no login" "- (PLAINTEXT)"
  printf '\n  Not published to the host (container-internal): marquez-db marquez/marquez, metabase-db metabase/metabase,\n'
  printf '  om-mysql root/password and openmetadata_user/openmetadata_password.\n\n'
}

_docker_urls() {  # _docker_urls <show-credentials 0|1>
  ok "Services:"
  ok "  Marquez lineage UI  → http://localhost:3002"
  ok "  Metabase BI         → http://localhost:3003"
  ok "  OpenMetadata        → http://localhost:8595"
  ok "  OM Airflow          → http://localhost:8097"
  if [[ "$1" == "1" ]]; then
    _docker_show_credentials
  else
    info "logins: bin/demo docker up --show-credentials · all endpoints and their state: bin/demo docker up --show-urls"
  fi
}

# _docker_require — a runtime whose daemon answers AND its compose: the whole job of
# up/restart/pull. Says which part is missing (CTR_WHY), not compose's generic error.
_docker_require() {
  if ! _ctr_ok; then
    err "${CTR_WHY:-No container runtime is running (docker or podman)} — start OrbStack / Docker
       Desktop / the podman machine and retry, or set DEMO_CONTAINER_CLI=docker|podman.
       Nothing else needs it: dbt/lineage emission to Marquez degrades to a warning."
  fi
  _ctr_compose_ok || err "\`${CTR_BIN} compose\` is not available — install the compose plugin (OrbStack/Docker Desktop include it; podman: brew install podman-compose, or a docker-compose provider)"
}

# _docker_mb_password — a NEW stack gets a random Metabase admin password instead of
# the published default admin12345 (published on every interface before the ports
# were bound to 127.0.0.1). Only when .env has no MB_SETUP_PASSWORD AND no Metabase
# database volume exists yet: an existing Metabase keeps the password it was set up
# with (metabase-repair and rotate still try admin12345 for those). Written to .env
# (backed up first) and exported for compose; the value is never printed.
_docker_mb_password() {
  [[ -f "${REPO_ROOT}/.env" ]] || return 0
  _env_has MB_SETUP_PASSWORD && return 0
  [[ -n "${MB_SETUP_PASSWORD:-}" ]] && return 0          # given on the command line
  # inspect must ANSWER "no such volume": an unanswered probe is not "absent"
  local vol="${COMPOSE_PROJECT}_metabase-db-data" out="" py pw=""
  if out="$(_ctr_try "${CTR_BIN}" volume inspect "${vol}" 2>&1)"; then return 0; fi
  case "${out}" in *[Nn]o\ such*|*not\ found*|*"no such volume"*) ;; *) return 0 ;; esac
  py="$(_demo_python)" || return 0
  pw="$("${py}" -c 'import secrets; print(secrets.token_urlsafe(18))' 2>/dev/null)" || return 0
  [[ ${#pw} -ge 16 ]] || return 0
  _env_backup "metabase password" || true
  if printf '\n# Metabase admin password, generated by bin/demo docker up for a new stack\nMB_SETUP_PASSWORD=%s\n' "${pw}" \
       >>"${REPO_ROOT}/.env" 2>/dev/null; then
    export MB_SETUP_PASSWORD="${pw}"
    info "new Metabase stack: a random admin password was written to .env (MB_SETUP_PASSWORD)"
  fi
  return 0
}

_docker_up() {
  local no_wait=0 wait_secs=60 do_pull=0 recreate=0 show_creds=0 show_urls=0
  local -a passthru=()
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --no-wait)          no_wait=1 ;;
      --wait)             [[ "${2:-}" =~ ^[0-9]+$ ]] || err "--wait needs a number of seconds"
                          wait_secs="$2"; shift ;;
      --wait=*)           wait_secs="${1#--wait=}"
                          [[ "${wait_secs}" =~ ^[0-9]+$ ]] || err "--wait needs a number of seconds" ;;
      --pull)             do_pull=1 ;;
      --recreate)         recreate=1 ;;
      --show-credentials) show_creds=1 ;;
      --show-urls)        show_urls=1 ;;
      *)                  passthru+=("$1") ;;
    esac
    shift
  done
  # `up --show-urls` alone is a read-only table: nothing is started, no runtime is required and
  # bin/demo takes no run lock for exactly this form.
  if [[ "${show_urls}" == "1" && "${no_wait}${do_pull}${recreate}${show_creds}" == "0000" \
        && "${wait_secs}" == "60" && ${#passthru[@]} -eq 0 ]]; then
    _docker_show_urls
    return 0
  fi
  # Critical, not optional: this command's entire job is starting these
  # containers, so a Docker daemon that isn't running (or a CLI without compose)
  # gets a clear error here rather than `docker compose` failing with its own
  # generic message.
  _docker_require

  local first_create=0
  [[ -z "$(_dc_cid metabase)" ]] && first_create=1
  if [[ "${first_create}" == "1" ]]; then _docker_mb_password; fi

  # Did the .env values the stack reads change since it was started? Then the
  # running containers hold stale ones and must be recreated, not just kept.
  local fp_now fp_prev="" stale=0
  fp_now="$(_docker_fp_now)"
  [[ -f "${_DOCKER_FP_FILE}" ]] && fp_prev="$(head -1 "${_DOCKER_FP_FILE}" 2>/dev/null || true)"
  if [[ -n "${fp_prev}" && -n "${fp_now}" && "${fp_prev}" != "${fp_now}" && "${first_create}" == "0" ]]; then
    stale=1
  fi

  if [[ "${do_pull}" == "1" ]]; then
    info "Pulling images ..."
    _dc pull || info "pull failed — continuing with the local images"
  fi

  local not_ready
  not_ready="$(_docker_not_ready)"
  if [[ "${recreate}" == "0" && "${stale}" == "0" && -z "${not_ready}" && ${#passthru[@]} -eq 0 ]]; then
    ok "All stack services already running and healthy — nothing to start"
    _docker_fp_stamp "${fp_now}"
    _docker_urls "${show_creds}"
    if [[ "${show_urls}" == "1" ]]; then _docker_show_urls; fi
    return 0
  fi

  if [[ "${stale}" == "1" ]]; then
    info ".env values used by Metabase/OpenMetadata changed — recreating: ${_DOCKER_ENV_SERVICES}"
    # shellcheck disable=SC2086
    _dc up -d --force-recreate ${_DOCKER_ENV_SERVICES} >&2 \
      || err "compose recreate failed — see the output above for which service"
  fi
  info "Starting Marquez + Metabase + OpenMetadata${not_ready:+ (not ready: ${not_ready})} ..."
  local -a up_args=(up -d)
  [[ "${recreate}" == "1" ]] && up_args+=(--force-recreate)
  if ! _dc "${up_args[@]}" ${passthru[@]+"${passthru[@]}"}; then
    err "compose up failed — see the output above for which service"
  fi
  # `up -d` returns as soon as the containers exist, not once they pass
  # their healthchecks — claiming success before that is how "it's
  # started" and "curl: connection refused two seconds later" coexist.
  # A container with no healthcheck reports Health="" and is not waited on.
  if [[ "${no_wait}" == "0" ]]; then
    _docker_wait_healthy "${wait_secs}"
  fi
  _docker_fp_stamp "${fp_now}"
  # Passwords only on first creation or when asked for.
  [[ "${first_create}" == "1" ]] && show_creds=1
  _docker_urls "${show_creds}"
  if [[ "${show_urls}" == "1" ]]; then _docker_show_urls; fi
  return 0
}

_docker_down() {
  local destructive=0 yes=0
  local -a args=()
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --yes|-y)            yes=1 ;;
      -v|--volumes)        destructive=1; args+=("$1") ;;
      --rmi|--rmi=*)       destructive=1; args+=("$1") ;;
      *)                   args+=("$1") ;;
    esac
    shift
  done
  if [[ "${destructive}" == "1" ]]; then
    # Volumes hold the Metabase/OpenMetadata/Marquez databases; images cost a
    # re-download. DEMO_ASSUME_YES is deliberately NOT enough here: only an
    # explicit --yes on this command, or a typed DELETE at a terminal.
    info "docker down with -v/--volumes/--rmi DELETES stack volumes (${COMPOSE_PROJECT}_*) and/or images"
    if [[ "${yes}" != "1" ]]; then
      if [[ -t 0 && -t 2 ]]; then
        local answer=""
        printf '  Type DELETE to continue: ' >&2
        read -r answer || answer=""
        [[ "${answer}" == "DELETE" ]] || err "aborted — nothing was removed"
      else
        err "refusing -v/--volumes/--rmi without --yes (non-interactive) — add --yes to confirm"
      fi
    fi
  fi
  info "Stopping services ..."
  _dc down ${args[@]+"${args[@]}"}
  rm -f "${_DOCKER_FP_FILE}" 2>/dev/null || true
}

cmd_docker() {
  local sub="${1:-up}"
  shift || true
  # The compose file interpolates the few .env values each service needs
  # (no service gets the whole .env any more), so they must be exported first.
  _load_env
  case "${sub}" in
    up)       _docker_up "$@" ;;
    down)     _docker_down "$@" ;;
    restart)
      _docker_require
      info "Restarting services ${*:-(all)} ..."
      _dc restart "$@"
      ;;
    pull)
      _docker_require
      info "Pulling images ${*:-(all)} ..."
      _dc pull "$@"
      ;;
    logs)
      _dc logs -f "$@"
      ;;
    urls)     # read-only: the endpoint table; --show-credentials adds the logins
      local _u_creds=0 _u_a
      for _u_a in "$@"; do
        case "${_u_a}" in
          --show-credentials) _u_creds=1 ;;
          *) err "docker urls: unknown option ${_u_a}  (--show-credentials)" ;;
        esac
      done
      _docker_show_urls
      if [[ "${_u_creds}" == "1" ]]; then _docker_show_credentials; fi
      ;;
    ps|status)
      _dc ps "$@"
      ;;
    *)
      err "Unknown docker subcommand: ${sub}  (up | down | restart | pull | logs | ps | urls)"
      ;;
  esac
}

# ---------------------------------------------------------------------------
# .env loading, once — cmd_* may be called several times in one run-all shell.
# Reloaded when .env changed since (setup/rotate rewrite it mid-run).
# ---------------------------------------------------------------------------
_DATA_ENV_STAMP=""
_load_env_once() {
  local stamp=""
  stamp="$(_mtime "${REPO_ROOT}/.env")"
  if [[ -z "${_DATA_ENV_STAMP}" || "${stamp}" != "${_DATA_ENV_STAMP}" ]]; then
    _load_env
    _DATA_ENV_STAMP="${stamp}"
  fi
}

# _has_arg <flag> args... — is one of the args exactly <flag>?
_has_arg() {
  local want="$1" a; shift
  for a in "$@"; do [[ "${a}" == "${want}" ]] && return 0; done
  return 1
}

# ---------------------------------------------------------------------------
# Command: ingest  (cpdctl native ingestion — pre-dbt step)
#   --force      reload every table (DROP + ingest)
#   --keep-data  never DROP; skip tables that exist
#   --check      plan only; exit 0 = current, 3 = would load
# ---------------------------------------------------------------------------
cmd_ingest() {
  _require_venv
  _require_env
  _load_env_once
  local checking=0 status_only=0
  _has_arg --check "$@" && checking=1
  _has_arg --status "$@" && status_only=1
  # cpdctl is only needed for the actual submit/status path — a plan (--check)
  # talks to Presto alone. Skip the lookup entirely when it is already usable.
  if [[ "${checking}" == "0" ]] && ! command -v cpdctl &>/dev/null; then
    if [[ -x "${REPO_ROOT}/bin/cpdctl" ]]; then
      export PATH="${REPO_ROOT}/bin:${PATH}"
    else
      info "cpdctl not found — attempting auto-install ..."
      _install_cpdctl || err "cpdctl required. Install from https://github.com/IBM/cpdctl/releases"
    fi
  fi
  if [[ "${checking}" == "1" ]]; then
    info "Checking raw tables against the local CSVs (no changes) ..."
  elif [[ "${status_only}" == "1" ]]; then
    info "Reading ingestion job status ..."
  elif _has_arg --force "$@" || [[ "${WXD_INGEST_FORCE:-}" == "1" ]]; then
    info "Reloading ALL raw tables (--force: DROP + ingest) ..."
  elif _has_arg --keep-data "$@"; then
    info "Loading missing raw tables only (--keep-data: nothing is dropped) ..."
  else
    info "Loading raw tables — tables that already match their CSV are skipped (--force reloads all) ..."
  fi
  local rc=0
  "${PYTHON}" "${REPO_ROOT}/scripts/ingest/cpdctl_ingest.py" "$@" || rc=$?
  return "${rc}"
}

# ---------------------------------------------------------------------------
# Command: upload (uploads CSV data + Spark app to MinIO)
#   --force      re-upload everything     --check   plan only (0 current, 3 would upload)
# ---------------------------------------------------------------------------
cmd_upload() {
  _require_venv
  _require_env
  # .env first: it also pins every oc call (MinIO secret, port-forward) to the
  # private .env login (_oc_env_export), never the machine's current context.
  _load_env_once
  if _has_arg --check "$@"; then
    info "Comparing local data assets with MinIO (no upload) ..."
  elif _has_arg --force "$@" || _has_arg --force-upload "$@" || [[ "${WXD_UPLOAD_FORCE:-}" == "1" ]]; then
    info "Re-uploading ALL data assets (CSVs + Spark app) to MinIO (--force) ..."
  else
    info "Syncing data assets (CSVs + Spark app) to MinIO — unchanged files are skipped (--force re-uploads all) ..."
  fi
  local rc=0
  "${PYTHON}" "${REPO_ROOT}/scripts/data/upload_assets.py" "$@" || rc=$?
  return "${rc}"
}

# ---------------------------------------------------------------------------
# Command: data  (one screen: what is local, what was uploaded/ingested)
#   bin/demo data status [--no-remote]
# ---------------------------------------------------------------------------
_data_state_report() {
  "${PYTHON}" - "${REPO_ROOT}" <<'PYEOF' >&2
import json, sys, time
from pathlib import Path
root = Path(sys.argv[1])

def age(ts):
    if not isinstance(ts, (int, float)):
        return "unknown age"
    s = max(0, int(time.time() - ts))
    for unit, n in (("d", 86400), ("h", 3600), ("m", 60)):
        if s >= n:
            return f"{s // n}{unit} ago"
    return f"{s}s ago"

def load(name):
    try:
        return json.loads((root / ".state" / name).read_text())
    except (OSError, ValueError):
        return None

print("  Local CSVs (01-dbt/seeds/raw_*.csv)")
seeds = sorted((root / "01-dbt" / "seeds").glob("raw_*.csv"))
if not seeds:
    print("    none - run: bin/demo setup")
for p in seeds:
    print(f"    {p.name:<36} {p.stat().st_size:>10} bytes")
up = load("upload.json")
print("  Upload state (.state/upload.json)")
if up is None:
    print("    no record - the next upload sends everything")
else:
    print(f"    last result: {up.get('last_result', '?')}, {age(up.get('ts'))}, "
          f"{len(up.get('files', {}))} object(s) tracked -> s3://{up.get('bucket')}/{up.get('prefix')}")
ing = load("ingest.json")
print("  Ingest state (.state/ingest.json)")
if ing is None:
    print("    no record - the next ingest loads every table")
else:
    print(f"    last result: {ing.get('last_result', '?')}, {age(ing.get('ts'))}")
    for name, rec in sorted((ing.get("tables") or {}).items()):
        print(f"    {name:<36} {rec.get('rows', '?')!s:>8} rows, {age(rec.get('ts'))}")
PYEOF
}

cmd_data() {
  local sub="${1:-status}" remote=1
  shift || true
  case "${sub}" in
    status) ;;
    *) err "Unknown data subcommand: ${sub}  (status [--no-remote])" ;;
  esac
  local a
  for a in "$@"; do
    case "${a}" in
      --no-remote) remote=0 ;;
      *) err "data status: unknown option ${a}  (--no-remote)" ;;
    esac
  done
  _require_venv
  demo_banner "Data status" "Repo|${REPO_ROOT}"
  _data_state_report
  if [[ "${remote}" == "0" ]]; then
    info "remote comparison skipped (--no-remote)"
    return 0
  fi
  _require_env
  _load_env_once
  local rc=0
  sep
  info "upload vs MinIO:"
  cmd_upload --check || rc=$?
  case "${rc}" in
    0) ok "upload: everything current" ;;
    3) info "upload: something would be uploaded  ->  bin/demo upload" ;;
    *) info "upload: check failed (exit ${rc})" ;;
  esac
  rc=0
  sep
  info "raw tables vs local CSVs:"
  cmd_ingest --check || rc=$?
  case "${rc}" in
    0) ok "ingest: every raw table current" ;;
    3) info "ingest: something would be loaded  ->  bin/demo ingest --wait" ;;
    *) info "ingest: check failed (exit ${rc})" ;;
  esac
  return 0
}

# ---------------------------------------------------------------------------
# Command: spark
# ---------------------------------------------------------------------------
cmd_spark() {
  _require_venv
  _require_env
  local sub="${1:-help}"
  shift || true
  case "${sub}" in
    upload)
      # Backward compatibility - redirect to new upload command
      info "⚠️  'bin/demo spark upload' is deprecated — use 'bin/demo upload' instead"
      cmd_upload "$@"
      ;;
    submit)
      # Dry run unless asked: --submit, or WXD_SPARK_DRY_RUN=false given on THIS
      # command line. The copy in .env is not a request (setup used to write
      # `false` for everyone), so it is kept away from submit_job.py, which reads
      # its caller's value before loading .env itself.
      local caller_dry="${WXD_SPARK_DRY_RUN-}" caller_set="${WXD_SPARK_DRY_RUN+1}" mode="dry-run"
      _load_env
      if [[ -n "${caller_set}" ]]; then export WXD_SPARK_DRY_RUN="${caller_dry}"; else unset WXD_SPARK_DRY_RUN; fi
      case "$(printf '%s' "${caller_dry}" | tr '[:upper:]' '[:lower:]')" in
        0|false|no) mode="SUBMIT" ;;
      esac
      if _has_arg --submit "$@"; then mode="SUBMIT"; fi
      if _has_arg --dry-run "$@" || _has_arg --validate-config "$@"; then mode="dry-run"; fi
      info "Spark application, mode: ${mode}$([[ "${mode}" == "dry-run" ]] && echo ' (--submit to really submit)') ..."
      "${PYTHON}" "${REPO_ROOT}/scripts/spark/submit_job.py" "$@"
      ;;
    relay)
      # Spark sends its OpenLineage events to ONE backend (the OpenShift Marquez; the composite transport
      # delivers nothing here). This copies that run's captured events to Manta afterwards, once each.
      _load_env
      "${PYTHON}" "${REPO_ROOT}/scripts/lineage/relay_spark_lineage.py" "$@"
      ;;
    status)
      # The id is optional: check_status.py falls back to WXD_SPARK_APPLICATION_ID, then the last
      # submit (.state/spark-last.json). Exit: 0 FINISHED, 1 failed/error, 3 still running.
      local app_id="" last_id=""
      if [[ $# -gt 0 && "${1}" != -* ]]; then app_id="${1}"; shift; fi
      if [[ -z "${app_id}" && -z "${WXD_SPARK_APPLICATION_ID:-}" && -f "${REPO_ROOT}/.state/spark-last.json" ]]; then
        last_id="$("${PYTHON}" -c 'import json,sys;print(json.load(open(sys.argv[1])).get("application_id") or "")' "${REPO_ROOT}/.state/spark-last.json" 2>/dev/null || true)"
      fi
      if [[ -z "${app_id}" && -z "${last_id}" && -z "${WXD_SPARK_APPLICATION_ID:-}" ]]; then
        err "Usage: bin/demo spark status [application_id]  (no id given and none recorded in .state/spark-last.json)"
      fi
      info "Checking Spark application status: ${app_id:-${WXD_SPARK_APPLICATION_ID:-${last_id} (last submit)}} ..."
      _load_env
      "${PYTHON}" "${REPO_ROOT}/scripts/spark/check_status.py" ${app_id:+"${app_id}"} "$@"
      ;;
    monitor)
      # Read-only local web UI over the engine REST API, the Spark UI proxy and `oc`.
      # No action word = foreground until Ctrl-C. start|stop|restart|status manage a background copy
      # (.state/spark-monitor.pid, log logs/spark-monitor.log). Takes no run lock (read-only).
      _load_env
      local act="" mport="${WXD_SPARK_MONITOR_PORT:-8791}" a
      case "${1:-}" in start|stop|restart|status) act="$1"; shift ;; esac
      for ((a = 1; a <= $#; a++)); do [[ "${!a}" == "--port" ]] && { local n=$((a + 1)); mport="${!n:-${mport}}"; }; done
      local pidf="${REPO_ROOT}/.state/spark-monitor.pid" mlog="${REPO_ROOT}/logs/spark-monitor.log" mpid=""
      _spark_monitor_pid() {
        mpid=""
        [[ -f "${pidf}" ]] && mpid="$(tr -dc '0-9' < "${pidf}")"
        # only ours: the pid must be alive AND be this repo's server.py (never a recycled pid)
        if [[ -n "${mpid}" ]] && ps -p "${mpid}" -o command= 2>/dev/null | grep -q "spark/monitor/server.py"; then return 0; fi
        mpid=""; return 1
      }
      _spark_monitor_stop() {
        if _spark_monitor_pid; then
          kill "${mpid}" 2>/dev/null || true
          local _; for _ in 1 2 3 4 5 6 7 8 9 10; do kill -0 "${mpid}" 2>/dev/null || break; sleep 0.5; done
          kill -0 "${mpid}" 2>/dev/null && kill -9 "${mpid}" 2>/dev/null || true
          rm -f "${pidf}"; info "Spark monitor stopped (pid ${mpid})"
        else
          rm -f "${pidf}"; info "Spark monitor is not running (nothing of ours on file)"
        fi
      }
      _spark_monitor_start() {
        if _spark_monitor_pid; then info "Spark monitor already running (pid ${mpid}) → http://127.0.0.1:${mport}/"; return 0; fi
        if lsof -nP -iTCP:"${mport}" -sTCP:LISTEN >/dev/null 2>&1; then
          err "port ${mport} is taken by something that is not this monitor — free it or use --port N (lsof -nP -iTCP:${mport})"
        fi
        mkdir -p "${REPO_ROOT}/.state" "${REPO_ROOT}/logs"
        nohup "${PYTHON}" "${REPO_ROOT}/scripts/spark/monitor/server.py" --no-open "$@" >> "${mlog}" 2>&1 &
        mpid=$!; echo "${mpid}" > "${pidf}"; chmod 600 "${pidf}" 2>/dev/null || true
        local _; for _ in 1 2 3 4 5 6 7 8 9 10 11 12; do
          kill -0 "${mpid}" 2>/dev/null || { rm -f "${pidf}"; err "Spark monitor exited at start — see ${mlog}"; }
          curl -s -m 2 -o /dev/null "http://127.0.0.1:${mport}/" && break; sleep 0.5
        done
        info "Spark monitor started (pid ${mpid}) → http://127.0.0.1:${mport}/   log: logs/spark-monitor.log   stop: bin/demo spark monitor stop"
      }
      case "${act}" in
        start)   _spark_monitor_start "$@" ;;
        stop)    _spark_monitor_stop ;;
        restart) _spark_monitor_stop; _load_env; _spark_monitor_start "$@" ;;
        status)
          if _spark_monitor_pid; then info "Spark monitor running (pid ${mpid}) → http://127.0.0.1:${mport}/"
          elif lsof -nP -iTCP:"${mport}" -sTCP:LISTEN >/dev/null 2>&1; then info "port ${mport} is in use by a process that is not a tracked monitor (started in a terminal? stop it there with Ctrl-C)"; exit 3
          else info "Spark monitor is not running"; exit 3; fi ;;
        *) "${PYTHON}" "${REPO_ROOT}/scripts/spark/monitor/server.py" "$@" ;;
      esac
      ;;
    *)
      echo "  spark subcommands:" >&2
      echo "    submit              — Spark job dry run (--submit to really run)" >&2
      echo "    relay               — copy the last run's captured lineage events to Manta (once each)" >&2
      echo "    status [app_id]     — Spark job state (default: last submit); exit 0 FINISHED, 1 failed, 3 running" >&2
      echo "    monitor [start|stop|restart|status] — local web UI: running / completed / failed applications" >&2
      echo "" >&2
      echo "  Note: 'spark upload' is deprecated → use 'bin/demo upload' instead" >&2
      ;;
  esac
}
