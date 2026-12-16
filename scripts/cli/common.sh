#!/usr/bin/env bash
# shellcheck shell=bash
# scripts/cli/common.sh — bin/demo module: shared helpers: compose, logging, env/venv guards, CPD preflight.
# Sourced by bin/demo (shares its shell, globals and `set -euo pipefail`); never run directly.

# ---------------------------------------------------------------------------
# Compose helper — the stack pins no container names (docker/docker-compose.yml
# assigns none on purpose, so service-name DNS works), so containers are only
# ever addressed by compose SERVICE name from here on, never a literal name.
# ---------------------------------------------------------------------------
COMPOSE_FILE="${REPO_ROOT}/docker/docker-compose.yml"
# Project name is whatever the compose file's top-level `name:` says — volume
# names (reset) are <project>_<volume>, so a second hardcoded copy drifts and
# makes reset silently miss every volume.
COMPOSE_PROJECT="$(awk '/^name:/ {print $2; exit}' "${COMPOSE_FILE}" 2>/dev/null)"
COMPOSE_PROJECT="${COMPOSE_PROJECT:-ibmas-lakehouse-demo}"
_dc() { _cx compose -f "${COMPOSE_FILE}" "$@"; }
# container id of a compose service ("" when it is not running)
_dc_cid() { _dc ps -q "$1" 2>/dev/null | head -1 || true; }

_governance_root_from_csv() {
  if [[ -n "${DEMO_GOVERNANCE_ROOT:-}" ]]; then
    printf '%s\n' "${DEMO_GOVERNANCE_ROOT}"
    return 0
  fi

  local categories_csv="${REPO_ROOT}/governance/ikc/01_categories.csv"
  local python_bin="${PYTHON}"
  [[ -x "${python_bin}" ]] || python_bin="$(command -v python3 || true)"
  if [[ -f "${categories_csv}" && -n "${python_bin}" ]]; then
    "${python_bin}" - "${categories_csv}" <<'PYEOF'
import csv
import sys

with open(sys.argv[1], newline="", encoding="utf-8-sig") as fh:
    for row in csv.DictReader(fh):
        if (row.get("Artifact Type") or "").strip() == "category" and not (row.get("Category") or "").strip():
            print((row.get("Name") or "").strip())
            raise SystemExit(0)
raise SystemExit(1)
PYEOF
    return 0
  fi

  printf '%s\n' "${DEMO_NAME:-Medallion Lakehouse}"
}

# ---------------------------------------------------------------------------
# Shared progress vocabulary (scripts/lib/progress.sh) — step_start/step_tick/
# step_ok/step_fail/step_skip, detail(), demo_banner(). Every Python script
# under scripts/ speaks the same vocabulary via scripts/lib/progress.py; see
# docs/reference/progress-output.md. Sourced here, once, before anything else
# uses it.
# ---------------------------------------------------------------------------
# shellcheck source=scripts/lib/progress.sh
source "${REPO_ROOT}/scripts/lib/progress.sh"

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
info()  { echo "  [demo] $*" >&2; }
ok()    { echo "  [demo] ✓  $*" >&2; }
warn()  { echo "  [demo] ⚠  $*" >&2; }
err()   { echo "  [demo] ✗  $*" >&2; exit 1; }
sep()   { echo "  ────────────────────────────────────────────────────" >&2; }
# A command with no options of its own must reject one instead of silently
# discarding it — "$@" from the dispatch table reaches every cmd_* whether or
# not the command reads it, so a typo like `bin/demo excel --dryrun` (meant
# `--dry-run`) used to run the real thing with no indication the flag was
# ignored.
_reject_args() {
  local cmd="$1"; shift
  if [[ $# -gt 0 ]]; then
    err "'${cmd}' takes no arguments — got: $*"
  fi
}

# _mtime <file...> — the newest modification time among the files, in epoch
# seconds; prints nothing (rc 0) when none is readable. The one mtime helper for
# every module: GNU stat (Linux) and BSD stat (macOS) take different flags, and GNU
# reads BSD's `stat -f %m f` as "file system of '%m' and f" — it prints a block of
# text to stdout and fails, which then reached an arithmetic `-gt` under `set -u`
# and aborted run-all. So the flavour is probed once (GNU first: BSD rejects `-c`
# with stderr only) and only an all-digits value is ever printed.
_MTIME_FLAVOUR=""
_mtime() {
  [[ $# -gt 0 ]] || return 0
  if [[ -z "${_MTIME_FLAVOUR}" ]]; then
    if stat -c %Y / >/dev/null 2>&1; then _MTIME_FLAVOUR=gnu; else _MTIME_FLAVOUR=bsd; fi
  fi
  local out=""
  if [[ "${_MTIME_FLAVOUR}" == "gnu" ]]; then
    out="$(stat -c %Y "$@" 2>/dev/null)" || true
  else
    out="$(stat -f %m "$@" 2>/dev/null)" || true
  fi
  printf '%s\n' "${out}" | awk '/^[0-9]+$/ && $1 > m { m = $1 } END { if (m) print m }'
}

# _is_uint <value> — true for a non-empty all-digits value. Guard every -gt/-ge on a
# value read from a file or a command with it: under `set -u` a stray word in an
# arithmetic context is an "unbound variable" that kills the whole run.
_is_uint() { [[ "${1:-}" =~ ^[0-9]+$ ]]; }

# _env_secure — .env holds the OpenShift password, the CPD API key that never
# expires and the object-store keys. The documented `cp .env.example .env` gives it
# the umask's mode (usually 0644: readable by every local user), so whenever bin/demo
# reads it, group/other bits are removed — with one line saying so. Once per process;
# never fatal (a read-only checkout or a foreign owner just keeps the warning).
_ENV_PERM_CHECKED=0
_env_secure() {
  [[ "${_ENV_PERM_CHECKED}" == "1" ]] && return 0
  _ENV_PERM_CHECKED=1
  local f="${REPO_ROOT}/.env" mode=""
  [[ -f "${f}" && ! -L "${f}" ]] || return 0
  mode="$(LC_ALL=C ls -ld -- "${f}" 2>/dev/null | cut -c1-10)" || mode=""
  [[ ${#mode} -eq 10 ]] || return 0
  # characters 5-10: group rwx + other rwx
  [[ "${mode:4:6}" == "------" ]] && return 0
  if chmod 600 "${f}" 2>/dev/null; then
    warn ".env was readable by other users (${mode}) — set to 0600 (it holds passwords and the API key)"
  else
    warn ".env is readable by other users (${mode}) and could not be changed — run: chmod 600 .env"
  fi
  return 0
}

# _env_get KEY [FILE] — one value out of an env file WITHOUT sourcing it.
# Strips an unquoted inline "# comment" and surrounding quotes (a quoted value
# keeps its '#'). Prints nothing and returns 0 when the key or file is absent,
# so it is safe under `set -e`. Never `cut -d'#'` — that truncates a secret
# that contains one, and hand-parsing that keeps the comment gives a false 401.
# xtrace (--debug) is paused while it runs: every assignment below holds the value.
_env_get() {
  local _xt=0 _rc=0
  if [[ $- == *x* ]]; then _xt=1; set +x; fi
  _env_get_raw "$@" || _rc=$?
  if (( _xt )); then set -x; fi
  return "${_rc}"
}

# _env_has KEY — true when .env has a non-empty KEY. Use it for tests instead of
# [[ -n "$(_env_get KEY)" ]], which puts the value into an xtrace.
_env_has() {
  local _xt=0 _rc=1
  if [[ $- == *x* ]]; then _xt=1; set +x; fi
  if [[ -n "$(_env_get_raw "$@")" ]]; then _rc=0; fi
  if (( _xt )); then set -x; fi
  return "${_rc}"
}

_env_get_raw() {
  local key="$1" file="${2:-${REPO_ROOT}/.env}" line val
  [[ -f "${file}" ]] || return 0
  line="$(grep -E "^[[:space:]]*(export[[:space:]]+)?${key}=" "${file}" 2>/dev/null | tail -1 | tr -d '\r')" || true
  [[ -n "${line}" ]] || return 0
  val="${line#*=}"
  val="${val#"${val%%[![:space:]]*}"}"
  case "${val}" in
    \"*) # double-quoted: \" \\ \$ \` are escapes (what prepare_env.py writes for a value with a quote)
         val="${val#\"}"
         local _o="" _c
         while [[ -n "${val}" ]]; do
           _c="${val:0:1}"; val="${val:1}"
           if [[ "${_c}" == "\\" && "${val:0:1}" =~ [\"\\\$\`] ]]; then _o+="${val:0:1}"; val="${val:1}"
           elif [[ "${_c}" == '"' ]]; then break
           else _o+="${_c}"; fi
         done
         val="${_o}" ;;
    \'*) # single-quoted pieces; 'it'\''s' (bash's way to embed a quote) is one value
         local _o="" _p
         while [[ "${val}" == \'* ]]; do
           val="${val#\'}"; _p="${val%%\'*}"; _o+="${_p}"
           [[ "${val}" == *\'* ]] || break
           val="${val#*\'}"
           if [[ "${val}" == \\\'\'* ]]; then _o+="'"; val="${val#\\\'}"; fi
         done
         val="${_o}" ;;
    *)   val="${val%%[[:space:]]#*}"; val="${val%"${val##*[![:space:]]}"}" ;;
  esac
  printf '%s\n' "${val}"
}

# _env_backup [REASON] — copy .env to .env.backup.YYYYmmdd-HHMMSS (mode 0600)
# unless it equals the newest backup, keep the newest 5, print only the PATH
# (the file holds secrets). Same naming as reset's own backup. DEMO_NO_ENV_BACKUP=1
# disables. Always returns 0 — a failed backup must not block the operation.
# Only timestamped backups (.env.backup.<digits>…) are compared and pruned: a
# hand-made .env.backup.manual.* is the user's, never rotated away.
_env_backup() {
  [[ "${DEMO_NO_ENV_BACKUP:-0}" == "1" ]] && return 0
  local env="${REPO_ROOT}/.env" reason="${1:-}" newest dest old
  [[ -f "${env}" ]] || return 0
  newest="$(ls -1t "${REPO_ROOT}"/.env.backup.[0-9]* 2>/dev/null | head -1)" || true
  if [[ -n "${newest}" ]] && cmp -s "${env}" "${newest}"; then return 0; fi
  dest="${REPO_ROOT}/.env.backup.$(date +%Y%m%d-%H%M%S)"
  local n=0 base="${dest}"
  while [[ -e "${dest}" ]]; do n=$((n + 1)); dest="${base}-${n}"; done  # same-second collision
  ( umask 077; cp "${env}" "${dest}" ) 2>/dev/null || return 0
  chmod 600 "${dest}" 2>/dev/null || true
  ls -1t "${REPO_ROOT}"/.env.backup.[0-9]* 2>/dev/null | sed -n '6,$p' | while IFS= read -r old; do
    rm -f "${old}" 2>/dev/null || true
  done
  echo "  [demo] .env backed up: ${dest#"${REPO_ROOT}"/}${reason:+  (${reason})}" >&2
  return 0
}

# _assume_yes — true under run-all --yes / DEMO_ASSUME_YES=1. For rotate and
# `docker down` style gates ONLY: reset's DELETE gate never consults it.
_assume_yes() { [[ "${DEMO_ASSUME_YES:-0}" == "1" ]]; }

# _load_env — export every .env value. xtrace (--debug) is paused while .env is
# sourced: `set -a; source` traces each assignment, secrets included.
# The oc login is LAZY: only when DEMO_OC_LOGIN=1 (bin/demo sets it for the
# commands that run `oc`: setup, env, upload, reset, delete-all, datastage-*;
# run-all for a real run that includes setup or upload). Everything else — help,
# status, a run-all plan, dbt, governance, catalog — gets the no-network
# _oc_env_cheap, so a dead VPN can never stall it 30-120 s on a login.
_load_env() {
  local _xt=0
  if [[ $- == *x* ]]; then _xt=1; set +x; fi
  if [[ -f "${REPO_ROOT}/.env" ]]; then
    _env_secure
    # A value with &, ;, (, ), a quote... that is not quoted breaks `source` (or worse, runs
    # something). prepare_env.py now quotes what needs it; a hand-edited line is caught here.
    if ! bash -n "${REPO_ROOT}/.env" 2>/dev/null; then
      warn ".env is not valid shell syntax - quote values holding & ; ( ) ' \" \$ (e.g. KEY='pa&ss'); not loaded"
      if (( _xt )); then set -x; fi
      return 0
    fi
    set -a
    # shellcheck disable=SC1091
    source "${REPO_ROOT}/.env"
    set +a
    if [[ "${DEMO_OC_LOGIN:-0}" == "1" ]]; then _oc_env_export; else _oc_env_cheap; fi
  fi
  if (( _xt )); then set -x; fi
  return 0
}

# Every `oc` below this point uses the credentials from .env, never the machine's current
# oc context: a private kubeconfig (.state/kubeconfig) logged in via WXD_OPENSHIFT_API /
# WXD_OC_USER / WXD_OC_PASSWORD (scripts/lib/oc_env.py). Unusable credentials point KUBECONFIG
# at a file that does not exist, so oc fails loudly instead of reaching another cluster.
# Says what it does (it can take a while) and, on failure, why — the reason used to be
# thrown away. Expected first-run gaps (no oc, no API URL, placeholder password) are info.
_oc_env_export() {
  [[ -n "${DEMO_OC_ENV_DONE:-}" ]] && return 0
  command -v oc >/dev/null 2>&1 || return 0
  local _xt=0
  if [[ $- == *x* ]]; then _xt=1; set +x; fi
  local py="${REPO_ROOT}/.venv/bin/python" kc="" errf why=""
  [[ -x "${py}" ]] || py="python3"
  info "oc: checking the .env login to ${WXD_OPENSHIFT_API:-?} ..."
  errf="$(mktemp "${TMPDIR:-/tmp}/demo-oc.XXXXXX" 2>/dev/null)" || errf="/dev/null"
  [[ "${errf}" == "/dev/null" ]] || chmod 600 "${errf}" 2>/dev/null || true
  kc="$("${py}" "${REPO_ROOT}/scripts/lib/oc_env.py" --kubeconfig 2>"${errf}")" || kc=""
  if [[ -z "${kc}" ]]; then
    [[ "${errf}" == "/dev/null" ]] || why="$(tail -1 "${errf}" 2>/dev/null)" || why=""
    case "${why}" in
      *"not installed"*|*"is not set"*|*placeholder*)
        info "oc: ${why} — oc commands will fail until this is fixed" ;;
      *) warn "oc: ${why:-login with the .env credentials failed} — oc commands will fail until this is fixed" ;;
    esac
  fi
  [[ "${errf}" == "/dev/null" ]] || rm -f "${errf}" 2>/dev/null || true
  export KUBECONFIG="${kc:-${REPO_ROOT}/.state/kubeconfig.unusable}"
  export DEMO_OC_ENV_DONE=1
  if (( _xt )); then set -x; fi
  return 0
}

# _oc_env_cheap — the same "never the ambient context" guarantee without a network
# call: the private kubeconfig when it exists and names the .env API server, else
# the unusable path. Sets no DEMO_OC_ENV_DONE, so a later _oc_env_export (or a
# script's own oc_env.use()) still logs in when it really needs oc.
_oc_env_cheap() {
  [[ -n "${DEMO_OC_ENV_DONE:-}" ]] && return 0
  command -v oc >/dev/null 2>&1 || return 0
  local kc="${REPO_ROOT}/.state/kubeconfig" srv="" want="${WXD_OPENSHIFT_API:-}"
  # oc_env.py writes JSON (`"server": "https://…",`); oc itself may rewrite it as YAML
  srv="$(awk '{ gsub(/[",]/, " ")
                for (i = 1; i <= NF; i++) {
                  if ($i == "server" && $(i + 1) == ":") { print $(i + 2); exit }
                  if ($i == "server:") { print $(i + 1); exit } } }' "${kc}" 2>/dev/null)" || srv=""
  if [[ -n "${srv}" && -n "${want}" && "${srv%/}" == "${want%/}" ]]; then
    export KUBECONFIG="${kc}"
  else
    export KUBECONFIG="${REPO_ROOT}/.state/kubeconfig.unusable"
  fi
  return 0
}

_require_venv() {
  if [[ ! -x "${PYTHON}" ]]; then
    # `setup` with no flags also runs `oc login`, which needs a real
    # WXD_OC_PASSWORD. When .env is already populated only the venv is
    # missing, so --no-oc --no-fetch-tokens rebuilds it without the cluster.
    err ".venv not found — run:  bin/demo setup            (first-time setup)
                        or:  bin/demo setup --no-oc --no-fetch-tokens   (.env already filled in)"
  fi
}

_require_env() {
  if [[ ! -f "${REPO_ROOT}/.env" ]]; then
    err ".env not found — run:  cp .env.example .env && chmod 600 .env  then set WXD_OPENSHIFT_API, WXD_OC_USER and WXD_OC_PASSWORD"
  fi
  _env_secure
}

# _preflight_cpd — fail FAST on an unreachable CPD host, before burning a
# whole stage's worth of retries and timeouts on it. Every stage of a full
# run-all ultimately talks to this host; a dropped VPN should stop the run in
# ~8s at the top, not surface ten minutes later as a mysterious dbt
# connection timeout three stages in. This is the CRITICAL half of "check
# services are reachable" — unreachable here is fatal, unlike Marquez/Manta
# (optional lineage backends, already warn-and-continue in dbt_env.sh) or
# Docker (only `bin/demo docker up` needs it, checked there instead).
#
# Silently skipped when .env has no host yet — deriving one is `setup`'s job,
# not a precondition for it, so a legitimate first run is never blocked here.
_preflight_cpd() {
  # Offline / already-verified runs: --skip-preflight (DEMO_SKIP_PREFLIGHT=1) and
  # --skip-cpd-check (DEMO_SKIP_CPD_CHECK=1) drop the reachability probe too.
  [[ "${DEMO_SKIP_PREFLIGHT:-0}" == "1" || "${DEMO_SKIP_CPD_CHECK:-0}" == "1" ]] && return 0
  local host="${WXD_CPD_HOST:-}"
  [[ -z "${host}" ]] && return 0
  info "Preflight: checking ${host} is reachable ..."
  local code
  code="$(curl -sk -o /dev/null -w '%{http_code}' --max-time 8 --connect-timeout 5 \
          "https://${host}/" 2>/dev/null)" || code="000"
  if [[ "${code}" == "000" ]]; then
    err "CPD host unreachable: https://${host}
       Every stage below depends on it — check VPN/network/cluster status
       before running the full pipeline. If the host itself changed, fix
       WXD_CPD_HOST in .env (or delete it to let 'setup' re-derive it)."
  fi
  ok "CPD reachable (HTTP ${code})"
}
