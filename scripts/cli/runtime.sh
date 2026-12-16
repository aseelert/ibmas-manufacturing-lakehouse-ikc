#!/usr/bin/env bash
# shellcheck shell=bash
# shellcheck disable=SC2034  # CTR_LABEL / DEMO_RA_STAGE are read from other modules
# scripts/cli/runtime.sh — bin/demo module: container runtime, run lock, run log, status file, exit handler.
# Sourced by bin/demo (shares its shell, globals and `set -euo pipefail`); never run directly.

# ---------------------------------------------------------------------------
# Container runtime — docker (incl. OrbStack, Docker Desktop, Colima) or podman
# ---------------------------------------------------------------------------
# One decision, made once, used everywhere: `_cx <args>` runs the chosen CLI.
#   DEMO_CONTAINER_CLI=docker|podman   forces the choice (still probed: its daemon must answer)
#   otherwise: the first of docker, podman whose daemon actually answers
# A CLI that is installed but whose daemon is down is NOT selected — that is
# the usual "OrbStack not started" state, and picking it would make every
# later call fail with its own generic message.
# Every probe is capped (_ctr_try): a wedged daemon hangs `docker info` forever.
CTR_BIN=""        # chosen CLI ("" = none usable)
CTR_LABEL=""      # human label, e.g. "docker (OrbStack)"
CTR_WHY=""        # why none was chosen ("" when CTR_BIN is set)
_CTR_DECIDED=0

# _ctr_try <cmd...> — run a probe with a hard cap (exit 124 on timeout): 6 s, or
# CTR_TRY_SECS for a call that legitimately takes longer (`compose ps`).
# A watchdog fork, not `alarm; exec`: docker/podman are Go programs, and the Go
# runtime ignores SIGALRM, so an inherited alarm never stops them. Without perl
# the call is unbounded, which is no worse than before.
_ctr_try() {
  local secs="${CTR_TRY_SECS:-6}"
  [[ "${secs}" =~ ^[0-9]+$ ]] || secs=6
  if command -v perl >/dev/null 2>&1; then
    perl -e '
      my $t = shift; my $p = fork; exit 127 unless defined $p;
      if (!$p) { exec @ARGV; exit 127 }
      $SIG{ALRM} = sub { kill "TERM", $p; sleep 1; kill "KILL", $p; waitpid($p, 0); exit 124 };
      alarm $t; waitpid($p, 0); alarm 0;
      exit(($? & 127) ? 128 + ($? & 127) : $? >> 8);' "${secs}" "$@"
  else
    "$@"
  fi
}

_ctr_detect() {
  _CTR_DECIDED=1
  local cand
  if [[ -n "${DEMO_CONTAINER_CLI:-}" ]]; then
    if ! command -v "${DEMO_CONTAINER_CLI}" >/dev/null 2>&1; then
      CTR_WHY="DEMO_CONTAINER_CLI=${DEMO_CONTAINER_CLI} is not installed"; return 0
    fi
    if ! _ctr_try "${DEMO_CONTAINER_CLI}" info >/dev/null 2>&1; then
      CTR_WHY="DEMO_CONTAINER_CLI=${DEMO_CONTAINER_CLI}: its daemon/machine is not answering"; return 0
    fi
    CTR_BIN="${DEMO_CONTAINER_CLI}"
  else
    local down=""
    for cand in docker podman; do
      command -v "${cand}" >/dev/null 2>&1 || continue
      if _ctr_try "${cand}" info >/dev/null 2>&1; then CTR_BIN="${cand}"; break; fi
      down+="${down:+ and }${cand}"
    done
    # installed but not answering (OrbStack not started, wedged daemon) reads differently
    # from nothing installed — say which
    if [[ -z "${CTR_BIN}" && -n "${down}" ]]; then
      CTR_WHY="${down} installed, but not answering (daemon/machine down or hung)"
    elif [[ -z "${CTR_BIN}" ]]; then
      CTR_WHY="no container runtime installed (docker / podman)"
    fi
  fi
  [[ -n "${CTR_BIN}" ]] || return 0
  local os ctx
  os="$(_ctr_try "${CTR_BIN}" info --format '{{.OperatingSystem}}' 2>/dev/null || true)"
  ctx="$(_ctr_try "${CTR_BIN}" context show 2>/dev/null || true)"
  CTR_LABEL="${CTR_BIN}"
  case "${os} ${ctx}" in
    *[Oo]rb[Ss]tack*|*orbstack*) CTR_LABEL="${CTR_BIN} (OrbStack)" ;;
    *"Docker Desktop"*|*desktop-linux*) CTR_LABEL="${CTR_BIN} (Docker Desktop)" ;;
    *[Cc]olima*|*colima*) CTR_LABEL="${CTR_BIN} (Colima)" ;;
  esac
}

# _ctr_ok — true when a container runtime is usable. Cheap after the first call.
_ctr_ok() {
  [[ "${_CTR_DECIDED}" == "1" ]] || _ctr_detect
  [[ -n "${CTR_BIN}" ]]
}

# _ctr_compose_ok — true when the chosen CLI also has `compose` (plain podman or a
# docker CLI without the plugin has none; `docker up` should say so, not fail in compose).
_ctr_compose_ok() {
  _ctr_ok && _ctr_try "${CTR_BIN}" compose version >/dev/null 2>&1
}

# _cx <args...> — run the chosen container CLI. Fails (rc 127) with a clear
# message when there is none, instead of letting a bare `docker` say "not found"
# or "cannot connect to the daemon" three stages in.
_cx() {
  _ctr_ok || { echo "  [demo] ✗  ${CTR_WHY:-no container runtime is running (docker / podman)} — start OrbStack/Docker Desktop/podman machine, or set DEMO_CONTAINER_CLI" >&2; return 127; }
  "${CTR_BIN}" "$@"
}

# ---------------------------------------------------------------------------
# Run lock — one mutating bin/demo per checkout
# ---------------------------------------------------------------------------
# Two runs against the same checkout and cluster (a second terminal, a menu pick,
# a reset while run-all builds gold) mix .env rewrites, dbt target/ and CREATE OR
# REPLACE on the same tables. bin/demo takes this lock for mutating commands only;
# read-only ones (status, preflight, help, menu, plans, --check/--status) never do.
#   .state/demo.lock/        a DIRECTORY — mkdir is atomic everywhere, also in bash
#                            3.2 on macOS, which has no flock
#   .state/demo.lock/owner   pid= cmd= started= log= stage=  (key=value lines; the
#                            menu header and `status` read it to show what runs)
# A lock whose pid is gone is stale and is taken over. A refused run exits
# DEMO_LOCK_EXIT (75, EX_TEMPFAIL: "try again later") and writes nothing (no log,
# no last-status.json): the running one still owns those. Not 4 — that already
# means "no working API key" for setup/env and "finished with problems" for
# catalog --strict, and a wrapper must be able to tell "busy" from "broken".
# A child of the holder (DEMO_LOCK_HELD = the holder's pid) rides on its lock.
DEMO_LOCK_EXIT=75
_DEMO_LOCK_DIR=""   # set while THIS process owns the lock

_demo_lock_field() {  # _demo_lock_field <key> -> value from the owner file ("" if none)
  sed -n "s/^$1=//p" "${REPO_ROOT}/.state/demo.lock/owner" 2>/dev/null | head -1 || true
}

_demo_pid_alive() { [[ -n "$1" ]] && { kill -0 "$1" 2>/dev/null || ps -p "$1" >/dev/null 2>&1; }; }

# _demo_lock_busy — true when ANOTHER live bin/demo holds the lock (not us, not our
# parent's lock we ride on). Read-only: takes nothing, removes nothing.
_demo_lock_busy() {
  local pid
  [[ -d "${REPO_ROOT}/.state/demo.lock" ]] || return 1
  pid="$(_demo_lock_field pid)"
  [[ -n "${pid}" ]] || return 1
  [[ "${pid}" == "$$" || "${pid}" == "${DEMO_LOCK_HELD:-}" ]] && return 1
  _demo_pid_alive "${pid}"
}

_demo_lock_refuse() {
  local _st pid
  pid="$(_demo_lock_field pid)"; _st="$(_demo_lock_field stage)"
  echo "  [demo] ✗  another bin/demo $(_demo_lock_field cmd) (pid ${pid:-?}, started $(_demo_lock_field started)${_st:+, stage ${_st}}) is running in this checkout." >&2
  echo "  [demo]    nothing was run. Wait for it (bin/demo status shows what it is doing)," >&2
  echo "  [demo]    or, if that process is really gone, remove .state/demo.lock and retry." >&2
  exit "${DEMO_LOCK_EXIT}"
}

# _demo_lock_precheck — refuse early, before minutes of interactive questions (the
# run-all -i dialog) end in a refusal anyway. The real lock is still taken later.
_demo_lock_precheck() {
  if _demo_lock_busy; then _demo_lock_refuse; fi
  return 0
}

# Taking over a stale lock is itself guarded by a second atomic mkdir
# (demo.lock.takeover): without it, two processes that both saw the same dead pid
# could each `rm -rf` the lock — the second one removing the lock the first had
# just taken. Whoever holds .takeover re-reads the owner before removing anything;
# a .takeover left behind by a killed process is cleared after 30 s.
_demo_lock_takeover() {   # <stale pid> -> 0 when the stale lock was removed
  local dir="$1" stale="$2" tk="$1.takeover" age now
  if ! mkdir "${tk}" 2>/dev/null; then
    now="$(date +%s)"; age="$(_mtime "${tk}")"
    if _is_uint "${age}" && (( now - age > 30 )); then rmdir "${tk}" 2>/dev/null || true; fi
    return 1
  fi
  local rc=1
  if [[ "$(_demo_lock_field pid)" == "${stale}" ]] && ! _demo_pid_alive "${stale}"; then
    rm -rf "${dir}" 2>/dev/null && rc=0
  fi
  rmdir "${tk}" 2>/dev/null || true
  return "${rc}"
}

_demo_lock_acquire() {
  local name="$1" dir="${REPO_ROOT}/.state/demo.lock" pid="" try
  if [[ -n "${DEMO_LOCK_HELD:-}" && "$(_demo_lock_field pid)" == "${DEMO_LOCK_HELD}" ]] \
     && _demo_pid_alive "${DEMO_LOCK_HELD}"; then
    return 0
  fi
  # nowhere to put a lock (read-only checkout): nothing to protect against either
  mkdir -p "${REPO_ROOT}/.state" 2>/dev/null || return 0
  for try in 1 2 3; do
    if mkdir "${dir}" 2>/dev/null; then
      printf 'pid=%s\ncmd=%s\nstarted=%s\nlog=\nstage=\n' "$$" "${name}" "$(date '+%Y-%m-%d %H:%M:%S')" \
        >"${dir}/owner" 2>/dev/null || true
      _DEMO_LOCK_DIR="${dir}"
      export DEMO_LOCK_HELD=$$
      # released by _demo_on_exit once logging starts; this covers the gap before it
      trap _demo_lock_release EXIT
      return 0
    fi
    pid="$(_demo_lock_field pid)"
    # the holder may be between its mkdir and writing owner — give it a moment
    if [[ -z "${pid}" ]]; then sleep 1; pid="$(_demo_lock_field pid)"; fi
    _demo_pid_alive "${pid}" && break
    [[ ${try} -lt 3 ]] || break
    if _demo_lock_takeover "${dir}" "${pid}"; then
      echo "  [demo] ⚠  took over a stale run lock (.state/demo.lock: pid ${pid:-?} is gone)" >&2
    else
      sleep 1   # someone else is taking it over right now — look again
    fi
  done
  _demo_lock_refuse
}

# _demo_lock_note <key> <value> — update one owner field (stage, log) while we hold it.
_demo_lock_note() {
  [[ -n "${_DEMO_LOCK_DIR}" ]] || return 0
  local f="${_DEMO_LOCK_DIR}/owner" tmp
  tmp="${f}.$$"
  { grep -v "^$1=" "${f}" 2>/dev/null || true; printf '%s=%s\n' "$1" "$2"; } >"${tmp}" 2>/dev/null \
    && mv -f "${tmp}" "${f}" 2>/dev/null || rm -f "${tmp}" 2>/dev/null || true
  return 0
}

_demo_lock_release() {
  if [[ -n "${_DEMO_LOCK_DIR}" && "$(_demo_lock_field pid)" == "$$" ]]; then
    rm -rf "${_DEMO_LOCK_DIR}" 2>/dev/null || true
  fi
  _DEMO_LOCK_DIR=""
  return 0
}

# ---------------------------------------------------------------------------
# Run log — every command writes stderr to logs/demo-<ts>-<cmd>.log
# ---------------------------------------------------------------------------
# What is captured: STDERR only. bin/demo and every script under scripts/ put
# progress on stderr and keep stdout for data (`token --export` emits shell for
# eval) — logging stdout would write secrets into a file.
# The log is plain text (ANSI stripped) with tokens/passwords masked; the
# terminal keeps its colours and emoji. logs/latest.log always points at the
# newest one; logs/last-status.json says how it ended. logs/ and every file in
# it are created owner-only (0700 / 0600).
#   --no-log / DEMO_NO_LOG=1   disable        --log FILE / DEMO_LOG=FILE   choose the path
#   DEMO_READONLY=1 (bin/demo sets it for --check/--status/--dry-run forms): the
#   log is kept, but latest.log and last-status.json stay on the last real run
#   (the result goes to logs/last-readonly.json) — looking must not overwrite it.
# A DEMO_LOG inherited from a parent bin/demo (the menu re-execs this script)
# belongs to that parent: the child starts its own log. One the user exported is used.
if [[ -n "${DEMO_LOG_OWNER:-}" ]]; then DEMO_LOG=""; else DEMO_LOG="${DEMO_LOG:-}"; fi
DEMO_CMD_NAME=""
DEMO_CMD_ARGS=""
DEMO_STARTED_EPOCH=0
DEMO_RA_STAGE=""          # set by run-all while a stage runs (exit handler reads it)
DEMO_RA_T0=0              # epoch the running stage started (real elapsed on failure)
DEMO_RA_ARGS=""           # run-all's args minus --from/--only/--redo/--list/-i (resume hint)
DEMO_RA_ROWS=""           # run-all's per-stage result rows, read by _ra_summary
DEMO_RA_DONE=0            # stages finished so far (ok / ok-unchanged / warn)
_DEMO_SIG=""              # set by the INT/TERM/HUP traps: the exit code to report
_DEMO_MASK=""             # secret VALUES from .env, \x1f-joined (see _demo_collect_mask)

# Secret values from .env (keys ending _KEY/_TOKEN/_PASSWORD/_PASSWD/_SECRET, values
# of 8+ chars) for the filter's mask-by-value pass: catches a secret wherever it
# shows up, also without a recognisable key name next to it. A NON-exported global:
# only the filter's perl gets it (as its environment) — never argv, which `ps` shows.
# Read with _env_get (inline-comment aware), never a hand parser.
_demo_collect_mask() {
  local f="${REPO_ROOT}/.env" k v out=""
  [[ -f "${f}" ]] || return 0
  declare -F _env_get >/dev/null 2>&1 || return 0
  while IFS= read -r k; do
    [[ -n "${k}" ]] || continue
    v="$(_env_get "${k}" "${f}")" || v=""
    if [[ ${#v} -ge 8 ]]; then out+="${v}"$'\x1f'; fi
  done < <(grep -oE '^[[:space:]]*(export[[:space:]]+)?[A-Za-z_][A-Za-z0-9_]*=' "${f}" 2>/dev/null \
             | sed -E 's/^[[:space:]]*(export[[:space:]]+)?//; s/=$//' \
             | grep -E '(_KEY|_TOKEN|_PASSWORD|_PASSWD|_SECRET)$' || true)
  _DEMO_MASK="${out}"
}

_demo_log_filter() {
  # strip colour codes, mask secrets; line-buffered so `tail -f` works.
  #  1. by value: every secret value from .env (_demo_collect_mask)
  #  2. by key, ASSIGNMENT forms only: KEY=v, KEY: v, "key": "v", KEY='quoted v' (xtrace).
  #     Key names: *API_KEY/APIKEY, *TOKEN, *PASSWORD/PASSWD, *SECRET (any case), access/
  #     secret/private/fernet_key (any case) and UPPER_CASE *_KEY env names. *_NAME/*_URL
  #     keys are not secrets (the name must END at the separator).
  #  3. headers and flags, separated by whitespace: Bearer v, ZenApiKey v, Basic <base64>,
  #     --password v / --api-key v / --token v / --secret v.
  #  4. anything shaped like a JWT (eyJ….….…), wherever it appears.
  #  Prose is left alone: "password authorize", "token acquired", "primary_key order_id"
  #  read the same in the log as on the terminal. A value starting with '[' is a label
  #  ("[read from secret]"), not a secret.
  if command -v perl >/dev/null 2>&1; then
    DEMO_MASK_VALUES="${_DEMO_MASK}" perl -pe '
      BEGIN { $|=1;
              my @v = grep { length($_) >= 8 } split /\x1f/, (defined $ENV{DEMO_MASK_VALUES} ? $ENV{DEMO_MASK_VALUES} : "");
              $vre = join("|", map { quotemeta } sort { length($b) <=> length($a) } @v);
              $val = q{(?:\x27[^\x27\n]*\x27|"[^"\n]*"|(?!\[)[^\s"\x27,;]+)}; }
      s/\e\[[0-9;]*[A-Za-z]//g;
      s/$vre/***/g if length $vre;
      s/((?:(?i:api_?key|token|password|passwd|secret|(?:access|secret|private|fernet)_?key)|\b[A-Z0-9_]*_KEY)["\x27]?\s*[=:]\s*)$val/$1***/g;
      s/((?i:\bBearer|\bZenApiKey)[ \t]+)$val/$1***/g;
      s/(\bBasic[ \t]+)[A-Za-z0-9+\/]{16,}={0,2}/$1***/g;
      s/(--[A-Za-z-]*(?i:password|passwd|token|secret|api-?key)[A-Za-z-]*[ \t]+)(?!-)$val/$1***/g;
      s/\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}/***/g;
    '
  else
    cat
  fi
}

# _demo_redact_args <args...> -> one line, the value after any --*password*,
# --*token*, --*secret*, --*api-key*/--*apikey* flag replaced by *** (both the
# `--flag value` and `--flag=value` forms). For the log header and the status file.
_demo_redact_args() {
  local out="" a hide=false
  for a in "$@"; do
    if [[ "${hide}" == "true" ]]; then
      hide=false
      if [[ "${a}" != -* ]]; then out+=" ***"; continue; fi
    fi
    case "${a}" in
      --*[Pp][Aa][Ss][Ss][Ww][Oo][Rr][Dd]*=*|--*[Tt][Oo][Kk][Ee][Nn]*=*|--*[Ss][Ee][Cc][Rr][Ee][Tt]*=*|--*[Aa][Pp][Ii]-[Kk][Ee][Yy]*=*|--*[Aa][Pp][Ii][Kk][Ee][Yy]*=*)
        out+=" ${a%%=*}=***" ;;
      --*[Pp][Aa][Ss][Ss][Ww][Oo][Rr][Dd]*|--*[Tt][Oo][Kk][Ee][Nn]*|--*[Ss][Ee][Cc][Rr][Ee][Tt]*|--*[Aa][Pp][Ii]-[Kk][Ee][Yy]*|--*[Aa][Pp][Ii][Kk][Ee][Yy]*)
        out+=" ${a}"; hide=true ;;
      *) out+=" ${a}" ;;
    esac
  done
  printf '%s' "${out# }"
}

_demo_start_logging() {
  DEMO_CMD_NAME="$1"; shift
  DEMO_CMD_ARGS="$(_demo_redact_args "$@")"
  DEMO_STARTED_EPOCH="$(date +%s)"
  # one clock origin for bash and Python (DEMO_TIMESTAMPS=elapsed shows +MM:SS from it)
  export DEMO_T0="${DEMO_STARTED_EPOCH}"
  trap _demo_on_exit EXIT
  # Ctrl-C, kill, a closed terminal: without these the EXIT handler reads $? = 0
  # (bash 5) and records an interrupted run as a success that --resume then skips.
  trap '_DEMO_SIG=130; exit 130' INT
  trap '_DEMO_SIG=143; exit 143' TERM
  trap '_DEMO_SIG=129; exit 129' HUP
  [[ "${DEMO_NO_LOG:-0}" == "1" ]] && return 0
  ( umask 077; mkdir -p "${REPO_ROOT}/logs" ) 2>/dev/null || return 0
  DEMO_LOG="${DEMO_LOG:-${REPO_ROOT}/logs/demo-$(date +%Y%m%d-%H%M%S)-${DEMO_CMD_NAME}.log}"
  # absolute: the exit handler appends to it later, and it goes into last-status.json
  [[ "${DEMO_LOG}" == /* ]] || DEMO_LOG="${PWD}/${DEMO_LOG}"
  ( umask 077; : >>"${DEMO_LOG}" ) 2>/dev/null || { DEMO_LOG=""; return 0; }
  # Once stderr is a pipe, progress.sh/progress.py would switch to plain ASCII
  # and no colour ("auto" = tty only). Pin them to what the terminal wanted.
  if [[ -t 2 ]]; then
    export DEMO_COLOR="${DEMO_COLOR:-1}" DEMO_ASCII="${DEMO_ASCII:-0}"
  fi
  export DEMO_LOG
  export DEMO_LOG_OWNER=$$
  _demo_lock_note log "${DEMO_LOG}"
  # latest.log only for a real run whose log lives in logs/ (a symlink to a log
  # elsewhere would dangle; a read-only probe must not hide the last real run)
  local _latest=false
  if [[ "$(dirname "${DEMO_LOG}")" == "${REPO_ROOT}/logs" && "${DEMO_READONLY:-0}" != "1" ]]; then
    _latest=true
    ln -sf "$(basename "${DEMO_LOG}")" "${REPO_ROOT}/logs/latest.log" 2>/dev/null || true
  fi
  _demo_collect_mask
  printf '# bin/demo %s %s\n# started %s  ·  host %s  ·  user %s\n' \
    "${DEMO_CMD_NAME}" "${DEMO_CMD_ARGS}" "$(date '+%Y-%m-%d %H:%M:%S %z')" \
    "$(hostname -s 2>/dev/null || echo ?)" "${USER:-?}" | _demo_log_filter >>"${DEMO_LOG}"
  # The logger ignores TERM/HUP: a group-wide kill or a closed terminal must not
  # take it down first and SIGPIPE the exit handler before it records anything.
  # (INT stays default — the async process substitution already survives Ctrl-C.)
  exec 2> >(trap '' TERM HUP; exec tee >(_demo_log_filter >>"${DEMO_LOG}") >&2)
  if [[ "${_latest}" == "true" ]]; then
    info "log: ${DEMO_LOG#"${REPO_ROOT}"/}   (tail -f logs/latest.log)"
  else
    info "log: ${DEMO_LOG#"${REPO_ROOT}"/}"
  fi
}

# --debug: DEMO_DEBUG=1 for every Python/shell progress helper, plus a full
# xtrace with timestamps. The trace goes to <log>.trace on bash >= 4.1 (the
# terminal stays readable), through the same secret mask as the log and created
# 0600; macOS /bin/bash 3.2 cannot redirect it, so there it goes to stderr (and so
# through the log's mask). .env is loaded with xtrace paused (common.sh) — still,
# read a trace before you share it.
_demo_enable_debug() {
  export DEMO_DEBUG=1
  export PS4='+ ${EPOCHREALTIME:-${SECONDS}} ${BASH_SOURCE[0]##*/}:${LINENO}: '
  if [[ -n "${DEMO_LOG}" && ( "${BASH_VERSINFO[0]}" -gt 4 || ( "${BASH_VERSINFO[0]}" -eq 4 && "${BASH_VERSINFO[1]}" -ge 1 ) ) ]]; then
    local _trace="${DEMO_LOG%.log}.trace"
    ( umask 077; : >>"${_trace}" ) 2>/dev/null || true
    exec 19> >(trap '' TERM HUP; _demo_log_filter >>"${_trace}")
    export BASH_XTRACEFD=19
    info "debug: xtrace → ${_trace}   (secrets masked — still review it before sharing)"
  fi
  set -x
}

_json_escape() { printf '%s' "$1" | sed -e 's/\\/\\\\/g' -e 's/"/\\"/g' | tr '\n\t' '  '; }

# logs/last-status.json (or last-readonly.json for a read-only probe), 0600.
_demo_write_status() {
  local rc="$1" secs="$2" f="${REPO_ROOT}/logs/last-status.json"
  [[ "${DEMO_READONLY:-0}" == "1" ]] && f="${REPO_ROOT}/logs/last-readonly.json"
  ( umask 077
    printf '{"command":"%s","args":"%s","exit_code":%s,"seconds":%s,"started":"%s","finished":"%s","log":"%s","debug":%s,"stage":"%s","stages_done":%s}\n' \
      "$(_json_escape "${DEMO_CMD_NAME}")" "$(_json_escape "${DEMO_CMD_ARGS}")" "${rc}" "${secs}" \
      "$(date -r "${DEMO_STARTED_EPOCH}" '+%Y-%m-%dT%H:%M:%S%z' 2>/dev/null || date -d "@${DEMO_STARTED_EPOCH}" '+%Y-%m-%dT%H:%M:%S%z' 2>/dev/null || echo)" \
      "$(date '+%Y-%m-%dT%H:%M:%S%z')" "$(_json_escape "${DEMO_LOG}")" \
      "$([[ "${DEMO_DEBUG:-0}" == "1" ]] && echo true || echo false)" \
      "$(_json_escape "${DEMO_RA_STAGE}")" "${DEMO_RA_DONE:-0}" >"${f}" ) 2>/dev/null || true
}

# The single EXIT handler. Everything that used to install its own trap (run-all)
# reports through DEMO_RA_STAGE instead, so there is exactly one place that
# decides how a run ended and what gets written down.
# Durable state (history row, status file, lock) is written BEFORE any terminal
# output: after a closed terminal every stderr write may fail, and each of those
# carries `|| true` so a failed write cannot cut the handler short.
_demo_on_exit() {
  local rc=$?
  [[ -n "${_DEMO_SIG}" ]] && rc="${_DEMO_SIG}"
  trap - EXIT INT TERM HUP
  trap '' PIPE
  set +x
  local secs=$(( $(date +%s) - DEMO_STARTED_EPOCH ))
  local _stage_dt=0
  if [[ ${rc} -ne 0 && -n "${DEMO_RA_STAGE}" ]]; then
    # real elapsed time of the stage that died — not 0, which would make the
    # failure look instant in `bin/demo history` and the summary
    [[ "${DEMO_RA_T0}" -gt 0 ]] && _stage_dt=$(( $(date +%s) - DEMO_RA_T0 ))
    _demo_record "stage:${DEMO_RA_STAGE}" "${_stage_dt}" 0 2>/dev/null || true
  fi
  if [[ -n "${DEMO_LOG}" ]]; then
    printf '# finished %s  ·  exit %s  ·  %ss%s\n' "$(date '+%H:%M:%S')" "${rc}" "${secs}" \
      "${_DEMO_SIG:+  ·  interrupted by a signal}" >>"${DEMO_LOG}" 2>/dev/null || true
    _demo_write_status "${rc}" "${secs}"
  fi
  _demo_lock_release
  if [[ ${rc} -ne 0 && -n "${DEMO_RA_STAGE}" ]]; then
    step_fail RA "stopped — fix it and re-run, or run the remaining steps by hand." || true
    if declare -F _ra_row_set >/dev/null 2>&1; then
      _ra_row_set "${DEMO_RA_STAGE}" failed "" "${_stage_dt}" || true
      _ra_summary || true
    fi
    echo "  [demo] ✗  run-all stopped at '${DEMO_RA_STAGE}'${_DEMO_SIG:+ (interrupted, exit ${rc})}" >&2 || true
    echo "  [demo]    resume:    bin/demo run-all --from ${DEMO_RA_STAGE}${DEMO_RA_ARGS:+ ${DEMO_RA_ARGS}}" >&2 || true
    echo "  [demo]    redo it:   bin/demo run-all --only ${DEMO_RA_STAGE}" >&2 || true
    echo "  [demo]    skip done: bin/demo run-all --resume   (runs only failed / never-run / stale stages)" >&2 || true
  elif [[ -n "${_DEMO_SIG}" ]]; then
    echo "  [demo] ✗  ${DEMO_CMD_NAME} interrupted (exit ${rc})" >&2 || true
  fi
  if [[ -n "${DEMO_LOG}" ]]; then
    echo "  [demo] ${DEMO_CMD_NAME} exited ${rc} after ${secs}s — log: ${DEMO_LOG#"${REPO_ROOT}"/}" >&2 || true
    # let the tee/filter processes drain before the shell prompt returns
    exec 2>&-
    sleep 0.3
  fi
  exit "${rc}"
}
