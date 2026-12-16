#!/usr/bin/env bash
# ---------------------------------------------------------------------------
#  scripts/lib/progress.sh — the bash half of the one progress vocabulary
# ---------------------------------------------------------------------------
#  Sourced by bin/demo. Renders exactly the same two line shapes as
#  scripts/lib/progress.py, so a `run-all` log reads as one program even though
#  half of it is bash and half is Python:
#
#      STEP    "  [demo] [1/6] ⏳ starting     setup           (expect ~1m50s · median of 5)"
#      DETAIL  "      [setup] cpdctl 1.8.233 already installed  [OK]"
#
#  The duration formatter and the icon table are duplicated here because bash
#  cannot import Python. That duplication is a liability — this repo already
#  carries one silently diverged bash/Python pair (the slug rule in bin/demo
#  versus excel_to_csv.py) — so scripts/lib/test_progress_parity.py runs both
#  implementations over a fixed matrix and fails if they ever disagree.
#
#  Everything goes to stderr, matching bin/demo's existing helpers. Capture a
#  run with `bin/demo <cmd> 2>&1 | tee`, or let bin/demo tee it to logs/ itself.
# ---------------------------------------------------------------------------

# Guard against double-sourcing: bin/demo sources this once, but a command that
# re-execs itself would otherwise redefine the helpers mid-run.
[[ -n "${_DEMO_PROGRESS_SOURCED:-}" ]] && return 0
_DEMO_PROGRESS_SOURCED=1

DEMO_STATE_W=12
DEMO_LABEL_W=30

# ---------------------------------------------------------------------------
# Color and timestamps — mirrors progress.py's _color_mode/_ts_prefix exactly.
# DEMO_COLOR follows the same auto/1/0 shape as DEMO_ASCII but is a SEPARATE
# switch: a piped log (not a tty) should still get ASCII markers and still be
# colorable later by whatever reads it (`less -R`), so the two must not be
# tied together. NO_COLOR (https://no-color.org/) wins whenever set, even "".
# DEMO_TIMESTAMPS defaults on; DEMO_DEBUG gates debug() the same way DEMO_DEBUG
# gates progress.py's debug().
# ---------------------------------------------------------------------------
_DEMO_RESET=$'\033[0m'

_demo_state_color() {
  case "$1" in
    starting|running) printf '\033[36m' ;;
    finished)          printf '\033[32m' ;;
    failed)            printf '\033[31;1m' ;;
    warning)           printf '\033[33m' ;;
    skipped)           printf '\033[90m' ;;
    retrying)          printf '\033[35m' ;;
  esac
}

_demo_marker_color() {
  case "$1" in
    OK)    printf '\033[32m' ;;
    FAIL)  printf '\033[31;1m' ;;
    WARN)  printf '\033[33m' ;;
    SKIP)  printf '\033[90m' ;;
    DRY)   printf '\033[36m' ;;
    INFO)  printf '\033[36m' ;;
    DEBUG) printf '\033[90m' ;;
  esac
}

_demo_color() {
  case "${DEMO_COLOR:-auto}" in
    1|true|yes|always) return 0 ;;
    0|false|no|never)  return 1 ;;
    *) [[ -n "${NO_COLOR+x}" ]] && return 1; [[ -t 2 ]] && return 0 || return 1 ;;
  esac
}

# _demo_colorize <padded-text> <color-code> -> possibly-wrapped text on stdout
_demo_colorize() {
  local text="$1" code="$2"
  if [[ -z "${code}" ]] || ! _demo_color; then
    printf '%s' "${text}"
  else
    printf '%s%s%s' "${code}" "${text}" "${_DEMO_RESET}"
  fi
}

_demo_timestamps() {
  case "${DEMO_TIMESTAMPS:-1}" in
    0|false|no) return 1 ;;
    *)          return 0 ;;
  esac
}

# DEMO_TIMESTAMPS=elapsed adds "+MM:SS" since the start of the run (DEMO_T0,
# exported by bin/demo) — same shape as progress.py's _ts_prefix.
_demo_ts_prefix() {
  _demo_timestamps || return 0
  if [[ "${DEMO_TIMESTAMPS:-1}" == "elapsed" ]]; then
    local el=$(( $(date +%s) - ${DEMO_T0:-$(date +%s)} ))
    (( el < 0 )) && el=0
    printf '[%s +%02d:%02d] ' "$(date +%H:%M:%S)" $(( el / 60 )) $(( el % 60 ))
  else
    printf '[%s] ' "$(date +%H:%M:%S)"
  fi
}

# debug <src> <text> — only reaches the stream when DEMO_DEBUG is truthy.
debug() {
  case "${DEMO_DEBUG:-}" in
    1|true|yes) detail "$1" "$2" DEBUG ;;
    *) return 0 ;;
  esac
}

# ---------------------------------------------------------------------------
# ASCII fallback
# ---------------------------------------------------------------------------
# DEMO_ASCII=1 forces brackets, =0 forces emoji, unset/auto decides by whether
# stderr is a terminal. CI logs and non-UTF-8 terminals mangle the wide glyphs,
# and the padded state column carries the meaning regardless.
_demo_ascii() {
  case "${DEMO_ASCII:-auto}" in
    1|true|yes|always) return 0 ;;
    0|false|no|never)  return 1 ;;
    *) [[ -t 2 ]] && return 1 || return 0 ;;
  esac
}

# A two-cell icon for a state. The narrow glyphs get an explicit pad because
# the emoji beside them occupy two terminal cells but one character position.
_demo_icon() {
  local state="$1"
  if _demo_ascii; then
    case "${state}" in
      starting) printf '[..]' ;; running)  printf '[>>]' ;;
      finished) printf '[OK]' ;; failed)   printf '[XX]' ;;
      warning)  printf '[!!]' ;; skipped)  printf '[--]' ;;
      retrying) printf '[<>]' ;; *)        printf '[??]' ;;
    esac
  else
    case "${state}" in
      starting|running) printf '⏳' ;;
      finished) printf '✅' ;; failed)  printf '❌' ;;
      warning)  printf '⚠️' ;; skipped) printf '⊘ ' ;;
      retrying) printf '↻ ' ;; *)       printf '• ' ;;
    esac
  fi
}

# ---------------------------------------------------------------------------
# Duration formatting — must stay identical to runlog.fmt_duration()
# ---------------------------------------------------------------------------
#   48s / 2m48s / 1h04m
_fmt_duration() {
  local s="${1:-}"
  # Anything non-numeric is "unknown", matching fmt_duration(None) -> "?".
  [[ "${s}" =~ ^-?[0-9]+$ ]] || { printf '?'; return 0; }
  (( s < 0 )) && s=0
  if   (( s < 60 ));   then printf '%ds' "${s}"
  elif (( s < 3600 )); then printf '%dm%02ds' $(( s / 60 )) $(( s % 60 ))
  else                      printf '%dh%02dm' $(( s / 3600 )) $(( (s % 3600) / 60 ))
  fi
}

# ---------------------------------------------------------------------------
# Estimates — delegated to Python so there is one owner of the history format
# ---------------------------------------------------------------------------
# The heredocs import scripts/lib by ABSOLUTE path (DEMO_SCRIPTS_DIR): bin/demo is
# not always started from the repo root, and a CWD-relative import failed silently
# — no stage rows recorded, --resume never skipping, estimates gone.
# bin/demo must keep working before `bin/demo setup` has built .venv, so a
# missing interpreter degrades to "no estimate" instead of failing the command.
_demo_python() {
  if [[ -x "${REPO_ROOT}/.venv/bin/python3" ]]; then
    printf '%s' "${REPO_ROOT}/.venv/bin/python3"
  elif command -v python3 >/dev/null 2>&1; then
    command -v python3
  else
    return 1
  fi
}

# _demo_estimate <step> [args...] -> "expect ~3m10s · median of 5" | ""
_demo_estimate() {
  local step="$1"; shift || true
  local py; py="$(_demo_python)" || { printf ''; return 0; }
  DEMO_SCRIPTS_DIR="${REPO_ROOT}/scripts" "${py}" - "${step}" "$@" <<'PY' 2>/dev/null || printf ''
import os, sys
sys.path.insert(0, os.environ["DEMO_SCRIPTS_DIR"])
try:
    from lib import runlog
    est = runlog.estimate(sys.argv[1], args=sys.argv[2:])
    sys.stdout.write(est.label() if est else "")
except Exception:
    sys.stdout.write("")
PY
}

# _demo_estimate_seconds <step> [args...] -> integer seconds, or empty
_demo_estimate_seconds() {
  local step="$1"; shift || true
  local py; py="$(_demo_python)" || { printf ''; return 0; }
  DEMO_SCRIPTS_DIR="${REPO_ROOT}/scripts" "${py}" - "${step}" "$@" <<'PY' 2>/dev/null || printf ''
import os, sys
sys.path.insert(0, os.environ["DEMO_SCRIPTS_DIR"])
try:
    from lib import runlog
    est = runlog.estimate(sys.argv[1], args=sys.argv[2:])
    sys.stdout.write(str(int(est.seconds)) if est.seconds else "")
except Exception:
    sys.stdout.write("")
PY
}

# _demo_record <step> <seconds> <ok:0|1> [args...]
# DEMO_RECORD_SUB=<tag> files the row under a sub-key: still visible to the
# per-stage freshness reader (--resume) but excluded from duration estimates,
# so a 3s "nothing changed" upload cannot drag the median of a real one down.
_demo_record() {
  local step="$1" secs="$2" ok="$3"; shift 3 || true
  local py; py="$(_demo_python)" || return 0
  DEMO_SCRIPTS_DIR="${REPO_ROOT}/scripts" "${py}" - "${step}" "${secs}" "${ok}" "$@" <<'PY' >/dev/null 2>&1 || true
import os, sys
sys.path.insert(0, os.environ["DEMO_SCRIPTS_DIR"])
try:
    from lib import runlog
    runlog.record(sys.argv[1], float(sys.argv[2]),
                  ok=(sys.argv[3] == "1"), args=sys.argv[4:],
                  sub=(os.environ.get("DEMO_RECORD_SUB") or None))
except Exception:
    pass
PY
}

# ---------------------------------------------------------------------------
# The two line kinds
# ---------------------------------------------------------------------------
# detail <src> <text> [marker]
detail() {
  local src="$1" text="$2" marker="${3:-}"
  local suffix=""
  if [[ -n "${marker}" ]]; then
    suffix="  $(_demo_colorize "[${marker}]" "$(_demo_marker_color "${marker}")")"
  fi
  printf '%s      [%s] %s%s\n' "$(_demo_ts_prefix)" "${src}" "${text}" "${suffix}" >&2
}

# _step_line <src> <idx> <total> <attempt> <state> <label> <timing> [marker]
_step_line() {
  local src="$1" idx="$2" total="$3" attempt="$4" state="$5" label="$6" timing="$7" marker="${8:-}"
  local prefix
  if [[ -z "${idx}" || -z "${total}" ]]; then
    prefix="  [${src}]"
  elif [[ "${attempt}" -gt 1 ]]; then
    prefix="  [${src}] [${idx}/${total} try ${attempt}]"
  else
    prefix="  [${src}] [${idx}/${total}]"
  fi
  # Pad to width first, THEN colorize — matches progress.py's _colorize
  # contract: ANSI escapes are invisible on screen but not to %-*s.
  local state_padded state_colored
  printf -v state_padded '%-*s' "${DEMO_STATE_W}" "${state}"
  state_colored="$(_demo_colorize "${state_padded}" "$(_demo_state_color "${state}")")"
  local line
  line=$(printf '%s%s %s %s %-*s %s' "$(_demo_ts_prefix)" "${prefix}" "$(_demo_icon "${state}")" \
           "${state_colored}" "${DEMO_LABEL_W}" "${label}" "${timing}")
  [[ -n "${marker}" ]] && line="${line}  $(_demo_colorize "[${marker}]" "$(_demo_marker_color "${marker}")")"
  # Trailing spaces when there is no timing and no marker would otherwise make
  # the log diff noisily against the Python renderer, which rstrips.
  printf '%s\n' "${line%"${line##*[![:space:]]}"}" >&2
}

# ---------------------------------------------------------------------------
# Step lifecycle
# ---------------------------------------------------------------------------
# Bash has no objects, so a step is three globals scoped by a caller-supplied
# handle name. Every bash step in bin/demo is sequential — the only concurrency
# in this project is inside cpdctl_ingest.py, which uses the Python renderer —
# so a handle is enough and a full object model is not needed.
#
#   step_start <handle> <src> <label> [idx] [total] [args...]
step_start() {
  local h="$1" src="$2" label="$3" idx="${4:-}" total="${5:-}"
  shift 5 2>/dev/null || shift $#
  printf -v "_DEMO_${h}_START" '%s' "$(date +%s)"
  printf -v "_DEMO_${h}_SRC"   '%s' "${src}"
  printf -v "_DEMO_${h}_LABEL" '%s' "${label}"
  printf -v "_DEMO_${h}_IDX"   '%s' "${idx}"
  printf -v "_DEMO_${h}_TOTAL" '%s' "${total}"
  printf -v "_DEMO_${h}_ARGS"  '%s' "$*"
  # The history bucket is the LABEL, not the src: every bin/demo stage carries
  # src="demo" but is named "setup", "ingest", "dbt". Keying on src would give
  # the whole pipeline one shared median. Must match progress.py's Step.hstep.
  local est; est="$(_demo_estimate "${label}" "$@")"
  local secs; secs="$(_demo_estimate_seconds "${label}" "$@")"
  printf -v "_DEMO_${h}_EXPECT" '%s' "${secs}"
  _step_line "${src}" "${idx}" "${total}" 1 starting "${label}" "${est:+(${est})}"
}

# step_tick <handle> [note]
step_tick() {
  local h="$1" note="${2:-}"
  local start src label idx total expect
  eval "start=\${_DEMO_${h}_START:-}; src=\${_DEMO_${h}_SRC:-demo}; label=\${_DEMO_${h}_LABEL:-}; idx=\${_DEMO_${h}_IDX:-}; total=\${_DEMO_${h}_TOTAL:-}; expect=\${_DEMO_${h}_EXPECT:-}"
  [[ -z "${start}" ]] && return 0
  local el=$(( $(date +%s) - start )) timing
  if [[ -n "${expect}" && "${expect}" -gt 0 ]]; then
    timing="($(_fmt_duration "${el}") · expected ~$(_fmt_duration "${expect}") · $(( 100 * el / expect ))%)"
  else
    timing="($(_fmt_duration "${el}") elapsed)"
  fi
  [[ -n "${note}" ]] && timing="${timing}  ${note}"
  _step_line "${src}" "${idx}" "${total}" 1 running "${label}" "${timing}"
}

# _step_close <handle> <state> <marker> <ok:0|1> [note]
_step_close() {
  local h="$1" state="$2" marker="$3" ok="$4" note="${5:-}"
  local start src label idx total expect args
  eval "start=\${_DEMO_${h}_START:-}; src=\${_DEMO_${h}_SRC:-demo}; label=\${_DEMO_${h}_LABEL:-}; idx=\${_DEMO_${h}_IDX:-}; total=\${_DEMO_${h}_TOTAL:-}; expect=\${_DEMO_${h}_EXPECT:-}; args=\${_DEMO_${h}_ARGS:-}"
  [[ -z "${start}" ]] && return 0
  local el=$(( $(date +%s) - start )) timing
  if [[ -n "${expect}" && "${expect}" -gt 0 ]]; then
    timing="($(_fmt_duration "${el}") · expected ~$(_fmt_duration "${expect}"))"
  else
    timing="($(_fmt_duration "${el}"))"
  fi
  [[ -n "${note}" ]] && timing="${timing}  ${note}"
  _step_line "${src}" "${idx}" "${total}" 1 "${state}" "${label}" "${timing}" "${marker}"
  # shellcheck disable=SC2086
  [[ "${state}" != "skipped" ]] && _demo_record "${label}" "${el}" "${ok}" ${args}
  unset "_DEMO_${h}_START"
}

step_ok()   { _step_close "$1" finished OK   1 "${2:-}"; }
step_fail() { _step_close "$1" failed   FAIL 0 "${2:-}"; }
step_warn() { _step_close "$1" warning  WARN 1 "${2:-}"; }
step_skip() {
  local h="$1" note="${2:-}"
  local src label idx total
  eval "src=\${_DEMO_${h}_SRC:-demo}; label=\${_DEMO_${h}_LABEL:-}; idx=\${_DEMO_${h}_IDX:-}; total=\${_DEMO_${h}_TOTAL:-}"
  _step_line "${src}" "${idx}" "${total}" 1 skipped "${label}" ""
  [[ -n "${note}" ]] && detail "${src}" "${note}" SKIP
  unset "_DEMO_${h}_START"
}

# ---------------------------------------------------------------------------
# Banner / summary — the '=' * 70 block both halves open and close with
# ---------------------------------------------------------------------------
demo_banner() {
  local title="$1"; shift
  printf '%s\n' "======================================================================" >&2
  printf '  %s\n' "${title}" >&2
  printf '%s\n' "======================================================================" >&2
  local row
  for row in "$@"; do
    printf '  %-14s: %s\n' "${row%%|*}" "${row#*|}" >&2
  done
  [[ $# -gt 0 ]] && printf '\n' >&2
  return 0
}
