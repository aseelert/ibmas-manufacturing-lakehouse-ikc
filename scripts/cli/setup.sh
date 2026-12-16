#!/usr/bin/env bash
# shellcheck shell=bash
# scripts/cli/setup.sh — bin/demo module: setup: cpdctl install + venv/.env bootstrap.
# Sourced by bin/demo (shares its shell, globals and `set -euo pipefail`); never run directly.

# ---------------------------------------------------------------------------
# Command: setup
# ---------------------------------------------------------------------------
# sha256 of a file (hex) with whatever the host has; returns 1 when it has none.
_setup_sha256() {
  if command -v shasum &>/dev/null; then shasum -a 256 "$1" | cut -d' ' -f1
  elif command -v sha256sum &>/dev/null; then sha256sum "$1" | cut -d' ' -f1
  elif command -v openssl &>/dev/null; then openssl dgst -sha256 "$1" | awk '{print $NF}'
  else return 1; fi
}

_install_cpdctl() {
  # Auto-download cpdctl into bin/cpdctl (inside the repo, nothing system-wide) when it is
  # neither on PATH nor already in bin/. Version pinned to match the reference project.
  # Called as a condition (`elif _install_cpdctl`, `_install_cpdctl || err`), where bash
  # turns `set -e` OFF for the whole body — so every step checks itself and returns 1:
  # a failed download must never report "installed".
  local CPDCTL_VERSION="1.8.233"
  local BIN_DIR="${REPO_ROOT}/bin"
  local CPDCTL_BIN="${BIN_DIR}/cpdctl"

  if command -v cpdctl &>/dev/null; then
    ok "cpdctl already on PATH: $(command -v cpdctl)  ($(cpdctl version 2>/dev/null | head -1))"
    return 0
  fi
  # the repo copy from an earlier run — no re-download on every setup
  if [[ -x "${CPDCTL_BIN}" ]] && "${CPDCTL_BIN}" version >/dev/null 2>&1; then
    export PATH="${BIN_DIR}:${PATH}"
    ok "cpdctl present: ${CPDCTL_BIN}"
    return 0
  fi

  info "cpdctl not found — downloading v${CPDCTL_VERSION} ..."

  local OS ARCH FILENAME SHA
  OS="$(uname -s | tr '[:upper:]' '[:lower:]')"    # darwin / linux
  ARCH="$(uname -m)"                                 # arm64 / x86_64 / aarch64 ...

  # Release asset + its SHA-256 (the GitHub release's own asset digests for v1.8.233;
  # darwin_arm64 also re-hashed from a download). A new CPDCTL_VERSION needs new hashes.
  case "${OS}-${ARCH}" in
    darwin-arm64)  FILENAME="cpdctl_darwin_arm64.tar.gz"
                   SHA="bffd3455b861bba2efca0b18b07a2bae2301a4e3f51b737fe7423cb7a94078b7" ;;
    darwin-x86_64) FILENAME="cpdctl_darwin_amd64.tar.gz"
                   SHA="54e13c3ad3912a3f58402de75fe24598cff9cbe9b358951b9ebd4d1f60ad6a48" ;;
    linux-x86_64)  FILENAME="cpdctl_linux_amd64.tar.gz"
                   SHA="3546fab3f706a4209635d4e391bca3ec451d867ed2b486b96349c7b586a0c217" ;;
    linux-ppc64le) FILENAME="cpdctl_linux_ppc64le.tar.gz"
                   SHA="1a0c7e7c89b00c14701ffcefde87f936d9a7a80a543ba746b8d1eefa3c2504d0" ;;
    linux-s390x)   FILENAME="cpdctl_linux_s390x.tar.gz"
                   SHA="7b39b2ca806351d26669a7436e2a25a14a923f735bbf418a3548f4a1d5e24df8" ;;
    linux-aarch64|linux-arm64)
      warn "IBM publishes no linux/arm64 cpdctl for v${CPDCTL_VERSION} (assets: darwin amd64/arm64," \
           "linux amd64/ppc64le/s390x) — run ingest from an amd64 host, or install cpdctl yourself and put it on PATH"
      return 1
      ;;
    *)
      info "Unknown platform ${OS}-${ARCH} — skipping cpdctl auto-install."
      info "Install manually: https://github.com/IBM/cpdctl/releases"
      return 1
      ;;
  esac

  [[ -w "${BIN_DIR}" ]] || { warn "${BIN_DIR} is not writable — cannot install cpdctl there"; return 1; }
  local URL="https://github.com/IBM/cpdctl/releases/download/v${CPDCTL_VERSION}/${FILENAME}"
  local TMP_DIR got
  TMP_DIR="$(mktemp -d)" || { warn "mktemp failed — cannot download cpdctl"; return 1; }

  info "Downloading: ${URL}"
  if command -v curl &>/dev/null; then
    curl -fsSL --connect-timeout 10 --max-time 120 --retry 2 -o "${TMP_DIR}/${FILENAME}" "${URL}" \
      || { warn "cpdctl download failed: ${URL} (offline, proxy or GitHub rate limit?)"; rm -rf "${TMP_DIR}"; return 1; }
  elif command -v wget &>/dev/null; then
    wget -q --timeout=120 -O "${TMP_DIR}/${FILENAME}" "${URL}" \
      || { warn "cpdctl download failed: ${URL} (offline, proxy or GitHub rate limit?)"; rm -rf "${TMP_DIR}"; return 1; }
  else
    warn "Neither curl nor wget found — cannot download cpdctl. Install it manually."
    rm -rf "${TMP_DIR}"; return 1
  fi

  got="$(_setup_sha256 "${TMP_DIR}/${FILENAME}")" \
    || { warn "no shasum / sha256sum / openssl to verify the download — not installing it"; rm -rf "${TMP_DIR}"; return 1; }
  if [[ "${got}" != "${SHA}" ]]; then
    warn "cpdctl checksum mismatch for ${FILENAME} (got ${got}) — refusing to install it"
    rm -rf "${TMP_DIR}"; return 1
  fi
  tar -xzf "${TMP_DIR}/${FILENAME}" -C "${TMP_DIR}" \
    || { warn "cpdctl archive could not be unpacked"; rm -rf "${TMP_DIR}"; return 1; }
  [[ -f "${TMP_DIR}/cpdctl" ]] || { warn "cpdctl binary missing from ${FILENAME}"; rm -rf "${TMP_DIR}"; return 1; }
  { cp "${TMP_DIR}/cpdctl" "${CPDCTL_BIN}.tmp" && chmod 0755 "${CPDCTL_BIN}.tmp" \
      && mv -f "${CPDCTL_BIN}.tmp" "${CPDCTL_BIN}"; } \
    || { warn "could not write ${CPDCTL_BIN}"; rm -f "${CPDCTL_BIN}.tmp"; rm -rf "${TMP_DIR}"; return 1; }
  rm -rf "${TMP_DIR}"
  if ! "${CPDCTL_BIN}" version >/dev/null 2>&1; then
    warn "the downloaded cpdctl does not run on this host — removed"
    rm -f "${CPDCTL_BIN}"; return 1
  fi

  # Nothing goes into /usr/local/bin: every bin/demo command that needs cpdctl puts bin/
  # on PATH itself (scripts/cli/data.sh), and preflight looks there too.
  ok "cpdctl installed → ${CPDCTL_BIN}"
  info "To use it outside bin/demo:  export PATH=\"${BIN_DIR}:\$PATH\""
  export PATH="${BIN_DIR}:${PATH}"
}

# ---------------------------------------------------------------------------
# After `bin/demo setup` rewrote .env: containers read .env only when CREATED,
# so a changed Presto host / API key / Metabase login leaves a running
# Metabase on the OLD values. Fingerprint the .env keys Metabase and
# OpenMetadata depend on before and after setup; only when they changed,
# re-run the Metabase provisioner (idempotent one-shot). Nothing runs when the
# containers are not up — the next `bin/demo docker up` reads the fresh .env.
# The Spark bearer token is deliberately NOT fingerprinted: it changes on every
# run and nothing running uses it. [unverified] against a live stack.
# ---------------------------------------------------------------------------
_SETUP_STACK_KEYS="WXD_HOST WXD_PORT WXD_USER WXD_API_KEY WXD_INSTANCE_ID WXD_CATALOG WXD_SCHEMA WXD_CPD_HOST MB_SETUP_EMAIL MB_SETUP_PASSWORD MB_SITE_NAME MB_DB_NAME OM_FERNET_KEY OPENMETADATA_URL"

# Change-detection hash of stdin. shasum is a Perl script that minimal RHEL/Rocky and
# Debian-slim hosts lack — and a missing command in a `$(...)` pipeline kills setup
# under `set -euo pipefail`. sha1sum prints the same digest as shasum (so stored stamps
# stay valid); cksum is POSIX and always there.
_setup_hash() {
  if command -v shasum &>/dev/null; then shasum
  elif command -v sha1sum &>/dev/null; then sha1sum
  else cksum; fi | cut -d' ' -f1
}

_env_fp() {  # _env_fp KEY... -> hash of the KEY=VALUE lines currently in .env
  local k
  for k in "$@"; do
    # absent key -> grep exits 1; must not trip `set -eo pipefail`
    { grep -E "^${k}=" "${REPO_ROOT}/.env" 2>/dev/null || true; } | head -1 | sed -E 's/[[:space:]]+#.*$//'
  done | _setup_hash
}

_refresh_stack_after_setup() {  # arg: <fingerprint-before>
  local before="$1" after
  after="$(_env_fp ${_SETUP_STACK_KEYS})"
  [[ "${before}" == "${after}" ]] && return 0
  # No runtime / no running Metabase -> nothing to refresh, say nothing.
  _ctr_ok >/dev/null 2>&1 || return 0
  [[ -n "$(_dc_cid metabase)" ]] || return 0
  info ".env values used by Metabase/OpenMetadata changed — re-running Metabase provisioning ..."
  if _dc up metabase-provision >&2; then
    ok "Metabase re-provisioned from .env"
  else
    info "could not refresh Metabase — run: bin/demo docker up"
  fi
  return 0
}

# Print how to carry on after a failed setup step (stderr only, never fatal).
_setup_resume_hint() {  # _setup_resume_hint <step-label> <skip-flags...>
  local label="$1"; shift
  echo "" >&2
  echo "  setup stopped at ${label}. Fix the cause above, then resume:" >&2
  echo "    bin/demo setup $*    # earlier steps are skipped / cheap on a re-run" >&2
  echo "    bin/demo setup --only-env             # just the .env step" >&2
  echo "" >&2
}

# sha of requirements.txt (+ the dev-only extras installed alongside it)
_setup_req_hash() {
  { cat "${REPO_ROOT}/requirements.txt" "${REPO_ROOT}/requirements-extra.txt" 2>/dev/null || true; echo "pandas openpyxl"; } \
    | _setup_hash
}

# ---------------------------------------------------------------------------
# Python for .venv. Keep in step with scripts/setup/preflight.py (PY_LADDER,
# venv_state, find_setup_python), which reports the same choice up front.
# ---------------------------------------------------------------------------
_setup_py_ok() {  # <python> -> 0 when it runs and is >= 3.10
  "$1" -c 'import sys; sys.exit(0 if sys.version_info[:2] >= (3, 10) else 1)' 2>/dev/null
}

# _setup_find_python -> prints the interpreter to build .venv with, or returns 1.
# `pyenv which python3` first (it honours a local .python-version) — but only when
# it is >= 3.10: `pyenv global system` is /usr/bin/python3 3.9 on macOS. Then the
# ladder newest-first; system python3 is 3.9 on RHEL/Rocky (and was stock on older
# macOS) — too old for dbt-core's floor, and it fails deep in pip's resolver with a
# wall of "Requires-Python" noise instead of a clear error.
_setup_find_python() {
  local p c
  if command -v pyenv &>/dev/null; then
    p="$(pyenv which python3 2>/dev/null || true)"
    if [[ -n "${p}" ]] && _setup_py_ok "${p}"; then printf '%s' "${p}"; return 0; fi
  fi
  for c in python3.14 python3.13 python3.12 python3.11 python3.10 python3; do
    command -v "${c}" &>/dev/null || continue
    if _setup_py_ok "${c}"; then printf '%s' "${c}"; return 0; fi
  done
  return 1
}

_setup_python_fix() {
  printf '%s' "No Python >=3.10 found on PATH (system python3 is $(python3 --version 2>&1 | awk '{print $2}')). Install one — e.g. 'sudo dnf install python3.11' on RHEL/Rocky, 'brew install python@3.11' on macOS, 'sudo apt install python3.11 python3.11-venv' on Debian/Ubuntu — and re-run."
}

# _setup_venv_ok [--check] -> 0 when .venv runs Python >= 3.10 and has pip. A venv whose
# pip is merely missing is repaired with ensurepip first; only what that cannot fix is
# rebuilt. --check (setup --dry-run) only looks: a dry run writes nothing, not even pip.
_setup_venv_ok() {
  local py="${VENV}/bin/python3"
  if [[ ! -x "${py}" ]] || ! _setup_py_ok "${py}"; then return 1; fi
  "${py}" -c 'import pip' 2>/dev/null && return 0
  [[ "${1:-}" == "--check" ]] && return 1
  detail demo "${VENV} has no pip — repairing it with ensurepip ..."
  "${py}" -m ensurepip --upgrade >/dev/null 2>&1 && "${py}" -c 'import pip' 2>/dev/null
}

# ---------------------------------------------------------------------------
# Step 0 — every input setup needs, checked BEFORE the slow steps (venv, pip,
# cpdctl): Python >= 3.10, .env and its login keys, `oc` when setup logs in,
# the Presto connection JSON. The rules live in scripts/setup/preflight.py
# (--setup-gate), the same ones `bin/demo preflight` reports, and it prints one
# list of everything missing. Read-only: one TCP connect to the OpenShift API, no docker.
# `--skip-preflight` (DEMO_SKIP_PREFLIGHT=1) skips it.
# ---------------------------------------------------------------------------
_setup_inputs_gate() {  # <args forwarded to prepare_env.py...>
  if [[ "${DEMO_SKIP_PREFLIGHT:-0}" == "1" ]]; then
    detail demo "setup inputs: not checked (--skip-preflight)" SKIP
    return 0
  fi
  local py=""
  if [[ -x "${VENV}/bin/python3" ]] && _setup_py_ok "${VENV}/bin/python3"; then
    py="${VENV}/bin/python3"
  else
    py="$(_setup_find_python)" || py="$(command -v python3 || true)"
  fi
  # preflight.py itself runs on 3.9 (and then reports the missing 3.10 with the rest)
  if [[ -z "${py}" ]] || ! "${py}" -c 'import sys; sys.exit(0 if sys.version_info[:2] >= (3, 9) else 1)' 2>/dev/null; then
    detail demo "setup inputs" FAIL
    echo "  [demo] ✗  $(_setup_python_fix)" >&2
    return 1
  fi
  if "${py}" "${REPO_ROOT}/scripts/setup/preflight.py" --setup-gate "$@"; then
    detail demo "setup inputs: Python, .env, oc, Presto JSON" OK
    return 0
  fi
  return 1
}

# Every `oc` that setup / `bin/demo env` cause runs against the repo's PRIVATE kubeconfig
# (.state/kubeconfig, logged in with the .env credentials by scripts/lib/oc_env.py) —
# never ~/.kube/config: a login there would switch the user's current context, and the
# old context rename/delete would hit theirs. A not-yet-existing file just means "not
# logged in", so nothing can fall through to the ambient context. This also replaces a
# `.unusable` sentinel _oc_env_export may have set before .env had usable credentials.
_setup_private_kubeconfig() {
  mkdir -p "${REPO_ROOT}/.state" 2>/dev/null || true
  export KUBECONFIG="${REPO_ROOT}/.state/kubeconfig"
}

cmd_setup() {
  # Steps 1-5 are idempotent: a repeat run skips pip when requirements.txt is
  # unchanged, cpdctl when present, conversions when asked. Flags peeled off
  # here; everything else is forwarded to scripts/setup/prepare_env.py.
  local skip_pip=0 reinstall=0 skip_cpdctl=0 skip_convert=0 only_env=0 \
        docker_refresh=1 no_backup=0 dry_run=0
  local -a env_args=()
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --skip-pip)           skip_pip=1 ;;
      --reinstall)          reinstall=1 ;;
      --skip-cpdctl)        skip_cpdctl=1 ;;
      --skip-convert)       skip_convert=1 ;;
      --only-env)           only_env=1 ;;
      --no-docker-refresh)  docker_refresh=0 ;;
      --no-backup)          no_backup=1; env_args+=("$1") ;;
      --dry-run)            dry_run=1; env_args+=("$1") ;;
      *)                    env_args+=("$1") ;;
    esac
    shift
  done
  [[ "${no_backup}" == "1" ]] && export DEMO_NO_ENV_BACKUP=1
  # --skip-* flags that must survive into the resume hint
  local keep_flags=""
  [[ "${skip_cpdctl}" == "1" ]] && keep_flags="${keep_flags} --skip-cpdctl"
  [[ "${skip_convert}" == "1" ]] && keep_flags="${keep_flags} --skip-convert"
  keep_flags="${keep_flags# }"
  # --dry-run is a read-only run (bin/demo takes no lock for it): steps 1-5 would build
  # .venv, install packages, download cpdctl and write seeds — report them, do none of it.
  local dry_label=""
  if [[ "${dry_run}" == "1" ]]; then
    dry_label="--dry-run: nothing installed or written"
    skip_pip=1 skip_cpdctl=1 skip_convert=1 docker_refresh=0
  fi

  local total=6
  [[ "${only_env}" == "1" ]] && total=1

  demo_banner "Medallion Lakehouse — setup" "Repo|${REPO_ROOT}"
  local _env_fp_before
  _env_fp_before="$(_env_fp ${_SETUP_STACK_KEYS})"

  if [[ "${only_env}" == "0" ]]; then
  # Step 0: a missing input must stop setup in a second, not after pip and cpdctl.
  if ! _setup_inputs_gate ${env_args[@]+"${env_args[@]}"}; then
    _setup_resume_hint "the input check" "${keep_flags}"
    return 1
  fi

  step_start S1 demo "venv" 1 "${total}"
  # Judge .venv itself — never ${PYTHON}, which an in-process caller may have repointed.
  local _venv_check=()
  [[ "${dry_run}" == "1" ]] && _venv_check=(--check)
  if _setup_venv_ok ${_venv_check[@]+"${_venv_check[@]}"}; then
    detail demo "venv already exists at ${VENV} ($("${VENV}/bin/python3" --version 2>&1))" OK
  elif [[ "${dry_run}" == "1" ]]; then
    detail demo "${dry_label} — would (re)create ${VENV}" SKIP
  else
    # A half-created venv (Debian/Ubuntu without python3.X-venv dies in ensurepip
    # AFTER writing bin/python3) or one on Python < 3.10 would otherwise be accepted
    # here forever and fail in pip. .venv is generated and gitignored: rebuild it.
    if [[ -e "${VENV}" ]]; then
      detail demo "existing ${VENV} is incomplete or Python < 3.10 — recreating it" WARN
      [[ "${VENV}" == "${REPO_ROOT}/.venv" ]] && rm -rf "${VENV}"
    fi
    local PY_BIN
    PY_BIN="$(_setup_find_python)" || err "$(_setup_python_fix)"
    detail demo "creating venv with ${PY_BIN} ($("${PY_BIN}" --version 2>&1)) ..."
    if ! "${PY_BIN}" -m venv "${VENV}"; then
      rm -rf "${VENV}"    # never leave a half-built venv the next run would accept
      detail demo "on Debian/Ubuntu install python3.X-venv (e.g. 'sudo apt install python3.12-venv'), then re-run"
      step_fail S1 "venv creation failed"
      _setup_resume_hint S1 "${keep_flags}"
      return 1
    fi
    detail demo "venv created" OK
  fi
  # Every later step (and every later run-all stage in this shell) uses the venv.
  PYTHON="${VENV}/bin/python3"
  step_ok S1

  step_start S2 demo "pip install" 2 "${total}"
  local _req_hash _req_file="${VENV}/.req-hash" _setup_extras_failed=0 _cpdctl_failed=0
  _req_hash="$(_setup_req_hash)"
  if [[ "${skip_pip}" == "1" ]]; then
    step_skip S2 "${dry_label:---skip-pip}"
  elif [[ "${reinstall}" == "0" && -f "${_req_file}" \
          && "$(cat "${_req_file}" 2>/dev/null || true)" == "${_req_hash}" ]]; then
    step_skip S2 "requirements.txt unchanged since the last install (--reinstall to force)"
  else
    if "${PYTHON}" -m pip install --quiet --upgrade pip \
       && "${PYTHON}" -m pip install --quiet -r "${REPO_ROOT}/requirements.txt" \
       && "${PYTHON}" -m pip install --quiet pandas openpyxl; then   # dev-only Excel deps
      printf '%s\n' "${_req_hash}" > "${_req_file}" 2>/dev/null || true
      # Optional extras (docs, Kafka Avro): best-effort, one warning, never fatal
      if [[ -f "${REPO_ROOT}/requirements-extra.txt" ]] \
         && ! "${PYTHON}" -m pip install --quiet -r "${REPO_ROOT}/requirements-extra.txt"; then
        _setup_extras_failed=1
        step_warn S2 "core packages installed; optional extras (requirements-extra.txt: mkdocs, confluent-kafka) failed - docs / Kafka Avro unavailable until: ${PYTHON} -m pip install -r requirements-extra.txt"
      else
        step_ok S2 "packages installed"
      fi
    else
      step_fail S2 "pip install failed"
      _setup_resume_hint S2 "${keep_flags}"
      return 1
    fi
  fi

  step_start S3 demo "cpdctl" 3 "${total}"
  if [[ "${skip_cpdctl}" == "1" ]]; then
    step_skip S3 "${dry_label:---skip-cpdctl}"
  elif _install_cpdctl; then
    step_ok S3
  else
    _cpdctl_failed=1
    step_warn S3 "non-fatal — install manually if this stays broken"
  fi

  step_start S4 demo "excel conversion" 4 "${total}"
  if [[ "${skip_convert}" == "1" ]]; then
    step_skip S4 "${dry_label:---skip-convert}"
  else
    local _n_xlsx=0 _f
    for _f in "${REPO_ROOT}"/data/input/excel/*.xlsx "${REPO_ROOT}"/data/input/excel/*.xls; do
      [[ -e "${_f}" ]] && _n_xlsx=$((_n_xlsx + 1))
    done
    if [[ "${_n_xlsx}" == "0" ]]; then
      step_skip S4 "nothing to convert (no Excel files in data/input/excel/)"
    elif _cmd_excel_inner; then
      step_ok S4
    else
      step_warn S4 "Excel conversion reported a problem — see the output above"
    fi
  fi

  step_start S5 demo "csv conversion" 5 "${total}"
  # data/input/csv/*.csv use semicolons; seeds need comma-delimited raw_*.csv
  if [[ "${skip_convert}" == "1" ]]; then
    step_skip S5 "${dry_label:---skip-convert}"
  else
    local _n_csv=0
    for _f in "${REPO_ROOT}"/data/input/csv/*.csv; do
      [[ -e "${_f}" ]] && _n_csv=$((_n_csv + 1))
    done
    if [[ "${_n_csv}" == "0" ]]; then
      step_skip S5 "nothing to convert (no CSV files in data/input/csv/)"
    elif "${PYTHON}" "${REPO_ROOT}/scripts/data/csv_to_seeds.py"; then
      step_ok S5
    else
      step_warn S5 "csv_to_seeds.py failed — seeds may be stale"
    fi
  fi
  fi  # only_env == 0

  local _idx=6
  [[ "${only_env}" == "1" ]] && _idx=1
  if [[ "${dry_run}" == "1" ]] && ! _setup_venv_ok --check; then
    # no .venv yet: prepare_env.py --dry-run needs only the stdlib
    PYTHON="$(_setup_find_python)" || err "$(_setup_python_fix)"
  elif [[ "${only_env}" == "1" ]]; then
    _require_venv
  fi
  step_start S6 demo "bootstrap .env" "${_idx}" "${total}"
  # No .env: on a terminal prepare_env.py's bootstrap wizard creates it (step 0 already
  # said so); without one there is nobody to ask — stop with the cp hint. Never under
  # --dry-run: the wizard writes .env before prepare_env.py looks at --dry-run.
  [[ -t 0 && "${dry_run}" == "0" ]] || _require_env
  # set -e means a failure here aborts the script before step_ok runs — the
  # step is left "starting" in the log, which is honest: prepare_env.py's own
  # error is the last thing printed, and nothing after it claims success.
  local _rc=0
  _setup_private_kubeconfig
  "${PYTHON}" "${REPO_ROOT}/scripts/setup/prepare_env.py" ${env_args[@]+"${env_args[@]}"} || _rc=$?
  # Inside a wrapper (run-all) later stages reuse KUBECONFIG: re-derive it from the .env
  # setup just wrote, so a stale `.unusable` (or a login made with old values) is not kept.
  if [[ -n "${DEMO_OC_ENV_DONE:-}" && -f "${REPO_ROOT}/.env" ]]; then
    unset DEMO_OC_ENV_DONE
    _oc_env_export
  fi
  if [[ "${_rc}" != "0" ]]; then
    step_fail S6 "prepare_env.py exited ${_rc}"
    _setup_resume_hint S6 "--skip-pip ${keep_flags}"
    return "${_rc}"
  fi
  step_ok S6

  [[ "${docker_refresh}" == "1" ]] && _refresh_stack_after_setup "${_env_fp_before}"

  sep
  if [[ "${dry_run}" == "1" ]]; then ok "Dry run complete — nothing was installed or written."; return 0; fi
  ok "Setup complete."
  if [[ "${_cpdctl_failed}" == "1" ]]; then
    warn "cpdctl was NOT installed (step 3 warned) - 'bin/demo ingest' will fail until it is. Re-run 'bin/demo setup' online, or install cpdctl yourself and put it on PATH."
  fi
  if [[ "${_setup_extras_failed}" == "1" ]]; then
    warn "optional extras failed to install (requirements-extra.txt) - mkdocs and Kafka Avro (confluent-kafka) are unavailable."
  fi
  echo "" >&2
  echo "  Next steps (in order):" >&2
  echo "    bin/demo dbt debug                # verify Presto connection" >&2
  echo "    bin/demo docker up                # start Marquez + Metabase" >&2
  echo "    bin/demo upload                   # upload CSVs to MinIO" >&2
  echo "    bin/demo ingest --wait            # load all 4 tables via cpdctl" >&2
  echo "    bin/demo dbt run --threads 1      # bronze → silver → gold" >&2
  echo "    bin/demo dbt test                 # run all data quality tests" >&2
  echo "" >&2
}
