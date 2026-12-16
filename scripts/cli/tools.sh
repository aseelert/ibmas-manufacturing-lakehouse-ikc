#!/usr/bin/env bash
# shellcheck shell=bash
# scripts/cli/tools.sh — bin/demo module: preflight, mcp-check, env, token.
# Sourced by bin/demo (shares its shell, globals and `set -euo pipefail`); never run directly.

# ---------------------------------------------------------------------------
# Command: preflight
# ---------------------------------------------------------------------------
cmd_preflight() {
  # A LOCAL interpreter: run-all calls this in-process before the setup stage, and
  # repointing the global PYTHON at the system python3 made setup skip creating .venv
  # and pip-install into the system interpreter.
  local py
  py="$(_demo_python)" || err "python3 not found on PATH — install Python >= 3.10"
  "${py}" "${REPO_ROOT}/scripts/setup/preflight.py" "$@"
}

# ---------------------------------------------------------------------------
# Command: status
# ---------------------------------------------------------------------------
cmd_status() {
  # Flags are validated before this runs (_cmd_argspec reads them from the script's own --help).
  local py   # never the global PYTHON — see cmd_preflight
  py="$(_demo_python)" || err "python3 not found on PATH — install Python >= 3.10"
  "${py}" "${REPO_ROOT}/scripts/setup/status_dashboard.py" "$@"
}

# ---------------------------------------------------------------------------
# Command: lint
# ---------------------------------------------------------------------------
# bin/demo lint — bash -n + shellcheck over bin/demo and every module; the same
# check CI runs (.github/workflows/shellcheck.yml).
cmd_lint() {
  _reject_args lint "$@"
  local f rc=0
  for f in "${REPO_ROOT}/bin/demo" "${REPO_ROOT}"/scripts/cli/*.sh; do
    bash -n "${f}" || rc=1
  done
  if command -v shellcheck >/dev/null 2>&1; then
    shellcheck -x -S warning "${REPO_ROOT}/bin/demo" "${REPO_ROOT}"/scripts/cli/*.sh || rc=1
  else
    info "shellcheck not installed — syntax checked only (brew install shellcheck)"
  fi
  if [[ ${rc} -eq 0 ]]; then ok "lint clean"; else err "lint failed"; fi
}

# ---------------------------------------------------------------------------
# Command: mcp-check
# ---------------------------------------------------------------------------
# Verifies every configured MCP server targets the CPD host named in .env.
#
# MCP servers carry their own endpoint and credentials in .bob/mcp.json and
# .claude/.mcp.json — nothing links them to .env. An MCP tool pointed at another
# cluster will read and WRITE governance artifacts there without saying so, and
# the artifacts simply appear somewhere else.
#
# .env is the source of truth. `--fix` rewrites the configs to match it; there
# is deliberately no way round to make .env match a config.
cmd_mcp_check() {
  _require_env
  # stdlib only: before `bin/demo setup` has built .venv the system python3 runs it
  local py="${REPO_ROOT}/.venv/bin/python"
  [[ -x "${py}" ]] || py="$(command -v python3 || true)"
  [[ -n "${py}" ]] || err "python3 not found — install Python >= 3.10, then bin/demo setup"
  "${py}" "${REPO_ROOT}/scripts/setup/check_mcp_cluster.py" "$@"
}

# ---------------------------------------------------------------------------
# Command: ru-metric
# ---------------------------------------------------------------------------
# RU / VPC / MAU licence metering from the IBM License Service and the Usage Metering Service.
# Read-only; oc runs against .state/kubeconfig (no login here: `bin/demo setup` makes it).
cmd_ru_metric() {
  local py
  py="$(_demo_python)" || err "python3 not found on PATH — install Python >= 3.10"
  _load_env
  "${py}" "${REPO_ROOT}/scripts/ops/ru_metrics.py" "$@"
}

# ---------------------------------------------------------------------------
# Command: features
# ---------------------------------------------------------------------------
# Semantic layer integration / OpenTelemetry / IBM Manta Data lineage of watsonx.data: status, enable, disable.
# status and --dry-run are read-only; enable/disable change the cluster (disable asks for DISABLE).
cmd_features() {
  local py
  py="$(_demo_python)" || err "python3 not found on PATH — install Python >= 3.10"
  _load_env
  "${py}" "${REPO_ROOT}/scripts/ops/features.py" "$@"
}

# ---------------------------------------------------------------------------
# Command: env
# ---------------------------------------------------------------------------
cmd_env() {
  _require_venv
  _require_env
  info "Refreshing .env (scripts/setup/prepare_env.py $*) ..."
  _setup_private_kubeconfig   # oc only ever sees .state/kubeconfig, never ~/.kube/config
  "${PYTHON}" "${REPO_ROOT}/scripts/setup/prepare_env.py" "$@"
}

# ---------------------------------------------------------------------------
# Command: token
# ---------------------------------------------------------------------------
cmd_token() {
  _require_venv
  _require_env
  info "Refreshing bearer token (scripts/setup/get_token.py --export) ..."
  "${PYTHON}" "${REPO_ROOT}/scripts/setup/get_token.py" --export "$@"
}
