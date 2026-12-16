#!/usr/bin/env bash
# shellcheck shell=bash
# scripts/cli/governance.sh — bin/demo module: IKC governance import + CPD catalog provisioning.
# Sourced by bin/demo (shares its shell, globals and `set -euo pipefail`); never run directly.

# ---------------------------------------------------------------------------
# Command: governance
# ---------------------------------------------------------------------------
# Imports the governance/ikc/*.csv artifacts into IBM Knowledge Catalog and
# publishes each stage before the next one runs (categories → classifications →
# terms → data classes → rules). Publishing between stages is required: a data
# class cannot resolve its Related Terms against a term that is still a draft.
# All arguments are passed through (--dry-run, --publish-only, --no-publish,
# --only <stage>, --verify-only). See scripts/governance/README.md.
#
# `bin/demo governance check` is the read-only counterpart: it compares every CSV
# row with what is published in IKC (category, description, tags, classifications,
# related terms, enabled flag, data-class regex) and exits 1 on any difference.
cmd_governance() {
  _require_env
  _require_venv
  if [[ "${1:-}" == "check" ]]; then
    shift
    info "Comparing governance/ikc/*.csv with IKC (read-only) ..."
    "${REPO_ROOT}/.venv/bin/python" \
      "${REPO_ROOT}/scripts/governance/check_ikc_sources.py" "$@"
    return
  fi
  info "Provisioning IKC governance artifacts ..."
  "${REPO_ROOT}/.venv/bin/python" \
    "${REPO_ROOT}/scripts/governance/provision_ikc.py" "$@"
}

# ---------------------------------------------------------------------------
# Command: catalog
# ---------------------------------------------------------------------------
# Builds the CPD cataloguing pipeline that consumes the governance artifacts:
# a watsonx.data platform connection, a project, a metadata import over the dbt
# medallion tables (the Spark schema is deliberately excluded), and a metadata
# enrichment that profiles them and assigns the governance glossary.
#
# Run `bin/demo governance` first — term assignment can only match against terms
# that are already published.
#
# The project's default enrichment settings (Manage > Metadata enrichment) are
# written as soon as the project exists, because an enrichment reads them when
# it runs: rule-based term assignment, training assets taken from the project,
# balanced tuning, and key relationships suggested and auto-assigned at 0.8.
#
# Every step is idempotent: existing objects are adopted by name, not
# duplicated, so re-running is the intended way to resume after a failure.
# Arguments are passed through:
#   --dry-run --run --include-raw --auth --publish --status
#   --settings              only the project's default enrichment settings
#   --relationships         only the deep primary/foreign key analysis
#   --sampling-percent PCT  records that analysis samples (default 50)
#   --refresh-credentials   rewrite the connections' API key from .env
# See docs/governance/cpd-catalog-api.md.
cmd_catalog() {
  _require_env
  _require_venv
  info "Provisioning the CPD connection / project / MDI / MDE chain ..."
  "${REPO_ROOT}/.venv/bin/python" \
    "${REPO_ROOT}/scripts/governance/provision_cpd_catalog.py" "$@"
}

# ---------------------------------------------------------------------------
# Command: reporting-db  (OPTIONAL — never stops a pipeline)
#
# Deploys PostgreSQL 18 into namespace cpd-postgres if it is not there, registers
# it in CPD (connection + DSD, named like the Presto ones) and grants cpadmin the
# reporting roles. Any failure is printed and the command still returns 0;
# with --strict the exit code is passed on. run-all passes --strict inside a
# subshell, so a failure is recorded as `warn` (not ok: --resume retries it)
# while the run itself carries on.
# See docs/operations/reporting-database.md.
# ---------------------------------------------------------------------------
cmd_reporting_db() {
  _require_env
  info "Reporting PostgreSQL (optional): deploy · connection · DSD · roles ..."
  local rc=0 a strict=false
  if [[ -x "${REPO_ROOT}/.venv/bin/python" ]]; then
    "${REPO_ROOT}/.venv/bin/python" \
      "${REPO_ROOT}/scripts/governance/provision_reporting_pg.py" "$@" || rc=$?
  else
    warn ".venv not found — run bin/demo setup first"
    rc=1
  fi
  if (( rc != 0 )); then
    warn "reporting database step failed (exit ${rc}) — it is optional, continuing"
    for a in "$@"; do [[ "${a}" == "--strict" ]] && strict=true; done
    if [[ "${strict}" == "true" ]]; then return "${rc}"; fi
  fi
  return 0
}
