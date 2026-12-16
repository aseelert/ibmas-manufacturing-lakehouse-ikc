#!/usr/bin/env bash
# =============================================================================
# STEP 2 — SOURCE ENVIRONMENT VARIABLES  (cpd_vars.sh equivalent)
# =============================================================================
# Purpose : Define and export every environment variable required by cpd-cli
#           manage apply-olm and apply-cr for the CPD 5.3 Premium upgrade.
#
# Usage   : source ./step-02-source-env.sh
#           (must be *sourced*, not executed, to export vars into your shell)
#
# Docs    : https://www.ibm.com/docs/en/software-hub/5.3.x?topic=variables
# =============================================================================

# Guard: warn if not sourced
if [[ "${BASH_SOURCE[0]}" == "${0}" ]]; then
  echo "ERROR: This script must be sourced, not executed directly."
  echo "  Run:  source ./step-02-source-env.sh"
  exit 1
fi

# ── Load repo .env if present ─────────────────────────────────────────────────
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
if [[ -f "${REPO_ROOT}/.env" ]]; then
  # shellcheck disable=SC1091
  source "${REPO_ROOT}/.env"
  echo "ℹ  Loaded ${REPO_ROOT}/.env"
fi

# =============================================================================
# A. IBM Software Hub / CPD platform variables
# =============================================================================

# ── Namespace layout ──────────────────────────────────────────────────────────
# Operators namespace (where all OLM/OperatorHub subscriptions land)
export PROJECT_CPD_OPS="${PROJECT_CPD_OPS:-cpd-operators}"

# Operands namespace (where CPD component CRs + pods run)
export PROJECT_CPD_INST_OPERANDS="${PROJECT_CPD_INST_OPERANDS:-cpd-instance}"

# IBM Scheduling Service namespace (cpd-cli creates this automatically)
export PROJECT_CPD_INST_SCHEDULER="${PROJECT_CPD_INST_SCHEDULER:-ibm-cpd-scheduler}"

# IBM Licensing namespace
export PROJECT_IBM_LICENSING="${PROJECT_IBM_LICENSING:-ibm-licensing}"

# Alias used by cpd-cli manage commands (must match operands namespace)
export PROJECT_CPD_INSTANCE="${PROJECT_CPD_INST_OPERANDS}"

# ── CPD version ───────────────────────────────────────────────────────────────
# This cluster runs SWH 5.3.1 patch 14.  cpd-cli manage commands need
# the exact release string "5.3.1" to download the right CASE bundles.
export VERSION="${VERSION:-5.3.1}"
export PATCH_ID="${PATCH_ID:-14}"

# ── Entitlement / pull secret ─────────────────────────────────────────────────
# Your IBM Entitlement Key from https://myibm.ibm.com/products-services/containerlibrary
# Set CPD_IBM_ENTITLEMENT_KEY in your .env or export before sourcing this script
export CPD_IBM_ENTITLEMENT_KEY="${CPD_IBM_ENTITLEMENT_KEY:-<SET_YOUR_ENTITLEMENT_KEY>}"

# ── OLM / Catalog source ──────────────────────────────────────────────────────
# Use "online" for internet-connected clusters or "airgap" for disconnected
export CPD_OLM_TYPE="${CPD_OLM_TYPE:-online}"

# IBM Operator Catalog version/channel
export IBM_OPERATOR_CATALOG="${IBM_OPERATOR_CATALOG:-ibm-operator-catalog}"

# ── Storage ───────────────────────────────────────────────────────────────────
# This cluster has a SINGLE NFS StorageClass (managed-nfs-storage) that
# serves both RWO and RWX.  CPD accepts the same SC for both flags.
# Override via .env if your cluster uses separate OCS/Ceph classes:
#   STG_CLASS_BLOCK=ocs-storagecluster-ceph-rbd
#   STG_CLASS_FILE=ocs-storagecluster-cephfs
export STG_CLASS_BLOCK="${STG_CLASS_BLOCK:-managed-nfs-storage}"
export STG_CLASS_FILE="${STG_CLASS_FILE:-managed-nfs-storage}"

# =============================================================================
# B. Component-specific variables
# =============================================================================

# ── watsonx.data (base + Premium) ─────────────────────────────────────────────
export WATSONX_DATA_INSTANCE_NAME="${WATSONX_DATA_INSTANCE_NAME:-watsonxdata}"

# ── IBM Knowledge Catalog (WKC / IKC) ────────────────────────────────────────
export WKC_INSTANCE_NAME="${WKC_INSTANCE_NAME:-wkc-cr}"

# ── DataStage ─────────────────────────────────────────────────────────────────
export DATASTAGE_INSTANCE_NAME="${DATASTAGE_INSTANCE_NAME:-ds-cr}"

# ── Manta Data Lineage ────────────────────────────────────────────────────────
export MANTA_INSTANCE_NAME="${MANTA_INSTANCE_NAME:-manta}"

# ── Zen / CPD Core ────────────────────────────────────────────────────────────
export ZEN_INSTANCE_NAME="${ZEN_INSTANCE_NAME:-lite-cr}"

# =============================================================================
# C. cpd-cli manage plug-in configuration
# =============================================================================

# Work directory for cpd-cli manage (defaults to ~/.cpd-cli/work)
export CPD_CLI_MANAGE_WORKSPACE="${CPD_CLI_MANAGE_WORKSPACE:-${HOME}/.cpd-cli/work}"

# Path to the install-options.yml generated in step-04
export COMPONENTS_INSTALL_OPTIONS="${SCRIPT_DIR}/step-04-install-options.yml"

# =============================================================================
# D. Derived convenience aliases
# =============================================================================
export CPD_INSTANCE_NS="${PROJECT_CPD_INST_OPERANDS}"
export CPD_OPS_NS="${PROJECT_CPD_OPS}"

# =============================================================================
# E. Validation
# =============================================================================
MISSING=()
[[ "${CPD_IBM_ENTITLEMENT_KEY}" == "<SET_YOUR_ENTITLEMENT_KEY>" ]] && \
  MISSING+=("CPD_IBM_ENTITLEMENT_KEY")

if [[ ${#MISSING[@]} -gt 0 ]]; then
  echo ""
  echo "⚠  WARNING: The following required variables are not set:"
  for v in "${MISSING[@]}"; do
    echo "     - ${v}"
  done
  echo ""
  echo "   Set them in ${REPO_ROOT}/.env before running upgrade steps."
fi

# =============================================================================
# F. Print summary
# =============================================================================
echo ""
echo "═══════════════════════════════════════════════════════════════"
echo "  CPD Environment Variables"
echo "═══════════════════════════════════════════════════════════════"
echo "  VERSION                    = ${VERSION} (patch ${PATCH_ID})"
echo "  PROJECT_CPD_OPS            = ${PROJECT_CPD_OPS}"
echo "  PROJECT_CPD_INST_OPERANDS  = ${PROJECT_CPD_INST_OPERANDS}"
echo "  PROJECT_CPD_INST_SCHEDULER = ${PROJECT_CPD_INST_SCHEDULER}"
echo "  STG_CLASS_BLOCK            = ${STG_CLASS_BLOCK}"
echo "  STG_CLASS_FILE             = ${STG_CLASS_FILE}"
echo "  COMPONENTS_INSTALL_OPTIONS = ${COMPONENTS_INSTALL_OPTIONS}"
echo "  CPD_OLM_TYPE               = ${CPD_OLM_TYPE}"
echo "═══════════════════════════════════════════════════════════════"
echo ""
echo "✔  Environment sourced — proceed to ./step-03-update-operators-olm.sh"
