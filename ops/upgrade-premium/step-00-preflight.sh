#!/usr/bin/env bash
# =============================================================================
# STEP 0 — PRE-FLIGHT CHECKS
# =============================================================================
# Purpose : Verify that the bastion/admin workstation and the OpenShift cluster
#           are in a state suitable for the watsonx.data ➜ Premium upgrade.
#
# Run on  : bastion host (or any workstation with oc + cpd-cli access)
# Safe    : read-only — no changes are made
# =============================================================================
set -euo pipefail

# ── colour helpers ────────────────────────────────────────────────────────────
RED='\033[0;31m'; GRN='\033[0;32m'; YLW='\033[0;33m'; CYN='\033[0;36m'
BLD='\033[1m'; RST='\033[0m'
ok()   { echo -e "${GRN}✔  $*${RST}"; }
warn() { echo -e "${YLW}⚠  $*${RST}"; }
fail() { echo -e "${RED}✘  $*${RST}"; ERRORS=$((ERRORS+1)); }
hdr()  { echo -e "\n${BLD}${CYN}═══ $* ═══${RST}"; }
ERRORS=0

# ── Source project .env if present ───────────────────────────────────────────
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
if [[ -f "${REPO_ROOT}/.env" ]]; then
  # shellcheck disable=SC1091
  source "${REPO_ROOT}/.env"
  ok "Loaded ${REPO_ROOT}/.env"
fi

# ── Required vars ─────────────────────────────────────────────────────────────
: "${PROJECT_CPD_INST_OPERANDS:=cpd-instance}"
: "${PROJECT_CPD_OPS:=cpd-operators}"
: "${CPD_CLI_VERSION_MIN:=14.3.1}"

# =============================================================================
hdr "1. Tool Versions"
# =============================================================================

# oc client
if command -v oc &>/dev/null; then
  OC_VER=$(oc version --client -o json 2>/dev/null | python3 -c "import sys,json; print(json.load(sys.stdin)['clientVersion']['gitVersion'])" 2>/dev/null || oc version --client 2>&1 | head -1)
  ok "oc client : ${OC_VER}"
else
  fail "oc client not found — install the OpenShift CLI first"
fi

# cpd-cli
if command -v cpd-cli &>/dev/null; then
  CPD_VER=$(cpd-cli version 2>&1 | grep -Eo '[0-9]+\.[0-9]+\.[0-9]+' | head -1 || echo "unknown")
  ok "cpd-cli   : ${CPD_VER}"
  # Minimal version check (major.minor)
  CPD_MAJOR=$(echo "${CPD_VER}" | cut -d. -f1)
  CPD_MINOR=$(echo "${CPD_VER}" | cut -d. -f2)
  if [[ "${CPD_MAJOR}" -lt 14 ]] || { [[ "${CPD_MAJOR}" -eq 14 ]] && [[ "${CPD_MINOR}" -lt 3 ]]; }; then
    fail "cpd-cli must be >= ${CPD_CLI_VERSION_MIN}  (found ${CPD_VER})"
    echo "     Download: https://github.com/IBM/cpd-cli/releases"
  fi
else
  fail "cpd-cli not found — see https://github.com/IBM/cpd-cli/releases (need >= ${CPD_CLI_VERSION_MIN})"
fi

# Python3 (used by scripts)
if command -v python3 &>/dev/null; then
  ok "python3   : $(python3 --version 2>&1)"
else
  warn "python3 not found — some helper scripts may fail"
fi

# =============================================================================
hdr "2. OpenShift Cluster Connectivity"
# =============================================================================
if oc whoami &>/dev/null; then
  OC_USER=$(oc whoami)
  OC_SERVER=$(oc whoami --show-server 2>/dev/null || echo "unknown")
  ok "Logged in as : ${OC_USER}"
  ok "API server   : ${OC_SERVER}"
  if [[ "${OC_USER}" != *"admin"* && "${OC_USER}" != *"cluster"* ]]; then
    warn "Not logged in as cluster-admin — some commands may fail"
  fi
else
  fail "Not authenticated to OpenShift — run: oc login <api-url> -u <user>"
fi

OCP_VER=$(oc get clusterversion version -o jsonpath='{.status.desired.version}' 2>/dev/null || echo "unknown")
ok "OpenShift version: ${OCP_VER}"
OCP_MAJOR=$(echo "${OCP_VER}" | cut -d. -f1)
OCP_MINOR=$(echo "${OCP_VER}" | cut -d. -f2)
if [[ "${OCP_MAJOR}" -lt 4 ]] || { [[ "${OCP_MAJOR}" -eq 4 ]] && [[ "${OCP_MINOR}" -lt 12 ]]; }; then
  fail "OpenShift >= 4.12 required for CPD 5.3 Premium (found ${OCP_VER})"
fi

# =============================================================================
hdr "3. CPD Namespaces"
# =============================================================================
for NS in "${PROJECT_CPD_INST_OPERANDS}" "${PROJECT_CPD_OPS}"; do
  if oc get namespace "${NS}" &>/dev/null; then
    ok "Namespace exists: ${NS}"
  else
    fail "Namespace missing: ${NS}  (check PROJECT_CPD_INST_OPERANDS / PROJECT_CPD_OPS)"
  fi
done

# =============================================================================
hdr "4. Current Component Versions"
# =============================================================================
echo "── watsonx.data ──────────────────────────────────────────────────────────"
oc get wxd -n "${PROJECT_CPD_INST_OPERANDS}" 2>/dev/null || warn "No wxd CR found in ${PROJECT_CPD_INST_OPERANDS}"

echo "── WKC / IKC ─────────────────────────────────────────────────────────────"
oc get wkc.wkc.cpd.ibm.com -n "${PROJECT_CPD_INST_OPERANDS}" 2>/dev/null || warn "No WKC CR found"

echo "── DataStage ─────────────────────────────────────────────────────────────"
oc get datastages.ds.cpd.ibm.com -n "${PROJECT_CPD_INST_OPERANDS}" 2>/dev/null || warn "No DataStage CR found"

echo "── Manta (lineage) ───────────────────────────────────────────────────────"
oc get manta -n "${PROJECT_CPD_INST_OPERANDS}" 2>/dev/null \
  || oc get mantaflow -n "${PROJECT_CPD_INST_OPERANDS}" 2>/dev/null \
  || warn "No Manta CR found (check custom resource name for your version)"

echo "── Zen / CPD Core ────────────────────────────────────────────────────────"
oc get zenservice -n "${PROJECT_CPD_INST_OPERANDS}" 2>/dev/null || warn "No Zenservice CR found"

# =============================================================================
hdr "5. GPU Node / Operator Check"
# =============================================================================
# wxd_premium_enable_models_on valid values: "cpu" | "gpu"
#   cpu → AI model pods run on standard CPU worker nodes (this install)
#   gpu → AI model pods on NVIDIA GPU nodes (requires GPU hardware + operator)
# Source: IBM Software Hub 5.3 install-options docs example shows "cpu".
GPU_NODES=$(oc get nodes -o json 2>/dev/null \
  | python3 -c "
import sys, json
nodes = json.load(sys.stdin)['items']
gpu = [n['metadata']['name'] for n in nodes
       if 'nvidia.com/gpu' in n.get('status',{}).get('capacity',{})]
print('\n'.join(gpu) if gpu else 'NONE')
")
if [[ "${GPU_NODES}" == "NONE" ]]; then
  ok "No GPU nodes detected — CPU-only path confirmed (wxd_premium_enable_models_on: cpu)"
else
  warn "GPU nodes found: ${GPU_NODES}"
  warn "install-options.yml is set to cpu — change to gpu if you want GPU-accelerated models"
fi

# Check for NVIDIA GPU Operator (not needed for cpu path)
if oc get csv -A 2>/dev/null | grep -qi "gpu-operator"; then
  warn "NVIDIA GPU Operator found — not required for cpu path, harmless to leave"
else
  ok "No NVIDIA GPU Operator (not required for wxd_premium_enable_models_on: cpu)"
fi

# Check for Red Hat OpenShift AI (not needed for cpu path)
if oc get csv -A 2>/dev/null | grep -qi "rhods\|opendatahub\|openshift-ai"; then
  warn "Red Hat OpenShift AI operator found — not required for cpu path, harmless to leave"
else
  ok "No Red Hat OpenShift AI operator (not required for wxd_premium_enable_models_on: cpu)"
fi

# =============================================================================
hdr "6. Storage Classes"
# =============================================================================
echo "Available StorageClasses (you need a default RWO SC):"
oc get sc 2>/dev/null | head -20
DEFAULT_SC=$(oc get sc -o json 2>/dev/null \
  | python3 -c "
import sys, json
scs = json.load(sys.stdin)['items']
default = [s['metadata']['name'] for s in scs
           if s.get('metadata',{}).get('annotations',{}).get('storageclass.kubernetes.io/is-default-class') == 'true']
print(', '.join(default) if default else 'NONE')
")
if [[ "${DEFAULT_SC}" == "NONE" ]]; then
  warn "No default StorageClass found — set one before upgrading"
else
  ok "Default StorageClass: ${DEFAULT_SC}"
fi

# =============================================================================
hdr "7. Existing Pods (non-Running/Completed)"
# =============================================================================
UNHEALTHY=$(oc get pods -n "${PROJECT_CPD_INST_OPERANDS}" 2>/dev/null \
  | grep -vE 'Running|Completed|NAME' || true)
if [[ -z "${UNHEALTHY}" ]]; then
  ok "All pods in ${PROJECT_CPD_INST_OPERANDS} are Running or Completed"
else
  warn "Unhealthy pods found — resolve before upgrading:"
  echo "${UNHEALTHY}"
fi

# =============================================================================
hdr "8. Entitlement Key (IBM Container Registry)"
# =============================================================================
if oc get secret ibm-entitlement-key -n "${PROJECT_CPD_INST_OPERANDS}" &>/dev/null; then
  ok "ibm-entitlement-key secret exists in ${PROJECT_CPD_INST_OPERANDS}"
else
  fail "ibm-entitlement-key secret NOT found in ${PROJECT_CPD_INST_OPERANDS}"
  echo "     Create it:  oc create secret docker-registry ibm-entitlement-key \\"
  echo "       --docker-server=cp.icr.io \\"
  echo "       --docker-username=cp \\"
  echo "       --docker-password=<your-entitlement-key> \\"
  echo "       -n ${PROJECT_CPD_INST_OPERANDS}"
fi

if oc get secret ibm-entitlement-key -n "${PROJECT_CPD_OPS}" &>/dev/null; then
  ok "ibm-entitlement-key secret exists in ${PROJECT_CPD_OPS}"
else
  fail "ibm-entitlement-key secret NOT found in ${PROJECT_CPD_OPS}"
fi

# =============================================================================
hdr "Summary"
# =============================================================================
if [[ "${ERRORS}" -eq 0 ]]; then
  ok "ALL PRE-FLIGHT CHECKS PASSED — proceed to step-01-sync-cli.sh"
else
  fail "PRE-FLIGHT FAILED with ${ERRORS} error(s) — fix above issues before continuing"
  exit 1
fi
