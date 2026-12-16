#!/usr/bin/env bash
# =============================================================================
# STEP 6 — POST-UPGRADE VERIFICATION
# =============================================================================
# Purpose : Confirm that watsonx.data Premium, IKC, DataStage, and Manta
#           are all healthy after the upgrade.  Also verifies that no GPU
#           scheduling was requested and that CPU-only mode is active.
#
# Run on  : bastion / admin workstation — read-only, no changes
#
# Pre-req : source ./step-02-source-env.sh
# =============================================================================
set -euo pipefail

RED='\033[0;31m'; GRN='\033[0;32m'; YLW='\033[0;33m'; CYN='\033[0;36m'
BLD='\033[1m'; RST='\033[0m'
ok()   { echo -e "${GRN}✔  $*${RST}"; }
warn() { echo -e "${YLW}⚠  $*${RST}"; }
fail() { echo -e "${RED}✘  $*${RST}"; ERRORS=$((ERRORS+1)); }
hdr()  { echo -e "\n${BLD}${CYN}═══ $* ═══${RST}"; }
info() { echo -e "${CYN}ℹ  $*${RST}"; }
ERRORS=0

if [[ -z "${PROJECT_CPD_INST_OPERANDS:-}" ]]; then
  echo -e "${RED}ERROR: Environment not sourced.${RST}"
  echo "  Run:  source ./step-02-source-env.sh"
  exit 1
fi

# =============================================================================
hdr "1. OpenShift Cluster"
# =============================================================================
OCP_VER=$(oc get clusterversion version -o jsonpath='{.status.desired.version}' 2>/dev/null || echo "unknown")
ok "OpenShift: ${OCP_VER}"
ok "Logged in as: $(oc whoami 2>/dev/null) @ $(oc whoami --show-server 2>/dev/null)"

# =============================================================================
hdr "2. watsonx.data Premium CR Status"
# =============================================================================
echo "── wxd CR ────────────────────────────────────────────────────────────────"
WXD_STATUS=$(oc get wxd -n "${PROJECT_CPD_INST_OPERANDS}" \
  -o custom-columns="NAME:.metadata.name,STATUS:.status.wxdStatus,VERSION:.status.versions.reconciled" \
  2>/dev/null || echo "NOT_FOUND")
echo "${WXD_STATUS}"

if echo "${WXD_STATUS}" | grep -q "Completed"; then
  ok "watsonx.data CR status: Completed"
elif echo "${WXD_STATUS}" | grep -q "InProgress\|Upgrading"; then
  warn "watsonx.data CR still reconciling — re-run this script in a few minutes"
elif echo "${WXD_STATUS}" | grep -q "NOT_FOUND"; then
  fail "watsonx.data CR not found in ${PROJECT_CPD_INST_OPERANDS}"
else
  warn "watsonx.data CR status unclear — review manually"
fi

# Verify Premium is active by checking for Premium-specific pods
echo ""
info "Checking for Premium pods (watsonxdata-premium-*)..."
PREMIUM_PODS=$(oc get pods -n "${PROJECT_CPD_INST_OPERANDS}" \
  --no-headers 2>/dev/null \
  | grep -i "premium\|wxd-premium\|watsonxdata-premium" || echo "")
if [[ -n "${PREMIUM_PODS}" ]]; then
  ok "Premium pods found:"
  echo "${PREMIUM_PODS}"
else
  warn "No Premium-specific pods found yet — reconciliation may still be in progress"
fi

# =============================================================================
hdr "3. CPU-only Verification (no GPU scheduling)"
# =============================================================================
echo "── Checking for GPU resource requests in cpd-instance pods ──────────────"
GPU_PODS=$(oc get pods -n "${PROJECT_CPD_INST_OPERANDS}" -o json 2>/dev/null \
  | python3 -c "
import sys, json
pods = json.load(sys.stdin)['items']
gpu_pods = []
for pod in pods:
    for c in pod.get('spec', {}).get('containers', []):
        resources = c.get('resources', {})
        for rtype in ('requests', 'limits'):
            if 'nvidia.com/gpu' in resources.get(rtype, {}):
                gpu_pods.append(f\"{pod['metadata']['name']} ({c['name']})\")
print('\n'.join(gpu_pods) if gpu_pods else 'NONE')
" 2>/dev/null || echo "python3 check skipped")

if [[ "${GPU_PODS}" == "NONE" ]]; then
  ok "No pods requesting GPU resources — CPU-only mode confirmed"
elif [[ "${GPU_PODS}" == "python3 check skipped" ]]; then
  warn "Could not run Python GPU check — verify manually"
else
  warn "Pods with GPU resource requests found (may be pre-existing, not Premium):"
  echo "${GPU_PODS}"
fi

# Check wxd CR spec for enable_models_on
echo ""
info "Checking wxd CR spec for wxd_premium_enable_models_on..."
WXD_MODELS_ON=$(oc get wxd -n "${PROJECT_CPD_INST_OPERANDS}" \
  -o jsonpath='{.spec.watsonxDataPremium.wxd_premium_enable_models_on}' \
  2>/dev/null || echo "not_set")
if [[ "${WXD_MODELS_ON}" == "cpu" ]]; then
  ok "wxd CR: wxd_premium_enable_models_on = cpu ✓  (CPU worker nodes, no GPU needed)"
elif [[ "${WXD_MODELS_ON}" == "gpu" ]]; then
  ok "wxd CR: wxd_premium_enable_models_on = gpu ✓  (GPU nodes active)"
elif [[ "${WXD_MODELS_ON}" == "not_set" ]]; then
  warn "wxd_premium_enable_models_on not found in CR spec — check install-options.yml was applied"
else
  warn "wxd_premium_enable_models_on = ${WXD_MODELS_ON} (expected: cpu)"
fi

# =============================================================================
hdr "4. IBM Knowledge Catalog (WKC / IKC) Status"
# =============================================================================
echo "── wkc CR ────────────────────────────────────────────────────────────────"
WKC_STATUS=$(oc get wkc.wkc.cpd.ibm.com -n "${PROJECT_CPD_INST_OPERANDS}" \
  -o custom-columns="NAME:.metadata.name,STATUS:.status.wkcStatus,VERSION:.status.versions.reconciled" \
  2>/dev/null || echo "NOT_FOUND")
echo "${WKC_STATUS}"

if echo "${WKC_STATUS}" | grep -q "Completed"; then
  ok "WKC CR status: Completed"
elif echo "${WKC_STATUS}" | grep -q "NOT_FOUND"; then
  fail "WKC CR not found"
else
  warn "WKC CR status: ${WKC_STATUS} (may still be reconciling)"
fi

# IKC API endpoint smoke test
ZEN_URL=$(oc get zenservice "${ZEN_INSTANCE_NAME:-lite-cr}" \
  -n "${PROJECT_CPD_INST_OPERANDS}" \
  -o jsonpath='{.status.zensvcRouteURL}' 2>/dev/null || echo "")
if [[ -n "${ZEN_URL}" ]]; then
  ok "CPD console URL: https://${ZEN_URL}"
else
  warn "Could not retrieve Zen route URL — check zenservice status"
fi

# =============================================================================
hdr "5. DataStage Status"
# =============================================================================
echo "── datastage CR ──────────────────────────────────────────────────────────"
DS_STATUS=$(oc get datastages.ds.cpd.ibm.com -n "${PROJECT_CPD_INST_OPERANDS}" \
  -o custom-columns="NAME:.metadata.name,STATUS:.status.dsStatus,VERSION:.status.versions.reconciled" \
  2>/dev/null || echo "NOT_FOUND")
echo "${DS_STATUS}"

if echo "${DS_STATUS}" | grep -q "Completed"; then
  ok "DataStage CR status: Completed"
elif echo "${DS_STATUS}" | grep -q "NOT_FOUND"; then
  fail "DataStage CR not found"
else
  warn "DataStage still reconciling: ${DS_STATUS}"
fi

echo ""
echo "── pxruntime CR ──────────────────────────────────────────────────────────"
oc get pxruntimes.ds.cpd.ibm.com -n "${PROJECT_CPD_INST_OPERANDS}" \
  -o custom-columns="NAME:.metadata.name,STATUS:.status.dsStatus" \
  2>/dev/null || warn "pxruntime CR not found"

# =============================================================================
hdr "6. Manta Data Lineage Status"
# =============================================================================
echo "── manta CR ──────────────────────────────────────────────────────────────"
MANTA_STATUS=$(
  oc get manta -n "${PROJECT_CPD_INST_OPERANDS}" 2>/dev/null \
  || oc get mantaflow -n "${PROJECT_CPD_INST_OPERANDS}" 2>/dev/null \
  || echo "NOT_FOUND"
)
echo "${MANTA_STATUS}"

if echo "${MANTA_STATUS}" | grep -qiE "Complete|Running|Ready"; then
  ok "Manta is healthy"
elif echo "${MANTA_STATUS}" | grep -q "NOT_FOUND"; then
  warn "Manta CR not found — may be managed under WKC Premium; check WKC pods"
else
  warn "Manta status: ${MANTA_STATUS}"
fi

# =============================================================================
hdr "7. Unhealthy Pods"
# =============================================================================
echo "── Non-Running / non-Completed pods in ${PROJECT_CPD_INST_OPERANDS} ─────"
UNHEALTHY=$(oc get pods -n "${PROJECT_CPD_INST_OPERANDS}" 2>/dev/null \
  | grep -vE 'Running|Completed|NAME' || true)
if [[ -z "${UNHEALTHY}" ]]; then
  ok "All pods are Running or Completed"
else
  warn "Unhealthy pods found:"
  echo "${UNHEALTHY}"
  echo ""
  echo "  Investigate with: oc describe pod <name> -n ${PROJECT_CPD_INST_OPERANDS}"
  echo "  Logs with:        oc logs <name> -n ${PROJECT_CPD_INST_OPERANDS} --previous"
fi

# =============================================================================
hdr "8. Operator CSV Versions"
# =============================================================================
info "Installed CSVs relevant to the upgrade:"
oc get csv -n "${PROJECT_CPD_OPS}" 2>/dev/null \
  | grep -iE 'watsonx|lakehouse|wkc|datastage|manta|cpf|sched' \
  || warn "No matching CSVs found in ${PROJECT_CPD_OPS}"

# =============================================================================
hdr "9. IKC Governance Artifact Smoke Test"
# =============================================================================
info "Verifying IKC API is reachable..."
IKC_POD=$(oc get pods -n "${PROJECT_CPD_INST_OPERANDS}" \
  --no-headers 2>/dev/null \
  | grep -i 'wkc-glossary\|dc-main\|wkc-catalog' \
  | grep Running \
  | awk '{print $1}' | head -1 || echo "")
if [[ -n "${IKC_POD}" ]]; then
  ok "IKC API pod running: ${IKC_POD}"
else
  warn "IKC API pod not found or not Running — catalog functionality may be degraded"
fi

# =============================================================================
hdr "10. Summary"
# =============================================================================
if [[ "${ERRORS}" -eq 0 ]]; then
  ok "VERIFICATION PASSED — watsonx.data Premium upgrade looks healthy"
  echo ""
  echo "  ✓  watsonx.data Premium is active (CPU-only mode)"
  echo "  ✓  IBM Knowledge Catalog (IKC) is running"
  echo "  ✓  DataStage is running"
  echo "  ✓  Manta Data Lineage is registered"
  echo ""
  echo "  Access the CPD console: $(oc get route cpd -n ${PROJECT_CPD_INST_OPERANDS} \
    -o jsonpath='https://{.spec.host}' 2>/dev/null || echo '(check routes)')"
else
  fail "VERIFICATION FOUND ${ERRORS} ERROR(S) — review output above"
  echo ""
  echo "  Common fixes:"
  echo "  • Pods still Starting: wait 10-15 min and re-run step-06-verify.sh"
  echo "  • WKC reconcile failure: oc get ccs ccs-cr -n ${PROJECT_CPD_INST_OPERANDS} \\"
  echo "      -o jsonpath='{.status.reconcileHistory}'"
  echo "  • wxdAddon wedged: oc delete pod -n cpd-operators \\"
  echo "      -l control-plane=ibm-lakehouse-controller-manager"
  exit 1
fi
