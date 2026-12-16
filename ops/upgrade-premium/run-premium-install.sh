#!/usr/bin/env bash
# =============================================================================
# run-premium-install.sh — Sequential Premium component installer
# =============================================================================
# Purpose : Run all 4 Premium install-components steps in dependency order,
#           one after the other, with a status gate between each.
#           Designed to run inside a tmux session on the bastion so SSH drops
#           do not abort the upgrade.
#
# Run on  : ibmas@ibmas-bastion  (NOT on the local workstation)
# SSH     : ssh ibmas-bastion
# Usage   :
#   # Start a tmux session, then:
#   tmux new-session -s premium 2>/dev/null || tmux attach -t premium
#   source ~/.config/ibm-software-hub/cpd_vars.sh
#   ~/.config/ibm-software-hub/relogin.sh
#   bash ~/cpd-cli-workspace/work/run-premium-install.sh
#
# Prerequisites (must be true before running this script):
#   ✅  cpd_platform     — already Completed (chart 5.4.14)
#   ✅  cluster_scoped_resources.yaml — applied (WxdAddonPremium CRD present)
#   ✅  install-options.yml — contains wxd_premium_enable_models_on=cpu + licenseType=premium
#   ✅  olm-utils-play-v4  — running (podman ps | grep olm-utils)
#   ✅  oc session          — valid (oc whoami returns kube:admin)
#
# ⚠️  DO NOT use apply-cr for Premium components — it silently no-ops.
#     This script uses install-components with the correct flag names.
#
# Estimated total duration: 90–180 minutes
# =============================================================================
set -euo pipefail

# ── Colour helpers ────────────────────────────────────────────────────────────
RED='\033[0;31m'; GRN='\033[0;32m'; YLW='\033[0;33m'; CYN='\033[0;36m'
BLD='\033[1m'; RST='\033[0m'
ok()   { echo -e "${GRN}[$(date +%H:%M:%S)] ✔  $*${RST}"; }
warn() { echo -e "${YLW}[$(date +%H:%M:%S)] ⚠  $*${RST}"; }
info() { echo -e "${CYN}[$(date +%H:%M:%S)] ℹ  $*${RST}"; }
hdr()  { echo -e "\n${BLD}${CYN}══════════════════════════════════════════════════════${RST}"; \
         echo -e "${BLD}${CYN}  $*${RST}"; \
         echo -e "${BLD}${CYN}══════════════════════════════════════════════════════${RST}"; }
fail() { echo -e "${RED}[$(date +%H:%M:%S)] ✘  $*${RST}"; exit 1; }

# ── Validate env ──────────────────────────────────────────────────────────────
[[ -z "${PROJECT_CPD_INST_OPERANDS:-}" ]] && \
  fail "Environment not sourced. Run: source ~/.config/ibm-software-hub/cpd_vars.sh"

[[ -z "${VERSION:-}" ]] && \
  fail "VERSION not set in cpd_vars.sh (expected: 5.3.1)"

# ── Config ────────────────────────────────────────────────────────────────────
INSTANCE_NS="${PROJECT_CPD_INST_OPERANDS}"
OPERATOR_NS="${PROJECT_CPD_INST_OPERATORS:-cpd-operators}"
VERSION="${VERSION}"
PATCH_ID="${PATCH_ID:-14}"
BLOCK_SC="${STG_CLASS_BLOCK:-managed-nfs-storage}"
FILE_SC="${STG_CLASS_FILE:-managed-nfs-storage}"
PULL_PREFIX="${IMAGE_PULL_PREFIX:-icr.io}"
PULL_SECRET="${IMAGE_PULL_SECRET:-ibm-entitlement-key}"

# install-options.yml path as seen INSIDE olm-utils container:
PARAM_FILE="/tmp/work/install-options.yml"
# Corresponding host path (used only for the pre-flight grep):
HOST_PARAM_FILE="${HOME}/cpd-cli-workspace/work/install-options.yml"

LOGDIR="${HOME}/cpd-cli-workspace/logs"
mkdir -p "${LOGDIR}"
RUN_LOG="${LOGDIR}/premium-install-$(date +%Y%m%d-%H%M%S).log"

# Redirect all output to both stdout and log file
exec > >(tee -a "${RUN_LOG}") 2>&1

info "Run log: ${RUN_LOG}"

# ── Pre-flight checks ─────────────────────────────────────────────────────────
hdr "Pre-flight checks"

info "Cluster: $(oc whoami --show-server 2>/dev/null)"
info "Auth:    $(oc whoami 2>/dev/null)"
info "VERSION=${VERSION}  PATCH_ID=${PATCH_ID}"
info "INSTANCE_NS=${INSTANCE_NS}   OPERATOR_NS=${OPERATOR_NS}"
info "BLOCK_SC=${BLOCK_SC}  FILE_SC=${FILE_SC}"

# Verify oc session is live
oc get namespace "${INSTANCE_NS}" >/dev/null 2>&1 || \
  fail "oc session expired or namespace ${INSTANCE_NS} not found. Run relogin.sh first."

# Verify olm-utils container is running
podman ps --format '{{.Names}}' 2>/dev/null | grep -q olm-utils-play-v4 || \
  fail "olm-utils-play-v4 container not running. Start it with cpd-cli manage start-tools."

# Verify install-options.yml has CPU-only flags
[[ -f "${HOST_PARAM_FILE}" ]] || fail "install-options.yml not found at: ${HOST_PARAM_FILE}"

grep -q "wxd_premium_enable_models_on: cpu" "${HOST_PARAM_FILE}" || \
  fail "wxd_premium_enable_models_on: cpu missing from ${HOST_PARAM_FILE}"

grep -q "licenseType: premium" "${HOST_PARAM_FILE}" || \
  fail "licenseType: premium missing from ${HOST_PARAM_FILE}"

grep -q "enableTextToSql: false" "${HOST_PARAM_FILE}" || \
  warn "enableTextToSql: false not found in ${HOST_PARAM_FILE} — GPU-free deployment may use defaults"

ok "Pre-flight checks passed"

# Verify cpd_platform is already Completed
ZEN_STATUS=$(oc get zenservice -n "${INSTANCE_NS}" \
  -o jsonpath='{.items[0].status.zenStatus}' 2>/dev/null || echo "unknown")
if [[ "${ZEN_STATUS}" != "Completed" ]]; then
  warn "ZenService status is '${ZEN_STATUS}' (expected Completed). Proceeding anyway."
else
  ok "cpd_platform Completed ✓"
fi

# Verify WxdAddonPremium CRD is registered
# CRD group is watsonxdata.ibm.com (not watsonx.ibm.com — confirmed on this cluster)
oc get crd wxdaddonpremiums.watsonxdata.ibm.com >/dev/null 2>&1 || \
  fail "WxdAddonPremium CRD missing — apply cluster_scoped_resources.yaml first:
  oc apply -f ~/cpd-cli-workspace/work/5.3.1-p14-premium-cluster_scoped_resources.yaml --server-side --force-conflicts"
ok "WxdAddonPremium CRD present ✓"

# ── Helper: wait_for_cr_completed ─────────────────────────────────────────────
# Polls a CR status field until it equals "Completed" or times out.
# Usage: wait_for_cr_completed <crd_kind> <cr_name> <status_jsonpath> <timeout_min>
wait_for_cr_completed() {
  local KIND="$1" NAME="$2" JPATH="$3" TIMEOUT_MIN="${4:-60}"
  local DEADLINE=$(( $(date +%s) + TIMEOUT_MIN * 60 ))
  local INTERVAL=60

  info "Waiting for ${KIND}/${NAME} to reach Completed (timeout: ${TIMEOUT_MIN} min)..."
  while true; do
    local STATUS
    STATUS=$(oc get "${KIND}" "${NAME}" -n "${INSTANCE_NS}" \
      -o jsonpath="${JPATH}" 2>/dev/null || echo "unknown")
    if [[ "${STATUS}" == "Completed" ]]; then
      ok "${KIND}/${NAME} is Completed ✓"
      return 0
    fi
    if (( $(date +%s) > DEADLINE )); then
      warn "Timeout waiting for ${KIND}/${NAME} (current status: ${STATUS})"
      warn "Check: oc get ${KIND} ${NAME} -n ${INSTANCE_NS}"
      warn "Continuing to next step anyway — manual verification required."
      return 1
    fi
    info "  ${KIND}/${NAME} status: ${STATUS} — waiting ${INTERVAL}s..."
    sleep "${INTERVAL}"
  done
}

# ════════════════════════════════════════════════════════════════════════════════
hdr "STEP 1 of 4 — watsonx.data Premium (CPU-only)"
# ════════════════════════════════════════════════════════════════════════════════
info "licenseType=premium + wxd_premium_enable_models_on=cpu from ${PARAM_FILE}"

cpd-cli manage install-components \
  --license_acceptance=true \
  --release="${VERSION}" \
  --patch_id="${PATCH_ID}" \
  --components=watsonx_data_premium \
  --operator_ns="${OPERATOR_NS}" \
  --instance_ns="${INSTANCE_NS}" \
  --block_storage_class="${BLOCK_SC}" \
  --file_storage_class="${FILE_SC}" \
  --image_pull_prefix="${PULL_PREFIX}" \
  --image_pull_secret="${PULL_SECRET}" \
  --param-file="${PARAM_FILE}"

ok "install-components watsonx_data_premium — command submitted"
wait_for_cr_completed "wxd" "lakehouse" "{.status.wxdStatus}" 90

# ════════════════════════════════════════════════════════════════════════════════
hdr "STEP 2 of 4 — IKC Premium (watsonx.data intelligence)"
# ════════════════════════════════════════════════════════════════════════════════
info "GPU/LLM features disabled via ikcPremium block in install-options.yml"

cpd-cli manage install-components \
  --license_acceptance=true \
  --release="${VERSION}" \
  --patch_id="${PATCH_ID}" \
  --components=ikc_premium \
  --operator_ns="${OPERATOR_NS}" \
  --instance_ns="${INSTANCE_NS}" \
  --block_storage_class="${BLOCK_SC}" \
  --file_storage_class="${FILE_SC}" \
  --image_pull_prefix="${PULL_PREFIX}" \
  --image_pull_secret="${PULL_SECRET}" \
  --param-file="${PARAM_FILE}"

ok "install-components ikc_premium — command submitted"
wait_for_cr_completed "wkc.wkc.cpd.ibm.com" "wkc-cr" "{.status.wkcStatus}" 90

# ════════════════════════════════════════════════════════════════════════════════
hdr "STEP 3 of 4 — DataStage Enterprise Plus"
# ════════════════════════════════════════════════════════════════════════════════

cpd-cli manage install-components \
  --license_acceptance=true \
  --release="${VERSION}" \
  --patch_id="${PATCH_ID}" \
  --components=datastage_ent_plus \
  --operator_ns="${OPERATOR_NS}" \
  --instance_ns="${INSTANCE_NS}" \
  --block_storage_class="${BLOCK_SC}" \
  --file_storage_class="${FILE_SC}" \
  --image_pull_prefix="${PULL_PREFIX}" \
  --image_pull_secret="${PULL_SECRET}" \
  --param-file="${PARAM_FILE}"

ok "install-components datastage_ent_plus — command submitted"
wait_for_cr_completed "datastages.ds.cpd.ibm.com" "datastage" "{.status.dsStatus}" 60

# ════════════════════════════════════════════════════════════════════════════════
hdr "STEP 4 of 4 — Manta Data Lineage"
# ════════════════════════════════════════════════════════════════════════════════
# No --param-file for datalineage — the component has no non_olm block.

cpd-cli manage install-components \
  --license_acceptance=true \
  --release="${VERSION}" \
  --patch_id="${PATCH_ID}" \
  --components=datalineage \
  --operator_ns="${OPERATOR_NS}" \
  --instance_ns="${INSTANCE_NS}" \
  --block_storage_class="${BLOCK_SC}" \
  --file_storage_class="${FILE_SC}" \
  --image_pull_prefix="${PULL_PREFIX}" \
  --image_pull_secret="${PULL_SECRET}"

ok "install-components datalineage — command submitted"

# Manta CR name varies by operator version — try several kinds:
MANTA_STATUS="unknown"
for KIND in mantaflow manta datalineage mantadatalineage; do
  STATUS=$(oc get "${KIND}" -n "${INSTANCE_NS}" \
    -o jsonpath='{.items[0].status.mantaFlowStatus}' 2>/dev/null || echo "")
  if [[ -n "${STATUS}" ]]; then
    MANTA_STATUS="${STATUS}"
    info "Manta CR kind: ${KIND}  status: ${STATUS}"
    break
  fi
done
[[ "${MANTA_STATUS}" == "unknown" ]] && \
  warn "Manta CR kind not yet determined — check: oc get all -n ${INSTANCE_NS} | grep -i manta"

# ════════════════════════════════════════════════════════════════════════════════
hdr "Final Status Summary"
# ════════════════════════════════════════════════════════════════════════════════

echo ""
echo "═══ Component CR Status ════════════════════════════════════════════════════"
oc get wxd -n "${INSTANCE_NS}" \
  -o custom-columns="NAME:.metadata.name,STATUS:.status.wxdStatus,VER:.status.versions.reconciled" \
  2>/dev/null || warn "wxd CR not visible"

oc get wkc.wkc.cpd.ibm.com -n "${INSTANCE_NS}" \
  -o custom-columns="NAME:.metadata.name,STATUS:.status.wkcStatus,VER:.status.versions.reconciled" \
  2>/dev/null || warn "wkc CR not visible"

oc get datastages.ds.cpd.ibm.com -n "${INSTANCE_NS}" \
  -o custom-columns="NAME:.metadata.name,STATUS:.status.dsStatus,VER:.status.versions.reconciled" \
  2>/dev/null || warn "datastage CR not visible"

oc get pxruntimes.ds.cpd.ibm.com -n "${INSTANCE_NS}" \
  -o custom-columns="NAME:.metadata.name,STATUS:.status.runtimeStatus" \
  2>/dev/null || warn "pxruntime CR not visible"

echo ""
echo "═══ CPU-only confirmation ═══════════════════════════════════════════════════"
MODELS_ON=$(oc get wxd -n "${INSTANCE_NS}" \
  -o jsonpath='{.items[0].spec.watsonxDataPremium.wxd_premium_enable_models_on}' 2>/dev/null || echo "unknown")
if [[ "${MODELS_ON}" == "cpu" ]]; then
  ok "wxd_premium_enable_models_on = cpu ✓  (no GPU required)"
else
  warn "wxd_premium_enable_models_on = '${MODELS_ON}' (expected: cpu)"
fi

echo ""
echo "═══ GPU pod check ═══════════════════════════════════════════════════════════"
oc get pods -n "${INSTANCE_NS}" -o json 2>/dev/null \
  | python3 -c "
import sys, json
pods = json.load(sys.stdin)['items']
gpu = [p['metadata']['name'] for p in pods
       for c in p.get('spec',{}).get('containers',[])
       if 'nvidia.com/gpu' in c.get('resources',{}).get('requests',{})]
print('GPU-requesting pods:', ', '.join(gpu) if gpu else 'NONE — CPU-only confirmed ✓')
" || warn "python3 not available for GPU check"

echo ""
echo "═══ Unhealthy pods ══════════════════════════════════════════════════════════"
oc get pods -n "${INSTANCE_NS}" 2>/dev/null \
  | grep -vE 'Running|Completed|NAME' || ok "All pods healthy ✓"

echo ""
echo "═══ CPD console URL ═════════════════════════════════════════════════════════"
oc get route cpd -n "${INSTANCE_NS}" -o jsonpath='https://{.spec.host}' 2>/dev/null
echo ""

echo ""
ok "All Premium install-components steps completed."
info "Full log: ${RUN_LOG}"
info "If any component shows InProgress, monitor with:"
info "  watch oc get pods -n ${INSTANCE_NS}"
info "Known fixes:"
info "  ccs-cr rabbitmq stuck:  oc -n ${INSTANCE_NS} delete statefulset rabbitmq-ha --cascade=orphan"
info "  wxdAddon playbook fail: oc delete pod -n ${OPERATOR_NS} -l control-plane=ibm-lakehouse-controller-manager"
info "  GPU Pending pods:       verify wxd_premium_enable_models_on=cpu in ~/cpd-cli-workspace/work/install-options.yml"
