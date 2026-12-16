#!/usr/bin/env bash
# =============================================================================
# STEP 5 — INSTALL / UPGRADE PREMIUM COMPONENTS
# =============================================================================
# Purpose : Run cpd-cli manage install-components for the 4 Premium components
#           in the correct dependency order.  Software Hub will:
#             1. Upgrade Zen / CPD platform (cpd_platform)
#             2. Upgrade watsonx.data to Premium (CPU-only, no GPU)
#             3. Upgrade IKC to ikc_premium (watsonx.data intelligence)
#             4. Upgrade DataStage to datastage_ent_plus
#             5. Upgrade Manta Data Lineage (datalineage)
#
# ⚠️  DEPRECATED COMMAND NOTE (cpd-cli 5.3.1):
#     apply-cr  → silently redirects to install-components
#     apply-olm → silently redirects to install-components
#     Both still return [SUCCESS] but this script uses the correct command.
#
# Run on  : bastion / admin workstation AFTER:
#             source ./step-02-source-env.sh
#             ./step-03-update-operators-olm.sh
#             ./step-05b-check-case-download.sh  (case-download must be done)
#
# Storage : This cluster uses a single NFS StorageClass (managed-nfs-storage)
#           for both RWO (block) and RWX (file).  Set STG_CLASS_BLOCK and
#           STG_CLASS_FILE in your .env to override.
#
# Usage   :
#   DRY_RUN=true ./step-05-apply-cr-upgrade.sh   # preview — safe
#   ./step-05-apply-cr-upgrade.sh                 # live run
#
# Docs    :
#   https://www.ibm.com/docs/en/software-hub/5.3.x?topic=premium-installing
#   https://www.ibm.com/docs/en/software-hub/5.3.x?topic=u-upgrading-from-version-53-48
# =============================================================================
set -euo pipefail

RED='\033[0;31m'; GRN='\033[0;32m'; YLW='\033[0;33m'; CYN='\033[0;36m'
BLD='\033[1m'; RST='\033[0m'
ok()   { echo -e "${GRN}✔  $*${RST}"; }
warn() { echo -e "${YLW}⚠  $*${RST}"; }
info() { echo -e "${CYN}ℹ  $*${RST}"; }
hdr()  { echo -e "\n${BLD}${CYN}═══ $* ═══${RST}"; }
fail() { echo -e "${RED}✘  $*${RST}"; exit 1; }
run()  {
  if [[ "${DRY_RUN:-false}" == "true" ]]; then
    echo -e "${YLW}[DRY-RUN] $*${RST}"
  else
    echo -e "${CYN}▶  $*${RST}"
    eval "$@"
  fi
}

# ── Check env sourced ─────────────────────────────────────────────────────────
if [[ -z "${PROJECT_CPD_INST_OPERANDS:-}" ]]; then
  fail "Environment not sourced — run: source ./step-02-source-env.sh"
fi

# ── Dry-run mode ──────────────────────────────────────────────────────────────
DRY_RUN="${DRY_RUN:-false}"
if [[ "${DRY_RUN}" == "true" ]]; then
  warn "DRY-RUN MODE — all cpd-cli commands will be echoed but NOT executed"
fi

# ── Resolve install-options.yml path ──────────────────────────────────────────
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
INSTALL_OPTIONS="${COMPONENTS_INSTALL_OPTIONS:-${SCRIPT_DIR}/step-04-install-options.yml}"
CPD_CLI_MANAGE_WORKSPACE="${CPD_CLI_MANAGE_WORKSPACE:-${HOME}/.cpd-cli/work}"
CR_LOG="${CPD_CLI_MANAGE_WORKSPACE}/install-components-$(date +%Y%m%d-%H%M%S).log"
mkdir -p "${CPD_CLI_MANAGE_WORKSPACE}"

# ── Validate install-options.yml ──────────────────────────────────────────────
[[ -f "${INSTALL_OPTIONS}" ]] || fail "install-options.yml not found: ${INSTALL_OPTIONS}"

if grep -q 'licenseType: premium' "${INSTALL_OPTIONS}"; then
  ok "install-options.yml licenseType is set (premium)"
else
  fail "licenseType not configured in ${INSTALL_OPTIONS} — edit step-04-install-options.yml first"
fi

# ── Storage class resolution ──────────────────────────────────────────────────
# This cluster: managed-nfs-storage (single SC for RWO + RWX).
# Override with STG_CLASS_BLOCK / STG_CLASS_FILE in .env if needed.
STG_CLASS_BLOCK="${STG_CLASS_BLOCK:-managed-nfs-storage}"
STG_CLASS_FILE="${STG_CLASS_FILE:-managed-nfs-storage}"

# =============================================================================
hdr "1. Confirmation Gate"
# =============================================================================
# Resolve operator namespace — prefer PROJECT_CPD_INST_OPERATORS (from cpd_vars.sh).
# Fall back to PROJECT_CPD_OPS if someone has set a legacy env var name.
OPERATOR_NS="${PROJECT_CPD_INST_OPERATORS:-${PROJECT_CPD_OPS:-cpd-operators}}"

if [[ "${DRY_RUN}" != "true" ]]; then
  echo ""
  warn "You are about to upgrade to watsonx.data PREMIUM on:"
  echo "    Cluster      : $(oc whoami --show-server 2>/dev/null || echo 'unknown')"
  echo "    Operand NS   : ${PROJECT_CPD_INST_OPERANDS}"
  echo "    Operator NS  : ${OPERATOR_NS}"
  echo "    VERSION      : ${VERSION} (patch ${PATCH_ID:-14})"
  echo "    Options file : ${INSTALL_OPTIONS}"
  echo "    Storage      : block=${STG_CLASS_BLOCK}  file=${STG_CLASS_FILE}"
  echo ""
  echo "    Install order:"
  echo "      1. cpd_platform          (Zen / Software Hub — already Completed)"
  echo "      2. watsonx_data_premium  (CPU-only, wxd_premium_enable_models_on=cpu)"
  echo "      3. ikc_premium           (watsonx.data intelligence, no GPU/LLM)"
  echo "      4. datastage_ent_plus    (DataStage Enterprise Plus)"
  echo "      5. datalineage           (Manta Data Lineage)"
  echo ""
  echo "  Estimated duration: 60–120 minutes"
  echo "  Monitor:  watch oc get pods -n ${PROJECT_CPD_INST_OPERANDS}"
  echo ""
  read -r -p "Type 'yes-upgrade' to confirm: " CONFIRM
  if [[ "${CONFIRM}" != "yes-upgrade" ]]; then
    echo "Aborted."
    exit 0
  fi
fi

# =============================================================================
hdr "2. Pre-upgrade: Pause WKC and DataStage Operators"
# =============================================================================
# Temporarily scale down the WKC + DataStage operator deployments so that
# install-components can update the CRs atomically without the old operator
# re-reconciling stale specs mid-upgrade.
info "Scaling down ibm-cpd-wkc-operator (pause reconciliation)..."
run oc scale deployment ibm-cpd-wkc-operator \
  -n "${OPERATOR_NS}" \
  --replicas=0 2>/dev/null || warn "WKC operator not found or already scaled (continuing)"

info "Scaling down ibm-cpd-datastage-operator (pause reconciliation)..."
run oc scale deployment ibm-cpd-datastage-operator \
  -n "${OPERATOR_NS}" \
  --replicas=0 2>/dev/null || warn "DataStage operator not found or already scaled (continuing)"

# =============================================================================
hdr "3. Upgrade CPD Platform (Zen / Software Hub)"
# =============================================================================
# NOTE: cpd_platform was already installed on 2026-10-05 (chart 5.4.14, Completed).
# This step is a no-op on this cluster but is kept so the script is reusable.
info "Running install-components for cpd_platform..."
run cpd-cli manage install-components \
  --license_acceptance=true \
  --release="${VERSION}" \
  --patch_id="${PATCH_ID:-14}" \
  --operator_ns="${OPERATOR_NS}" \
  --instance_ns="${PROJECT_CPD_INST_OPERANDS}" \
  --components=cpd_platform \
  --block_storage_class="${STG_CLASS_BLOCK}" \
  --file_storage_class="${STG_CLASS_FILE}" \
  --image_pull_prefix="${IMAGE_PULL_PREFIX:-icr.io}" \
  --image_pull_secret="${IMAGE_PULL_SECRET:-ibm-entitlement-key}" \
  2>&1 | tee -a "${CR_LOG}"
ok "CPD platform install-components issued"

# =============================================================================
hdr "4. Upgrade watsonx.data to Premium (CPU-only)"
# =============================================================================
# The licenseType in install-options.yml triggers the Premium upgrade path.
# wxd_premium_enable_models_on=cpu routes AI pods to CPU workers — no GPU needed.
#
# ⚠️  CRITICAL: use --operator_ns / --instance_ns (NOT --cpd_operator_ns / --cpd_instance_ns)
#     and --param-file (NOT --install_options). These are the install-components flags.
#     apply-cr uses different flag names and silently no-ops for premium component names.
info "Running install-components for watsonx_data_premium..."
run cpd-cli manage install-components \
  --license_acceptance=true \
  --release="${VERSION}" \
  --patch_id="${PATCH_ID:-14}" \
  --operator_ns="${OPERATOR_NS}" \
  --instance_ns="${PROJECT_CPD_INST_OPERANDS}" \
  --components=watsonx_data_premium \
  --param-file="${INSTALL_OPTIONS}" \
  --block_storage_class="${STG_CLASS_BLOCK}" \
  --file_storage_class="${STG_CLASS_FILE}" \
  --image_pull_prefix="${IMAGE_PULL_PREFIX:-icr.io}" \
  --image_pull_secret="${IMAGE_PULL_SECRET:-ibm-entitlement-key}" \
  2>&1 | tee -a "${CR_LOG}"
ok "watsonx.data Premium install-components issued"

# =============================================================================
hdr "5. Upgrade to IKC Premium (watsonx.data intelligence)"
# =============================================================================
# Re-enable WKC operator before IKC Premium install so the new operator
# version applies the upgraded CR correctly.
info "Restoring ibm-cpd-wkc-operator..."
run oc scale deployment ibm-cpd-wkc-operator \
  -n "${OPERATOR_NS}" \
  --replicas=1 2>/dev/null || warn "WKC operator restore skipped"

info "Running install-components for ikc_premium..."
run cpd-cli manage install-components \
  --license_acceptance=true \
  --release="${VERSION}" \
  --patch_id="${PATCH_ID:-14}" \
  --operator_ns="${OPERATOR_NS}" \
  --instance_ns="${PROJECT_CPD_INST_OPERANDS}" \
  --components=ikc_premium \
  --param-file="${INSTALL_OPTIONS}" \
  --block_storage_class="${STG_CLASS_BLOCK}" \
  --file_storage_class="${STG_CLASS_FILE}" \
  --image_pull_prefix="${IMAGE_PULL_PREFIX:-icr.io}" \
  --image_pull_secret="${IMAGE_PULL_SECRET:-ibm-entitlement-key}" \
  2>&1 | tee -a "${CR_LOG}"
ok "IKC Premium install-components issued"

# =============================================================================
hdr "6. Upgrade DataStage to Enterprise Plus"
# =============================================================================
info "Restoring ibm-cpd-datastage-operator..."
run oc scale deployment ibm-cpd-datastage-operator \
  -n "${OPERATOR_NS}" \
  --replicas=1 2>/dev/null || warn "DataStage operator restore skipped"

info "Running install-components for datastage_ent_plus..."
run cpd-cli manage install-components \
  --license_acceptance=true \
  --release="${VERSION}" \
  --patch_id="${PATCH_ID:-14}" \
  --operator_ns="${OPERATOR_NS}" \
  --instance_ns="${PROJECT_CPD_INST_OPERANDS}" \
  --components=datastage_ent_plus \
  --param-file="${INSTALL_OPTIONS}" \
  --block_storage_class="${STG_CLASS_BLOCK}" \
  --file_storage_class="${STG_CLASS_FILE}" \
  --image_pull_prefix="${IMAGE_PULL_PREFIX:-icr.io}" \
  --image_pull_secret="${IMAGE_PULL_SECRET:-ibm-entitlement-key}" \
  2>&1 | tee -a "${CR_LOG}"
ok "DataStage Enterprise Plus install-components issued"

# =============================================================================
hdr "7. Upgrade Manta Data Lineage"
# =============================================================================
info "Running install-components for datalineage..."
run cpd-cli manage install-components \
  --license_acceptance=true \
  --release="${VERSION}" \
  --patch_id="${PATCH_ID:-14}" \
  --operator_ns="${OPERATOR_NS}" \
  --instance_ns="${PROJECT_CPD_INST_OPERANDS}" \
  --components=datalineage \
  --block_storage_class="${STG_CLASS_BLOCK}" \
  --file_storage_class="${STG_CLASS_FILE}" \
  --image_pull_prefix="${IMAGE_PULL_PREFIX:-icr.io}" \
  --image_pull_secret="${IMAGE_PULL_SECRET:-ibm-entitlement-key}" \
  2>&1 | tee -a "${CR_LOG}" || \
  warn "Manta step skipped or already registered via IKC Premium (check: oc get manta -n ${PROJECT_CPD_INST_OPERANDS})"

# =============================================================================
hdr "8. Initial Reconciliation Check"
# =============================================================================
info "Waiting 2 minutes for operator reconciliation to begin..."
[[ "${DRY_RUN}" != "true" ]] && sleep 120

info "CR status snapshot:"
echo "── watsonx.data ──────────────────────────────────────────────────────────"
oc get wxd -n "${PROJECT_CPD_INST_OPERANDS}" 2>/dev/null \
  -o custom-columns="NAME:.metadata.name,STATUS:.status.wxdStatus,VER:.status.versions.reconciled" || \
  warn "wxd CR not yet visible"

echo "── WKC ───────────────────────────────────────────────────────────────────"
oc get wkc.wkc.cpd.ibm.com -n "${PROJECT_CPD_INST_OPERANDS}" 2>/dev/null \
  -o custom-columns="NAME:.metadata.name,STATUS:.status.wkcStatus,VERSION:.status.versions.reconciled" || \
  warn "wkc CR not yet visible"

echo "── DataStage ─────────────────────────────────────────────────────────────"
oc get datastages.ds.cpd.ibm.com -n "${PROJECT_CPD_INST_OPERANDS}" 2>/dev/null \
  -o custom-columns="NAME:.metadata.name,STATUS:.status.dsStatus" || \
  warn "datastage CR not yet visible"

# =============================================================================
hdr "9. Summary"
# =============================================================================
ok "All install-components commands issued — log: ${CR_LOG}"
echo ""
echo "  Monitor upgrade progress (will take 60–120 minutes total):"
echo "    watch oc get pods -n ${PROJECT_CPD_INST_OPERANDS}"
echo ""
echo "  Check individual component status:"
echo "    oc get wxd                          -n ${PROJECT_CPD_INST_OPERANDS}"
echo "    oc get wkc.wkc.cpd.ibm.com          -n ${PROJECT_CPD_INST_OPERANDS}"
echo "    oc get datastages.ds.cpd.ibm.com    -n ${PROJECT_CPD_INST_OPERANDS}"
echo "    oc get manta                        -n ${PROJECT_CPD_INST_OPERANDS} 2>/dev/null || \\"
echo "    oc get mantaflow                    -n ${PROJECT_CPD_INST_OPERANDS}"
echo ""
echo "  Known failure modes to watch for:"
echo "    ccs-cr stuck at 31.2%: oc -n ${PROJECT_CPD_INST_OPERANDS} delete statefulset rabbitmq-ha --cascade=orphan"
echo "    wxdAddon wedged:       oc delete pod -n ${OPERATOR_NS} -l control-plane=ibm-lakehouse-controller-manager"
echo "    GPU Pending pods:      verify wxd_premium_enable_models_on=cpu in install-options.yml"
echo ""
echo "  Once all pods are Running/Completed, run:  ./step-06-verify.sh"
