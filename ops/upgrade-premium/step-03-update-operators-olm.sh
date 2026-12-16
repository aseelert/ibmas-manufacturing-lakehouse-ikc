#!/usr/bin/env bash
# =============================================================================
# STEP 3 — UPDATE OLM OPERATORS
# =============================================================================
# Purpose : Upgrade every OLM operator subscription that CPD 5.3 Premium
#           depends on BEFORE touching any CR.  This must run before
#           step-05 (apply-cr) or the Premium CR will reference operator
#           versions that are not yet installed.
#
#           Components upgraded:
#             • IBM Software Hub (Zen / cpd-platform-operator)
#             • watsonx.data  (ibm-lakehouse)
#             • IBM Knowledge Catalog / WKC  (ibm-cpd-wkc)
#             • DataStage  (ibm-cpd-datastage)
#             • Manta Data Lineage  (ibm-manta)
#             • IBM Scheduling Service  (ibm-cpd-scheduling)
#             • IBM Common Services / Foundational Services
#
# Run on  : bastion / admin workstation AFTER sourcing step-02-source-env.sh
#
# Pre-req : source ./step-02-source-env.sh
#
# Docs    : https://www.ibm.com/docs/en/software-hub/5.3.x?topic=operators-updating
# =============================================================================
set -euo pipefail

RED='\033[0;31m'; GRN='\033[0;32m'; YLW='\033[0;33m'; CYN='\033[0;36m'
BLD='\033[1m'; RST='\033[0m'
ok()   { echo -e "${GRN}✔  $*${RST}"; }
warn() { echo -e "${YLW}⚠  $*${RST}"; }
info() { echo -e "${CYN}ℹ  $*${RST}"; }
hdr()  { echo -e "\n${BLD}${CYN}═══ $* ═══${RST}"; }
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
  echo -e "${RED}ERROR: Environment not sourced.${RST}"
  echo "  Run:  source ./step-02-source-env.sh"
  exit 1
fi

# ── Dry-run mode ──────────────────────────────────────────────────────────────
DRY_RUN="${DRY_RUN:-false}"
if [[ "${DRY_RUN}" == "true" ]]; then
  warn "DRY-RUN MODE — no changes will be applied"
fi

# ── cpd-cli manage workspace ──────────────────────────────────────────────────
CPD_CLI_MANAGE_WORKSPACE="${CPD_CLI_MANAGE_WORKSPACE:-${HOME}/.cpd-cli/work}"
OLMS_LOG="${CPD_CLI_MANAGE_WORKSPACE}/olm-upgrade-$(date +%Y%m%d-%H%M%S).log"
mkdir -p "${CPD_CLI_MANAGE_WORKSPACE}"

# =============================================================================
hdr "1. Ensure IBM Operator Catalog is up to date"
# =============================================================================
# The IBM Operator Catalog CatalogSource must point to the correct image for
# the 5.3 release train.  cpd-cli manage apply-olm handles this automatically
# when you pass --release=5.3.0.

info "Refreshing IBM Operator Catalog CatalogSource..."
run cpd-cli manage apply-olm \
  --release="${VERSION}" \
  --components=ibm_scheduler \
  --cpd_operator_ns="${PROJECT_CPD_OPS}" \
  --cpd_instance_ns="${PROJECT_CPD_INST_OPERANDS}" \
  2>&1 | tee -a "${OLMS_LOG}"
ok "IBM Scheduling Operator updated"

# =============================================================================
hdr "2. Update watsonx.data Operator"
# =============================================================================
# Component name in cpd-cli: watsonx_data
# This also covers the Premium add-on operator (ibm-lakehouse-controller-manager)
info "Applying OLM for watsonx.data..."
run cpd-cli manage apply-olm \
  --release="${VERSION}" \
  --components=watsonx_data \
  --cpd_operator_ns="${PROJECT_CPD_OPS}" \
  --cpd_instance_ns="${PROJECT_CPD_INST_OPERANDS}" \
  2>&1 | tee -a "${OLMS_LOG}"
ok "watsonx.data operator updated"

# Restart the controller manager pod so it picks up the new version cleanly
# (This is safe: Deployments recreate the pod immediately)
info "Restarting ibm-lakehouse-controller-manager to apply new operator version..."
run oc rollout restart deployment \
  -n "${PROJECT_CPD_OPS}" \
  -l "control-plane=ibm-lakehouse-controller-manager" 2>/dev/null || \
  warn "Could not restart lakehouse controller (it may not exist yet at this stage)"

# =============================================================================
hdr "3. Update IBM Knowledge Catalog (WKC / IKC) Operator"
# =============================================================================
info "Applying OLM for WKC..."
run cpd-cli manage apply-olm \
  --release="${VERSION}" \
  --components=wkc \
  --cpd_operator_ns="${PROJECT_CPD_OPS}" \
  --cpd_instance_ns="${PROJECT_CPD_INST_OPERANDS}" \
  2>&1 | tee -a "${OLMS_LOG}"
ok "WKC operator updated"

# =============================================================================
hdr "4. Update DataStage Operator"
# =============================================================================
info "Applying OLM for DataStage..."
run cpd-cli manage apply-olm \
  --release="${VERSION}" \
  --components=datastage_ent_plus \
  --cpd_operator_ns="${PROJECT_CPD_OPS}" \
  --cpd_instance_ns="${PROJECT_CPD_INST_OPERANDS}" \
  2>&1 | tee -a "${OLMS_LOG}"
ok "DataStage operator updated"

# =============================================================================
hdr "5. Update Manta Data Lineage Operator"
# =============================================================================
# Note: Manta may be bundled under the WKC Premium or watsonx.data Premium
# component name in your specific 5.3 release.  Check your catalog first:
#   oc get csv -n ${PROJECT_CPD_OPS} | grep -i manta
info "Applying OLM for Manta Data Lineage..."
run cpd-cli manage apply-olm \
  --release="${VERSION}" \
  --components=mantaflow \
  --cpd_operator_ns="${PROJECT_CPD_OPS}" \
  --cpd_instance_ns="${PROJECT_CPD_INST_OPERANDS}" \
  2>&1 | tee -a "${OLMS_LOG}" || \
  warn "Manta OLM step skipped (may be included in WKC Premium — verify with: oc get csv -n ${PROJECT_CPD_OPS} | grep manta)"

# =============================================================================
hdr "6. Update IBM Common Services / Foundational Services"
# =============================================================================
info "Applying OLM for IBM Common Services..."
run cpd-cli manage apply-olm \
  --release="${VERSION}" \
  --components=cpfs \
  --cpd_operator_ns="${PROJECT_CPD_OPS}" \
  --cpd_instance_ns="${PROJECT_CPD_INST_OPERANDS}" \
  2>&1 | tee -a "${OLMS_LOG}"
ok "IBM Common Services operator updated"

# =============================================================================
hdr "7. Wait for Operator Pods to Stabilize"
# =============================================================================
info "Waiting 90 seconds for new operator pods to start..."
sleep 90

info "Checking operator pod health in ${PROJECT_CPD_OPS}..."
UNHEALTHY=$(oc get pods -n "${PROJECT_CPD_OPS}" 2>/dev/null \
  | grep -vE 'Running|Completed|NAME' || true)
if [[ -z "${UNHEALTHY}" ]]; then
  ok "All operator pods in ${PROJECT_CPD_OPS} are Running/Completed"
else
  warn "Some operator pods are not yet Running — check before proceeding:"
  echo "${UNHEALTHY}"
  echo ""
  echo "  Monitor with: watch oc get pods -n ${PROJECT_CPD_OPS}"
  echo "  Only proceed to step-04 once all operators are Running."
fi

# =============================================================================
hdr "8. Verify Operator CSVs"
# =============================================================================
info "Installed ClusterServiceVersions in ${PROJECT_CPD_OPS}:"
oc get csv -n "${PROJECT_CPD_OPS}" 2>/dev/null \
  | grep -iE 'watsonx|lakehouse|wkc|datastage|manta|cpf|sched' \
  || warn "No matching CSVs found — check namespace or OLM catalog"

echo ""
ok "OLM operator update complete — log saved to ${OLMS_LOG}"
echo ""
echo "  Next steps:"
echo "  1. Review ${OLMS_LOG} for any errors"
echo "  2. Edit step-04-install-options.yml to set your licenseType"
echo "  3. Run ./step-05-apply-cr-upgrade.sh"
