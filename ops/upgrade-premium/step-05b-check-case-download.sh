#!/usr/bin/env bash
# =============================================================================
# STEP 5b — CHECK / RESUME CASE-DOWNLOAD
# =============================================================================
# Purpose : Verify that the case-download for all 4 Premium components has
#           completed successfully before running step-05 (install-components).
#
#           case-download was started in a previous session and may still be
#           running inside the olm-utils-play-v4 podman container on the bastion.
#           This script:
#             1. Checks the case-download log for completion
#             2. Verifies the CASE bundles are present in the workspace
#             3. Re-runs case-download for any missing component (safe to re-run)
#
# Run on  : bastion host (the olm-utils container runs there)
# Safe    : read-only check by default; only downloads if bundles are missing
#
# Pre-req : source ./step-02-source-env.sh
#           podman ps | grep olm-utils-play-v4  (container must be running)
#
# Background:
#   The case-download was started with:
#     cpd-cli manage case-download \
#       --release=5.3.1 \
#       --components=watsonx_data_premium,ikc_premium,datastage_ent_plus,datalineage \
#       2>&1 | tee ~/cpd-cli-workspace/logs/case-download-premium-20261002-134302.log
#
#   The largest bundle is ibm-watsonx-dataintelligence 2.3.23 (~several GB).
#   All others were already cached from the previous patch-14 install.
# =============================================================================
set -euo pipefail

RED='\033[0;31m'; GRN='\033[0;32m'; YLW='\033[0;33m'; CYN='\033[0;36m'
BLD='\033[1m'; RST='\033[0m'
ok()   { echo -e "${GRN}✔  $*${RST}"; }
warn() { echo -e "${YLW}⚠  $*${RST}"; }
info() { echo -e "${CYN}ℹ  $*${RST}"; }
hdr()  { echo -e "\n${BLD}${CYN}═══ $* ═══${RST}"; }
fail() { echo -e "${RED}✘  $*${RST}"; ERRORS=$((ERRORS+1)); }
ERRORS=0

if [[ -z "${PROJECT_CPD_INST_OPERANDS:-}" ]]; then
  echo -e "${RED}ERROR: Environment not sourced.${RST}"
  echo "  Run:  source ./step-02-source-env.sh"
  exit 1
fi

# ── Configuration ─────────────────────────────────────────────────────────────
CPD_CLI_MANAGE_WORKSPACE="${CPD_CLI_MANAGE_WORKSPACE:-${HOME}/.cpd-cli/work}"
CASE_LOG="${CPD_CLI_MANAGE_WORKSPACE}/../logs/case-download-premium-20261002-134302.log"
CASE_DIR="${CPD_CLI_MANAGE_WORKSPACE}/CASE"   # default CASE bundle directory

# Components that must be downloaded
REQUIRED_COMPONENTS=(
  "watsonx_data_premium"
  "ikc_premium"
  "datastage_ent_plus"
  "datalineage"
)

# =============================================================================
hdr "1. Check Previous case-download Log"
# =============================================================================
if [[ -f "${CASE_LOG}" ]]; then
  info "Found log: ${CASE_LOG}"
  info "Last 10 lines:"
  echo "──────────────────────────────────────────────────────────────────────────"
  tail -10 "${CASE_LOG}" || true
  echo "──────────────────────────────────────────────────────────────────────────"
  echo ""

  if grep -q '\[SUCCESS\].*case-download command ran successfully' "${CASE_LOG}" 2>/dev/null; then
    ok "case-download completed successfully (found [SUCCESS] in log)"
    DOWNLOAD_DONE=true
  elif grep -qi 'error\|failed\|exception' "${CASE_LOG}" 2>/dev/null | tail -5; then
    warn "case-download log contains errors — may need re-run (see section 3 below)"
    DOWNLOAD_DONE=false
  else
    warn "case-download log exists but [SUCCESS] not found — may still be running"
    info "Check if the download process is still active:"
    echo "  podman exec olm-utils-play-v4 ps aux | grep case-download"
    echo "  or:  podman logs --tail=20 olm-utils-play-v4"
    DOWNLOAD_DONE=false
  fi
else
  warn "Log not found at: ${CASE_LOG}"
  info "Looking for any recent case-download logs..."
  find "${CPD_CLI_MANAGE_WORKSPACE}/../logs" -name "case-download*.log" \
    -newer "${CPD_CLI_MANAGE_WORKSPACE}" 2>/dev/null | head -5 || \
    info "No case-download logs found in $(dirname "${CASE_LOG}")"
  DOWNLOAD_DONE=false
fi

# =============================================================================
hdr "2. Verify CASE Bundle Files"
# =============================================================================
# cpd-cli stores CASE bundles under cpd-cli-workspace/work/CASE/
# Each component produces a .tgz file. Check that the Premium components exist.

info "Checking CASE bundle directory: ${CASE_DIR}"
if [[ ! -d "${CASE_DIR}" ]]; then
  # Also check alternate location
  CASE_DIR_ALT="${HOME}/cpd-cli-workspace/work/CASE"
  if [[ -d "${CASE_DIR_ALT}" ]]; then
    CASE_DIR="${CASE_DIR_ALT}"
    ok "CASE directory found: ${CASE_DIR}"
  else
    warn "CASE directory not found — case-download may not have run yet"
  fi
fi

if [[ -d "${CASE_DIR}" ]]; then
  echo ""
  info "All CASE bundles present:"
  ls -lh "${CASE_DIR}"/*.tgz 2>/dev/null | awk '{print "  "$5"\t"$9}' || \
    warn "No .tgz files found in ${CASE_DIR}"
  echo ""

  # Check for Premium-specific bundles
  MISSING_BUNDLES=()
  for COMP in "${REQUIRED_COMPONENTS[@]}"; do
    # Map cpd-cli component names to CASE package names
    case "${COMP}" in
      watsonx_data_premium)   CASE_PATTERN="ibm-watsonx-data-premium*"  ;;
      ikc_premium)            CASE_PATTERN="ibm-watsonx-dataintelligence*" ;;
      datastage_ent_plus)     CASE_PATTERN="ibm-datastage-ent-plus*"    ;;
      datalineage)            CASE_PATTERN="ibm-manta-dataflows*"        ;;
      *)                      CASE_PATTERN="${COMP}*"                    ;;
    esac

    if ls "${CASE_DIR}"/${CASE_PATTERN} 2>/dev/null | grep -q .; then
      ok "Bundle found: ${COMP} (${CASE_PATTERN})"
    else
      warn "Bundle NOT found: ${COMP} (pattern: ${CASE_PATTERN})"
      MISSING_BUNDLES+=("${COMP}")
    fi
  done
else
  MISSING_BUNDLES=("${REQUIRED_COMPONENTS[@]}")
fi

# =============================================================================
hdr "3. Re-run case-download if Needed"
# =============================================================================
if [[ ${#MISSING_BUNDLES[@]} -eq 0 ]] && [[ "${DOWNLOAD_DONE:-false}" == "true" ]]; then
  ok "All CASE bundles are present — case-download is complete"
  echo ""
  echo "  ✓  Ready to proceed to step-05-apply-cr-upgrade.sh"
else
  if [[ ${#MISSING_BUNDLES[@]} -gt 0 ]]; then
    warn "Missing bundles: ${MISSING_BUNDLES[*]}"
  fi
  if [[ "${DOWNLOAD_DONE:-false}" != "true" ]]; then
    warn "case-download did not complete successfully"
  fi

  echo ""
  info "Run the following to (re-)download missing CASE bundles:"
  echo ""
  echo "  ┌─ On the bastion, inside or outside olm-utils-play-v4 ────────────────────"
  echo "  │"

  # Build component list for re-run
  if [[ ${#MISSING_BUNDLES[@]} -gt 0 ]]; then
    COMP_LIST=$(IFS=,; echo "${MISSING_BUNDLES[*]}")
  else
    COMP_LIST="watsonx_data_premium,ikc_premium,datastage_ent_plus,datalineage"
  fi

  echo "  │  # Via cpd-cli manage (runs inside olm-utils container automatically):"
  echo "  │  cpd-cli manage case-download \\"
  echo "  │    --release=${VERSION} \\"
  echo "  │    --components=${COMP_LIST} \\"
  echo "  │    2>&1 | tee ~/cpd-cli-workspace/logs/case-download-retry-\$(date +%Y%m%d-%H%M%S).log"
  echo "  │"
  echo "  │  # Check if download is still running in the background:"
  echo "  │  podman exec olm-utils-play-v4 ps aux | grep case 2>/dev/null || \\"
  echo "  │    jobs -l"
  echo "  │"
  echo "  │  # Tail the current download log:"
  echo "  │  tail -f ~/cpd-cli-workspace/logs/case-download-premium-20261002-134302.log"
  echo "  │"
  echo "  └───────────────────────────────────────────────────────────────────────────"
  echo ""
  echo "  Expected bundle sizes (approximate):"
  echo "    ibm-watsonx-dataintelligence 2.3.23 : ~4–8 GB  (largest — may take 20–40 min)"
  echo "    ibm-watsonx-data-premium             : ~1–2 GB"
  echo "    ibm-datastage-ent-plus               : ~1 GB"
  echo "    ibm-manta-dataflows                  : ~500 MB"
  echo ""
  echo "  case-download is idempotent — already-cached bundles will be skipped."
  ERRORS=$((ERRORS+1))
fi

# =============================================================================
hdr "4. olm-utils Container Health Check"
# =============================================================================
info "Checking if olm-utils-play-v4 container is running..."
if command -v podman &>/dev/null; then
  if podman ps 2>/dev/null | grep -q "olm-utils-play-v4"; then
    ok "olm-utils-play-v4 container is running"
    podman ps --format "table {{.ID}}\t{{.Image}}\t{{.Status}}\t{{.Names}}" 2>/dev/null \
      | grep "olm-utils-play-v4" || true
  else
    warn "olm-utils-play-v4 container is NOT running"
    echo ""
    echo "  Start it with:"
    echo "    cpd-cli manage restart-container"
    echo "  or:"
    echo "    podman run -d --name olm-utils-play-v4 \\"
    echo "      icr.io/cpopen/cpd/olm-utils-v4:${VERSION}.${PATCH_ID:-14}"
    ERRORS=$((ERRORS+1))
  fi
else
  info "podman not found on this host — likely running from workstation (container lives on bastion)"
  echo "  SSH to bastion and check: podman ps | grep olm-utils"
fi

# =============================================================================
hdr "5. Summary"
# =============================================================================
if [[ "${ERRORS}" -eq 0 ]]; then
  ok "case-download is complete — proceed to step-05-apply-cr-upgrade.sh"
  echo ""
  echo "  Run:"
  echo "    DRY_RUN=true ./step-05-apply-cr-upgrade.sh   # preview first"
  echo "    ./step-05-apply-cr-upgrade.sh                 # then live run"
else
  warn "case-download needs attention before running step-05 (${ERRORS} issue(s) above)"
  echo ""
  echo "  Do NOT run step-05-apply-cr-upgrade.sh until case-download is complete."
  echo "  install-components will fail if CASE bundles are missing."
fi
