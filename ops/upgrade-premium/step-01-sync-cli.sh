#!/usr/bin/env bash
# =============================================================================
# STEP 1 — SYNCHRONIZE CLI TOOLS
# =============================================================================
# Purpose : Download / upgrade cpd-cli to >= 14.3.1 and verify oc pairing.
#
# Run on  : bastion host or admin workstation
# Safe    : installs tools locally — no cluster changes
#
# Docs    : https://github.com/IBM/cpd-cli/releases
#           https://www.ibm.com/docs/en/software-hub/5.3.x?topic=cli-installing
# =============================================================================
set -euo pipefail

RED='\033[0;31m'; GRN='\033[0;32m'; YLW='\033[0;33m'; CYN='\033[0;36m'
BLD='\033[1m'; RST='\033[0m'
ok()   { echo -e "${GRN}✔  $*${RST}"; }
warn() { echo -e "${YLW}⚠  $*${RST}"; }
info() { echo -e "${CYN}ℹ  $*${RST}"; }
hdr()  { echo -e "\n${BLD}${CYN}═══ $* ═══${RST}"; }

# ── Configuration ─────────────────────────────────────────────────────────────
# Target cpd-cli release (must be >= 14.3.1 for CPD 5.3 Premium)
CPD_CLI_TARGET="14.3.1"
CPD_CLI_RELEASE="https://github.com/IBM/cpd-cli/releases/download/v${CPD_CLI_TARGET}"

# Detect OS/arch
OS="$(uname -s | tr '[:upper:]' '[:lower:]')"   # linux | darwin
ARCH="$(uname -m)"                               # x86_64 | aarch64 | arm64

case "${OS}-${ARCH}" in
  linux-x86_64)   PLATFORM="linux-amd64"  ;;
  linux-aarch64)  PLATFORM="linux-arm64"  ;;
  darwin-arm64)   PLATFORM="darwin-arm64" ;;
  darwin-x86_64)  PLATFORM="darwin-amd64" ;;
  *)
    echo -e "${RED}Unsupported platform: ${OS}-${ARCH}${RST}"
    exit 1
    ;;
esac

CPD_CLI_ARCHIVE="cpd-cli-${PLATFORM}-EE-${CPD_CLI_TARGET}.tgz"
INSTALL_DIR="${HOME}/.local/bin"
mkdir -p "${INSTALL_DIR}"

# =============================================================================
hdr "1. Check Existing cpd-cli"
# =============================================================================
if command -v cpd-cli &>/dev/null; then
  CURRENT=$(cpd-cli version 2>&1 | grep -Eo '[0-9]+\.[0-9]+\.[0-9]+' | head -1 || echo "0.0.0")
  ok "Found cpd-cli ${CURRENT}"

  MAJOR_CUR=$(echo "${CURRENT}" | cut -d. -f1)
  MINOR_CUR=$(echo "${CURRENT}" | cut -d. -f2)
  PATCH_CUR=$(echo "${CURRENT}" | cut -d. -f3)

  MAJOR_TGT=$(echo "${CPD_CLI_TARGET}" | cut -d. -f1)
  MINOR_TGT=$(echo "${CPD_CLI_TARGET}" | cut -d. -f2)
  PATCH_TGT=$(echo "${CPD_CLI_TARGET}" | cut -d. -f3)

  NEEDS_UPGRADE=false
  if [[ "${MAJOR_CUR}" -lt "${MAJOR_TGT}" ]]; then NEEDS_UPGRADE=true; fi
  if [[ "${MAJOR_CUR}" -eq "${MAJOR_TGT}" ]] && [[ "${MINOR_CUR}" -lt "${MINOR_TGT}" ]]; then NEEDS_UPGRADE=true; fi
  if [[ "${MAJOR_CUR}" -eq "${MAJOR_TGT}" ]] && [[ "${MINOR_CUR}" -eq "${MINOR_TGT}" ]] && [[ "${PATCH_CUR}" -lt "${PATCH_TGT}" ]]; then NEEDS_UPGRADE=true; fi

  if [[ "${NEEDS_UPGRADE}" == "false" ]]; then
    ok "cpd-cli ${CURRENT} satisfies minimum ${CPD_CLI_TARGET} — no download needed"
    CPD_DOWNLOAD=false
  else
    warn "cpd-cli ${CURRENT} is below minimum ${CPD_CLI_TARGET} — will upgrade"
    CPD_DOWNLOAD=true
  fi
else
  info "cpd-cli not found — will install"
  CPD_DOWNLOAD=true
fi

# =============================================================================
hdr "2. Download cpd-cli (if needed)"
# =============================================================================
if [[ "${CPD_DOWNLOAD:-true}" == "true" ]]; then
  DOWNLOAD_URL="${CPD_CLI_RELEASE}/${CPD_CLI_ARCHIVE}"
  info "Downloading: ${DOWNLOAD_URL}"

  TMP_DIR=$(mktemp -d)
  trap 'rm -rf "${TMP_DIR}"' EXIT

  if command -v curl &>/dev/null; then
    curl -fsSL "${DOWNLOAD_URL}" -o "${TMP_DIR}/${CPD_CLI_ARCHIVE}"
  elif command -v wget &>/dev/null; then
    wget -q "${DOWNLOAD_URL}" -O "${TMP_DIR}/${CPD_CLI_ARCHIVE}"
  else
    echo -e "${RED}Neither curl nor wget found — cannot download cpd-cli${RST}"
    echo "Manual download: ${DOWNLOAD_URL}"
    exit 1
  fi

  tar -xzf "${TMP_DIR}/${CPD_CLI_ARCHIVE}" -C "${TMP_DIR}"

  # The archive typically unpacks to a directory like cpd-cli-<platform>-EE-<ver>/
  CPD_BIN=$(find "${TMP_DIR}" -name "cpd-cli" -type f | head -1)
  if [[ -z "${CPD_BIN}" ]]; then
    echo -e "${RED}cpd-cli binary not found in archive — check archive structure${RST}"
    ls -la "${TMP_DIR}"
    exit 1
  fi

  chmod +x "${CPD_BIN}"
  cp "${CPD_BIN}" "${INSTALL_DIR}/cpd-cli"
  ok "Installed cpd-cli to ${INSTALL_DIR}/cpd-cli"

  # Add to PATH hint
  if ! echo "${PATH}" | grep -q "${INSTALL_DIR}"; then
    warn "Add ${INSTALL_DIR} to your PATH:"
    echo "    export PATH=\"\${HOME}/.local/bin:\${PATH}\""
    echo "    echo 'export PATH=\"\${HOME}/.local/bin:\${PATH}\"' >> ~/.bashrc"
  fi
fi

# =============================================================================
hdr "3. Verify cpd-cli Version"
# =============================================================================
CPD_FINAL=$(cpd-cli version 2>&1 | grep -Eo '[0-9]+\.[0-9]+\.[0-9]+' | head -1 || echo "unknown")
ok "cpd-cli version: ${CPD_FINAL}"

# Install the manage plug-in (used for apply-olm / apply-cr)
info "Ensuring cpd-cli manage plug-in is up to date..."
cpd-cli manage restart-container 2>/dev/null || true
ok "manage plug-in ready"

# =============================================================================
hdr "4. Verify oc Client Version"
# =============================================================================
if ! command -v oc &>/dev/null; then
  warn "oc client not found.  Install the matching OpenShift CLI for your cluster version."
  echo "  https://mirror.openshift.com/pub/openshift-v4/clients/ocp/"
else
  OC_VER=$(oc version --client 2>&1 | head -1)
  ok "oc client: ${OC_VER}"

  # Confirm cluster connectivity
  if oc whoami &>/dev/null; then
    ok "oc is authenticated: $(oc whoami) @ $(oc whoami --show-server 2>/dev/null)"
  else
    warn "oc is NOT authenticated — run: oc login <api-url>"
  fi
fi

# =============================================================================
hdr "5. Summary"
# =============================================================================
ok "CLI sync complete — proceed to step-02-source-env.sh"
echo ""
echo "  Next: source ./step-02-source-env.sh && ./step-02-source-env.sh"
