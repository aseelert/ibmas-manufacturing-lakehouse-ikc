#!/usr/bin/env bash
# =============================================================================
# check-wkc-lineage-config.sh
#
# Idempotent guard: ensures the WKC CR is correctly configured for
# IBM Manta Data Lineage (Neo4j backend, NOT FoundationDB).
#
# Correct config for IBM Manta Data Lineage (CPD 5.3.x):
#   enableKnowledgeGraph: true    — enables relationship explorer + lineage in catalog
#   useFDB:               false   — Neo4j is the graph backend (FDB is MANTA Automated only)
#   enableDataQuality:    false   — unchanged (set explicitly if needed)
#
# Wrong config (causes scanner-worker HttpClient WARN loop + broken lineage):
#   useFDB: true   — makes WKC operator expect fdbcluster + wdp-kg-ingestion-service
#                    + wkc-data-lineage-service, none of which exist with Manta Data Lineage.
#                    WKC reconciles "Completed" but those deployments are never created,
#                    services have no endpoints, Neo4j is never provisioned.
#
# Usage:
#   ./check-wkc-lineage-config.sh           # = --check: read-only, exit 1 if wrong
#   ./check-wkc-lineage-config.sh --check   # read-only, exit 1 if wrong
#   ./check-wkc-lineage-config.sh --fix     # patch the WKC CR when wrong (idempotent), and
#                                           # nudge a reconcile when Neo4j is missing
#   Exit: 0 correct / fixed · 1 wrong (--check) or the patch failed · 2 cannot tell
#         (no cluster access, the CR or a field could not be read) or a bad option.
#   Nothing is ever written without --fix: a patch triggers a WKC reconcile, and the
#   target cluster is printed first.
#
# As a guard cron job (it then patches — on purpose, with --fix):
#   */15 * * * * KUBECONFIG=/root/.kube/wkc-guard /root/check-wkc-lineage-config.sh --fix >> /var/log/wkc-lineage-guard.log 2>&1
#
# References:
#   https://www.ibm.com/docs/en/software-hub/5.3.x?topic=lineage-preparing-install
#   https://www.ibm.com/docs/en/software-hub/5.4.x?topic=kc-recovering-from-failed-scale-up-in-deployment-manta-data-lineage
# =============================================================================
set -euo pipefail

MODE="--check"
case "${1:-}" in
  ""|--check) MODE="--check" ;;
  --fix)      MODE="--fix" ;;
  -h|--help)  sed -n '2,/^# =====/p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 0 ;;
  *)          echo "✗ unknown option '$1' — use --check (default) or --fix" >&2; exit 2 ;;
esac
[[ $# -le 1 ]] || { echo "✗ one option only: --check or --fix" >&2; exit 2; }

# --- cluster access: the .env login, never the ambient oc context -------------
# Inside the checkout every `oc` below runs against the private kubeconfig that
# scripts/lib/oc_env.py logs in with WXD_OPENSHIFT_API / WXD_OC_USER /
# WXD_OC_PASSWORD from .env. Copied elsewhere (a bastion cron job) there is no
# .env, and an explicitly exported KUBECONFIG is required instead.
_repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." 2>/dev/null && pwd)"
if [[ -f "${_repo_root}/.env" && -f "${_repo_root}/scripts/lib/oc_env.py" ]]; then
  _py="${_repo_root}/.venv/bin/python"; [[ -x "${_py}" ]] || _py="python3"
  if ! KUBECONFIG="$("${_py}" "${_repo_root}/scripts/lib/oc_env.py" --kubeconfig)"; then
    echo "✗ oc login with the .env credentials failed (reason above) — fix .env, not the oc context" >&2
    exit 2
  fi
  export KUBECONFIG
  _ns_env="$(sed -n 's/^WXD_OPENSHIFT_NAMESPACE=\([^ #]*\).*/\1/p' "${_repo_root}/.env" | tail -1)"
elif [[ -z "${KUBECONFIG:-}" ]]; then
  echo "✗ no repo .env found and KUBECONFIG is not set — refusing to use the ambient oc context" >&2
  exit 2
fi

# --- config ------------------------------------------------------------------
NAMESPACE="${PROJECT_CPD_INST_OPERANDS:-${_ns_env:-cpd-instance}}"
WKC_CR="wkc-cr"
WANT_USE_FDB="false"
WANT_ENABLE_KG="true"
# -----------------------------------------------------------------------------

ts() { date '+%Y-%m-%dT%H:%M:%SZ'; }
log()  { echo "[$(ts)] $*"; }
ok()   { echo "[$(ts)] ✓ $*"; }
warn() { echo "[$(ts)] ⚠ $*"; }
err()  { echo "[$(ts)] ✗ $*" >&2; }

# Ensure oc is available and we have cluster access
if ! oc whoami &>/dev/null; then
  err "oc cannot reach the cluster with KUBECONFIG=${KUBECONFIG} — check the .env login (or the exported KUBECONFIG)."
  exit 2
fi
log "cluster: $(oc whoami --show-server 2>/dev/null || echo '?')   mode: ${MODE}"

# -----------------------------------------------------------------------------
# 1. Read current spec values
# -----------------------------------------------------------------------------
CURRENT_FDB=$(oc get wkc "${WKC_CR}" -n "${NAMESPACE}" \
  -o jsonpath='{.spec.useFDB}' 2>/dev/null || echo "UNKNOWN")
CURRENT_KG=$(oc get wkc "${WKC_CR}" -n "${NAMESPACE}" \
  -o jsonpath='{.spec.enableKnowledgeGraph}' 2>/dev/null || echo "UNKNOWN")

log "WKC CR '${WKC_CR}' in namespace '${NAMESPACE}'"
log "  current useFDB            = ${CURRENT_FDB}   (want: ${WANT_USE_FDB})"
log "  current enableKnowledgeGraph = ${CURRENT_KG}  (want: ${WANT_ENABLE_KG})"

# A read that failed is "cannot tell", never "wrong": patching a CR we could not read
# (wrong namespace, no permission, another cluster) is exactly what must not happen.
if [[ "${CURRENT_FDB}" == "UNKNOWN" || "${CURRENT_KG}" == "UNKNOWN" ]]; then
  err "could not read wkc/${WKC_CR} in '${NAMESPACE}' — nothing changed (wrong namespace? set PROJECT_CPD_INST_OPERANDS / WXD_OPENSHIFT_NAMESPACE)"
  exit 2
fi

# -----------------------------------------------------------------------------
# 2. Evaluate
# -----------------------------------------------------------------------------
NEEDS_FIX=false

if [[ "${CURRENT_FDB}" != "${WANT_USE_FDB}" ]]; then
  warn "useFDB is '${CURRENT_FDB}' — should be '${WANT_USE_FDB}' for IBM Manta Data Lineage"
  NEEDS_FIX=true
fi

if [[ "${CURRENT_KG}" != "${WANT_ENABLE_KG}" ]]; then
  warn "enableKnowledgeGraph is '${CURRENT_KG}' — should be '${WANT_ENABLE_KG}'"
  NEEDS_FIX=true
fi

# Already correct: report Neo4j as a secondary check. Only --fix nudges a reconcile.
if [[ "${NEEDS_FIX}" == "false" ]]; then
  ok "Configuration is correct."
  NEO4J_STATUS=$(oc get neo4jcluster -n "${NAMESPACE}" \
    -o jsonpath='{.items[0].status.phase}' 2>/dev/null || echo "NOTFOUND")
  if [[ "${NEO4J_STATUS}" == "NOTFOUND" || "${NEO4J_STATUS}" == "" ]]; then
    warn "Neo4j CR not found — WKC operator may not have reconciled yet."
    if [[ "${MODE}" == "--fix" ]]; then
      warn "Nudging WKC operator to reconcile..."
      oc patch wkc "${WKC_CR}" -n "${NAMESPACE}" --type=merge \
        -p "{\"metadata\":{\"annotations\":{\"cloudpak.ibm.com/dummyreconcile\":\"$(date +%s)\"}}}" \
        &>/dev/null && log "Nudge applied." || warn "Nudge failed (non-fatal)."
    else
      log "To nudge a reconcile: $0 --fix"
    fi
  else
    ok "Neo4j CR status: ${NEO4J_STATUS}"
  fi
  exit 0
fi

# Wrong, and only --check: report, change nothing
if [[ "${MODE}" == "--check" ]]; then
  err "Configuration is WRONG — nothing changed. To patch it: $0 --fix"
  exit 1
fi

# -----------------------------------------------------------------------------
# 3. Apply fix
# -----------------------------------------------------------------------------
log "Applying fix: patching WKC CR..."

PATCH="{\"spec\": {\"useFDB\": false, \"enableKnowledgeGraph\": true}}"
if oc patch wkc "${WKC_CR}" -n "${NAMESPACE}" --type=merge -p "${PATCH}"; then
  ok "Patch applied: useFDB=false, enableKnowledgeGraph=true"
else
  err "Patch failed — check 'oc get wkc ${WKC_CR} -n ${NAMESPACE}' manually"
  exit 1
fi

# Give the operator a moment to notice the spec change, then nudge
sleep 3
log "Nudging WKC operator to start reconciliation..."
oc patch wkc "${WKC_CR}" -n "${NAMESPACE}" --type=merge \
  -p "{\"metadata\":{\"annotations\":{\"cloudpak.ibm.com/dummyreconcile\":\"$(date +%s)\"}}}" \
  &>/dev/null && ok "Reconcile nudge sent." || warn "Nudge failed (non-fatal, operator will reconcile on its own)."

# -----------------------------------------------------------------------------
# 4. Brief wait-and-report
# -----------------------------------------------------------------------------
log "Waiting up to 60s for WKC CR to move to InProgress..."
for i in $(seq 1 12); do
  sleep 5
  STATUS=$(oc get wkc "${WKC_CR}" -n "${NAMESPACE}" \
    -o jsonpath='{.status.wkcStatus}' 2>/dev/null || echo "UNKNOWN")
  log "  WKC status: ${STATUS} (${i}/12)"
  if [[ "${STATUS}" == "InProgress" || "${STATUS}" == "Completed" ]]; then
    break
  fi
done

log "Fix applied. Neo4j provisioning will take 5-15 minutes."
log "Monitor with:"
log "  oc get wkc wkc-cr -n ${NAMESPACE} -w"
log "  oc get neo4jcluster -n ${NAMESPACE} -w"
log "  oc get pods -n ${NAMESPACE} | grep neo4j"
log "  oc get endpoints wdp-kg-ingestion-service wkc-data-lineage-service -n ${NAMESPACE}"
