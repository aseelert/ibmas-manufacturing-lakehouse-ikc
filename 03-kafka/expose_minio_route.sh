#!/usr/bin/env bash
# =============================================================================
#  03-kafka/expose_minio_route.sh - make sure the watsonx.data MinIO has an
#  HTTPS OpenShift Route, so the kafka-connect container can write the Iceberg
#  data files to iceberg-bucket.
# -----------------------------------------------------------------------------
#  Location  : 03-kafka/expose_minio_route.sh
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : Medallion Lakehouse - dbt + IKC demo - Kafka streaming layer
#
#  PURPOSE
#    ibm-lh-lakehouse-minio-svc is a ClusterIP: unreachable from a container on
#    your Mac (and `oc port-forward` only listens on the host's loopback).  An
#    edge-TLS Route makes it reachable over HTTPS through the cluster's *.apps
#    wildcard.  Run ONCE before the first `03-kafka/kafka-compose up -d`.
#    (bin/demo setup normally derives the same route name; this script creates it
#    when it does not exist yet.)
#
#  IDEMPOTENT  an existing route is kept; WXD_OBJECT_STORE_ENDPOINT in .env is
#  rewritten only when it differs.
#
#  OC / TLS
#    oc runs ONLY against the private kubeconfig (.state/kubeconfig, logged in with
#    WXD_OPENSHIFT_API + WXD_OC_USER/WXD_OC_PASSWORD or WXD_OC_TOKEN by
#    scripts/lib/oc_env.py) - never the ambient context, never `oc login` here and
#    never --insecure-skip-tls-verify.  The final connectivity check uses curl with
#    verification against certs/watsonxdata-ca.pem.
#
#  /etc/hosts
#    Not edited any more.  The containers get the route's address through
#    extra_hosts (resolved by 03-kafka/kafka-compose), and the host resolves the
#    *.apps wildcard through DNS (or an entry you own).  If the route host does not
#    resolve on this machine the script says so and stops short of "ready" - add the
#    entry yourself (that is a privileged, machine-specific change).
#
#  USAGE   bash 03-kafka/expose_minio_route.sh
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=03-kafka/kafka_env.sh
source "${SCRIPT_DIR}/kafka_env.sh"
kafka_load_env
trap 'error "Failed (exit $?) at ${BASH_SOURCE[0]}:${BASH_LINENO[0]}"' ERR

NAMESPACE="${KAFKA_OCP_NAMESPACE}"
ROUTE_NAME="ibm-lh-minio-route"
SVC_NAME="${WXD_OBJECT_STORE_SERVICE:-ibm-lh-lakehouse-minio-svc}"
SVC_PORT="${WXD_OBJECT_STORE_SERVICE_PORT:-9000}"

# ---------------------------------------------------------------------------
#  Step 1 - private kubeconfig (oc_env.py logs in with the .env credentials)
# ---------------------------------------------------------------------------
step "Step 1 - OpenShift (private kubeconfig)"
command -v oc >/dev/null 2>&1 || { error "oc is not installed"; exit 1; }
if [[ -n "${KUBECONFIG:-}" && "${KUBECONFIG}" == "${REPO}/.state/kubeconfig" && -f "${KUBECONFIG}" ]]; then
  :   # bin/demo already exported it
else
  KUBECONFIG="$("$(kafka_python)" "${REPO}/scripts/lib/oc_env.py" --kubeconfig)" \
    || { error "no usable OpenShift login from .env (WXD_OPENSHIFT_API, WXD_OC_USER, WXD_OC_PASSWORD) - see message above"; exit 1; }
fi
export KUBECONFIG
success "Connected: $(oc whoami) @ $(oc whoami --show-server)"

# ---------------------------------------------------------------------------
#  Step 2 - route (edge TLS), idempotent
# ---------------------------------------------------------------------------
step "Step 2 - MinIO route (namespace ${NAMESPACE})"
if oc -n "${NAMESPACE}" get route "${ROUTE_NAME}" >/dev/null 2>&1; then
  info "route '${ROUTE_NAME}' already exists - kept."
else
  info "creating route '${ROUTE_NAME}' for svc/${SVC_NAME}:${SVC_PORT} ..."
  oc -n "${NAMESPACE}" expose "svc/${SVC_NAME}" --name="${ROUTE_NAME}" --port="${SVC_PORT}" >/dev/null
  oc -n "${NAMESPACE}" patch route "${ROUTE_NAME}" --type=merge \
    -p '{"spec":{"tls":{"termination":"edge","insecureEdgeTerminationPolicy":"Redirect"}}}' >/dev/null
  success "route created with edge TLS."
fi

MINIO_HOST="$(oc -n "${NAMESPACE}" get route "${ROUTE_NAME}" -o jsonpath='{.spec.host}')"
TLS_TERM="$(oc -n "${NAMESPACE}" get route "${ROUTE_NAME}" -o jsonpath='{.spec.tls.termination}')"
[[ -n "${MINIO_HOST}" ]] || { error "route has no hostname yet - wait a moment and re-run."; exit 1; }
[[ -n "${TLS_TERM}" ]] || { error "route ${ROUTE_NAME} has no TLS termination; the sink needs HTTPS (an http route 302-redirects and loops the S3 client). Delete the route and re-run."; exit 1; }
MINIO_URL="https://${MINIO_HOST}"
info "MinIO URL: ${MINIO_URL}"

# ---------------------------------------------------------------------------
#  Step 3 - WXD_OBJECT_STORE_ENDPOINT in .env (only when different)
# ---------------------------------------------------------------------------
step "Step 3 - .env"
if [[ "${WXD_OBJECT_STORE_ENDPOINT:-}" == "${MINIO_URL}" ]]; then
  info ".env already has WXD_OBJECT_STORE_ENDPOINT=${MINIO_URL} - unchanged."
else
  "$(kafka_python)" - "${REPO}/.env" "${MINIO_URL}" <<'PYEOF'
import os, re, sys, tempfile
path, url = sys.argv[1], sys.argv[2]
text = open(path).read() if os.path.exists(path) else ""
line = f"WXD_OBJECT_STORE_ENDPOINT={url}"
if re.search(r"^WXD_OBJECT_STORE_ENDPOINT=", text, re.M):
    text = re.sub(r"^WXD_OBJECT_STORE_ENDPOINT=.*$", lambda m: line, text, count=1, flags=re.M)
else:
    text += ("" if text.endswith("\n") or not text else "\n") + line + "\n"
mode = os.stat(path).st_mode & 0o777 if os.path.exists(path) else 0o600
fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path))
with os.fdopen(fd, "w") as fh:
    fh.write(text)
os.chmod(tmp, mode)
os.replace(tmp, path)
PYEOF
  success ".env: WXD_OBJECT_STORE_ENDPOINT=${MINIO_URL}"
fi

# ---------------------------------------------------------------------------
#  Step 4 - verified connectivity check
# ---------------------------------------------------------------------------
step "Step 4 - route reachable with verified TLS"
CA="${REPO}/certs/watsonxdata-ca.pem"
CURL_CA=()
[[ -f "${CA}" ]] && CURL_CA=(--cacert "${CA}")
if ! "$(kafka_python)" -c 'import socket,sys; socket.gethostbyname(sys.argv[1])' "${MINIO_HOST}" 2>/dev/null; then
  warn "${MINIO_HOST} does not resolve on this machine. Fix DNS / VPN, or add the cluster router IP for it to /etc/hosts yourself."
  exit 1
fi
HTTP_CODE="$(curl -sS -m 15 "${CURL_CA[@]}" -o /dev/null -w '%{http_code}' "${MINIO_URL}/minio/health/live" 2>/dev/null || true)"
if [[ "${HTTP_CODE}" == "200" ]]; then
  success "MinIO route reachable (HTTP 200, certificate verified)"
else
  warn "MinIO route answered '${HTTP_CODE:-no answer}'. If this is a certificate error run: bin/demo setup (writes certs/watsonxdata-ca.pem)."
  exit 1
fi

echo ""
echo "============================================================"
echo " MinIO Route: ${MINIO_URL}"
echo " Next:  03-kafka/kafka-compose up -d"
echo "============================================================"
