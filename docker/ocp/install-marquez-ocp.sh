#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────────────────────
# install-marquez-ocp.sh
#
# Deploys Marquez (OpenLineage metadata server) into its OWN namespace (MARQUEZ_NAMESPACE, default
# lakehouse-marquez - never the CPD namespace) on this OpenShift cluster using:
#   - a plain single-pod PostgreSQL 16 (sclorg image, no operator, no entitlement key)
#   - Marquez Helm chart pulled directly from GitHub (main branch = latest)
#   - OpenShift Routes (edge TLS) instead of Ingress
# The namespace carries app.kubernetes.io/part-of=ibmas-lakehouse-demo; the script applies into, and
# --uninstall / `bin/demo reset` delete, only a namespace that carries it. Deleting the namespace takes
# everything (pod, PVC, secret, routes) and cannot touch CPD.
#
# Prerequisites (workstation):
#   - oc  (the .env login must be cluster-admin, e.g. kubeadmin - checked below)
#   - helm >= 3.10
#   - git
#
# Usage:
#   ./install-marquez-ocp.sh [--dry-run] [--uninstall]
# ─────────────────────────────────────────────────────────────────────────────
set -euo pipefail

RELEASE="marquez"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OCP_DIR="${SCRIPT_DIR}"

REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

# oc only ever runs against the private kubeconfig built from .env (WXD_OPENSHIFT_API / WXD_OC_USER /
# WXD_OC_PASSWORD) - never the ambient login. helm reads the same KUBECONFIG.
PY="${REPO_ROOT}/.venv/bin/python"; [ -x "${PY}" ] || PY="python3"
KC="$("${PY}" "${REPO_ROOT}/scripts/lib/oc_env.py" --kubeconfig 2>/dev/null)" \
  || { echo "cannot log in to OpenShift from .env - check WXD_OPENSHIFT_API / WXD_OC_USER / WXD_OC_PASSWORD"; exit 1; }
export KUBECONFIG="${KC}"

# Namespace: MARQUEZ_NAMESPACE (environment, then .env), default lakehouse-marquez. NOT the CPD namespace.
NAMESPACE="$("${PY}" - "${REPO_ROOT}/.env" <<'PYEOF' 2>/dev/null || true
import os, sys
from dotenv import dotenv_values
print((os.environ.get("MARQUEZ_NAMESPACE") or dotenv_values(sys.argv[1]).get("MARQUEZ_NAMESPACE") or "").strip())
PYEOF
)"
NAMESPACE="${NAMESPACE:-lakehouse-marquez}"
OWNER_LABEL_VALUE="ibmas-lakehouse-demo"

DRY_RUN=false
UNINSTALL=false

for arg in "$@"; do
  case $arg in
    --dry-run)   DRY_RUN=true ;;
    --uninstall) UNINSTALL=true ;;
  esac
done

# ── helpers ───────────────────────────────────────────────────────────────────
info()  { echo "  [INFO]  $*"; }
ok()    { echo "  [OK]    $*"; }
warn()  { echo "  [WARN]  $*"; }
run()   {
  if $DRY_RUN; then
    echo "  [DRY]   $*"
  else
    # Use an array so the command is never re-split by eval
    bash -c "$*"
  fi
}

# ── preflight ─────────────────────────────────────────────────────────────────
info "Checking prerequisites..."
command -v oc   >/dev/null || { echo "oc not found"; exit 1; }
command -v helm >/dev/null || { echo "helm not found — brew install helm"; exit 1; }
command -v git  >/dev/null || { echo "git not found"; exit 1; }
HELM_VER="$(helm version --template '{{.Version}}' 2>/dev/null || true)"
case "${HELM_VER}" in
  v3.1[0-9]*|v3.[2-9][0-9]*|v[4-9]*) ;;
  *) warn "helm ${HELM_VER:-?} - this script was written for helm >= 3.10" ;;
esac

OC_USER=$(oc whoami 2>/dev/null) || { echo "Not logged in to OpenShift"; exit 1; }
ok "Logged in as: $OC_USER (namespace: $NAMESPACE)"

# cluster-admin is needed to create the namespace: say so before anything is applied
if [ "$(oc auth can-i create namespaces 2>/dev/null)" != "yes" ]; then
  echo "$OC_USER may not create namespaces. Marquez gets its own namespace ($NAMESPACE)."
  echo "Set WXD_OC_USER / WXD_OC_PASSWORD in .env to a cluster-admin (e.g. kubeadmin) and re-run."
  exit 1
fi

# App domain of the cluster (route hosts: marquez-api.<domain>); from the ingress config
APP_DOMAIN="$(oc get ingresses.config.openshift.io cluster -o jsonpath='{.spec.domain}' 2>/dev/null || true)"
[ -n "${APP_DOMAIN}" ] || { echo "cannot read the cluster ingress domain (oc get ingresses.config.openshift.io cluster)"; exit 1; }

# The manifests carry __NAMESPACE__ / __APP_DOMAIN__ placeholders; render them to a temp dir.
RENDER_DIR="$(mktemp -d)"
trap 'rm -rf "${RENDER_DIR}"' EXIT
for f in 01-marquez-postgres.yaml 03-routes.yaml; do
  sed -e "s/__NAMESPACE__/${NAMESPACE}/g" -e "s/__APP_DOMAIN__/${APP_DOMAIN}/g" "${OCP_DIR}/${f}" > "${RENDER_DIR}/${f}"
done

# Ownership: never apply into, or delete, a namespace this demo did not create.
if oc get namespace "$NAMESPACE" -o name >/dev/null 2>&1; then
  _owner="$(oc get namespace "$NAMESPACE" -o jsonpath='{.metadata.labels.app\.kubernetes\.io/part-of}' 2>/dev/null || true)"
  if [ "$_owner" != "$OWNER_LABEL_VALUE" ]; then
    echo "namespace $NAMESPACE exists but is not this demo's (app.kubernetes.io/part-of=${_owner:-<unset>}) - refusing to touch it."
    echo "Pick another one with MARQUEZ_NAMESPACE in .env."
    exit 1
  fi
  ok "Namespace $NAMESPACE exists and is ours"
fi

# ── uninstall path ────────────────────────────────────────────────────────────
if $UNINSTALL; then
  warn "Uninstalling Marquez: deleting namespace $NAMESPACE (pod, volume, secret, routes)..."
  if oc get namespace "$NAMESPACE" -o name >/dev/null 2>&1; then
    run "helm uninstall '$RELEASE' -n '$NAMESPACE' 2>/dev/null || true"
    run "oc delete namespace '$NAMESPACE' --wait=true --timeout=300s"
  else
    ok "Namespace $NAMESPACE does not exist - nothing to do"
  fi
  ok "Done."
  exit 0
fi

# ── Step 1: namespace + PostgreSQL ────────────────────────────────────────────
info "Step 1/4 — Namespace $NAMESPACE and its PostgreSQL..."

# Namespace first (carries the owner label), then the DB secret, then the rest.
if $DRY_RUN; then
  echo "  [DRY]   oc apply -f ${RENDER_DIR}/01-marquez-postgres.yaml"
else
  oc get namespace "$NAMESPACE" -o name >/dev/null 2>&1 || \
    printf 'apiVersion: v1\nkind: Namespace\nmetadata:\n  name: %s\n  labels:\n    app.kubernetes.io/part-of: %s\n    app.kubernetes.io/name: marquez\n' \
      "$NAMESPACE" "$OWNER_LABEL_VALUE" | oc apply -f - >/dev/null
fi

# ── Step 1b: DB credentials secret (read by the PostgreSQL pod AND the Helm chart) ──
# Keys marquez-db-user / marquez-db-password. An existing secret is kept, so a re-run never changes
# the password of a database that already has data.
info "Step 1b/4 — DB credentials secret..."
if ! $DRY_RUN; then
  if oc get secret marquez-db-secret -n "$NAMESPACE" >/dev/null 2>&1; then
    ok "Secret 'marquez-db-secret' exists - kept"
  else
    DB_PASS="$(openssl rand -hex 24)"    # not tr|head: SIGPIPE + pipefail would abort the script
    # printf is a builtin: the password never reaches argv
    printf 'apiVersion: v1\nkind: Secret\nmetadata:\n  name: marquez-db-secret\n  namespace: %s\n  labels:\n    app.kubernetes.io/part-of: %s\ntype: Opaque\nstringData:\n  marquez-db-user: marquez\n  marquez-db-password: "%s"\n' \
      "$NAMESPACE" "$OWNER_LABEL_VALUE" "$DB_PASS" | oc apply -f - >/dev/null
    unset DB_PASS
    ok "Secret 'marquez-db-secret' created"
  fi
  oc apply -f "${RENDER_DIR}/01-marquez-postgres.yaml" >/dev/null
  info "Waiting for PostgreSQL (up to 5 min)..."
  oc -n "$NAMESPACE" rollout status deploy/marquez-postgres --timeout=300s
  ok "PostgreSQL ready"
else
  echo "  [DRY]   oc create secret marquez-db-secret (random password)"
fi

# ── Step 2: Helm chart from GitHub main ───────────────────────────────────────
info "Step 2/4 — Fetching Marquez Helm chart from GitHub (main branch)..."

TMPDIR="$(mktemp -d)"
trap 'rm -rf "${TMPDIR}" "${RENDER_DIR}"' EXIT

# Sparse-clone only the chart/ directory to avoid pulling the full repo
git clone --depth 1 --filter=blob:none --sparse \
  https://github.com/MarquezProject/marquez.git "${TMPDIR}/marquez" >/dev/null 2>&1

# sparse-checkout runs from inside the clone — use absolute path via -C flag
git -C "${TMPDIR}/marquez" sparse-checkout set chart >/dev/null 2>&1

CHART_DIR="${TMPDIR}/marquez/chart"

CHART_VER=$(grep '^version:' "${CHART_DIR}/Chart.yaml" | awk '{print $2}')
ok "Chart fetched — version: ${CHART_VER}"

# Update Helm dependencies (bitnami/common is the only sub-chart; bitnami/postgresql is disabled)
info "Updating Helm chart dependencies..."
if ! helm dependency update "${CHART_DIR}" >/dev/null 2>&1; then
  warn "helm dependency update emitted errors — chart may still work (common is a library chart)"
fi

# ── Step 3: Helm install/upgrade ─────────────────────────────────────────────
info "Step 3/4 — Installing/upgrading Marquez via Helm..."

HELM_FLAGS=""
if $DRY_RUN; then
  HELM_FLAGS="--dry-run"
fi

# --timeout 15m: the docker.io pulls of the ~800 MB images take ~10 min on a fresh cluster
# shellcheck disable=SC2086
helm upgrade --install "${RELEASE}" "${CHART_DIR}" \
  --namespace "${NAMESPACE}" \
  --values "${OCP_DIR}/02-marquez-values-ocp.yaml" \
  --set marquez.db.host=marquez-postgres-rw \
  --wait \
  --timeout 15m \
  ${HELM_FLAGS}

ok "Helm release deployed"

# ── Step 4: OpenShift Routes ──────────────────────────────────────────────────
info "Step 4/4 — Creating OpenShift Routes..."
run "oc apply -f '${RENDER_DIR}/03-routes.yaml'"

# ── Summary ───────────────────────────────────────────────────────────────────
if ! $DRY_RUN; then
  echo ""
  echo "══════════════════════════════════════════════════════════════"
  echo "  Marquez deployed successfully in namespace: ${NAMESPACE}"
  echo ""
  echo "  Web UI:  https://marquez-web.${APP_DOMAIN}"
  echo "  API:     https://marquez-api.${APP_DOMAIN}"
  echo "  API (in-cluster): http://marquez.${NAMESPACE}.svc.cluster.local:5000"
  echo ""
  echo "  OpenLineage endpoint:"
  echo "    https://marquez-api.${APP_DOMAIN}/api/v1/lineage"
  echo "    http://marquez.${NAMESPACE}.svc.cluster.local:5000/api/v1/lineage"
  echo ""
  echo "  Spark conf to emit lineage:"
  echo "    spark.jars.packages = io.openlineage:openlineage-spark_2.12:1.32.0"
  echo "    spark.extraListeners = io.openlineage.spark.agent.OpenLineageSparkListener"
  echo "    spark.openlineage.transport.type = http"
  echo "    spark.openlineage.transport.url = http://marquez.${NAMESPACE}.svc.cluster.local:5000"
  echo "    spark.openlineage.transport.endpoint = /api/v1/lineage"
  echo "    spark.openlineage.namespace = spark_lh"
  echo ""
  echo "  DB: marquez-postgres-rw.${NAMESPACE}.svc.cluster.local:5432/marquez  (secret marquez-db-secret)"
  echo "  Remove everything: ./install-marquez-ocp.sh --uninstall   (deletes namespace ${NAMESPACE})"
  echo "══════════════════════════════════════════════════════════════"
fi
