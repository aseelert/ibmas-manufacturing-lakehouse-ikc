#!/usr/bin/env bash
# =============================================================================
# STEP 7 — BASTION COMMAND REFERENCE
# =============================================================================
# Purpose : Verbatim commands to run on the bastion host.
#           Uses cpd-cli manage install-components (NOT the deprecated apply-cr).
#
#   ⚠️  CRITICAL — apply-cr IS BROKEN FOR PREMIUM COMPONENTS:
#       When called with --components=watsonx_data_premium (or ikc_premium,
#       datastage_ent_plus, datalineage), apply-cr prints the install-components
#       help text and exits [SUCCESS] WITHOUT DOING ANYTHING.
#       Always use install-components with --operator_ns / --instance_ns.
#
# Run on  : ibmas@ibmas-bastion  (NOT on the local workstation)
# SSH     : ssh ibmas-bastion
#
# Cluster : cluster.example.com
# Namespaces: cpd-instance (operands), cpd-operators (operators)
# Storage   : managed-nfs-storage (NFS — single SC for RWO + RWX)
# VERSION   : 5.3.1   PATCH_ID : 14
# OLM utils : icr.io/cpopen/cpd/olm-utils-v4:5.3.1.14  (already running)
#
# IMPORTANT: Run these in ORDER. Each install step takes 20–45 minutes.
#            Do NOT run steps in parallel.
#            Reconnect to the tmux session if your SSH drops:
#              tmux new-session -s premium || tmux attach -t premium
# =============================================================================

# ──────────────────────────────────────────────────────────────────────────────
# 0. SSH to bastion and re-authenticate to OpenShift
# ──────────────────────────────────────────────────────────────────────────────
# From your workstation:
#   ssh ibmas-bastion
#
# On the bastion — refresh the OAuth token and log in BOTH the shell
# AND the olm-utils container (both need a live oc session):

~/.config/ibm-software-hub/relogin.sh

# Or manually:
TOKEN=$(curl -sk -X POST \
  "https://oauth-openshift.apps.cluster.example.com/oauth/authorize?response_type=token&client_id=openshift-challenging-client" \
  -H "X-CSRF-Token: xxx" \
  --user "kubeadmin:5vpLL-kTGqK-B2fQX-xhmbo" \
  -D - 2>/dev/null | grep -oP "access_token=\K[^&]+")

oc login https://api.cluster.example.com:6443 \
  --token="${TOKEN}" --insecure-skip-tls-verify

podman exec olm-utils-play-v4 \
  oc login https://api.cluster.example.com:6443 \
  --token="${TOKEN}" --insecure-skip-tls-verify

# Confirm:
oc whoami        # should return: kube:admin
oc get nodes     # all nodes Ready

# ──────────────────────────────────────────────────────────────────────────────
# 1. Source the environment
# ──────────────────────────────────────────────────────────────────────────────
source ~/.config/ibm-software-hub/cpd_vars.sh

# Confirm key vars:
echo "VERSION=${VERSION}  PATCH_ID=${PATCH_ID}"
echo "OPERATOR_NS=${PROJECT_CPD_INST_OPERATORS}"
echo "OPERAND_NS=${PROJECT_CPD_INST_OPERANDS}"
echo "STG_CLASS_BLOCK=${STG_CLASS_BLOCK}  STG_CLASS_FILE=${STG_CLASS_FILE}"
echo "INSTALL_OPTIONS=${WATSONX_DATA_INSTALL_OPTIONS}"

# ──────────────────────────────────────────────────────────────────────────────
# 2. Verify CASE bundles are present
# ──────────────────────────────────────────────────────────────────────────────
# All 4 Premium CASE bundles must be in the olm-utils container:

podman exec olm-utils-play-v4 ls \
  /tmp/work/offline/5.3.1/.ibm-pak/data/cases/ 2>/dev/null \
  | grep -E 'dataintelligence|datalineage|datastage-enterprise|knowledge-catalog|watsonx-data'

# Expected (all present from previous case-download):
#   ibm-datastage-enterprise            ← datastage_ent_plus
#   ibm-datalineage                     ← datalineage
#   ibm-knowledge-catalog               ← ikc_premium
#   ibm-watsonx-dataintelligence        ← ikc_premium AI layer
#   ibm-watsonx-data                    ← watsonx_data_premium (Premium = same CASE + licenseType flag)
#
# NOTE: there is NO separate "ibm-watsonx-data-premium" bundle.
# Premium is activated via licenseType=premium in install-options.yml.

# ──────────────────────────────────────────────────────────────────────────────
# 3. Confirm cluster_scoped_resources.yaml is already applied
# ──────────────────────────────────────────────────────────────────────────────
# (Applied 2026-10-05 08:35 — WxdAddonPremium + IKCPremium CRDs registered)
# Verify the CRDs are present:

oc get crd wxdaddonpremiums.watsonx.ibm.com 2>/dev/null && \
  echo "WxdAddonPremium CRD ✓" || echo "MISSING — apply cluster_scoped_resources.yaml first"

oc get crd ikcpremiums.ikc.cpd.ibm.com 2>/dev/null && \
  echo "IKCPremium CRD ✓" || echo "MISSING — apply cluster_scoped_resources.yaml first"

# If either CRD is missing, apply the archived file:
# oc apply -f ~/cpd-cli-workspace/work/5.3.1-p14-premium-cluster_scoped_resources.yaml \
#   --server-side --force-conflicts

# ──────────────────────────────────────────────────────────────────────────────
# 4. Verify cpd_platform is already Completed
# ──────────────────────────────────────────────────────────────────────────────
# (cpd_platform was installed 2026-10-05 08:38–09:xx — chart 5.4.14)

oc get zenservice -n cpd-instance \
  -o custom-columns="NAME:.metadata.name,STATUS:.status.zenStatus,VER:.status.currentVersion"
# Expected: lite-cr  Completed  6.4.14

oc get ibmcpd -n cpd-instance \
  -o custom-columns="NAME:.metadata.name,STATUS:.status.controlPlaneStatus,VER:.status.versions.reconciled"
# Expected: ibmcpd-cr  Completed  5.4.14

# ──────────────────────────────────────────────────────────────────────────────
# 5. Verify install-options.yml has the correct Premium config
# ──────────────────────────────────────────────────────────────────────────────
# The file is at: ~/cpd-cli-workspace/work/install-options.yml
# Inside olm-utils container it is mounted as: /tmp/work/install-options.yml

cat ~/cpd-cli-workspace/work/install-options.yml

# Must contain ALL of these lines:
#   wxd_premium_enable_models_on: cpu
#   licenseType: premium
#   enableTextToSql: false
#   enableSemanticEmbedding: false
#   enableModelsOn: 'cpu'

grep -E "licenseType|enable_models_on|enableTextToSql|enableSemanticEmbedding|enableModelsOn" \
  ~/cpd-cli-workspace/work/install-options.yml

# ──────────────────────────────────────────────────────────────────────────────
# 6. Open a tmux session (reconnect-safe)
# ──────────────────────────────────────────────────────────────────────────────
# Run all installs inside tmux so SSH drops do not abort the install:

tmux new-session -s premium 2>/dev/null || tmux attach -t premium

# Inside the tmux session, source the env again:
source ~/.config/ibm-software-hub/cpd_vars.sh
~/.config/ibm-software-hub/relogin.sh

# ──────────────────────────────────────────────────────────────────────────────
# 7. Install watsonx.data Premium (CPU-only)
# ──────────────────────────────────────────────────────────────────────────────
#
# WHY install-components AND NOT eval "${CPD_INSTALL_WXD_PREMIUM}":
#   The CPD_INSTALL_WXD_PREMIUM variable in cpd_vars.sh uses apply-cr.
#   apply-cr silently no-ops for component name watsonx_data_premium —
#   it prints help text and exits [SUCCESS] without creating any CR.
#   Always use install-components directly for Premium components.
#
# KEY FLAGS:
#   --operator_ns        (NOT --cpd_operator_ns — that is the apply-cr flag)
#   --instance_ns        (NOT --cpd_instance_ns)
#   --param-file         (NOT --install_options)
#   --patch_id           (must match VERSION=5.3.1 / PATCH_ID=14)

cpd-cli manage install-components \
  --license_acceptance=true \
  --release=5.3.1 \
  --patch_id=14 \
  --components=watsonx_data_premium \
  --operator_ns=cpd-operators \
  --instance_ns=cpd-instance \
  --block_storage_class=managed-nfs-storage \
  --file_storage_class=managed-nfs-storage \
  --image_pull_prefix=icr.io \
  --image_pull_secret=ibm-entitlement-key \
  --param-file=/tmp/work/install-options.yml \
  2>&1 | tee ~/cpd-cli-workspace/logs/wxd-premium-$(date +%Y%m%d-%H%M%S).log

# Monitor while it runs (in a second terminal / tmux pane):
# watch oc get wxd -n cpd-instance
# watch oc get wxdaddonpremium -n cpd-instance
# watch oc get pods -n cpd-instance | grep -vE 'Running|Completed|NAME'

# When done, confirm:
oc get wxd -n cpd-instance \
  -o custom-columns="NAME:.metadata.name,STATUS:.status.wxdStatus,VER:.status.versions.reconciled"
# Expected: lakehouse  Completed  2.3.x-premium

oc get wxdaddonpremium -n cpd-instance 2>/dev/null || \
  echo "Check: oc get all -n cpd-instance | grep -i premium"

# ──────────────────────────────────────────────────────────────────────────────
# 8. Install IKC Premium (watsonx.data intelligence)
# ──────────────────────────────────────────────────────────────────────────────
# Depends on: cpd_platform ✓, watsonx_data_premium ✓
# The ikcPremium block in install-options.yml disables all GPU/LLM features.
# Wait for step 7 to reach Completed before proceeding.

cpd-cli manage install-components \
  --license_acceptance=true \
  --release=5.3.1 \
  --patch_id=14 \
  --components=ikc_premium \
  --operator_ns=cpd-operators \
  --instance_ns=cpd-instance \
  --block_storage_class=managed-nfs-storage \
  --file_storage_class=managed-nfs-storage \
  --image_pull_prefix=icr.io \
  --image_pull_secret=ibm-entitlement-key \
  --param-file=/tmp/work/install-options.yml \
  2>&1 | tee ~/cpd-cli-workspace/logs/ikc-premium-$(date +%Y%m%d-%H%M%S).log

# Confirm:
oc get wkc.wkc.cpd.ibm.com -n cpd-instance \
  -o custom-columns="NAME:.metadata.name,STATUS:.status.wkcStatus,VER:.status.versions.reconciled"

oc get ikcpremium -n cpd-instance 2>/dev/null || \
  oc get ikc -n cpd-instance 2>/dev/null || \
  echo "Check IKC Premium CR: oc get all -n cpd-instance | grep -i ikc"

# ──────────────────────────────────────────────────────────────────────────────
# 9. Install DataStage Enterprise Plus
# ──────────────────────────────────────────────────────────────────────────────
# Upgrades from existing datastage (5.3.x) to datastage_ent_plus.
# No --param-file needed unless you have custom_spec.watsonx_dataintegration
# settings — pass it anyway to ensure the DataStage integration config is applied.

cpd-cli manage install-components \
  --license_acceptance=true \
  --release=5.3.1 \
  --patch_id=14 \
  --components=datastage_ent_plus \
  --operator_ns=cpd-operators \
  --instance_ns=cpd-instance \
  --block_storage_class=managed-nfs-storage \
  --file_storage_class=managed-nfs-storage \
  --image_pull_prefix=icr.io \
  --image_pull_secret=ibm-entitlement-key \
  --param-file=/tmp/work/install-options.yml \
  2>&1 | tee ~/cpd-cli-workspace/logs/datastage-plus-$(date +%Y%m%d-%H%M%S).log

# Confirm:
oc get datastages.ds.cpd.ibm.com -n cpd-instance \
  -o custom-columns="NAME:.metadata.name,STATUS:.status.dsStatus,VER:.status.versions.reconciled"

oc get pxruntimes.ds.cpd.ibm.com -n cpd-instance \
  -o custom-columns="NAME:.metadata.name,STATUS:.status.runtimeStatus"

# ──────────────────────────────────────────────────────────────────────────────
# 10. Install / re-register Manta Data Lineage
# ──────────────────────────────────────────────────────────────────────────────
# Re-registers the datalineage component so it references the Premium
# IKC Premium metadata endpoint instead of the standalone WKC endpoint.

cpd-cli manage install-components \
  --license_acceptance=true \
  --release=5.3.1 \
  --patch_id=14 \
  --components=datalineage \
  --operator_ns=cpd-operators \
  --instance_ns=cpd-instance \
  --block_storage_class=managed-nfs-storage \
  --file_storage_class=managed-nfs-storage \
  --image_pull_prefix=icr.io \
  --image_pull_secret=ibm-entitlement-key \
  2>&1 | tee ~/cpd-cli-workspace/logs/datalineage-$(date +%Y%m%d-%H%M%S).log

# Confirm (try several CR kinds — name varies by operator version):
oc get mantaflow  -n cpd-instance 2>/dev/null || \
oc get manta      -n cpd-instance 2>/dev/null || \
oc get datalineage -n cpd-instance 2>/dev/null || \
  echo "Run: oc get all -n cpd-instance | grep -i manta"

# ──────────────────────────────────────────────────────────────────────────────
# 11. Full status check
# ──────────────────────────────────────────────────────────────────────────────

# cpd-cli status (legacy but still works for CR listing):
cpd-cli manage get-cr-status \
  --cpd_instance_ns=cpd-instance \
  --components=watsonx_data,watsonx_data_premium,ikc_premium,datastage_ent_plus,datalineage \
  --include_dependency=true

echo "────────────────────────────────────────────────────────────────"

# Individual CR checks:
oc get wxd -n cpd-instance \
  -o custom-columns="NAME:.metadata.name,STATUS:.status.wxdStatus,VERSION:.status.versions.reconciled"

oc get wkc.wkc.cpd.ibm.com -n cpd-instance \
  -o custom-columns="NAME:.metadata.name,STATUS:.status.wkcStatus,VERSION:.status.versions.reconciled"

oc get datastages.ds.cpd.ibm.com -n cpd-instance \
  -o custom-columns="NAME:.metadata.name,STATUS:.status.dsStatus,VERSION:.status.versions.reconciled"

oc get pxruntimes.ds.cpd.ibm.com -n cpd-instance \
  -o custom-columns="NAME:.metadata.name,STATUS:.status.runtimeStatus"

# CPU-only confirmation — must return: cpu
oc get wxd -n cpd-instance \
  -o jsonpath='{.items[0].spec.watsonxDataPremium.wxd_premium_enable_models_on}'
echo ""   # newline after jsonpath output

# No GPU resource requests (must print NONE):
oc get pods -n cpd-instance -o json \
  | python3 -c "
import sys, json
pods = json.load(sys.stdin)['items']
gpu = [p['metadata']['name'] for p in pods
       for c in p.get('spec',{}).get('containers',[])
       if 'nvidia.com/gpu' in c.get('resources',{}).get('requests',{})]
print('GPU-requesting pods:', ', '.join(gpu) if gpu else 'NONE — CPU-only confirmed ✓')
"

# Unhealthy pods (should be empty):
oc get pods -n cpd-instance 2>/dev/null | grep -vE 'Running|Completed|NAME' || \
  echo "All pods healthy ✓"

# CPD console URL:
oc get route cpd -n cpd-instance -o jsonpath='https://{.spec.host}' 2>/dev/null
echo ""

# ──────────────────────────────────────────────────────────────────────────────
# KNOWN FAILURE MODES (from this cluster history)
# ──────────────────────────────────────────────────────────────────────────────
#
# apply-cr no-ops for Premium components:
#   Symptom : install-components help text printed, exits [SUCCESS], no CR created.
#   Cause   : apply-cr is deprecated; it silently skips premium component names.
#   Fix     : Use install-components --operator_ns / --instance_ns (see above).
#
# ccs-cr stuck at 31.2% / rabbitmq 422 FieldValueForbidden:
#   oc -n cpd-instance delete statefulset rabbitmq-ha --cascade=orphan
#   # Wait ~8 min for CCS to self-heal, then nudge WKC if needed:
#   oc patch wkc wkc-cr -n cpd-instance --type merge --patch '{"spec":{"dummyone":true}}'
#
# wxdAddon stuck with "unknown playbook failure":
#   oc delete pod -n cpd-operators -l control-plane=ibm-lakehouse-controller-manager
#
# Premium pods Pending "Insufficient gpus":
#   verify ~/cpd-cli-workspace/work/install-options.yml has:
#     wxd_premium_enable_models_on: cpu
#   then re-run step 7 (watsonx_data_premium install-components).
#
# WKC blocked "Dependency CCS failed":
#   wait ~8 min for CCS to self-heal, then:
#   oc patch wkc wkc-cr -n cpd-instance --type merge --patch '{"spec":{"dummyone":true}}'
#
# oc session expired (Unauthorized):
#   ~/.config/ibm-software-hub/relogin.sh
