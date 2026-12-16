# IBM Software Hub 5.3 — Upgrade Paths

This section documents the upgrade paths that were run on the test cluster, from the base [watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata) stack to the Premium stack on IBM Software Hub 5.3.1. It is for administrators who plan the same upgrade, and every page says what was run and what was observed. Read the cluster facts below first, then the four guides in the order they were executed.

## Cluster facts (as of this upgrade)

| Item | Value |
|---|---|
| OpenShift | 4.20 |
| IBM Software Hub | 5.3.1 patch 14 |
| cpd-cli | 14.3.1 (build 3250) |
| Bastion | `ibmas-bastion` — user `ibmas` |
| OCP API | `https://api.cluster.example.com:6443` |
| Namespaces | operands: `cpd-instance` · operators: `cpd-operators` |
| Storage | `managed-nfs-storage` (single NFS SC for RWO + RWX) |
| GPU nodes | **None** → all AI features run on CPU (`wxd_premium_enable_models_on: cpu`) |
| Auth | `oc login` requires OAuth token (browser or curl flow; password auth disabled) |

## Available upgrade paths

| Document | From | To | Status |
|---|---|---|---|
| [watsonx-data-to-premium.md](watsonx-data-to-premium.md) | watsonx.data 2.3 (non-Premium) | watsonx.data Premium | ✅ Executed 2026-10-05 |
| [standalone-wkc-to-ikc-premium.md](standalone-wkc-to-ikc-premium.md) | WKC (standalone) | IKC Premium (watsonx.data intelligence) | ✅ Part of Premium upgrade |
| [datastage-ent-to-ent-plus.md](datastage-ent-to-ent-plus.md) | DataStage Enterprise | DataStage Enterprise Plus | ✅ Part of Premium upgrade |
| [datalineage-reregistration.md](datalineage-reregistration.md) | Manta Data Lineage (standalone) | Manta Data Lineage (Premium endpoint) | ✅ Part of Premium upgrade |

## What changes in the Premium stack

Each product moves from its old form to its Premium form:

--8<-- "docs/snippets/premium-before-after.html"

## How to re-authenticate (oc token expires every 24h)

This cluster uses OAuth with no static password login. Get a fresh token via:

```bash
TOKEN=$(curl -sk -X POST \
  'https://oauth-openshift.apps.cluster.example.com/oauth/authorize?response_type=token&client_id=openshift-challenging-client' \
  -H 'X-CSRF-Token: xxx' \
  --user 'kubeadmin:<password from WXD_OC_PASSWORD>' \
  -D - 2>/dev/null \
  | grep -oP 'access_token=\K[^&]+')

oc login https://api.cluster.example.com:6443 \
  --token="$TOKEN" --insecure-skip-tls-verify
```

Wrap this in `~/.config/ibm-software-hub/relogin.sh` on the bastion for convenience.

## Monitoring a running upgrade

```bash
ssh ibmas-bastion

# Watch the tmux session:
tmux attach -t premium-upgrade
# (Ctrl-b d to detach without killing it)

# Or tail the log:
tail -f ~/cpd-cli-workspace/logs/premium-upgrade-*.log

# Check component CR status:
source ~/.config/ibm-software-hub/cpd_vars.sh
eval "${CPD_STATUS_PREMIUM}"

# Watch pods:
watch oc get pods -n cpd-instance
```

## Key reference files on the bastion

The bastion keeps these files and logs:

--8<-- "docs/snippets/premium-bastion-files.html"

Product documentation: [IBM Knowledge Catalog](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog), [IBM Manta Data Lineage](https://www.ibm.com/docs/en/manta-data-lineage), [Red Hat OpenShift](https://docs.redhat.com/en/documentation/openshift_container_platform).
