# IBM Software Hub 5.3 — Upgrade Paths

This directory documents the verified upgrade paths for this CPD 5.3.1 cluster,
specifically the promotion from the base watsonx.data stack to the **Premium** stack.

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

```
Before                          After
──────────────────────────────  ─────────────────────────────────────────────
watsonx.data 2.3                watsonx.data Premium (same version, new CR)
  └─ wxd CR (WxdAddon)           └─ wxd CR + wxdaddon-premium (WxdAddonPremium)

WKC (standalone wkc-cr)         IKC Premium (ikc-premium-cr)
  └─ standard catalog/governance  └─ unified under Premium metadata repository
                                   └─ data quality, knowledge graph enabled
                                   └─ AI/LLM features explicitly off (no GPU)

DataStage Enterprise            DataStage Enterprise Plus
  └─ datastage-cr                └─ datastage-cr (new edition flag)
                                  └─ data observability enabled

Manta Data Lineage              Manta Data Lineage (Premium endpoint)
  └─ registered to WKC            └─ re-registered to IKC Premium
```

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

```
~/cpd-cli-workspace/work/
├── install-options.yml                         ← Premium options (non_olm + custom_spec)
├── 5.3.1-p14-premium-cluster_scoped_resources.yaml   ← archived CRDs applied 2026-10-05
├── run-premium-upgrade.sh                      ← full upgrade runner (tmux session)
├── install-options.yml.bak-20261002-134052     ← original 3-line backup
└── install-options.yml.bak-20261002-135157     ← intermediate backup

~/cpd-cli-workspace/logs/
├── premium-upgrade-20261005-*.log              ← live upgrade log
└── case-download-premium-20261002-134302.log   ← CASE download (completed)

~/.config/ibm-software-hub/cpd_vars.sh          ← all CPD_INSTALL_* variables
```
