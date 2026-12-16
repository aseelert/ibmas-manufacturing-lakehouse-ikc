# Upgrade Runbook: watsonx.data → Premium (CPU-only, no GPU, CPD 5.3.1)

This directory contains a step-by-step operational runbook to upgrade an existing
IBM Cloud Pak for Data (CPD) **5.3.1** installation — running watsonx.data 2.3,
IKC (WKC), DataStage, and Manta Data Lineage — to the **watsonx.data Premium** stack
**without GPU nodes**.

**`oc` here is the operator's own session.** These steps are run by hand (not through `bin/demo`) and
check `oc whoami` against whatever kubeconfig is active, unlike the rest of the repo, which only uses the
private `.state/kubeconfig` built from `.env`. To run them against the `.env` cluster, export that file first:
`export KUBECONFIG="$(.venv/bin/python scripts/lib/oc_env.py --kubeconfig)"` (prints the path, or the reason
on stderr and exit 1), and confirm `oc whoami --show-server` before step 00.

---

## Target cluster facts

| Item | Value |
|---|---|
| Bastion SSH | `ssh ibmas-bastion` (user `ibmas`, key `~/.ssh/ibmas_bastion_rsa`) |
| OCP API | `https://api.cluster.example.com:6443` |
| Operands namespace | `cpd-instance` |
| Operators namespace | `cpd-operators` |
| CPD version | `5.3.1` patch `14` |
| cpd-cli | `14.3.1` (build 3250) at `~/.local/bin/cpd-cli` |
| StorageClass | `managed-nfs-storage` (NFS, single SC for both RWO + RWX) |
| GPU nodes | **None** → `wxd_premium_enable_models_on: cpu` |
| OLM utils image | `icr.io/cpopen/cpd/olm-utils-v4:5.3.1.14` |

---

## How CPU-only Premium works

The IBM Software Hub 5.3 documentation shows this verbatim example for a no-GPU install:

```yaml
non_olm:
  watsonxDataPremium:
    wxd_premium_enable_models_on: cpu   # ← forces CPU worker node scheduling
    licenseType: <license>
  watsonxAi:
    liteInstall: true                   # ← minimal watsonx.ai footprint
```

| Value | Meaning |
|---|---|
| `wxd_premium_enable_models_on: cpu` | AI model pods run on standard OpenShift CPU worker nodes. **No NVIDIA GPU nodes, no GPU Operator, no RHOAI required.** |
| `wxd_premium_enable_models_on: gpu` | Model pods scheduled on NVIDIA GPU nodes. Requires GPU hardware + NVIDIA GPU Operator or Red Hat OpenShift AI. |

> **Why the field description says "Install on GPU / Required value: gpu":**
> That description applies to the GPU variant of the parameter. The IBM docs example
> simultaneously shows `cpu` as the valid alternative, confirming both values are
> supported. Setting `cpu` forces the entire AI inference stack onto CPU workers
> instead of throwing `Insufficient gpus` / `MatchNodeSelector` scheduling errors.

---

## ⚠️ cpd-cli 5.3.1 deprecation note: `apply-cr` and `apply-olm`

In **cpd-cli 14.3.1 / CPD 5.3.1**, both `apply-cr` and `apply-olm` are **deprecated**.
They silently redirect to `install-components` and still return `[SUCCESS]`, but the
correct command is `install-components`. All scripts in this runbook use the correct
command. If you see them referenced elsewhere in older docs, substitute `install-components`.

---

## Context

| Item | Current | After upgrade |
|---|---|---|
| watsonx.data | 2.3 (non-Premium) | Premium (CPU-only) |
| IKC deployment | Stand-alone WKC | `ikc_premium` (watsonx.data intelligence) |
| DataStage | `datastage_ent` | `datastage_ent_plus` |
| Manta Data Lineage | Unchanged | Re-registered with Premium endpoint |
| GPU requirement | None | None — `wxd_premium_enable_models_on: cpu` |

---

## Prerequisites

- Bastion host or admin workstation with `oc` and `cpd-cli` access
- OpenShift 4.12+ (this cluster: 4.20)
- CPD 5.3.1 already installed in `cpd-instance` / `cpd-operators` namespaces
- Valid IBM Entitlement Key (cp.icr.io) set as `ibm-entitlement-key` secret
- `CPD_IBM_ENTITLEMENT_KEY` set in your `.env` file
- Purchased Premium license type — set in `step-04-install-options.yml`

---

## Step-by-Step Execution

### ⚠️ Important: always `DRY_RUN=true` first

Before any live run, preview every step:

```bash
DRY_RUN=true ./step-03-update-operators-olm.sh
DRY_RUN=true ./step-05-apply-cr-upgrade.sh
```

---

### Step 0 — Pre-flight checks (read-only)

```bash
./step-00-preflight.sh
```

Verifies:
- `oc` and `cpd-cli` versions (cpd-cli must be >= 14.3.1)
- OpenShift connectivity and version
- Namespace existence (`cpd-instance`, `cpd-operators`)
- Current component versions
- GPU node presence (expected: none)
- StorageClass defaults (`managed-nfs-storage`)
- `ibm-entitlement-key` secrets
- Pod health baseline

---

### Step 1 — Synchronize CLI tools

```bash
./step-01-sync-cli.sh
```

Downloads and installs `cpd-cli >= 14.3.1` into `~/.local/bin` if not already present
or out of date. This cluster already has `14.3.1.3250` — this step will be a no-op.

---

### Step 2 — Source environment variables

```bash
source ./step-02-source-env.sh
```

> Must be **sourced** (not executed) — it exports `PROJECT_CPD_INST_OPERANDS`,
> `PROJECT_CPD_OPS`, `VERSION`, `PATCH_ID`, `STG_CLASS_BLOCK`, `STG_CLASS_FILE`, and
> `COMPONENTS_INSTALL_OPTIONS` into your current shell.

Key values for this cluster:

| Variable | Value |
|---|---|
| `VERSION` | `5.3.1` |
| `PATCH_ID` | `14` |
| `PROJECT_CPD_INST_OPERANDS` | `cpd-instance` |
| `PROJECT_CPD_OPS` | `cpd-operators` |
| `STG_CLASS_BLOCK` | `managed-nfs-storage` |
| `STG_CLASS_FILE` | `managed-nfs-storage` |

---

### Step 3 — Update OLM operators

```bash
./step-03-update-operators-olm.sh
```

Runs `cpd-cli manage apply-olm` (which redirects to `install-components`) for every
component in order:

1. IBM Scheduling Service
2. watsonx.data
3. IBM Knowledge Catalog / WKC
4. DataStage Enterprise Plus
5. Manta Data Lineage
6. IBM Common Services

Then restarts `ibm-lakehouse-controller-manager` to pick up the new operator version.

**Wait** until all operator pods in `cpd-operators` are `Running` before Step 5:

```bash
watch oc get pods -n cpd-operators
```

---

### Step 4 — Edit `install-options.yml`

**Edit [`step-04-install-options.yml`](./step-04-install-options.yml) before running Step 5.**

The critical block:

```yaml
non_olm:
  watsonxDataPremium:
    wxd_premium_enable_models_on: cpu   # ← CPU scheduling (no GPU needed)
    licenseType: premium                # ← CHANGE to match your purchased SKU
  ikcPremium:
    enableDataQuality: true
    enableKnowledgeGraph: true
    enableAISearch: false               # ← off: requires GPU/LLM
    enableTextToSql: false              # ← off: requires GPU/LLM
    enableModelsOn: 'cpu'
```

#### License type reference

| `licenseType` value | When to use |
|---|---|
| `premium` | IBM watsonx.data Premium Edition |
| `premium_non_prod` | Non-Production environment |
| `premium_reserved` | Reserved capacity |
| `premium_reserved_non_prod` | Reserved + Non-Production |
| `premium_dg` | + Data Gate for IBM Z |
| `premium_non_prod_dg` | + Data Gate, Non-Production |
| `premium_reserved_dg` | + Data Gate, Reserved |
| `premium_reserved_non_prod_dg` | + Data Gate, Reserved + Non-Production |

Then copy the file to the bastion:

```bash
scp ops/upgrade-premium/step-04-install-options.yml \
  ibmas-bastion:~/cpd-cli-workspace/work/install-options.yml
```

---

### Step 5b — Check / resume case-download ← **check this first**

Before running the install, verify the CASE bundles downloaded successfully:

```bash
./step-05b-check-case-download.sh
```

The case-download for these 4 components was started in a previous session and
`ibm-watsonx-dataintelligence 2.3.23` was still downloading. Check the log:

```bash
# On the bastion:
tail -20 ~/cpd-cli-workspace/logs/case-download-premium-20261002-134302.log
# Look for: [SUCCESS] ... The case-download command ran successfully.
```

If it's not done, re-run:

```bash
# On the bastion:
cpd-cli manage case-download \
  --release=5.3.1 \
  --components=watsonx_data_premium,ikc_premium,datastage_ent_plus,datalineage \
  2>&1 | tee ~/cpd-cli-workspace/logs/case-download-retry-$(date +%Y%m%d-%H%M%S).log
```

`case-download` is idempotent — already-cached bundles will be skipped.

---

### Step 5 — Run install-components (Premium upgrade)

```bash
# Always preview first:
DRY_RUN=true ./step-05-apply-cr-upgrade.sh

# Live run (requires typing 'yes-upgrade' at the confirmation prompt):
./step-05-apply-cr-upgrade.sh
```

Installs in order:
1. `cpd_platform` (Zen / Software Hub)
2. `watsonx_data_premium` (triggers Premium via `install-options.yml`, CPU-only)
3. `ikc_premium` (watsonx.data intelligence, no GPU/LLM)
4. `datastage_ent_plus` (DataStage Enterprise Plus)
5. `datalineage` (Manta Data Lineage)

**Estimated total duration:** 60–120 minutes.

Monitor progress:
```bash
watch oc get pods -n cpd-instance
oc get wxd -n cpd-instance -o wide
oc get wkc.wkc.cpd.ibm.com -n cpd-instance -o wide
```

**Alternatively**, use the bastion-native commands from `cpd_vars.sh` directly
(see [`step-07-bastion-commands.sh`](./step-07-bastion-commands.sh)).

---

### Step 6 — Verify

```bash
./step-06-verify.sh
```

Checks:
- watsonx.data CR is `Completed` and Premium pods are present
- No GPU resource requests on any pod (CPU-only confirmed)
- `wxd_premium_enable_models_on: cpu` in the CR spec
- WKC/IKC is `Completed`
- DataStage + pxruntime are `Completed`
- Manta is registered and healthy
- No `Pending`/`CrashLoopBackOff`/`Error` pods
- CPD console URL

---

## Rollback / Recovery

### Known failure modes from this cluster

| Symptom | Root cause | Fix |
|---|---|---|
| `ccs-cr` stuck at `31.2%`, rabbitmq `422 FieldValueForbidden` | Immutable StatefulSet field patch | `oc -n cpd-instance delete statefulset rabbitmq-ha --cascade=orphan` (zero downtime) |
| `wkc-cr` blocked with "Dependency CCS failed" | Cascades from CCS | Wait ~8 min for CCS to self-heal, then nudge: `oc patch wkc wkc-cr -n cpd-instance --type merge --patch '{"spec":{"dummyone":true}}'` |
| wxdAddon stuck with "unknown playbook failure" | Addon controller wedged | `oc delete pod -n cpd-operators -l control-plane=ibm-lakehouse-controller-manager` |
| Premium pods `Pending: Insufficient gpus` | GPU scheduling not bypassed | Verify `wxd_premium_enable_models_on: cpu` in `install-options.yml` AND was applied |
| Pods show `0/0` but `oc get wxd` shows `Shutdown` | shutdown=true still set | `oc get wxd lakehouse -n cpd-instance -o jsonpath='{.spec.shutdown}'` |

### Emergency shutdown (preserves data)

```bash
# Use the existing maintenance script — do NOT toggle spec.shutdown directly
bash scripts/cpd_maintenance.sh shutdown
```

---

## Bastion command reference

For ready-to-paste commands that match the bastion `cpd_vars.sh` `$CPD_INSTALL_*`
variables exactly, see [`step-07-bastion-commands.sh`](./step-07-bastion-commands.sh).

Quick summary of what `source cpd_vars.sh && eval "${CPD_INSTALL_*}"` does:

```bash
source ~/.config/ibm-software-hub/cpd_vars.sh

eval "${CPD_INSTALL_PLATFORM}"        # cpd_platform
eval "${CPD_INSTALL_WXD_PREMIUM}"     # watsonx_data_premium
eval "${CPD_INSTALL_IKC_PREMIUM}"     # ikc_premium
eval "${CPD_INSTALL_DATASTAGE_PLUS}"  # datastage_ent_plus
eval "${CPD_INSTALL_DATALINEAGE}"     # datalineage
eval "${CPD_STATUS_PREMIUM}"          # get-cr-status for all 4 premium components
```

---

## File Reference

```
ops/upgrade-premium/
├── README.md                        ← this file
├── step-00-preflight.sh             ← read-only health check (run first, always safe)
├── step-01-sync-cli.sh              ← install/upgrade cpd-cli >= 14.3.1
├── step-02-source-env.sh            ← source this — sets VERSION=5.3.1, NFS storage
├── step-03-update-operators-olm.sh  ← update OLM operators for all components
├── step-04-install-options.yml      ← ⚠️ EDIT licenseType before step-05
├── step-05-apply-cr-upgrade.sh      ← run install-components (Premium upgrade)
├── step-05b-check-case-download.sh  ← ⚠️ MUST run before step-05: verify CASE bundles
├── step-06-verify.sh                ← post-upgrade health check
└── step-07-bastion-commands.sh      ← ready-to-paste bastion commands (eval $CPD_INSTALL_*)
```

---

## References

- [Installing watsonx.data Premium (IBM Docs)](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=premium-installing)
- [Upgrading from version 5.3 (IBM Docs)](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=u-upgrading-from-version-53-48)
- [CPD 5.3 Release Notes](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=overview-version-53-release-notes)
- [Known Issues and Limitations](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=overview-known-issues-limitations)
- [cpd-cli GitHub Releases](https://github.com/IBM/cpd-cli/releases)
