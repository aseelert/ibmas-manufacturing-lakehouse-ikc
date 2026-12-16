# Installation Guide

Complete setup guide for the Medallion Lakehouse IKC demo.

## Prerequisites

Before you begin, ensure you have:

- **Python 3.10+** (3.11 recommended, pinned in `.python-version`) — `bin/demo setup` builds
  `.venv` with the newest `python3.13` … `python3.10` it finds. macOS's `/usr/bin/python3` is 3.9
  and too old. Only the IKC MCP server's `.venv-intelligence` needs exactly 3.12.
- **oc CLI** - OpenShift command-line tool ([Download](https://mirror.openshift.com/pub/openshift-v4/clients/ocp/))
- **cpdctl** - the IBM Cloud Pak for Data CLI that loads the raw CSVs into Iceberg (`bin/demo ingest`
  submits one Spark ingestion job per table through it). You do not install it yourself: `bin/demo setup`
  downloads it into `bin/cpdctl` after a pinned SHA-256 check (nothing goes into `/usr/local/bin`), and a
  cpdctl already on the `PATH` is reused. It needs `curl` for the download.
- **Git** - Version control
- **Docker/OrbStack or podman** (optional) - For local Marquez, Metabase and OpenMetadata, and for the
  Kafka add-on (broker, Connect, Schema Registry).
  Only the `docker` stage, `bin/demo docker` and `bin/demo kafka` need it; the default `run-all` chain does not.
  The daemon must be running and `compose` available (`bin/demo status --require-runtime`).
- **curl** (health probes and the `cpdctl` download)
- **A cluster-admin login** for the OpenShift cluster that runs IBM Software Hub
  (`cpd-cpd-instance.apps.cluster.example.com`). No API key is needed up front:
  setup fetches one.

### Verify Prerequisites

```bash
# Check Python version
python3.11 --version || python3 --version
# Needs 3.10 or higher (bin/demo preflight reports the one setup will use)

# Check oc CLI
oc version
# Should show client and server versions

# Check Docker (optional)
docker --version
# Or: orbstack version

# cpdctl: nothing to check up front. bin/demo setup reuses one on the PATH, else downloads bin/cpdctl.
# Afterwards, whichever it chose:
cpdctl version || bin/cpdctl version
```

### Running from a Linux bastion (not macOS/OrbStack)

The reference setup targets macOS + OrbStack. A RHEL/Rocky bastion box needs a
few things done by hand that macOS already has:

**Python 3.10+.** RHEL/Rocky 9's stock `python3` is 3.9 — too old for
`dbt-core`. `bin/demo setup` now detects this and refuses with a clear error
instead of failing deep in pip's resolver; install a newer interpreter first:

```bash
sudo dnf install -y python3.11 python3.11-pip
rm -rf .venv          # if a 3.9 venv already exists
```

**Docker CE.** Not preinstalled. Rocky ships no `docker` package at all —
install from Docker's own repo, not the distro's `podman-docker` alias:

```bash
sudo dnf install -y dnf-plugins-core
sudo dnf config-manager --add-repo https://download.docker.com/linux/rhel/docker-ce.repo
sudo dnf install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
sudo systemctl enable --now docker
sudo usermod -aG docker "$(whoami)"   # then log in again — `newgrp` may not
                                       # refresh cleanly on every host
```

**Static `/etc/hosts` routes, if the bastion has no real DNS for the
cluster.** Some bastions resolve the cluster's `*.apps.<domain>` routes via
hand-maintained `/etc/hosts` entries rather than DNS (check for existing
`apps.<your-cluster-domain>` lines). If so, `bin/demo upload` needs the MinIO
route added the same way — it's easy to miss because nothing else in the
default flow touches MinIO directly:

```bash
# the MinIO route host is discovered by `bin/demo setup` (route whose service is
# ibm-lh-lakehouse-minio-svc) and written to WXD_OBJECT_STORE_ENDPOINT in .env
echo "<ingress-ip>  <minio-route-host from WXD_OBJECT_STORE_ENDPOINT>" | sudo tee -a /etc/hosts
```

Use the same ingress IP already pinned for the other `apps.<domain>` entries
in that file.

## Step 1: Clone the Repository

```bash
git clone https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc.git
cd ibmas-manufacturing-lakehouse-ikc
```

## Step 2: Configure Environment

### Create .env File

```bash
cp .env.example .env && chmod 600 .env
```

(No `.env` at all and a terminal? `bin/demo setup` runs a wizard that asks for the
same values instead.)

### Edit .env — Set the Required Values

Assuming **nothing** is already configured on your machine — no `oc` session, no
kubeconfig context, no connection JSON — setup needs **three variables** (and `oc`), plus one optional.
This is the same list as `bin/demo help first-run` and `.env.example`.

```bash
# 1. Full OpenShift API server URL — the server address, not a context name
WXD_OPENSHIFT_API=https://api.your-cluster.example.com:6443

# 2. An OpenShift account with cluster-admin
WXD_OC_USER=kubeadmin

# 3. Its password — no default, no way to discover it   (or WXD_OC_TOKEN instead of 2 + 3)
WXD_OC_PASSWORD=<your-kubeadmin-password>

# 4. Optional: the CPD admin password — else read from the platform-auth-idp-credentials secret
# WXD_CPD_PASSWORD=
```

`.env` should be mode 0600 (`chmod 600 .env`); `bin/demo` fixes it and says so when it is
readable by others. No `.env` and no terminal: setup stops at step 0 with the `cp .env.example`
hint.

A value left as the `.env.example` placeholder counts as unset: setup's input check
(step 0, about a second, before anything is installed) lists every missing input with
its fix, and `bin/demo preflight` reports the same.

### What setup discovers from those

1. **oc login** into the private `.state/kubeconfig` — never `~/.kube/config` or your
   current context. The OpenShift API/OAuth CA comes from `WXD_OPENSHIFT_CA`, or it is
   pinned on first contact in `.state/ocp-ca.<api-host>.pem` (the SHA-256 fingerprints are
   printed); a changed certificate is refused until you delete that file.
2. **CPD host** from the `cpd` route, **CPD password** from the platform secret.
3. **`watsonx_data/instance_details.json` and `spark_details.json`**, built from the
   cluster API by `scripts/setup/build_presto_json.py` (with a short-lived bearer token
   from the CPD password — no API key is minted for this). They are rebuilt on every
   setup, so a re-provisioned engine is picked up.
4. The CA bundle `certs/watsonxdata-ca.pem`, engine ids, MinIO keys, and the
   **API key + bearer token** (an existing working key is kept).

Setup exits **4** when it wrote `.env` but could not obtain a working API key.

!!! note "Fallback without `oc`: export the JSON from the UI"
    Only when `oc` is not available: export the Presto connection JSON from
    `watsonx.data UI → Configurations → Engine and service connection details`
    (or `Infrastructure → Engines → Presto → ⋮ → Connection info`) into
    `watsonx_data/instance_details.json`, set `WXD_CPD_PASSWORD`, and run
    `bin/demo setup --no-oc`. Use **Export JSON** rather than copying the text:
    the certificate chain inside is longer than the visible box.

    ![watsonx.data Configurations: export the Presto and Spark connection JSON](../assets/wxd-connection-info.png)

Both JSON files are git-ignored: they embed the CA certificate chain and identify
the instance.

### Where each value comes from

| Needed | Variable / file | How to obtain it |
|---|---|---|
| OpenShift API URL | `WXD_OPENSHIFT_API` | OCP console → **(?)** → **About**, or `oc whoami --show-server` |
| OpenShift username | `WXD_OC_USER` | `kubeadmin`, or any cluster-admin account |
| OpenShift password | `WXD_OC_PASSWORD` | From whoever provisioned the cluster — bcrypt-hashed in OCP, unreadable |
| CPD password | `WXD_CPD_PASSWORD` | optional — setup reads `platform-auth-idp-credentials` |
| Connection JSONs | `watsonx_data/*.json` | built by setup; UI export only without `oc` |

Cluster-admin is genuinely needed: setup reads the MinIO credentials and the
CPD password out of cluster secrets, and the `reporting` stage of `run-all`
creates a namespace.

### Optional overrides

Everything below already has a working default:

| Variable | Default | Change it when |
|---|---|---|
| `WXD_CPD_USERNAME` | `cpadmin` | Your CPD instance uses a different admin account |
| `WXD_OC_TOKEN` | *(unset)* | You prefer a token to a password for `oc login` |
| `WXD_OPENSHIFT_CA` | *(pinned on first contact)* | You want to supply the OpenShift API/OAuth CA yourself |
| `WXD_SCHEMA` | `dbt_lh` | You want a unique namespace in a shared catalog |
| `WXD_GOLD_MATERIALIZED` | `view` | You want persistent gold tables |
| `OPENLINEAGE_URL` | `http://localhost:5020` | Marquez runs somewhere else |

## Step 3: Run Setup

The setup command does everything:

```bash
bin/demo setup
```

### What It Does

```
[demo] setup inputs: Python, .env, oc, Presto JSON          OK   (step 0, ~1 s)
[demo] Step 1/6  venv            .venv on Python >= 3.10 (an older one is rebuilt)
[demo] Step 2/6  pip install     skipped while requirements.txt is unchanged
[demo] Step 3/6  cpdctl          bin/cpdctl, SHA-256 checked (nothing in /usr/local/bin);
                                 a cpdctl already on the PATH is reused
[demo] Step 4/6  excel conversion
[demo] Step 5/6  csv conversion  → 01-dbt/seeds/raw_*.csv
[demo] Step 6/6  bootstrap .env  oc login (.state/kubeconfig) → CPD host + password →
                                 watsonx_data/*.json → certs/ → engines, MinIO → API key + token
[demo] ✓  Setup complete.
```

### Troubleshooting Setup

**Problem**: "setup cannot start — N input(s) missing" —
The list names each missing input and its fix (Python, `.env` keys, `oc`). Nothing was
installed yet; fix them and re-run.

**Problem**: the oc login fails —
Check VPN and `WXD_OPENSHIFT_API` / `WXD_OC_PASSWORD` in `.env` (every `oc` call times out
after 10 s with a hint naming both). Do not `oc login` by hand — setup never reads your own kubeconfig. If it says the OpenShift CA *changed*,
compare the printed fingerprint, then delete `.state/ocp-ca.<host>.pem`.

**Problem**: `cpdctl` download fails or the checksum does not match —
Setup prints the reason and continues with a warning; `bin/demo ingest` needs cpdctl.
IBM publishes no linux/arm64 build. An old `/usr/local/bin/cpdctl` symlink into this
repo from earlier versions can be deleted.

**Problem**: Excel conversion fails - missing openpyxl —
`bin/demo setup --reinstall` re-runs pip.

## Step 4: Validate Installation

### Test Presto Connection

```bash
bin/demo dbt debug
```

**Expected output:**
```
Configuration:
  profiles.yml file [OK found and valid]
  dbt_project.yml file [OK found and valid]

Required dependencies:
  - git [OK found]

Connection:
  adapter: watsonx_presto
  schema: dbt_lh
  Connection test: OK connection ok

All checks passed!
```

### Verify Environment Variables

```bash
# Check key variables are set
grep "^WXD_" .env | head -10
```

Should show populated values for:
- `WXD_HOST`
- `WXD_PORT`
- `WXD_USER`
- `WXD_API_KEY`
- `WXD_CATALOG`
- `WXD_SCHEMA`

## Step 5: Optional - Start Local Services

For Metabase BI and OpenMetadata catalog:

```bash
bin/demo docker up
```

**Services started** (every port bound to 127.0.0.1, so not reachable from the LAN):
- Marquez (lineage) - http://localhost:3002
- Metabase (BI) - http://localhost:3003
- OpenMetadata (catalog) - http://localhost:8595

Logins:
- **Metabase**: `admin@admin.com`. A new stack gets a random password, written to `.env` as
  `MB_SETUP_PASSWORD`; `bin/demo docker up --show-credentials` prints it, with all other logins. A Metabase created by an older version keeps `admin12345`.
- **OpenMetadata**: admin@open-metadata.org / admin

## Next Steps

Now that installation is complete:

1. **[First Pipeline Run →](first-pipeline.md)** - `bin/demo run-all`, reading `bin/demo status`,
   re-running, reset and the troubleshooting table
2. **[Quick Reference →](quick-reference.md)** - Common commands cheat sheet
3. **[Data Ingestion Guide →](../pipeline.md)** - Deep dive into CSV/Excel ingestion

## Common Post-Install Tasks

### Refresh Credentials (if expired)

```bash
# Refresh just the bearer token (fast; never mints a new API key)
bin/demo token

# Re-discover everything from the cluster (keeps a working API key)
bin/demo env

# The key itself was rejected: mint a new one and repair Metabase/OpenMetadata
bin/demo rotate
bin/demo catalog --refresh-credentials   # the CPD connection holds a copy
```

### Input data

| File | Seed table | Description |
|---|---|---|
| `data/input/csv/Babtec - generated.csv` | `raw_babtec_complaints` | Quality complaints (Babtec) |
| `data/input/csv/SAPHeader - generated.csv` | `raw_sap_production_orders` | SAP production order headers |
| `data/input/csv/SAPVorgangZuFauf - generated.csv` | `raw_sap_operations` | SAP operations per order |
| `data/input/excel/20260526_ComponentState - generated.xlsx` | `raw_component_state` | Component/machine state log |

New Excel files: drop them in `data/input/excel/` and run `bin/demo excel` (or `bin/demo setup`).

### Re-convert Data After Changes

```bash
# Convert Excel files only
bin/demo excel

# Re-run full setup (safe - won't wipe data)
bin/demo setup
```

### Update Python Dependencies

```bash
bin/demo setup --reinstall --skip-cpdctl --skip-convert
```

## Uninstall / Clean Slate

To completely remove everything and start fresh:

```bash
# Preview what will be deleted
bin/demo reset --dry-run

# Actually reset (you type the word DELETE once)
bin/demo reset

# Reset without the typed DELETE (CI/automation; non-interactive input needs it)
bin/demo reset --yes

# Local files only — keep everything on the cluster AND the Docker volumes
bin/demo reset --keep-remote --keep-docker
```

!!! danger "Reset is destructive"
    `bin/demo reset` drops the dbt and Spark Iceberg schemas, the IKC governance subtree,
    the CPD catalog/project/connections/DSDs, the reporting PostgreSQL, the Docker volumes
    and the generated files. `--keep-wxd` (`--skip-wxd`) keeps **only** the dbt schemas — it
    is not a local-only reset. Your source data (`data/input/`) and the MinIO objects are
    preserved. See `bin/demo help reset`.

## Support

If you encounter issues:

1. Check the [Troubleshooting Guide](../operations/troubleshooting.md)
2. Review [FAQ](../operations/faq.md)
3. Check `.venv/` exists: `ls -la .venv/bin/python3`
4. Verify `.env` has `WXD_API_KEY` set
5. Raise an issue in the repository

## Installation Summary

```mermaid
flowchart TD
    A[Clone Repository] --> B[Create .env]
    B --> C["Set WXD_OPENSHIFT_API<br/>WXD_OC_USER<br/>WXD_OC_PASSWORD"]
    C --> C2[bin/demo preflight]
    C2 --> D[bin/demo setup]
    D --> E{All OK?}
    E -->|Yes| F[bin/demo dbt debug]
    E -->|No| G[Check Troubleshooting]
    F --> H[Ready to Run Pipeline]
    G --> D
```

---

**Next**: [First Pipeline Run →](first-pipeline.md)
