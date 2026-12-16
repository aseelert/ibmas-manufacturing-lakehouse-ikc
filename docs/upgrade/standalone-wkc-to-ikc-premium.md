# Upgrade Path: WKC (standalone) → IKC Premium

This guide covers the upgrade of a standalone Watson Knowledge Catalog to [IBM Knowledge Catalog](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog) Premium on the test cluster: what changes, the commands that were run and what was observed. It is for administrators of the governance stack. Read the [upgrade overview](../upgrade/README.md) first; the next guide is [DataStage Enterprise to Enterprise Plus](../upgrade/datastage-ent-to-ent-plus.md).

---

## What this upgrade does

Promotes a running **IBM Knowledge Catalog (WKC)** standalone installation to
**IKC Premium** (`ikc_premium` — also called *[watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata) intelligence*).

IKC Premium is **not a separate product** — it is an upgraded edition of WKC that
integrates with the watsonx.data Premium metadata repository and adds:
- Data quality scoring (CPU-based, no LLM required)
- Knowledge graph (Neo4j-backed, CPU-based)
- Extended business glossary with term assignment automation

All GPU-dependent features (generative AI search, Text-to-SQL, semantic embedding)
are **explicitly disabled** because this cluster has no GPU nodes.

### Before / After

| Item | Before | After |
|---|---|---|
| Component name | `wkc` | `ikc_premium` |
| CR kind / name | `WKC` / `wkc-cr` | `IKCPremium` / `ikc-premium-cr` |
| Governance endpoint | Standalone WKC | Unified under Premium metadata repository |
| Data quality | Not enabled | ✅ Enabled (CPU) |
| Knowledge graph | Not enabled | ✅ Enabled (Neo4j, CPU) |
| AI search | N/A | ❌ Disabled (`enableAISearch: false`) |
| Text-to-SQL | N/A | ❌ Disabled (`enableTextToSql: false`) |
| Semantic embedding | N/A | ❌ Disabled (`enableSemanticEmbedding: false`) |
| CASE bundle | `ibm-wkc` | `ibm-knowledge-catalog` (v5.3.23) |

---

## Prerequisites

- `watsonx_data_premium` must be installed first (IKC Premium depends on it)
- Existing `wkc-cr` in `Completed` state before starting
- `ibm-knowledge-catalog` CASE bundle present in olm-utils container

```bash
# Verify pre-conditions:
oc get wkc.wkc.cpd.ibm.com -n cpd-instance \
  -o custom-columns='NAME:.metadata.name,STATUS:.status.wkcStatus'

podman exec olm-utils-play-v4 ls \
  /tmp/work/offline/5.3.1/.ibm-pak/data/cases/ibm-knowledge-catalog/
# Must show: 5.3.23
```

---

## `install-options.yml` — required block

```yaml
non_olm:
  ikcPremium:
    # Data governance features (CPU-only, no GPU)
    enableDataQuality: true         # ← data quality scoring, DQ rules
    enableKnowledgeGraph: true      # ← Neo4j-backed knowledge graph

    # GPU / LLM features — ALL OFF (no GPU nodes)
    enableAISearch: false           # requires local LLM / GPU
    enableSemanticAutomation: false # requires local LLM / GPU
    enableSemanticEnrichment: false # requires local LLM / GPU
    enableSemanticEmbedding: false  # requires GPU inference pod
    enableTextToSql: false          # requires local LLM / GPU
    enableGenerativeAICapabilities: false

    # Model scheduling — CPU (matches watsonxDataPremium setting)
    enableModelsOn: 'cpu'

    # Other features
    useFDB: false                   # FoundationDB not required for standard IKC
    enableDataProduct: false        # Data Product Hub (separate component)
    customModelTextToSQL: granite-3-3-8b-instruct  # kept for reference, not used
```

---

## The install command (from `cpd_vars.sh`)

```bash
# $CPD_INSTALL_IKC_PREMIUM expands to:
cpd-cli manage apply-cr \
  --license_acceptance=true \
  --components=ikc_premium \
  --release=5.3.1 \
  --patch_id=14 \
  --cpd_operator_ns=cpd-operators \
  --cpd_instance_ns=cpd-instance \
  --block_storage_class=managed-nfs-storage \
  --file_storage_class=managed-nfs-storage \
  --image_pull_prefix=icr.io \
  --image_pull_secret=ibm-entitlement-key \
  --param-file=~/cpd-cli-workspace/work/install-options.yml \
  --from_oci=true
```

---

## Dependency chain

IKC Premium has a large dependency set — these must all be available before or
during the install (resolved automatically by `install-components`):

```text
ikc_premium
 ├─ opencontent_opensearch
 ├─ ccs
 ├─ wkc                   ← existing standalone WKC is migrated
 ├─ analyticsengine
 ├─ opencontent_fdb
 ├─ ibm_neo4j             ← new: knowledge graph backend
 ├─ datastage_ent         ← existing DataStage
 ├─ datarefinery
 ├─ watsonx_ai_ifm
 ├─ ibm_redis_cp
 └─ ikc_standard          ← base IKC layer (installed as a sub-dependency)
```

---

## Execution record (2026-10-05)

| Step | Time | Result |
|---|---|---|
| Pre-check: `wkc-cr` status | 08:33 | `InProgress` (normal reconcile cycle, last 3 runs OK) |
| `eval "${CPD_INSTALL_IKC_PREMIUM}"` (via upgrade runner) | TBD | ⏳ Queued after `watsonx_data_premium` |

---

## Verification

```bash
# New IKC Premium CR:
oc get ikcpremium -n cpd-instance 2>/dev/null || \
  oc get wkc.wkc.cpd.ibm.com -n cpd-instance \
    -o custom-columns='NAME:.metadata.name,STATUS:.status.wkcStatus,VER:.status.versions.reconciled'

# Knowledge graph pod (Neo4j):
oc get pods -n cpd-instance | grep -i neo4j

# Data quality pods:
oc get pods -n cpd-instance | grep -i dq

# IKC API smoke test — should return HTTP 200:
CPD_URL=$(oc get route cpd -n cpd-instance -o jsonpath='https://{.spec.host}')
TOKEN=$(oc whoami -t)
curl -sk "${CPD_URL}/v3/glossary_terms?limit=1" \
  -H "Authorization: Bearer ${TOKEN}" | python3 -c "import sys,json; print(json.load(sys.stdin).get('count','error'))"
```

---

## Known failure modes

| Symptom | Cause | Fix |
|---|---|---|
| `ccs-cr` stuck at 31.2%, rabbitmq `422 FieldValueForbidden` | Immutable StatefulSet field | `oc -n cpd-instance delete statefulset rabbitmq-ha --cascade=orphan` (zero downtime) |
| `wkc-cr` blocked "Dependency CCS failed" | CCS reconcile issue | Wait ~8 min (self-heals). Nudge: `oc patch wkc wkc-cr -n cpd-instance --type merge --patch '{"spec":{"dummyone":true}}'` |
| IKC Premium not showing new features | Old `wkc-cr` not migrated | Check: `oc get wkc.wkc.cpd.ibm.com -n cpd-instance -o yaml \| grep -i premium` |
| Neo4j pods Pending | PVC provisioning slow (NFS) | Wait 5–10 min; NFS dynamic provisioner can be slow on first volume |

Product documentation: [Red Hat OpenShift](https://docs.redhat.com/en/documentation/openshift_container_platform).
