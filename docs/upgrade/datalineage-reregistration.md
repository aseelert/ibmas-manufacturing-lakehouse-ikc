# Upgrade Path: Manta Data Lineage → Premium endpoint

This guide covers the re-registration of [Manta](https://www.ibm.com/docs/en/manta-data-lineage) Data Lineage on the Premium endpoint after the upgrade: what the step changes, the commands that were run and the result that was observed. It is for administrators who upgraded [watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata) Intelligence. Read the [upgrade overview](../upgrade/README.md) first; the next guide is [DataStage Enterprise to Enterprise Plus](../upgrade/datastage-ent-to-ent-plus.md).

---

## What this upgrade does

Re-registers **Manta Data Lineage** (`datalineage`) against the new
**[IKC](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog) Premium** metadata endpoint. Manta itself does not change version —
it is re-provisioned to point at the Premium governance repository instead
of the standalone WKC endpoint.

### Before / After

| Item | Before | After |
|---|---|---|
| Component name | `datalineage` | `datalineage` (same) |
| CR kind | `DataLineage` | `DataLineage` (same) |
| Governance endpoint | Standalone WKC | IKC Premium |
| CASE bundle | `ibm-datalineage` (5.3.21) | `ibm-datalineage` (5.3.23) |

---

## Prerequisites

- `ikc_premium` must be installed and in `Completed` state before this step
- `ibm-datalineage` CASE bundle present (both `5.3.21` and `5.3.23` are cached)

```bash
oc get wkc.wkc.cpd.ibm.com -n cpd-instance \
  -o custom-columns='NAME:.metadata.name,STATUS:.status.wkcStatus'
# Must be Completed before running datalineage

podman exec olm-utils-play-v4 ls \
  /tmp/work/offline/5.3.1/.ibm-pak/data/cases/ibm-datalineage/
# Shows: 5.3.21  5.3.23
```

---

## The install command (from `cpd_vars.sh`)

```bash
# $CPD_INSTALL_DATALINEAGE expands to:
cpd-cli manage apply-cr \
  --license_acceptance=true \
  --components=datalineage \
  --release=5.3.1 \
  --patch_id=14 \
  --cpd_operator_ns=cpd-operators \
  --cpd_instance_ns=cpd-instance \
  --block_storage_class=managed-nfs-storage \
  --file_storage_class=managed-nfs-storage \
  --image_pull_prefix=icr.io \
  --image_pull_secret=ibm-entitlement-key \
  --from_oci=true
```

> No `--param-file` needed — Manta reads its configuration from the IKC Premium CR
> automatically once IKC Premium is installed.

---

## Dependency chain

```text
datalineage
 ├─ opencontent_opensearch
 ├─ ccs
 ├─ wkc                   ← must be present (migrated to IKC Premium)
 ├─ analyticsengine
 ├─ opencontent_fdb
 ├─ ibm_neo4j
 └─ datastage_ent         ← lineage scanners depend on DataStage connectivity
```

---

## Execution record (2026-10-05)

| Step | Time | Result |
|---|---|---|
| `eval "${CPD_INSTALL_DATALINEAGE}"` | TBD | ⏳ Queued (final step) |

---

## Verification

```bash
# Check DataLineage CR:
oc get datalineage -n cpd-instance 2>/dev/null || \
  oc get manta -n cpd-instance 2>/dev/null || \
  oc get mantaflow -n cpd-instance 2>/dev/null

# Manta-specific pods:
oc get pods -n cpd-instance | grep -iE 'manta|datalineage|lineage' | grep Running

# Lineage API smoke test:
CPD_URL=$(oc get route cpd -n cpd-instance -o jsonpath='https://{.spec.host}')
TOKEN=$(oc whoami -t)
curl -sk "${CPD_URL}/v2/data_lineage/assets?limit=1" \
  -H "Authorization: Bearer ${TOKEN}" | python3 -c "import sys,json; print('lineage API ok:', json.load(sys.stdin).get('total_count', 'error'))"
```

---

## Known failure modes

| Symptom | Cause | Fix |
|---|---|---|
| Manta CR `NotFound` after install | Different CR name | Try: `oc get all -n cpd-instance \| grep -i manta` to find correct kind |
| Lineage not ingesting from DataStage | Endpoint not re-registered | Trigger re-scan from CPD UI: Governance → Lineage → Data Sources |
| Manta pods `Pending` | NFS PVC slow | `oc get pvc -n cpd-instance \| grep manta` — wait for Bound |

Product documentation: [Red Hat OpenShift](https://docs.redhat.com/en/documentation/openshift_container_platform).
