# Upgrade Path: DataStage Enterprise → DataStage Enterprise Plus

This guide covers the upgrade of DataStage from Enterprise to Enterprise Plus on the test cluster: what changes, the commands that were run and what was observed. It is for administrators who run DataStage next to [watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata) Intelligence. Read the [upgrade overview](../upgrade/README.md) first; the lineage step follows on [data lineage re-registration](../upgrade/datalineage-reregistration.md).

---

## What this upgrade does

Upgrades the existing **DataStage Enterprise** (`datastage_ent`) installation to
**DataStage Enterprise Plus** (`datastage_ent_plus`).

Enterprise Plus adds:
- **Data observability** (Databand integration)
- Larger batch/bulk ETL scale
- Advanced pipeline debugging

Realtime streaming, replication, and unstructured data integration are **not enabled**
because this cluster has no Confluent/[Kafka](https://kafka.apache.org/documentation/) and no replication license.

### Before / After

| Item | Before | After |
|---|---|---|
| Component name | `datastage_ent` | `datastage_ent_plus` |
| CR name | `datastage` | `datastage` (same CR, updated spec) |
| CASE bundle | `ibm-datastage` | `ibm-datastage-enterprise` (v11.1.12) |
| Data observability | Off | ✅ On (`enableDataObservability: true`) |
| Batch/Bulk ETL | On | ✅ On (`enableBatchBulkETL: true`) |
| Realtime streaming | N/A | ❌ Off (`enableRealtimeStreaming: false`) |
| Replication | N/A | ❌ Off (`enableReplication: false`) |

---

## Prerequisites

- DataStage Enterprise in `Completed` state before starting
- `ibm-datastage-enterprise` CASE bundle present

```bash
oc get datastages.ds.cpd.ibm.com -n cpd-instance \
  -o custom-columns='NAME:.metadata.name,STATUS:.status.dsStatus'

podman exec olm-utils-play-v4 ls \
  /tmp/work/offline/5.3.1/.ibm-pak/data/cases/ibm-datastage-enterprise/
# Must show version directories (e.g. 11.1.12)
```

---

## `install-options.yml` — required block

The DataStage Enterprise Plus configuration lives under `custom_spec:`, not `non_olm:`:

```yaml
custom_spec:
  watsonx_dataintegration:
    enableBatchBulkETL: true              # batch + bulk ETL (core DataStage)
    enableDataObservability: true         # Databand data observability
    enableRealtimeStreaming: false         # requires Confluent/Kafka — not available
    enableUnstructuredDataIntegration: false
    enableReplication: false              # requires replication license
```

---

## The install command (from `cpd_vars.sh`)

```bash
# $CPD_INSTALL_DATASTAGE_PLUS expands to:
cpd-cli manage apply-cr \
  --license_acceptance=true \
  --components=datastage_ent_plus \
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

> Note: `--param-file` is **not** needed for `datastage_ent_plus` — the
> `custom_spec.watsonx_dataintegration` block is only consulted for the
> `watsonx_dataintegration` component. DataStage reads its own CR directly.

---

## Execution record (2026-10-05)

| Step | Time | Result |
|---|---|---|
| Pre-check: `datastage` CR | 08:33 | `Completed` |
| `eval "${CPD_INSTALL_DATASTAGE_PLUS}"` | TBD | ⏳ Queued after `ikc_premium` |

---

## Verification

```bash
oc get datastages.ds.cpd.ibm.com -n cpd-instance \
  -o custom-columns='NAME:.metadata.name,STATUS:.status.dsStatus,VER:.status.versions.reconciled'

oc get pxruntimes.ds.cpd.ibm.com -n cpd-instance \
  -o custom-columns='NAME:.metadata.name,STATUS:.status.dsStatus'

# Databand (data observability) pods:
oc get pods -n cpd-instance | grep -i databand | grep Running
```

---

## Known failure modes

| Symptom | Cause | Fix |
|---|---|---|
| `datastage` stuck `InProgress` | PX Runtime upgrade taking time | Wait — PX Runtime reconciles separately and slowly on NFS |
| Databand pods `Pending` | NFS PVC slow to bind | Wait 5–10 min; check `oc get pvc -n cpd-instance \| grep databand` |
| Enterprise Plus features not visible | Old CSV still active | `oc get csv -n cpd-operators \| grep datastage` — ensure `11.1.12` |

Product documentation: [Red Hat OpenShift](https://docs.redhat.com/en/documentation/openshift_container_platform).
