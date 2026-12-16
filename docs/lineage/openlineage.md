# OpenLineage and Marquez

Step 7 of 9: See the lineage. When a number on a dashboard looks wrong, the first question is where it came from. Lineage answers it: every [dbt](https://docs.getdbt.com/) and [Spark](https://spark.apache.org/docs/latest/) run reports which tables it read and which it wrote, using the open [OpenLineage](https://openlineage.io/docs/) format, and [Marquez](https://marquezproject.ai/docs/) draws the graph. This page shows how the events travel and what the graphs look like. You need a finished dbt run and the local services; the next step turns the gold tables into dashboards.

The settings used on this page live in `.env`; the complete file is in the [Full .env example](../configure.md#full-env-example).

## Overview

OpenLineage provides a standard for capturing runtime lineage events. dbt emits these events automatically during model execution, and [Marquez](https://marquezproject.ai/docs/quickstart) collects and visualizes them.

--8<-- "docs/snippets/openlineage-events.html"

## Configuration

### dbt OpenLineage

dbt uses the `openlineage-dbt` package (installed via requirements.txt):

```bash
# .env
OPENLINEAGE_URL=http://localhost:5020
OPENLINEAGE_NAMESPACE=dbt_lh
```

After every successful `bin/demo dbt run|build` the wrapper runs
`scripts/lineage/emit_openlineage.py` over the run artifacts. It sends the START and
COMPLETE/FAIL events of each model to **each backend that is configured and up, one after the
other: [Manta](https://www.ibm.com/docs/en/manta-data-lineage) first** (`OPENLINEAGE_MANTA_URL`, needs the Presto DSD `catalog` creates), **then
Marquez** (`OPENLINEAGE_URL`). Neither set means plain dbt, no lineage.

- One summary line: `lineage: manta=... marquez=...`; the outcome per backend is kept in
  `.state/lineage.json` (`bin/demo status` shows a failed one as an optional gap).
- Emitter exit: 0 ok · 1 artifacts or library missing · 2 a backend did not get the events ·
  3 Manta skipped because the DSD does not exist yet. Not delivered is a warning;
  `LINEAGE_STRICT=1` makes `dbt run|build` exit 1 for it.
- Without a TLS trust anchor (no CA bundle, no OS store) the Manta emitter does not send at
  all; only an explicit `WXD_SSL_VERIFY=false` allows unverified TLS.
- `run-all` handles the first-run order itself: it creates the DSD before dbt when Manta is
  configured, and re-sends the last events to Manta after the `catalog` stage.

### Spark OpenLineage

When `OPENLINEAGE_URL` is set, `bin/demo spark submit` auto-injects:

```python
spark.conf.set("spark.jars.packages", "io.openlineage:openlineage-spark_2.13:1.55.0")
spark.conf.set("spark.extraListeners", "io.openlineage.spark.agent.OpenLineageSparkListener")
spark.conf.set("spark.openlineage.transport.type", "http")
spark.conf.set("spark.openlineage.transport.url", OPENLINEAGE_URL)
spark.conf.set("spark.openlineage.namespace", "spark_lh")
```

## Marquez UI

Access at [localhost:3002](http://localhost:3002) after `bin/demo docker up`.

### Namespace View

Shows all jobs (dbt models) and datasets ([Iceberg](https://iceberg.apache.org/docs/latest/) tables):

| Tab | Shows |
|-----|-------|
| **Jobs** | dbt models, Spark jobs with run history |
| **Datasets** | Input/output tables with schema |
| **Events** | Raw OpenLineage JSON events |

### Job Details

Each job shows:
- Run history (success/failure timeline)
- Input datasets (upstream tables)
- Output datasets (downstream tables)
- Run duration and timing

### Dataset Lineage

Click a dataset to see:
- Full table schema
- Column-level lineage (if emitted)
- Upstream jobs that write to it
- Downstream jobs that read from it

## Event Structure

OpenLineage events follow a standard schema:

```json
{
  "eventType": "COMPLETE",
  "eventTime": "2026-09-03T10:30:00Z",
  "run": {
    "runId": "abc123"
  },
  "job": {
    "namespace": "dbt_lh",
    "name": "bronze_sap_production_orders"
  },
  "inputs": [
    {
      "namespace": "presto://<presto-host>:443",
      "name": "iceberg_data.dbt_lh_01_raw.raw_sap_production_orders"
    }
  ],
  "outputs": [
    {
      "namespace": "presto://<presto-host>:443",
      "name": "iceberg_data.dbt_lh_02_bronze.bronze_sap_production_orders"
    }
  ]
}
```

The **job** namespace is the plain `dbt_lh` string (`OPENLINEAGE_NAMESPACE`);
the **dataset** namespace (`inputs`/`outputs`) is `presto://<host>:<port>` — the same
for Marquez and Manta, emitted natively by `openlineage-dbt` for `presto` and
`watsonx_presto` profiles ([details](../governance/lineage-options.md#contributing-the-gap-upstream-openlineage-dbt-now-supports-presto-natively)) — not
the job namespace repeated. See
[OpenLineage and Manta](../governance/lineage-options.md#the-event-contract-how-a-dbt-run-actually-reaches-manta)
for a full real captured event and exactly which field drives what.

## Local vs OpenShift Marquez

| Mode | OPENLINEAGE_URL | Use Case |
|------|-----------------|----------|
| **Local** | `http://localhost:5020` | Development, dbt-only |
| **OpenShift** | `https://marquez-route.apps...` | Production, Spark workflows |

!!! warning "Spark Lineage"
    When Spark runs **inside** the [watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata) cluster, it cannot reach `localhost:5020`. Configure `OPENLINEAGE_URL` to the [OpenShift](https://docs.redhat.com/en/documentation/openshift_container_platform) Marquez route for Spark workflows.

## Verifying Lineage

### Check Events in Marquez

```bash
# List jobs
curl -s http://localhost:5020/api/v1/namespaces/dbt_lh/jobs | jq '.jobs[].name'

# Get job runs
curl -s http://localhost:5020/api/v1/namespaces/dbt_lh/jobs/bronze_sap_production_orders/runs | jq '.runs[].id'

# Get dataset
curl -s http://localhost:5020/api/v1/namespaces/dbt_lh/datasets | jq '.datasets[].name'
```

### Expected Lineage

After `bin/demo dbt run`:

| Job | Inputs | Outputs |
|-----|--------|---------|
| `bronze_sap_production_orders` | `raw_sap_production_orders` | `bronze_sap_production_orders` |
| `silver_sap_production_orders` | `bronze_sap_production_orders` | `silver_sap_production_orders` |
| `gold_production_quality_kpi` | `silver_sap_production_orders` | `gold_production_quality_kpi` |

## Troubleshooting

### No Events in Marquez

1. Check `OPENLINEAGE_URL` is set:
   ```bash
   grep OPENLINEAGE .env
   ```

2. Verify Marquez is running:
   ```bash
   curl http://localhost:5020/api/v1/namespaces
   ```

3. Check dbt emitted events (look for `openlineage` in logs):
   ```bash
   bin/demo dbt run --select bronze_sap_production_orders 2>&1 | grep -i lineage
   ```

### Duplicate Jobs

If jobs appear multiple times, check namespace consistency:
```bash
# All should be same namespace
curl http://localhost:5020/api/v1/namespaces | jq '.namespaces[].name'
```

### Spark Events Missing

For in-cluster Spark:
1. Use OpenShift Marquez route (not localhost)
2. Verify `OPENLINEAGE_SPARK_ENABLED` is not `false`
3. Check Spark driver logs for OpenLineage output

## Next Steps

- [OpenMetadata Integration](openmetadata.md) — Catalog lineage
- [Lineage Architecture](architecture.md) — Full lineage landscape

## What the graphs actually look like

### dbt path: local Marquez

Open the lineage graph of a gold table in Marquez (<http://localhost:3002>) and read left to right (no screenshot: the earlier ones carried a customer name). The leftmost datasets are the raw SAP and Babtec extracts,
still carrying their source column names (`AuftragsNummer`, `REK_VORGANG_NR`).
Each JOB node is one dbt model. By the right-hand side the columns are English,
typed and enriched — and the Bronze audit columns (`_ingested_at`,
`_source_file`, `_ingest_batch_id`) are visible travelling through the middle
layers, which is the lineage view of what
[Column Mapping](../architecture/column-mapping.md#the-metadata-columns)
describes.

### Spark path: OpenShift Marquez

The same shape, in a different Marquez. Note the schema names: it reads the
**same** `dbt_lh_01_raw` tables, then builds `spark_lh_02_bronze`,
`spark_lh_03_silver` and `spark_lh_04_gold` alongside the dbt ones. That is what
makes the two paths comparable — same input, independent implementations, and
Gold output that must match exactly.

Product documentation: [OpenMetadata](https://docs.open-metadata.org/).

---

Back: [Enrich the columns](../governance/enrichment.md) · Next: [Report on it](../consume/metabase.md)
