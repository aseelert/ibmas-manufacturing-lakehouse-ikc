# Lineage Architecture

This page shows how the three kinds of lineage fit together: execution lineage in [Marquez](https://marquezproject.ai/docs/quickstart), catalog lineage in [OpenMetadata](https://docs.open-metadata.org/) and business lineage in [IBM Knowledge Catalog](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog). It is for readers who ask which lineage tool answers which question. Read [OpenLineage and Marquez](../lineage/openlineage.md) first; the full event path is on [event flow](../lineage/event-flow.md).

## Three Dimensions of Lineage

| Dimension | What It Shows | Tool |
|-----------|---------------|------|
| **Execution Lineage** | Runtime job dependencies | Marquez (OpenLineage) |
| **Catalog Lineage** | Table/column relationships | OpenMetadata |
| **Business Lineage** | Impact analysis, governance | IBM Knowledge Catalog |

--8<-- "docs/snippets/lineage-landscape.html"

## When to Use Each

### Execution Lineage (Marquez)

**Question**: "What happened during this [dbt](https://docs.getdbt.com/) run?"

- Which jobs ran
- Runtime duration
- Success/failure status
- Input/output datasets per run

The same [OpenLineage](https://openlineage.io/docs/) events optionally also go to **IBM [Manta](https://www.ibm.com/docs/en/manta-data-lineage) Data
Lineage** — a separately licensed [watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata) Intelligence component, not
part of this repo's default Docker stack, included here purely as a
side-by-side comparison. See
[OpenLineage and Manta](../governance/lineage-options.md).

### Catalog Lineage (OpenMetadata)

**Question**: "What tables feed this dashboard?"

- Table → table dependencies
- Column-level lineage
- dbt model relationships
- BI dashboard sources

### Business Lineage (IKC)

**Question**: "If I change this column, what reports break?"

- Business term connections
- Data class assignments
- Impact analysis
- Governance policies

## Data Flow

--8<-- "docs/snippets/lineage-end-to-end.html"

## Lineage Capture Methods

### dbt → Marquez

dbt automatically emits OpenLineage events via `dbt-openlineage`:

```yaml
# profiles.yml
openlineage:
  host: http://localhost:5020
  namespace: dbt_lh
```

### Spark → Marquez

[Spark](https://spark.apache.org/docs/latest/) uses the OpenLineage listener:

```python
spark.conf.set("spark.extraListeners", 
    "io.openlineage.spark.agent.OpenLineageSparkListener")
```

### Marquez → OpenMetadata

OpenMetadata ingests Marquez lineage in Pass 2:

```yaml
# ingestion/dbt-ingest.yaml
lineageInformation:
  dbServiceNames:
    - lakehouse-watsonxdata-presto
```

### OpenMetadata → IKC

Currently manual via metadata enrichment. Future: automated sync.

## Querying Lineage

### Marquez API

```bash
# Get job lineage
curl http://localhost:5020/api/v1/namespaces/dbt_lh/jobs/bronze_sap_production_orders/lineage

# Get dataset lineage
curl http://localhost:5020/api/v1/lineage?nodeId=dataset:dbt_lh:iceberg_data.dbt_lh_03_silver.silver_sap_production_orders
```

### OpenMetadata API

```bash
# Get table lineage
curl http://localhost:8595/api/v1/tables/<table-id>/lineage \
  -H "Authorization: Bearer <token>"
```

## Lineage Events

### OpenLineage Event Structure

```json
{
  "eventType": "COMPLETE",
  "eventTime": "2026-09-03T10:30:00Z",
  "job": {
    "namespace": "dbt_lh",
    "name": "silver_sap_production_orders"
  },
  "inputs": [
    {
      "namespace": "presto://<presto-host>:443",
      "name": "iceberg_data.dbt_lh_02_bronze.bronze_sap_production_orders",
      "facets": {
        "schema": {
          "fields": [
            {"name": "order_id", "type": "VARCHAR"},
            {"name": "material_number", "type": "VARCHAR"}
          ]
        }
      }
    }
  ],
  "outputs": [
    {
      "namespace": "presto://<presto-host>:443",
      "name": "iceberg_data.dbt_lh_03_silver.silver_sap_production_orders"
    }
  ]
}
```

The job namespace (`dbt_lh`) and the dataset namespace (`presto://host:port`, the same for
Marquez and Manta) are two different fields —
see [OpenLineage and Manta](../governance/lineage-options.md) for a real
captured event and why that distinction is what makes lineage resolve to real
assets at all.

## Troubleshooting

### No Lineage in Marquez

1. Check `OPENLINEAGE_URL` is set
2. Verify Marquez is running
3. Run dbt with verbose logging

### No Lineage in OpenMetadata

1. Verify dbt docs generated
2. Re-run om-ingest
3. Check ingestion logs

### Column Lineage Missing

Column-level lineage requires:
- SQL parsing in dbt
- Explicit column facets in OpenLineage

Not all transformations emit column lineage.
