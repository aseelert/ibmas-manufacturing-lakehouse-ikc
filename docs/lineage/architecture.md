# Lineage Architecture

Complete lineage landscape for the Medallion Lakehouse.

## Three Dimensions of Lineage

| Dimension | What It Shows | Tool |
|-----------|---------------|------|
| **Execution Lineage** | Runtime job dependencies | Marquez (OpenLineage) |
| **Catalog Lineage** | Table/column relationships | OpenMetadata |
| **Business Lineage** | Impact analysis, governance | IBM Knowledge Catalog |

```mermaid
flowchart TB
    subgraph Execution["Execution Lineage"]
        M["Marquez"]
        OL["OpenLineage Events"]
    end

    subgraph Catalog["Catalog Lineage"]
        OM["OpenMetadata"]
    end

    subgraph Business["Business Lineage"]
        IKC["IBM Knowledge<br/>Catalog"]
    end

    DBT["dbt"] -->|"events"| OL
    SP["Spark"] -->|"events"| OL
    OL --> M
    M --> OM
    OM --> IKC
```

## When to Use Each

### Execution Lineage (Marquez)

**Question**: "What happened during this dbt run?"

- Which jobs ran
- Runtime duration
- Success/failure status
- Input/output datasets per run

The same OpenLineage events optionally also go to **IBM Manta Data
Lineage** — a separately licensed watsonx.data Intelligence component, not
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

```mermaid
flowchart LR
    subgraph Sources["Sources"]
        S1["SAP ERP"]
        S2["Babtec QMS"]
        S3["OPC-UA"]
    end

    subgraph Transform["Transform"]
        RAW["Raw"]
        B["Bronze"]
        S["Silver"]
        G["Gold"]
    end

    subgraph Consume["Consume"]
        MB["Metabase"]
        REP["Reports"]
    end

    subgraph Lineage["Lineage"]
        MQ["Marquez<br/>(execution)"]
        OM["OpenMetadata<br/>(catalog)"]
        IK["IKC<br/>(business)"]
    end

    S1 & S2 & S3 --> RAW
    RAW --> B --> S --> G
    G --> MB & REP

    B & S & G -.->|"OpenLineage"| MQ
    MQ -.->|"ingest"| OM
    OM -.->|"enrichment"| IK
```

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

Spark uses the OpenLineage listener:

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
