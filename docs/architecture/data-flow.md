# Data Flow Architecture

## End-to-End Pipeline Flow

```mermaid
flowchart TB
    %% Source Data
    subgraph sources["Source Data"]
        csv["data/input/csv/<br/>Semicolon-delimited CSVs<br/>• Babtec - generated.csv<br/>• SAPHeader - generated.csv<br/>• SAPVorgangZuFauf - generated.csv"]
        excel["data/input/excel/<br/>Excel Workbooks (.xlsx)<br/>• ComponentState - generated.xlsx"]
    end

    %% Setup Phase
    subgraph setup["Setup Phase (bin/demo setup)"]
        convert_excel["excel_to_csv.py<br/>Convert Excel → CSV<br/>• Auto-detect sheets<br/>• Normalize columns"]
        convert_csv["csv_to_seeds.py<br/>Convert semicolon → comma<br/>• Auto-detect delimiter<br/>• Strip multiline fields<br/>• Validate row counts"]
    end

    %% Staging
    seeds["01-dbt/seeds/<br/>Comma-delimited Seeds<br/>• raw_babtec_complaints.csv<br/>• raw_sap_production_orders.csv<br/>• raw_sap_operations.csv<br/>• raw_component_state.csv"]

    %% Upload Phase
    upload["Upload Phase<br/>(bin/demo upload)<br/>upload_assets.py<br/>Uploads to MinIO S3"]

    %% Object Storage
    minio["☁ MinIO Object Storage<br/>s3://iceberg-bucket/lakehouse_demo/raw/<br/>• Accessible from cluster<br/>• Persisted across runs"]

    %% Ingestion Phase
    ingest["Ingestion Phase<br/>(bin/demo ingest --wait)<br/>cpdctl + Spark Engine<br/>• Parallel ingestion<br/>• Schema inference<br/>• PARQUET format"]

    %% Raw Layer
    raw["Raw Layer (Iceberg)<br/>dbt_lh_01_raw schema<br/>• raw_babtec_complaints<br/>• raw_sap_production_orders<br/>• raw_sap_operations<br/>• raw_component_state"]

    %% dbt Transformation
    subgraph dbt["dbt Transformation (bin/demo dbt run)"]
        bronze["Bronze Layer<br/>dbt_lh_02_bronze<br/>• Type casting<br/>• Add _ingested_at<br/>• 1:1 with raw"]
        silver["Silver Layer<br/>dbt_lh_03_silver<br/>• Cleaning<br/>• Enrichment<br/>• Business logic"]
        gold["Gold Layer<br/>dbt_lh_04_gold<br/>• Aggregations<br/>• Business-ready marts<br/>• Views or tables"]
    end

    %% Consumers
    subgraph consume["Data Consumers"]
        metabase["Metabase BI<br/>localhost:3003<br/>• Dashboards<br/>• Ad-hoc queries"]
        om["OpenMetadata<br/>localhost:8595<br/>• Data catalog<br/>• Lineage<br/>• Profiling"]
        marquez["Marquez Lineage<br/>localhost:3002<br/>• Job tracking<br/>• Dataset lineage"]
    end

    %% Governance
    ikc["IBM Knowledge Catalog<br/>Governance Layer<br/>• Business terms<br/>• Data classes<br/>• Classifications<br/>• Metadata enrichment"]

    %% Flow
    csv --> convert_csv
    excel --> convert_excel
    convert_csv --> seeds
    convert_excel --> seeds
    seeds --> upload
    upload --> minio
    minio --> ingest
    ingest --> raw
    raw --> bronze
    bronze --> silver
    silver --> gold
    gold --> metabase
    gold --> om
    raw -.-> marquez
    bronze -.-> marquez
    silver -.-> marquez
    gold -.-> marquez
    gold --> ikc
    ikc -.Enriches.-> gold

    %% Styling
    classDef sourceStyle fill:#e1f5ff,stroke:#0066cc,stroke-width:2px
    classDef processStyle fill:#fff4e6,stroke:#ff9900,stroke-width:2px
    classDef storageStyle fill:#f0f0f0,stroke:#666,stroke-width:2px
    classDef icebergStyle fill:#e6f3ff,stroke:#0052cc,stroke-width:3px
    classDef consumeStyle fill:#e6ffe6,stroke:#00aa00,stroke-width:2px
    classDef govStyle fill:#ffe6f0,stroke:#cc0066,stroke-width:2px

    class csv,excel sourceStyle
    class convert_excel,convert_csv,upload,ingest processStyle
    class seeds,minio storageStyle
    class raw,bronze,silver,gold icebergStyle
    class metabase,om,marquez consumeStyle
    class ikc govStyle
```

## Data Flow Phases

### Phase 1: Environment and data preparation
1. **Source CSV/Excel files** → `data/input/`
2. **Environment** → `bin/demo setup` logs in with `oc` (private `.state/kubeconfig`), builds the
   connection JSONs from the cluster API, writes `certs/` and `.env`, installs `cpdctl`
3. **Conversion** → setup converts the sources to clean CSVs
4. **Staging** → `01-dbt/seeds/raw_*.csv`

### Phase 2: Upload & Ingestion
5. **Upload** → `bin/demo upload` pushes to MinIO (unchanged files are skipped, tracked in `.state/`)
6. **Ingestion** → `bin/demo ingest --wait` creates Iceberg tables via cpdctl (matching tables are skipped)

### Phase 3: Transformation (dbt, or the Spark alternative)
7. **Bronze** → Type-cast raw data, add audit columns
8. **Silver** → Clean, enrich, apply business logic
9. **Gold** → Aggregate into business-ready marts
10. **Lineage** → after a successful run, OpenLineage events go to Manta, then Marquez (each only
    when configured and up)

### Phase 4: Governance and consumption
11. **Governance** → `bin/demo governance` imports and publishes the IKC glossary
12. **Catalogue** → `bin/demo catalog` creates connection, project, metadata import and enrichment;
    terms and data classes land on the columns
13. **Reporting** → `bin/demo reporting-db` deploys a PostgreSQL next to CPD and registers it
14. **BI and catalog tools** (local, optional) → Metabase queries the gold layer, OpenMetadata
    reads the dbt artifacts, Marquez shows the events

`bin/demo run-all` runs phases 1 to 4 as the stages setup, upload, ingest, dbt, governance,
catalog, reporting; the local services are the optional `docker` stage.

## Platform layers

| Layer | What it is | Where this repo touches it |
|---|---|---|
| **OpenShift** | the cluster running everything | `oc` through `.state/kubeconfig` (setup, upload's port-forward, reporting deploy, reset checks) |
| **Cloud Pak for Data / Software Hub** | platform, auth, API key, projects, jobs | CPD host from the `cpd` route; token and API key; `catalog`, `governance`, `reporting-db` |
| **watsonx.data** | lakehouse: Presto and Spark engines, Iceberg catalog `iceberg_data`, MinIO | `/lakehouse/api/v3` for engine and instance discovery; Presto for dbt; cpdctl and Spark for ingestion |
| **watsonx.data Intelligence (IKC)** | glossary, data classes, metadata import and enrichment | `/v3` governance API and `/metadata_enrichment/v3`, never typed by hand |
| **Manta** (lineage service on CPD) | catalog-side lineage graph | OpenLineage ingest at `/gov_lineage/v2/lineage_events/openlineage` |
| **Presto** | SQL engine for dbt, Metabase and verification | host and engine id from `.env`; TLS through `certs/watsonxdata-ca.pem` |
| **Spark** | ingestion jobs (cpdctl) and the optional medallion job | `spark submit` is a dry run unless `--submit` |

TLS trust for every Python client is decided in one place (`scripts/lib/tls.py`): the repo CA
bundle, else the OS store; `WXD_SSL_VERIFY=false` is the only way to go unverified.

## Technology Stack

```mermaid
flowchart LR
    subgraph "Data Sources"
        A[CSV Files]
        B[Excel Files]
    end

    subgraph "Ingestion"
        C[cpdctl]
        D[Spark Engine]
    end

    subgraph "Storage"
        E[MinIO S3]
        F[Apache Iceberg]
    end

    subgraph "Transform"
        G[dbt]
        H[Presto SQL]
    end

    subgraph "Catalog"
        I[watsonx.data]
        J[Iceberg REST Catalog]
    end

    subgraph "Consume"
        K[Metabase]
        L[OpenMetadata]
        M[Marquez]
    end

    subgraph "Govern"
        N[IBM Knowledge Catalog]
    end

    A --> C
    B --> C
    C --> D
    D --> E
    E --> F
    F --> G
    G --> H
    H --> I
    I --> J
    F --> K
    F --> L
    G -.lineage.-> M
    I --> N

    classDef tech fill:#f9f,stroke:#333,stroke-width:2px
    class C,D,G,H,I,J,K,L,M,N tech
```

## Key Components

| Component | Purpose | Location |
|-----------|---------|----------|
| **cpdctl** | Native watsonx.data CLI for data ingestion | Downloaded by `bin/demo setup` |
| **MinIO** | S3-compatible object storage | In-cluster (OCP); upload opens an `oc port-forward` when the endpoint is local |
| **Iceberg** | Table format for analytics | `iceberg_data` catalog |
| **Presto** | Distributed SQL query engine | watsonx.data engine |
| **dbt** | SQL-based transformation framework | `01-dbt/` project |
| **Metabase** | Open-source BI tool | Docker, port 3003 |
| **OpenMetadata** | Data catalog & discovery | Docker, port 8595 |
| **Marquez** | OpenLineage lineage backend | Docker, port 3002 |
| **IKC** | IBM governance & cataloging | CPD platform |

## Command Summary

```bash
# Whole chain, resumable
bin/demo preflight          # read-only readiness
bin/demo run-all            # setup → upload → ingest → dbt → governance → catalog → reporting
bin/demo status             # what exists, gaps, fixing commands

# Or stage by stage
bin/demo setup              # venv, cpdctl, .env from the cluster
bin/demo upload             # → MinIO
bin/demo ingest --wait      # → Iceberg raw
bin/demo dbt run            # → bronze → silver → gold
bin/demo dbt test           # Validate

# Optional: Start local services
bin/demo docker up          # Metabase + OpenMetadata + Marquez (127.0.0.1 only)
```
