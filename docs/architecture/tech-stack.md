# Technology Stack

Complete technology reference for the Medallion Lakehouse IKC project.

## Core Technologies

=== "Data Storage"

    ### Apache Iceberg
    **Version**: Latest  
    **Purpose**: Table format for analytics workloads
    
    - ACID transactions
    - Schema evolution
    - Time travel queries
    - Hidden partitioning
    - PARQUET file format
    
    **Configuration**:
    ```yaml
    # dbt_project.yml
    models:
      +properties:
        format: "'PARQUET'"
    ```

    ### MinIO
    **Purpose**: S3-compatible object storage
    
    - Stores Iceberg data files
    - Hosts CSV staging area
    - Spark application code repository
    
    **Endpoint**: the route to service `ibm-lh-lakehouse-minio-svc` that `bin/demo setup` discovers (`WXD_OBJECT_STORE_ENDPOINT`, https); without a route, `http://127.0.0.1:19000` through an automatic `oc port-forward`

=== "Query Engine"

    ### Presto
    **Engine**: `WXD_PRESTO_ENGINE_ID` in `.env` (drifts on re-provision)  
    **Memory**: 4 GB coordinator + workers
    
    **Capabilities**:
    - Distributed SQL queries
    - Iceberg table connector
    - ANSI SQL compliance
    - Multiple catalog support
    
    **Scaling**: watsonx.data console → Infrastructure → Engines → the engine named
    by `WXD_PRESTO_ENGINE_ID` → Resize, or the lakehouse MCP tool `scale_presto_engine`.

=== "Transformation"

    ### dbt (Data Build Tool)
    **Version**: dbt-core 1.12 (`requirements.txt`: `>=1.12,<2.0`)  
    **Adapter**: dbt-watsonx-presto 0.1.2 (a fork of dbt-presto over the `prestodb` client)
    
    **Features**:
    - SQL-based transformations
    - Medallion architecture (bronze/silver/gold)
    - Data quality tests
    - Documentation generation
    - Lineage tracking
    
    **Project Structure**:
    ```
    01-dbt/
    ├── models/
    │   ├── bronze/    # Type-cast raw data
    │   ├── silver/    # Clean & enrich
    │   └── gold/      # Business metrics
    ├── tests/
    ├── macros/
    └── profiles/
    ```

=== "Ingestion"

    ### cpdctl
    **Version**: 1.8.233  
    **Purpose**: Native watsonx.data CLI
    
    **Why Not `dbt seed`?**
    
    !!! warning "Memory Constraints"
        Presto has 4 GB memory limit. `dbt seed` sends INSERT statements that OOM on large CSVs.
        cpdctl uses Spark ingestion engine - same path as watsonx.data console.
    
    **Workflow**:
    ```bash
    bin/demo upload         # CSVs → MinIO
    bin/demo ingest --wait  # MinIO → Iceberg via Spark
    ```

## Infrastructure

### IBM Cloud Pak for Data (CPD)
**Cluster**: `cpd-cpd-instance.apps.cluster.example.com`

| Component | Purpose |
|-----------|---------|
| OpenShift | Container orchestration; reached only through `.state/kubeconfig` |
| Software Hub / CPD | Platform: auth, API keys, projects, jobs |
| watsonx.data | Data lakehouse platform: Presto and Spark engines, `iceberg_data` catalog |
| watsonx.data Intelligence (IKC) | Governance, metadata import and enrichment |
| Manta | Lineage service (scanner-service for OpenLineage ingest, graph component) |
| MinIO | Object storage |
| reporting PostgreSQL | Optional, in namespace `cpd-postgres` (`bin/demo reporting-db`) |

### Spark

Two uses, both through the watsonx.data Spark engine: raw ingestion (cpdctl submits one Spark
job per table) and the optional medallion job (`bin/demo spark submit --submit`, a dry run
otherwise). The Spark job emits lineage to Manta when `OPENLINEAGE_MANTA_URL` is set, else to
`OPENLINEAGE_SPARK_URL` (the in-cluster Marquez, a different instance from dbt's).

**Engine type**: use a **Java** Spark engine (`type: spark`, Spark 4.0 works). The native **Gluten**
engine (`type: gluten`) is not usable on this cluster: its `libgluten.so` needs AVX2/BMI2/FMA and the
workers are Xeon E7-8880 v2 CPUs (x86-64-v2), so it crashes with SIGILL. See
[Known issues](../operations/known-issues.md#the-gluten-native-spark-engine-crashes-on-these-workers-use-a-java-engine).

### Lineage backends

dbt sends OpenLineage events to **Manta** (`OPENLINEAGE_MANTA_URL`) and then **Marquez**
(`OPENLINEAGE_URL`), each only when configured and reachable. **OpenMetadata** reads dbt's
`manifest.json` and `catalog.json` instead (`bin/demo om-ingest`). See
[lineage options](../governance/lineage-options.md).

### OpenShift Resources

```bash
# Check Presto engine status
oc get wxdengine -A

# View pods
oc get pods -n cpd-instance

# Check storage
oc get pvc -n cpd-instance
```

## Data Catalog & Governance

=== "OpenMetadata"

    **Version**: 1.3.4  
    **Port**: 8595 (Docker)
    
    **Capabilities**:
    - Auto-discovery from dbt
    - Data profiling
    - PII detection
    - Lineage visualization
    - Collaboration (comments, descriptions)
    
    **Ingestion Passes**:
    1. Service registration (Presto)
    2. dbt auto-ingest (manifest.json)
    3. BI lineage (Metabase)
    4. Profiler + PII

=== "IBM Knowledge Catalog"

    **Purpose**: Enterprise governance
    
    **Artifacts**:
    - Categories
    - Business terms
    - Data classes
    - Classifications
    - Rules
    
    **Import Order** (critical):
    ```
    01_categories.csv
    03_classifications.csv
    02_business_terms.csv
    04_data_classes.csv
    06_rules.csv
    ```

=== "Marquez"

    **Port**: 3002 (Docker)  
    **Purpose**: OpenLineage backend
    
    - Tracks job executions
    - Dataset lineage
    - Run history
    - Job dependencies

## Business Intelligence

### Metabase
**Version**: Latest  
**Port**: 3003 (Docker)

**Features**:
- Visual query builder
- Dashboards
- Automated reports
- SQL editor
- Presto JDBC connection

**Connection**:
```yaml
Driver: Presto JDBC
Host: $WXD_HOST
Port: $WXD_PORT
Catalog: iceberg_data
Schema: dbt_lh_04_gold
User: ibmlhapikey_cpadmin
Password: $WXD_API_KEY
```

## Workstation prerequisites

Everything runs from one workstation (macOS or Linux) through `bin/demo`. The cluster needs nothing
installed on it; the workstation needs these tools:

| Tool | Needed for | Notes |
|---|---|---|
| **Python 3.10+** | `.venv`: dbt, the provisioning scripts, the MCP servers | 3.11 recommended; macOS `/usr/bin/python3` is 3.9 and too old. `.venv-intelligence` needs exactly 3.12 |
| **`oc`** (OpenShift CLI) | cluster login with the `.env` credentials (private `.state/kubeconfig`), route and secret discovery, MinIO port-forward, Marquez and reporting PostgreSQL deploys, reset | Used only against the private kubeconfig, never your own context |
| **cpdctl** | raw ingestion: `bin/demo ingest` submits one Spark ingestion job per table through `cpdctl wx-data ingestion create` | `bin/demo setup` downloads it into `bin/cpdctl` after a pinned SHA-256 check (nothing in `/usr/local/bin`); a cpdctl already on the `PATH` is reused. Without it there is no raw layer |
| **Docker / OrbStack / podman** | local Marquez, Metabase, OpenMetadata (`docker` stage) and the Kafka add-on (broker, Connect, Schema Registry) | The daemon must run and `compose` must be available. The default `dbt` run-all chain does not need it |
| **curl**, **openssl**, **keytool** (JDK) | health probes and the cpdctl download; `keytool` + `openssl` build the Kafka Connect truststore | `keytool` only for the Kafka add-on (`brew install openjdk`) |
| **Git** | the repository | |

`bin/demo preflight` reports what is missing for each stage, and `bin/demo setup` starts with a one-second
input check. Details and the Linux bastion variant: [Installation](../getting-started/installation.md).

## Development Tools

=== "Python"

    **Version**: 3.11  
    **Virtual Environment**: `.venv/`
    
    **Key Packages**:
    ```
    dbt-watsonx-presto==0.1.2
    pandas>=2.0.0
    openpyxl>=3.1.0
    boto3>=1.28.0
    requests>=2.31.0
    ```

=== "Git"

    **Repository**: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
    
    **Branches**:
    - `main` - Production code
    - `gh-pages` - MkDocs deployment

=== "Docker Compose"

    **Services**:
    ```yaml
    services:
      marquez:
        image: marquezproject/marquez:latest
        ports: ["3002:3000", "5020:5000"]
      
      metabase:
        image: metabase/metabase:latest
        ports: ["3003:3000"]
      
      openmetadata:
        image: openmetadata/server:1.3.4
        ports: ["8595:8585"]
    ```

## Architecture Diagram

```mermaid
flowchart TB
    subgraph "Data Sources"
        CSV[CSV Files]
        XLSX[Excel Files]
    end
    
    subgraph "Ingestion Layer"
        CPDCTL[cpdctl CLI]
        SPARK[Spark Engine]
    end
    
    subgraph "Storage Layer"
        MINIO[MinIO S3]
        ICEBERG[Iceberg Tables]
    end
    
    subgraph "Transformation Layer"
        DBT[dbt Core]
        PRESTO[Presto Engine]
    end
    
    subgraph "Presentation Layer"
        BRONZE[(Bronze Schema)]
        SILVER[(Silver Schema)]
        GOLD[(Gold Schema)]
    end
    
    subgraph "Consumption Layer"
        MB[Metabase BI]
        OM[OpenMetadata]
        MQ[Marquez]
    end
    
    CSV --> CPDCTL
    XLSX --> CPDCTL
    CPDCTL --> SPARK
    SPARK --> MINIO
    MINIO --> ICEBERG
    ICEBERG --> DBT
    DBT --> PRESTO
    PRESTO --> BRONZE
    BRONZE --> SILVER
    SILVER --> GOLD
    GOLD --> MB
    GOLD --> OM
    DBT -.lineage.-> MQ
    
    classDef storage fill:#e1f5ff
    classDef compute fill:#fff4e6
    classDef data fill:#f0f0f0
    classDef consume fill:#e6ffe6
    
    class MINIO,ICEBERG storage
    class CPDCTL,SPARK,DBT,PRESTO compute
    class BRONZE,SILVER,GOLD data
    class MB,OM,MQ consume
```

## Version Matrix

| Component | Version | Compatibility |
|-----------|---------|---------------|
| Python | 3.10+ (3.11 pinned in `.python-version`; the IKC MCP venv needs 3.12) | Tested |
| dbt-core | 1.12.x | Tested |
| dbt-watsonx-presto | 0.1.2 | Tested |
| openlineage-dbt | 1.54 | Tested (resolves the `watsonx_presto` profile type itself) |
| cpdctl | 1.8.233 | Tested |
| Presto | 0.284 | Compatible |
| Iceberg | 1.4.x | Compatible |
| OpenMetadata | 1.3.4 | Tested |
| Metabase | Latest | Compatible |
| Marquez | Latest | Compatible |

## Performance Characteristics

### Presto Limits
- **Memory**: 4 GB coordinator
- **Max query**: ~5 minutes before timeout
- **Concurrent queries**: 10-20 (depends on size)

!!! tip "Optimization Tips"
    - Filter early with WHERE clauses
    - Use `--threads 1` for dbt on limited resources
    - Partition large tables by date
    - Use PARQUET format (better compression)

### Iceberg Benefits
- **Schema evolution**: Add columns without rewrite
- **Time travel**: Query historical data
- **Hidden partitioning**: Automatic optimization
- **ACID**: Concurrent reads/writes safe

## Security

### Authentication Flow

```mermaid
sequenceDiagram
    participant User
    participant Script
    participant OC as OpenShift
    participant CPD
    participant Presto
    
    User->>Script: bin/demo setup
    Script->>OC: oc login (.state/kubeconfig, pinned CA)
    OC-->>Script: Session token
    Script->>CPD: Keep the API key if it works, else request one
    CPD-->>Script: WXD_API_KEY
    Script->>CPD: Request bearer token
    CPD-->>Script: WXD_SPARK_BEARER_TOKEN
    User->>Script: bin/demo dbt run
    Script->>Presto: Query (with API key)
    Presto-->>Script: Results
```

### Credential Storage

!!! danger "Never Commit Secrets"
    - Store in `.env` (gitignored, mode 0600; `bin/demo` fixes the mode)
    - The API key does not expire; rotate only when it is rejected (`bin/demo rotate`), because
      a new key breaks every other holder
    - Logs under `logs/` are mode 0600 and secrets are masked by value and by key
    - Never commit `.env` to git; never hardcode in scripts

## Monitoring

### Health Checks

```bash
# oc only through the .env login bin/demo keeps in .state/kubeconfig — never your own context
set -a; . ./.env; set +a; export KUBECONFIG="$PWD/.state/kubeconfig"
# Presto engine (CR lakehouse-<engine> for $WXD_PRESTO_ENGINE_ID)
oc get wxdengine -n "$WXD_OPENSHIFT_NAMESPACE"

# Pod health
oc get pods -n cpd-instance -l component=presto

# Storage usage
oc get pvc -n cpd-instance
```

### Logs

```bash
# Presto coordinator
oc logs -n "$WXD_OPENSHIFT_NAMESPACE" -l component=coordinator --tail=100

# Spark driver (during ingestion)
oc logs -n cpd-instance -l component=spark-driver --tail=100

# dbt
tail -f 01-dbt/logs/dbt.log
```

## Next Steps

- [Data Flow →](data-flow.md) - See how components connect
- [Data Model →](data-model.md) - Understand table relationships
- [Commands Reference →](../reference/commands.md) - Learn bin/demo commands
