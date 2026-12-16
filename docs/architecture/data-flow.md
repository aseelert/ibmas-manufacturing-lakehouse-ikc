# Data Flow Architecture

Step 2 of 9: Bring it in. Files on your laptop are not a lakehouse yet. In this step you follow them on their way: they are converted, uploaded to object storage and loaded into [Apache Iceberg](https://iceberg.apache.org/docs/latest/) tables on [IBM watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata), and from there they flow through bronze, silver and gold layers to dashboards and the catalog. You will see which `bin/demo` command does each part and what it touches. You do not need to know these products in advance; each box is explained when it appears.

The settings used on this page live in `.env`; the complete file is in the [Full .env example](../configure.md#full-env-example).

## End-to-End Pipeline Flow

--8<-- "docs/snippets/pipeline-flow.html"

## Data Flow Phases

### Phase 1: Environment and data preparation
1. **Source CSV/Excel files** → `data/input/`
2. **Environment** → `bin/demo setup` logs in with `oc` (private `.state/kubeconfig`), builds the
   connection JSONs from the cluster API, writes `certs/` and `.env`, installs `cpdctl`
3. **Conversion** → setup converts the sources to clean CSVs
4. **Staging** → `01-dbt/seeds/raw_*.csv`

### Phase 2: Upload & Ingestion
5. **Upload** → `bin/demo upload` pushes to [MinIO](https://min.io/docs/minio/linux/index.html) (unchanged files are skipped, tracked in `.state/`)
6. **Ingestion** → `bin/demo ingest --wait` creates Iceberg tables via [cpdctl](https://github.com/IBM/cpdctl) (matching tables are skipped)

### Phase 3: Transformation (dbt, or the Spark alternative)
7. **Bronze** → copy the raw data as it is, add three audit columns
8. **Silver** → Clean, enrich, apply business logic
9. **Gold** → Aggregate into business-ready marts
10. **Lineage** → after a successful run, [OpenLineage](https://openlineage.io/docs/) events go to [Manta](https://www.ibm.com/docs/en/manta-data-lineage), then [Marquez](https://marquezproject.ai/docs/quickstart) (each only
    when configured and up)

### Phase 4: Governance and consumption
11. **Governance** → `bin/demo governance` imports and publishes the [IKC](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog) glossary
12. **Catalogue** → `bin/demo catalog` creates connection, project, metadata import and enrichment;
    terms and data classes land on the columns
13. **Reporting** → `bin/demo reporting-db` deploys a [PostgreSQL](https://www.postgresql.org/docs/18/) next to CPD and registers it
14. **BI and catalog tools** (local, optional) → [Metabase](https://www.metabase.com/docs/latest/) queries the gold layer, [OpenMetadata](https://docs.open-metadata.org/)
    reads the [dbt](https://docs.getdbt.com/) artifacts, Marquez shows the events

`bin/demo run-all` runs phase 1 to 3 as the stages setup, upload, ingest and dbt. The stages governance, catalog and
reporting (phase 4) and the local services (`docker`) are off by default: add them with `--enable-governance` and
`--enable-docker`.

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

--8<-- "docs/snippets/stack-layers.html"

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
bin/demo run-all            # setup → upload → ingest → dbt (add --enable-governance for the rest)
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

Product documentation: [Apache Spark](https://spark.apache.org/docs/latest/), [Red Hat OpenShift](https://docs.redhat.com/en/documentation/openshift_container_platform).

---

Back: [The data](../consume/source-data-profile.md) · Next: [Transform it](../transform/dbt.md)
