# OpenMetadata Integration

This page describes the [OpenMetadata](https://docs.open-metadata.org/) integration: how table metadata, the [dbt](https://docs.getdbt.com/) artifacts and the [Metabase](https://www.metabase.com/docs/latest/) dashboards are ingested in passes so that OpenMetadata shows a catalog with column-level lineage. It is for readers who run the optional local services. You need a finished dbt run and the Docker stack; see [Local services](../operations/local-services.md) and [lineage architecture](../lineage/architecture.md).

The settings used on this page live in `.env`; the complete file is in the [Full .env example](../configure.md#full-env-example).

## Overview

OpenMetadata provides a unified catalog view of all data assets, combining:
- Table/column metadata from Presto
- Lineage from dbt manifests
- BI lineage from Metabase dashboards
- Data profiling statistics

**Access**: [localhost:8595](http://localhost:8595)  
**Credentials**: admin@open-metadata.org / admin

## Architecture

--8<-- "docs/snippets/om-passes.html"

## Ingestion Passes

Run all passes with:

```bash
bin/demo om-ingest
```

### Pass 1: Service Registration

Creates the Presto database service and discovers tables.

**Duration**: ~30 seconds  
**Creates**: Database service, schemas, tables

### Pass 2: dbt Ingestion

Imports dbt models, tests, and lineage from `manifest.json` (dbt schemas only; [Spark](https://spark.apache.org/docs/latest/) and [Kafka](https://kafka.apache.org/documentation/) are covered by Pass 5).

**Duration**: ~60 seconds  
**Prerequisites**: `bin/demo dbt docs generate`  
**Creates**: Model lineage, test definitions

### Pass 3: BI Lineage

Traces Metabase dashboard → table dependencies.

**Duration**: ~30 seconds  
**Creates**: Dashboard → table lineage

### Pass 4: Profiler + PII

Samples tables and detects potential PII columns.

**Duration**: ~2-5 minutes  
**Creates**: Column statistics, PII tags

## Pass 5: seed every existing build path
`bin/demo om-ingest` fills the local OpenMetadata (http://localhost:8595) for every build path whose
schemas exist in Presto (`dbt_lh_*`, `spark_lh_*`, `kafka_lh_*`). Passes 1-4 are OpenMetadata's own
connectors; **Pass 5** is `scripts/lineage/seed_om_all.py` (+ `om_extras.py`) and `seed_om_glossary.py`.
Every step is idempotent and runs alone: `seed_om_all.py --only descriptions,lineage,columns,pipelines,profile,sample,quality,domains,metadata`.

| Feature | How | Notes |
|---|---|---|
| Descriptions | dbt `schema.yml` (models + sources) and `03-kafka/catalog_docs.yml` | dbt stays the source of truth |
| Table lineage | edges from the dbt manifest, same model names on every path | Kafka: topic -> bronze edge (no raw layer) |
| Column lineage | `columnsLineage` traced from the compiled dbt SQL with sqlglot against the real Presto columns | a wrong column name is accepted (200) and **silently dropped**, so names are validated first; bronze (German) -> silver (English) only comes from the SQL |
| Pipelines | service `lakehouse-pipelines` (type `CustomPipeline`; `Dbt` is rejected), one pipeline per path, attached to the edges | a `PUT /lineage` **replaces** the edge details; `edge()` carries columns and pipeline over |
| Profiles, samples | computed in Presto and PUT (`tableProfile`, `sampleData`) | the container profiler (Pass 4) is off by default |
| Data quality | not_null / unique / row count, `accepted_values` -> `columnValuesToBeInSet`, `relationships` + singular tests -> `tableCustomSQLQuery`; results POSTed (PUT is 405); dbt `where:` honoured | one logical suite per path; a Failed result opens an incident |
| Glossary | `seed_om_glossary.py`: 100 IKC terms, relations, 684 column assignments | IKC stays the source of truth |
| Metadata | classification `Vertraulichkeit` (the 4 IKC levels, via data class -> term), `Medallion` tags, certification per layer, owner team, data product + domain per path, custom properties | certification expires after ~30 days (set by the server) |

### Gotchas found the hard way
- Use the **admin** token (`OM_TOKEN_MODE=admin`) for glossary, data product and contract endpoints; the bot JWT gets 401 there.
- Each `get_om_token.py` call regenerates the bot JWT and invalidates the previous one: one token per run.
- Confirming a column tag (`Automated/Suggested` -> `Manual/Confirmed`) needs **remove, then add in a second patch**; a `replace` of `state` and a remove+add in one patch are both accepted and ignored.
- Data products are attached by **name**, not id. Custom properties are removed with a JSON patch on the type, not `DELETE`.
- `docker compose up` for the OpenMetadata services needs `.env` exported (`bin/demo docker up` does it): without `OM_FERNET_KEY` the server cannot store a connection secret.
- The Metabase dashboard service returns its password in cleartext through the API.
- Not available here: Expand metadata in [IKC](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog) needs a foundation model; alerts were not created (payload untested).

## Viewing Lineage

### Table Lineage

1. Navigate to **Data → Tables**
2. Select a table (e.g., `gold_production_quality_kpi`)
3. Click the **Lineage** tab

Shows upstream and downstream dependencies.

### Column Lineage

1. In the Lineage tab, click **Columns**
2. View column-level dependencies

### dbt Model Lineage

1. Navigate to **Data → dbt**
2. Select a model
3. View the transformation lineage

## Data Discovery

### Search

Use the search bar to find:
- Tables by name or description
- Columns by name
- Tags and classifications

### Explore

Browse by:
- **Database Service**: [watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata) (Presto)
- **Schema**: dbt_lh_01_raw, bronze, silver, gold
- **Tags**: Quality, Production, etc.

## Data Profiling

After Pass 4, tables show:

| Metric | Description |
|--------|-------------|
| Row Count | Total rows |
| Column Count | Number of columns |
| Null % | Percentage of null values |
| Distinct Count | Unique values per column |
| Sample Values | Example data |

## Troubleshooting

### Service Not Found

```bash
# Re-run Pass 1
bin/demo om-ingest
```

### Lineage Missing

1. Verify dbt docs generated:
   ```bash
   ls 01-dbt/target/manifest.json
   ```
2. Re-run Pass 2

### Connection Errors

```bash
# Refresh credentials
bin/demo rotate

# Then re-run ingestion
bin/demo om-ingest
```

## API Access

OpenMetadata provides a REST API:

```bash
# Get access token
curl -X POST http://localhost:8595/api/v1/users/login \
  -H "Content-Type: application/json" \
  -d '{"email":"admin@open-metadata.org","password":"YWRtaW4="}'

# List tables
curl http://localhost:8595/api/v1/tables \
  -H "Authorization: Bearer <token>"
```

## Next Steps

- [Lineage Architecture](architecture.md) — Full lineage landscape
- [IKC Integration](../governance/ikc.md) — Business governance
