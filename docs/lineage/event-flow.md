# Lineage Flow — Marquez & OpenMetadata

> How every dbt model run becomes a lineage event, how it flows directly into
> Marquez, and how OpenMetadata gets its catalog + column-level lineage via dbt artifacts.

---

## The Two Lineage Paths

```mermaid
flowchart TD
    subgraph DBT["dbt run (watsonx_presto adapter)"]
        M1["bronze_babtec_complaints.sql"]
        M2["silver_babtec_complaints.sql"]
        M3["gold_complaint_analysis.sql"]
        M4["... all 11 models"]
    end

    subgraph OL["dbt-ol — OpenLineage emitter\n(scripts/lineage/emit_openlineage.py)"]
        OLE["watsonx_presto recognised natively\n(runtime patch on older libraries)\nBuilds RunEvent per model\nnamespace: dbt_lh"]
    end

    subgraph LIVE["Live Path — every dbt run"]
        MQ["Marquez API  :5020\nOpenLineage collector\nPersists jobs + datasets + runs"]
        MQW["Marquez Web  :3002\nLineage graph browser"]
    end

    subgraph BATCH["Batch Path — run after dbt docs generate"]
        OMI["run-ingestion.sh\nPass 1+1b: table discovery + column seed\nPass 2: BI lineage\nPass 3: profiler + PII\nPass 4: dbt artifact lineage"]
        OMS["OpenMetadata  :8595\nColumn-level lineage\nModel descriptions + tags"]
    end

    DBT --> OL
    OL -->|POST /api/v1/lineage\ndirect to Marquez :5020| MQ
    MQ --> MQW
    OMI --> OMS
```

!!! note "Why OpenMetadata is batch-only"
    OpenMetadata has no live OpenLineage HTTP endpoint. It ingests via Airflow
    DAGs that pull from sources. The live path goes directly to Marquez (and to Manta
    when configured); OM gets a consistent snapshot from `bin/demo om-ingest` (it runs
    `run-ingestion.sh`) after `bin/demo dbt docs generate`.

!!! info "A third, optional live path: IBM Manta Data Lineage"
    The same events can also go to IBM Manta Data Lineage on this CPD cluster
    — a separately licensed component, not part of this diagram's default
    scope. See [OpenLineage and Manta](../governance/lineage-options.md) for
    that path's own flow, facet support, and how it compares to Marquez.

---

## Live Path: dbt → Marquez

### How dbt emits OpenLineage events

`openlineage-dbt` recognises the `watsonx_presto` adapter natively from the builds that
contain OpenLineage [#4978](https://github.com/OpenLineage/OpenLineage/pull/4978)
(merged and released in 1.54.0 — [details](../governance/lineage-options.md#contributing-the-gap-upstream-openlineage-dbt-now-supports-presto-natively)). On older libraries
[`scripts/lineage/emit_openlineage.py`](https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc/blob/main/scripts/lineage/emit_openlineage.py)
patches it at runtime and skips the patch automatically when it is not needed:

```python
# Native: the library resolves type "watsonx_presto" itself -> patch skipped
# Fallback patch: add WATSONX_PRESTO to the Adapter enum
# Namespace either way: presto://presto653-cpd.apps.cluster.org:443
```

For each model that ran, it emits two events:

| Event | When | Payload |
|---|---|---|
| `START` | Before model SQL executes | job name, input datasets, run ID |
| `COMPLETE` | After model finishes | output dataset, row count facet, schema facet |

### What a single lineage event looks like

```json
{
  "eventType": "COMPLETE",
  "job": {
    "namespace": "dbt_lh",
    "name": "dbt-run-lakehouse_demo.iceberg_data.dbt_lh_03_silver.silver_babtec_complaints"
  },
  "inputs": [
    {
      "namespace": "presto://presto653-cpd.apps.cluster.org:443",
      "name": "iceberg_data.dbt_lh_02_bronze.bronze_babtec_complaints"
    }
  ],
  "outputs": [
    {
      "namespace": "presto://presto653-cpd.apps.cluster.org:443",
      "name": "iceberg_data.dbt_lh_03_silver.silver_babtec_complaints",
      "facets": {
        "rowCount": { "rowCount": 2329 },
        "schema": { "fields": [...] }
      }
    }
  ]
}
```

---

## Marquez — What It Stores

### Namespace and jobs

All lineage lands in namespace **`dbt_lh`** (set via `OPENLINEAGE_NAMESPACE`).

After a full `dbt run` the Marquez **DataOps** dashboard shows the complete event history:

![Marquez DataOps dashboard in dark theme. Header shows 198 EVENTS badge. Top-right stats: DATASETS 16, SOURCES 2, JOBS 26. The main chart shows a large spike of lineage events. Jobs section below lists: dbt-run-lakehouse_demo (COMPLETED, created Sep 01 2026 11:28am, last run 10ms), dbt-run-lakehouse_demo.iceberg_data.dbt_lh_03_silver.lakehouse_demo.silv... (COMPLETED, created Sep 01 2026 02:01pm), dbt-run-...dbt_lh_02_bronze.lakehouse_demo.bron... (COMPLETED ×2). All show namespace lakehouse_demo, type BATCH.](../assets/marquez-dataops.png)

/// caption
**Marquez DataOps** — namespace `dbt_lh` after one complete `dbt run`.
**198 events** · **16 datasets** · **2 sources** · **26 jobs** — all `COMPLETED`.
The event spike corresponds to the 12 model runs emitting START + COMPLETE events each (= 24 events)
plus the project-level job wrapper.
///

!!! info "Reading the Marquez DataOps numbers"
    | Counter | Value | What it means |
    |---|---|---|
    | **Events** | 198 | Total OpenLineage `RunEvent` objects stored across all runs |
    | **Datasets** | 16 | Distinct Iceberg table URIs seen as inputs/outputs (`raw` + `bronze` + `silver` + `gold`) |
    | **Sources** | 2 | Distinct source namespaces (`lakehouse_demo` + the dataset namespace — `presto://presto653-...` now; runs before native support show `trino://`, as in the screenshot) |
    | **Jobs** | 26 | Distinct dbt model jobs tracked (12 models + project-level wrappers + prior runs) |

Marquez creates one **Job** per dbt model run:

```
dbt-run-lakehouse_demo                           ← the dbt project wrapper job
dbt-run-lakehouse_demo.iceberg_data.dbt_lh_02_bronze.bronze_babtec_complaints
dbt-run-lakehouse_demo.iceberg_data.dbt_lh_03_silver.silver_babtec_complaints
dbt-run-lakehouse_demo.iceberg_data.dbt_lh_04_gold.gold_complaint_analysis
... (one per model × bronze + silver + gold layers)
```

### Dataset lineage graph

For each job, Marquez tracks:

```mermaid
flowchart LR
    DS_RAW["Dataset\niceberg_data.dbt_lh_01_raw\n.raw_babtec_complaints"]
    DS_B["Dataset\niceberg_data.dbt_lh_02_bronze\n.bronze_babtec_complaints"]
    DS_S["Dataset\niceberg_data.dbt_lh_03_silver\n.silver_babtec_complaints"]
    DS_G["Dataset\niceberg_data.dbt_lh_04_gold\n.gold_complaint_analysis"]
    DS_O["Dataset\niceberg_data.dbt_lh_03_silver\n.silver_sap_production_orders"]

    J1["Job: bronze_babtec_complaints"]
    J2["Job: silver_babtec_complaints"]
    J3["Job: gold_complaint_analysis"]

    DS_RAW -->|input| J1
    J1 -->|output| DS_B
    DS_B -->|input| J2
    J2 -->|output| DS_S
    DS_S -->|input| J3
    DS_O -->|input| J3
    J3 -->|output| DS_G
```

### Exploring in Marquez Web

Open <http://localhost:3002> after a dbt run:

1. Select namespace **`dbt_lh`** from the dropdown.
2. Click **Jobs** → see all 26 dbt model jobs with run history.
3. Click any job → **Runs** tab shows `COMPLETED` / `FAILED` per run.
4. Click **Lineage** tab → interactive graph showing upstream/downstream datasets.
5. Click any dataset → **Schema** tab shows the column list captured from the schema facet.

!!! tip "The DataOps view"
    The **DataOps** tab (top navigation) shows aggregate statistics:
    172 events · 16 datasets · 2 sources · 26 jobs — exactly matching one full
    `dbt run` of the Medallion pipeline.

---

## Batch Path: dbt Artifacts → OpenMetadata

### Prerequisites

```bash
# 1. Run dbt to build the models
bin/demo dbt run

# 2. Generate dbt artifacts (manifest.json, catalog.json, run_results.json)
bin/demo dbt docs generate

# 3. Run ingestion
bash docker/openmetadata/ingestion/run-ingestion.sh
```

### Ingestion passes

```mermaid
sequenceDiagram
    participant SH as run-ingestion.sh
    participant TOKEN as get_om_token.py
    participant OM as OpenMetadata :8595
    participant PRESTO as watsonx.data Presto
    participant MB as Metabase :3003

    SH->>TOKEN: python3 get_om_token.py
    TOKEN->>OM: POST /api/v1/users/login (admin, base64 pw)
    OM-->>TOKEN: admin JWT
    TOKEN-->>SH: JWT printed to stdout

    note over SH: PASS 1 — Service Register (optional / non-fatal)
    SH->>PRESTO: metadata ingest -c metadata-ingestion.yaml
    PRESTO-->>OM: register "lakehouse-watsonxdata-presto" DatabaseService\n(SHOW COLUMNS will 502 — expected; service entry created)

    note over SH: PASS 2 — dbt Auto-Ingest ← CANONICAL
    SH->>OM: metadata ingest -c dbt-ingestion.yaml\n(source.type: dbt)
    OM->>OM: read catalog.json → create Database + Schema + Table entities\nread manifest.json → attach descriptions + tags + lineage

    note over SH: PASS 3 — BI Lineage (non-fatal, skipped if Metabase unreachable)
    SH->>MB: metadata ingest -c metabase-ingestion.yaml
    MB-->>OM: dashboard entities + SQL→table lineage

    note over SH: PASS 4 — Profiler + Sample Data + PII (non-fatal)
    SH->>PRESTO: metadata profile -c profiler-ingestion.yaml
    PRESTO-->>OM: column stats, 50 sample rows, PII tags
```

!!! info "Why Pass 2 is canonical"
    The `source.type: dbt` connector reads `catalog.json` to build all table and column
    entities — it does **not** need a live Presto `SHOW COLUMNS` crawl.  This is the
    [official Auto Ingest dbt Core](https://docs.open-metadata.org/v2.0.x/connectors/database/dbt/auto-ingest-dbt-core)
    approach: one workflow run handles service registration, table discovery, column
    population, descriptions, tags, and Bronze→Silver→Gold lineage simultaneously.

### What OpenMetadata stores after ingestion

After `run-ingestion.sh` completes, OpenMetadata has:

**Table entities + columns** (from Pass 2 — dbt connector reading `catalog.json`):

- `lakehouse-watsonxdata-presto.iceberg_data.dbt_lh_02_bronze.bronze_babtec_complaints`
- `lakehouse-watsonxdata-presto.iceberg_data.dbt_lh_03_silver.silver_babtec_complaints`
- `lakehouse-watsonxdata-presto.iceberg_data.dbt_lh_04_gold.gold_production_quality_kpi`
- ... all 12 tables across 4 schemas with full column metadata

**dbt metadata** (from Pass 2 — same run):

- Model descriptions from `schema.yml` (e.g. *"Cleaned, typed Babtec quality complaints…"*)
- dbt tags: `bronze`, `silver`, `gold`, `babtec`, `sap`, `quality`, `opcua`, `oee`
- Column-level lineage:

```
bronze_babtec_complaints.FAUF
  └→ silver_babtec_complaints.order_number
       └→ gold_complaint_analysis.order_number

bronze_opcua_component_states.operating_state_short
  └→ silver_opcua_component_states.operating_state_short
       └→ gold_machine_availability (via silver aggregation)
```

### OpenMetadata configuration files

=== "metadata-ingestion.yaml (Pass 1 — service register)"

    ```yaml
    source:
      type: presto
      serviceName: lakehouse-watsonxdata-presto
      serviceConnection:
        config:
          type: Presto
          hostPort: __WXD_HOST__:__WXD_PORT__
          catalog: __WXD_CATALOG__        # iceberg_data
          username: __WXD_USER__
          password: __WXD_API_KEY__
          connectionArguments:
            protocol: https
            requests_kwargs:
              verify: __WXD_CA_PEM__
      sourceConfig:
        config:
          type: DatabaseMetadata
          markDeletedTables: false
          includeTables: true
          includeViews: true
          schemaFilterPattern:
            includes:
              - "^dbt_lh_01_raw$"
              - "^dbt_lh_02_bronze$"
              - "^dbt_lh_03_silver$"
              - "^dbt_lh_04_gold$"
    sink:
      type: metadata-rest
      config: {}
    workflowConfig:
      openMetadataServerConfig:
        hostPort: http://openmetadata-server:8585/api
        authProvider: openmetadata
        securityConfig:
          jwtToken: __JWT_TOKEN__
    ```

=== "dbt-ingestion.yaml (Pass 2 — canonical auto-ingest)"

    ```yaml
    source:
      type: dbt
      serviceName: lakehouse-watsonxdata-presto
      serviceConnection:
        config:
          type: Presto
          hostPort: __WXD_HOST__:__WXD_PORT__
          catalog: __WXD_CATALOG__
          username: __WXD_USER__
          password: __WXD_API_KEY__
          connectionArguments:
            protocol: https
            requests_kwargs:
              verify: __WXD_CA_PEM__
      sourceConfig:
        config:
          type: DBT
          dbtConfigSource:
            dbtConfigType: local
            dbtCatalogFilePath:    __DBT_ARTIFACT_DIR__/catalog.json
            dbtManifestFilePath:   __DBT_ARTIFACT_DIR__/manifest.json
            # dbtRunResultsFilePath omitted: dbt 1.9 generates schema v6 but
            # dbt_artifacts_parser in OM 1.3.4 only supports up to v5 — omitting
            # avoids ValueError at parse time; lineage still works without it.
          dbtUpdateDescriptions: true
          includeTags: true
          dbtClassificationName: dbtTags
          schemaFilterPattern:
            includes:
              - "^dbt_lh_.*"
    sink:
      type: metadata-rest
      config: {}
    workflowConfig:
      openMetadataServerConfig:
        hostPort: http://openmetadata-server:8585/api
        authProvider: openmetadata
        securityConfig:
          jwtToken: __JWT_TOKEN__
    ```

---

## Lineage Summary Comparison

| Aspect | Marquez | OpenMetadata |
|---|---|---|
| **Ingestion mode** | Live (every dbt run) | Batch (manual trigger) |
| **Event source** | OpenLineage HTTP push | dbt artifact files |
| **Granularity** | Table-level lineage + run history | Column-level lineage + descriptions |
| **Run history** | Full history of every run | Latest snapshot only |
| **Column lineage** | Not in standard OL events | From dbt manifest |
| **Model descriptions** | | From schema.yml |
| **dbt tags** | | From schema.yml |
| **Best for** | Operations: "did this run succeed? when?" | Discovery: "what does this column mean?" |
