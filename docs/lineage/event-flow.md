# Lineage Flow — Marquez & OpenMetadata

> How every dbt model run becomes a lineage event, how it flows directly into
> Marquez, and how OpenMetadata gets its catalog + column-level lineage via dbt artifacts.

---

## The Two Lineage Paths

--8<-- "docs/snippets/dbt-lineage-paths.html"

!!! note "Why OpenMetadata is batch-only"
    OpenMetadata has no live [OpenLineage](https://openlineage.io/docs/) HTTP endpoint. It ingests via [Airflow](https://airflow.apache.org/docs/)
    DAGs that pull from sources. The live path goes directly to [Marquez](https://marquezproject.ai/docs/quickstart) (and to [Manta](https://www.ibm.com/docs/en/manta-data-lineage)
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
# Namespace either way: presto://presto-01-cpd.apps.cluster.example.com:443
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
      "namespace": "presto://presto-01-cpd.apps.cluster.example.com:443",
      "name": "iceberg_data.dbt_lh_02_bronze.bronze_babtec_complaints"
    }
  ],
  "outputs": [
    {
      "namespace": "presto://presto-01-cpd.apps.cluster.example.com:443",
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

After a full `dbt run` the Marquez **DataOps** dashboard (<http://localhost:3002>) shows the event history of the
namespace. Each model run emits a START and a COMPLETE event, so every [dbt](https://docs.getdbt.com/) model job appears as `COMPLETED`.
(No screenshot is shown here: the earlier one carried a customer name and the old namespace. Exact counts are not
verified for the current version; open the dashboard to see yours.)

!!! info "Reading the Marquez DataOps counters"
    | Counter | What it means |
    |---|---|
    | **Events** | Total OpenLineage `RunEvent` objects stored across all runs |
    | **Datasets** | Distinct Iceberg table URIs seen as inputs or outputs (`raw`, `bronze`, `silver`, `gold`) |
    | **Sources** | Distinct source namespaces (the dataset namespace is `presto://<host>:<port>`; runs from before native support show `trino://`) |
    | **Jobs** | Distinct dbt model jobs tracked, with the project-level wrappers and earlier runs |

Marquez creates one **Job** per dbt model run:

```text
dbt-run-lakehouse_demo                           ← the dbt project wrapper job
dbt-run-lakehouse_demo.iceberg_data.dbt_lh_02_bronze.bronze_babtec_complaints
dbt-run-lakehouse_demo.iceberg_data.dbt_lh_03_silver.silver_babtec_complaints
dbt-run-lakehouse_demo.iceberg_data.dbt_lh_04_gold.gold_complaint_analysis
... (one per model × bronze + silver + gold layers)
```

### Dataset lineage graph

For each job, Marquez tracks:

--8<-- "docs/snippets/marquez-graph.html"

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

```text
bronze_babtec_complaints.FAUF
  └→ silver_babtec_complaints.order_number
       └→ gold_complaint_analysis.order_number

bronze_opcua_component_states.operating_state_short
  └→ silver_opcua_component_states.operating_state_short
       └→ gold_machine_availability (via silver aggregation)
```

### OpenMetadata configuration files

The two ingestion passes are described by two files in the repository. Placeholders such as `__WXD_HOST__` are filled in by `docker/openmetadata/ingestion/run-ingestion.sh` when it runs. The files are shown as they are, so they cannot drift from what runs.

=== "metadata-ingestion.yaml (Pass 1: service register)"

    ```yaml title="docker/openmetadata/ingestion/metadata-ingestion.yaml"
    --8<-- "docker/openmetadata/ingestion/metadata-ingestion.yaml"
    ```

=== "dbt-ingestion.yaml (Pass 2: dbt artifacts)"

    ```yaml title="docker/openmetadata/ingestion/dbt-ingestion.yaml"
    --8<-- "docker/openmetadata/ingestion/dbt-ingestion.yaml"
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

Product documentation: [IBM watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata), [Apache Iceberg](https://iceberg.apache.org/docs/latest/), [Metabase](https://www.metabase.com/docs/latest/).
