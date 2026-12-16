<section class="workshop-hero" markdown>
<span class="eyebrow">Transform Path</span>
<h1>dbt Reference Implementation</h1>
<p>SQL-first transformations through Presto, with automatic lineage tracking and data quality tests.</p>
</section>

## Overview

The dbt path is the reference implementation for transforming Medallion manufacturing data through the medallion layers. It uses SQL models compiled and executed against the watsonx.data Presto engine.

<div class="workshop-path" markdown>
**Why dbt?** For SQL-based transformations, dbt provides an auditable, testable analytics workflow with automatic documentation generation and lineage tracking via OpenLineage.
</div>

## Running dbt

Always use the wrapper script — never run bare `dbt`:

```bash
# Run all models
bin/demo dbt run --threads 1

# Run specific layer
bin/demo dbt run --select bronze
bin/demo dbt run --select silver
bin/demo dbt run --select gold

# Run downstream dependencies
bin/demo dbt run --select bronze_sap_production_orders+

# Run tests
bin/demo dbt test

# Generate documentation
bin/demo dbt docs generate
```

## Model Structure

```
01-dbt/models/
├── bronze/                    # Type-casting, add audit columns
│   ├── bronze_sources.yml     # Source definitions
│   ├── bronze_sap_production_orders.sql
│   ├── bronze_sap_operations.sql
│   ├── bronze_babtec_complaints.sql
│   └── bronze_component_state.sql
├── silver/                    # Business logic, derived columns
│   ├── silver_sap_production_orders.sql
│   ├── silver_babtec_complaints.sql
│   └── silver_opcua_component_states.sql
└── gold/                      # Aggregated KPIs, marts
    ├── gold_production_quality_kpi.sql
    ├── gold_complaint_analysis.sql
    └── gold_machine_availability.sql
```

## Bronze Layer

Bronze models type-cast raw columns and add audit metadata:

```sql
-- bronze_sap_production_orders.sql
{{
    config(
        materialized='table',
        properties={"format": "'PARQUET'"}
    )
}}

SELECT
    CAST(order_id AS VARCHAR) AS order_id,
    CAST(material_number AS VARCHAR) AS material_number,
    CAST(planned_quantity AS INTEGER) AS planned_quantity,
    CAST(actual_quantity AS INTEGER) AS actual_quantity,
    -- Audit columns
    CURRENT_TIMESTAMP AS _ingested_at,
    '{{ invocation_id }}' AS _ingest_batch_id
FROM {{ source('raw', 'raw_sap_production_orders') }}
```

## Silver Layer

Silver models apply business logic and derive calculated columns:

```sql
-- silver_sap_production_orders.sql
{{
    config(
        materialized='table',
        properties={"format": "'PARQUET'"}
    )
}}

SELECT
    order_id,
    material_number,
    planned_quantity,
    actual_quantity,
    -- Derived: scrap calculation
    CASE
        WHEN planned_quantity > 0
        THEN ROUND((planned_quantity - actual_quantity) * 100.0 / planned_quantity, 2)
        ELSE 0
    END AS scrap_rate_percent,
    -- Derived: delivery delay
    DATE_DIFF('day', planned_finish_date, actual_finish_date) AS delivery_delay_days,
    -- Audit
    CURRENT_TIMESTAMP AS _transformed_at
FROM {{ ref('bronze_sap_production_orders') }}
```

## Gold Layer

Gold models create aggregated KPIs and denormalized marts:

```sql
-- gold_production_quality_kpi.sql
{{
    config(
        materialized="{{ env_var('WXD_GOLD_MATERIALIZED', 'view') }}"
    )
}}

SELECT
    DATE_TRUNC('day', order_date) AS production_date,
    COUNT(DISTINCT order_id) AS total_orders,
    SUM(actual_quantity) AS total_produced,
    AVG(scrap_rate_percent) AS avg_scrap_rate,
    COUNT(CASE WHEN delivery_delay_days > 0 THEN 1 END) AS late_orders,
    CURRENT_TIMESTAMP AS _computed_at
FROM {{ ref('silver_sap_production_orders') }}
GROUP BY DATE_TRUNC('day', order_date)
```

## Data Quality Tests

Tests are defined in `schema.yml` files:

```yaml
# models/silver/schema.yml
models:
  - name: silver_sap_production_orders
    columns:
      - name: order_id
        tests:
          - unique
          - not_null
      - name: scrap_rate_percent
        tests:
          - not_null
          - dbt_utils.accepted_range:
              min_value: 0
              max_value: 100
```

Run tests:

```bash
bin/demo dbt test
bin/demo dbt test --select silver_sap_production_orders
```

## The dbt Phases

`bin/demo dbt <command>` runs one of five phases. They build on each other, and
knowing which one you are in explains most confusing output.

```mermaid
flowchart LR
    P["<b>parse</b><br/>read YAML + SQL<br/>build the DAG"]
    C["<b>compile</b><br/>resolve ref/source<br/>to real table names"]
    R["<b>run</b><br/>execute against<br/>Presto"]
    T["<b>test</b><br/>assert the result<br/>is trustworthy"]
    D["<b>docs generate</b><br/>query the live catalog<br/>for real column types"]
    P --> C --> R --> T --> D
```

| Phase | Command | Touches Presto? | Produces |
|---|---|---|---|
| parse | `dbt parse` | no | `manifest.json`, `semantic_manifest.json` |
| compile | `dbt compile` | no | `target/compiled/**.sql` — the literal SQL that would run |
| run | `dbt run` | **yes** — writes | the Bronze/Silver/Gold tables and views |
| test | `dbt test` | **yes** — reads | `run_results.json` |
| docs generate | `dbt docs generate` | **yes** — reads | `catalog.json` |

!!! tip "compile before you debug"
    `dbt compile` writes the fully-resolved SQL to `target/compiled/`. When a
    model fails, that file is what actually ran — paste it straight into the
    watsonx.data query workspace instead of guessing what `ref()` expanded to.

### What `docs generate` actually does here

It is not a website step. `dbt docs generate` runs a **catalog query** against
Presto and writes `catalog.json` — the real, live column names, types and
statistics of every table, as opposed to `manifest.json`, which only holds what
the project *declares*.

That distinction matters because `catalog.json` is what OpenMetadata Pass 2
ingests (`docker/openmetadata/ingestion/dbt-ingestion.yaml`). Skip it and the
catalog shows models with no columns. This is why `bin/demo om-ingest` is
documented as needing `dbt docs generate` first.

## Testing

87 tests run against this project: 85 generic and 2 singular.

| Kind | Count | What it asserts |
|---|---|---|
| `not_null` | 70 | The column is populated on every row |
| `accepted_values` | 7 | A code column only holds values from a known set |
| `unique` | 6 | The declared grain really is unique |
| `relationships` | 2 | Every foreign key resolves to a parent row |
| singular | 2 | Whole-query assertions, in `01-dbt/tests/*.sql` |

A generic test is declared in YAML next to the column; a singular test is a SQL
file that must return **zero rows** to pass.

### Severity is a design decision

`assert_operation_dates_valid.sql` is configured `severity='warn'`, and that is
deliberate rather than a workaround:

```sql
{{ config(severity='warn') }}
```

The SAP extract genuinely violates it — 21,713 of 66,496 operations have an end
before their start, and it is the *scheduled* dates that are mostly wrong
(18,682) rather than the actual ones (3,031). Failing the build on a known
source defect would block every run forever and teach the team to ignore the
suite. Warning keeps the number visible and the pipeline moving. The same
expectation is registered in IKC as the governance rule **Operation Date
Window**, so it is documented for a governance audience as well as enforced
technically.

`assert_scrap_rate_non_negative.sql` has no such exemption — a negative scrap
rate would mean a real logic error, so it fails.

## Exposures and the Semantic Layer

Two declaration-only features. Neither runs SQL; both add meaning to the DAG.

### Exposures (4)

An exposure declares a **downstream consumer** — here, the Metabase dashboards.
Declaring them puts the dashboards into the dbt DAG, so `dbt ls --select
+exposure:*` answers "which models does that board depend on?" and, in reverse,
tells you what breaks if you change a Gold model.

### Semantic models (9) and metrics (47)

`models/semantic_models.yml` defines entities, dimensions and measures so a
metric like *unplanned scrap rate* has one definition rather than one per
dashboard.

!!! warning "They are validated here, not queryable"
    `dbt parse` compiles them into `target/semantic_manifest.json`, so errors in
    the definitions surface. But querying them needs the `dbt-metricflow`
    adapter, which is **not installed** — only `metricflow` itself, pulled in as
    a transitive dependency. There is no `dbt sl` subcommand and no `mf` CLI:

    ```console
    $ bin/demo dbt sl list metrics
    Error: No such command 'sl'.
    ```

    Treat the file as the governed definition of each metric, and as
    documentation the parser checks. Do not promise metric queries from it in a
    demo without installing `dbt-metricflow` first.

## How dbt Feeds Lineage

Lineage is not something dbt does by itself here — it is a post-run hook. After
a successful `dbt run` or `dbt build`, `scripts/setup/dbt_env.sh` fires
`scripts/lineage/emit_openlineage.py`, which reads the run artifacts and POSTs
OpenLineage events.

```mermaid
flowchart LR
    RUN["dbt run"] --> ART["run_results.json<br/>manifest.json"]
    ART --> EMIT["emit_openlineage.py<br/>(Hook 1)"]
    EMIT --> MQ["Marquez API<br/>localhost:5020"]
    MQ --> UI["Marquez UI<br/>localhost:3002"]
    ART -.->|"OM_AUTO_INGEST=1"| OM["OpenMetadata<br/>Pass 2"]
```

The events come from the **artifacts, not from Presto** — which is why lineage
appears even for models that read views, and why a failed run emits nothing.

| Fact | Value |
|---|---|
| Trigger | post-`run`/`build` hook in `scripts/setup/dbt_env.sh` |
| Condition | `OPENLINEAGE_URL` is set |
| Namespace | `OPENLINEAGE_NAMESPACE` (here `dbt_lh`) |
| Result | 13 jobs — 12 models plus the parent run |

```bash
OPENLINEAGE_URL=http://localhost:5020
OPENLINEAGE_NAMESPACE=dbt_lh
```

!!! note "Native `watsonx_presto` support in openlineage-dbt"
    OpenLineage's dbt integration matches the profile `type:` against a closed list
    of adapters, and up to 1.53.0 `watsonx_presto` (IBM's adapter) was not on it.
    That is fixed upstream — `presto` in OpenLineage #4969, `watsonx_presto` in #4978
    (merged and released in 1.54.0; [details](../governance/lineage-options.md#contributing-the-gap-upstream-openlineage-dbt-now-supports-presto-natively)) — and the events carry the same
    `presto://` dataset namespace for Marquez and Manta. `emit_openlineage.py` checks the
    installed library and only patches the `Adapter` enum at runtime when it lacks that
    support. If neither applies, emission fails with an unknown-adapter error and the run
    still succeeds — lineage is non-fatal by design, so check Marquez rather than assuming
    a green run means lineage landed.

### dbt and Spark emit to different Marquez instances

This trips people up, so it is worth stating plainly:

| Engine | Runs where | Emits to |
|---|---|---|
| **dbt** | your workstation | **local** Docker Marquez, `localhost:5020` (UI `:3002`) |
| **Spark** | inside `cpd-instance` | **OCP** Marquez, `marquez.cpd-instance.svc.cluster.local:5000` |

A Spark executor pod cannot reach `localhost` on your laptop, so
`scripts/spark/submit_job.py` substitutes the in-cluster service URL
automatically. Set `OPENLINEAGE_SPARK_URL` to make the split explicit. Looking
for Spark jobs in the local Marquez and finding none is expected — they are in
the OCP one.

### What lineage gives you that the DAG does not

`dbt ls` shows what the project *declares*. Marquez shows what actually *ran*:

- which models ran in a given execution, and in what order
- how long each took, and which failed
- the input and output datasets per run, with schema facets
- history across runs, so a change in a model's inputs is visible

Combined with exposures, that answers the two questions a change review needs:
*what does this model depend on* (DAG) and *what actually consumed it last time*
(lineage).

## Best Practices

1. **Always use the wrapper**: `bin/demo dbt` loads `.env` and sets the project directory
2. **PARQUET only**: All Iceberg tables must use `properties={"format": "'PARQUET'"}`
3. **Single thread**: Use `--threads 1` on the shared CPD cluster to avoid resource contention
4. **Test early**: Run `bin/demo dbt test` after each layer to catch issues early

## Troubleshooting

### OOMKilled Presto

The 4GB Presto coordinator can OOMKill on large operations:

```bash
# Use single thread
bin/demo dbt run --threads 1

# Run layers incrementally
bin/demo dbt run --select bronze
bin/demo dbt run --select silver
bin/demo dbt run --select gold
```

### Credential Issues

If dbt fails with authentication errors:

```bash
bin/demo rotate  # Refresh all credentials
bin/demo dbt debug  # Verify connection
```

### Schema Conflicts

If tables exist with wrong format:

```bash
# Clean and rebuild
bin/demo reset --keep-remote --keep-docker   # local cleanup only
bin/demo setup
bin/demo dbt run --full-refresh
```
