# Pipeline Build Sequence

> Step-by-step annotated walkthrough of building the Medallion medallion lakehouse —
> from raw CSV upload through dbt transformations to Gold KPIs.

---

## Step 2 in Action — Raw Data in watsonx.data

After seeding or cpdctl ingest, the `dbt_lh_01_raw` schema appears immediately
in the watsonx.data **Data Manager**. All 4 source tables are browsable with
live data samples, time travel, and the DDL — before any dbt transformation runs.

![watsonx.data Data Manager showing dbt_lh_01_raw schema with raw_opcua_component_states table open on Data sample tab. Catalog: iceberg_data, Schema: dbt_lh_01_raw. Rows show component names like Robinson-Galloway with AUTOMATIC state, timestamps, and operating_state_description. The left panel shows all medallion schemas: confluent_demo_gold/silver, dbt_demo_bronze/gold/raw/silver, lakehouse_spark_*, dbt_lh_01_raw with 4 tables.](assets/wxd-data-manager-raw.png)

/// caption
**IBM watsonx.data Data Manager** — `iceberg_data` › `dbt_lh_01_raw` › `raw_component_state`
showing a data sample of OPC-UA machine state records before any bronze transformation.
The left panel confirms all medallion schemas are registered: `dbt_demo_bronze`,
`dbt_demo_silver`, `dbt_demo_gold`, `dbt_lh_01_raw`.
///

!!! info "What you're seeing"
    - **Catalog:** `iceberg_data` · **Schema:** `dbt_lh_01_raw`
    - `operating_state_short` values have trailing spaces (`AUTOMATIC `, `STOPPED `) —
      this is the source data quality issue that silver's `TRIM()` fixes
    - `component_type_name` contains the machine/component identifier (e.g. `Robinson-Galloway`)
    - Table shows `1–10 of 25 items` → 25 distinct components × multiple state intervals

---

## Overview

```mermaid
sequenceDiagram
    autonumber
    participant ENV as .env setup
    participant CPDCTL as cpdctl ingest
    participant DBT as dbt (watsonx_presto)
    participant WXD as watsonx.data Presto
    participant OL as dbt-ol (OpenLineage)
    participant MQ as Marquez :5020
    participant MB as Metabase :3003

    ENV->>ENV: python3 scripts/setup/prepare_env.py
    note over ENV: Reads Presto connection JSON → writes .env<br/>(WXD_HOST, WXD_PORT, WXD_USER, WXD_API_KEY,<br/>WXD_CATALOG, WXD_SCHEMA=dbt_lh)

    CPDCTL->>WXD: cpdctl native ingest (loads 4 prepared CSVs → dbt_lh_01_raw.*)
    note over CPDCTL,WXD: bin/demo upload stages files in MinIO<br/>bin/demo ingest --wait creates Iceberg raw tables

    DBT->>WXD: dbt run --select tag:bronze
    WXD-->>DBT: bronze tables written (Iceberg PARQUET)
    DBT->>OL: emit START/COMPLETE events per model
    OL->>MQ: POST /api/v1/lineage (direct)

    DBT->>WXD: dbt run --select tag:silver
    WXD-->>DBT: silver tables written (partitioned PARQUET)
    DBT->>OL: emit START/COMPLETE events
    OL->>MQ: POST /api/v1/lineage (direct)

    DBT->>WXD: dbt run --select tag:gold
    WXD-->>DBT: gold table + views written
    DBT->>OL: emit START/COMPLETE events
    OL->>MQ: POST /api/v1/lineage (direct)

    MB->>WXD: SQL queries (live via Presto JDBC)
    WXD-->>MB: Gold / Silver / Bronze rows
```

---

## Step 1 — Environment Setup

### What it does

Logs in to OpenShift with the three keys in `.env` (`WXD_OPENSHIFT_API`, `WXD_OC_USER`,
`WXD_OC_PASSWORD`), builds the Presto/Spark connection JSONs from the cluster and writes
all `WXD_*` variables into `.env`. Those three keys are the **only manual input**; the API
key is fetched for you.

```bash
bin/demo setup          # wraps scripts/setup/prepare_env.py
```

Key variables written:

| Variable | Example | Source |
|---|---|---|
| `WXD_HOST` | `presto<NN>-cpd.apps.cluster.org` | Auto from connection JSON |
| `WXD_PORT` | `443` | Auto |
| `WXD_CATALOG` | `iceberg_data` | Auto (default) |
| `WXD_SCHEMA` | `dbt_lh` | Default — override to rename all schemas |
| `WXD_USER` | `ibmlhapikey_cpadmin` | Manual |
| `WXD_API_KEY` | `****` | **Secret — never committed** |
| `WXD_PRESTO_ENGINE_ID` | `presto<NN>` | Auto |

!!! warning "Engine ID drift"
    A re-provisioned engine gets a new id. `bin/demo setup` rebuilds the connection
    JSONs from the cluster on every run and picks it up — re-run it rather than
    trusting a cached value.

---

## Step 2 — Raw Data Landing

The project uses cpdctl native ingestion as the single supported raw-load path.
`dbt seed` is intentionally disabled because large CSV inserts can exhaust the
small Presto coordinator.

```bash
bin/demo upload
bin/demo ingest --wait
```

`bin/demo upload` stages the generated `raw_*.csv` files in MinIO.
`bin/demo ingest --wait` submits sequential cpdctl ingestion jobs that create
Iceberg/PARQUET raw tables in `dbt_lh_01_raw`.

| Raw table | Rows | Source system |
|---|---:|---|
| `raw_sap_production_orders` | 5,552 | SAP ERP |
| `raw_sap_operations` | 66,496 | SAP ERP routing |
| `raw_babtec_complaints` | 2,329 | Babtec QMS |
| `raw_component_state` | 1,000 | OPC-UA telemetry |

!!! info "Schema"
    cpdctl writes to `iceberg_data.dbt_lh_01_raw.*`. The schema prefix
    `dbt_lh` comes from `WXD_SCHEMA` in `.env`.

---

## Step 3 — Bronze Layer (Raw → Landed + Audit)

```bash
bin/demo dbt run --select tag:bronze
```

### What happens

Each bronze model does **exactly one thing**: `SELECT *` from the raw source
and add three metadata columns. No type casting, no business logic.

```mermaid
flowchart LR
    subgraph RAW["dbt_lh_01_raw (Iceberg)"]
        R1["raw_sap_production_orders"]
        R2["raw_sap_operations"]
        R3["raw_babtec_complaints"]
        R4["raw_component_state"]
    end
    subgraph BRONZE["dbt_lh_02_bronze (Iceberg PARQUET)"]
        B1["bronze_sap_production_orders\n+ _ingested_at\n+ _source_file\n+ _ingest_batch_id"]
        B2["bronze_sap_operations\n+ _ingested_at\n+ _source_file\n+ _ingest_batch_id"]
        B3["bronze_babtec_complaints\n+ _ingested_at\n+ _source_file\n+ _ingest_batch_id"]
        B4["bronze_opcua_component_states\n+ _ingested_at\n+ _source_file\n+ _ingest_batch_id"]
    end
    R1 --> B1
    R2 --> B2
    R3 --> B3
    R4 --> B4
```

### Metadata columns added at Bronze

| Column | Expression | Purpose |
|---|---|---|
| `_ingested_at` | `current_timestamp` | Exact landing time |
| `_source_file` | `'cpdctl/raw_sap_production_orders.csv'` | Origin file path |
| `_ingest_batch_id` | `date_format(current_date, '%Y%m%d')` | Daily batch identifier |

### Bronze tables created

| Table | Schema | Rows | Partitioned? |
|---|---|---|---|
| `bronze_sap_production_orders` | `dbt_lh_02_bronze` | 5,552 | No |
| `bronze_sap_operations` | `dbt_lh_02_bronze` | 66,496 | No |
| `bronze_babtec_complaints` | `dbt_lh_02_bronze` | 2,329 | No |
| `bronze_opcua_component_states` | `dbt_lh_02_bronze` | 1,000 | No |

---

## Step 4 — Silver Layer (Typed + Enriched + Partitioned)

```bash
bin/demo dbt run --select tag:silver
```

### What happens

Silver models:

1. **Cast** all string columns to their proper types (`try_cast(... as date)`, `cast(... as integer)`)
2. **Translate** German SAP column names to English `snake_case`
3. **Derive** business fields (scrap rates, durations, flags)
4. **Partition** by time dimension for efficient Presto scans
5. **Pass through** all bronze metadata columns + add `_transformed_at`

```mermaid
flowchart LR
    subgraph BRONZE["dbt_lh_02_bronze"]
        B1["bronze_sap_production_orders\n(string types, German names)"]
        B2["bronze_sap_operations\n(string types, German names)"]
        B3["bronze_babtec_complaints\n(string types, raw field names)"]
        B4["bronze_opcua_component_states\n(trailing spaces in state code!)"]
    end
    subgraph SILVER["dbt_lh_03_silver (PARQUET, partitioned)"]
        SV1["silver_sap_production_orders\n• plant_id INTEGER\n• dates as DATE\n• scrap_rate_planned\n• delivery_delay_days\n• order_completion_pct\npartition: month(order_registration_date)"]
        SV2["silver_sap_operations\n• English names\n• scheduled/actual TIMESTAMP\n• scrap_rate_operation\nno partition (38% null dates)"]
        SV3["silver_babtec_complaints\n• complaint_created_date DATE\n• resolution_days derived\n• is_open flag\npartition: month(complaint_created_date)"]
        SV4["silver_opcua_component_states\n• TRIM(state_short)\n• state_duration_minutes\n• is_productive / is_downtime\npartition: month(state_start_ts)"]
    end
    B1 --> SV1
    B2 --> SV2
    B3 --> SV3
    B4 --> SV4
```

### Key derived fields

=== "silver_sap_production_orders"

    | Derived column | Formula | Meaning |
    |---|---|---|
    | `scrap_rate_planned` | `planned_scrap_qty / order_quantity` | Planned defect ratio |
    | `scrap_rate_unplanned` | `unplanned_scrap_qty / order_quantity` | Surprise defect ratio |
    | `order_completion_pct` | `goods_receipt_qty / order_quantity` | Fulfilment ratio |
    | `delivery_delay_days` | `last_feedback_date - planned_end_date` | Positive = late |
    | `order_duration_planned_days` | `planned_end - planned_start` | Lead time |

=== "silver_babtec_complaints"

    | Derived column | Formula | Meaning |
    |---|---|---|
    | `resolution_days` | `closed_date - created_date` | Calendar days to close |
    | `is_open` | `closed_date IS NULL` | Still unresolved |
    | `complaint_year` | `year(created_date)` | Trend dimension |
    | `complaint_month` | `date_format(created_date, '%Y-%m')` | Monthly grouping |

=== "silver_opcua_component_states"

    | Derived column | Formula | Meaning |
    |---|---|---|
    | `state_duration_minutes` | `date_diff('second', start, end) / 60` | Interval length |
    | `state_category` | `RUNNING/AUTOMATIC → PRODUCTIVE; STOPPED → DOWNTIME` | OEE classification |
    | `is_productive` | `state_category = 'PRODUCTIVE'` | Boolean flag |
    | `is_downtime` | `state_category = 'DOWNTIME'` | Boolean flag |

!!! note "Why no partition on silver_sap_operations?"
    `scheduled_start_date` is 38.6% null. A partition column with >38% nulls
    creates a large null-partition file alongside every real partition — at
    66k rows and a 4 GB Presto coordinator, columnar PARQUET scan is fast enough
    without partitions.

---

## Step 5 — Gold Layer (Aggregated KPIs)

```bash
bin/demo dbt run --select tag:gold
```

### What happens

Gold models aggregate silver rows into analytical KPIs, suitable for
direct consumption by Metabase dashboards and executive reporting.

```mermaid
flowchart LR
    subgraph SILVER["dbt_lh_03_silver"]
        SV1["silver_sap_production_orders\n(5,552 rows)"]
        SV2["silver_sap_operations\n(66,496 rows)"]
        SV3["silver_babtec_complaints\n(2,329 rows)"]
        SV4["silver_opcua_component_states\n(1,000 rows)"]
    end
    subgraph GOLD["dbt_lh_04_gold"]
        G1["gold_production_quality_kpi\nTABLE · PARQUET\npartition: month(reporting_month)\nper plant × month × order_type\n+ avg_scrap_rate\n+ on_time_delivery_pct\n+ avg_delivery_delay_days\n+ _computed_at"]
        G2["gold_complaint_analysis\nVIEW (always fresh)\nsilver_complaints ⟕ silver_sap_production_orders\n+ resolution_tier (FAST/NORMAL/SLOW/ESCALATED)\n+ days_order_to_complaint"]
        G3["gold_machine_availability\nVIEW (always fresh)\nper component × day\n+ availability_pct\n+ downtime_pct\n+ most_frequent_state"]
    end
    SV1 & SV2 --> G1
    SV3 & SV1 -->|LEFT JOIN on order_number| G2
    SV4 --> G3
```

### Gold model details

| Model | Type | Grain | Key metrics |
|---|---|---|---|
| `gold_production_quality_kpi` | TABLE | plant × month × order_type | avg scrap rates, OTD %, avg delay, lead time |
| `gold_complaint_analysis` | VIEW | one row per complaint line | resolution tier, failure mode, days to complaint |
| `gold_machine_availability` | VIEW | component × calendar day | availability %, downtime %, most frequent state |

!!! info "VIEWs vs TABLEs in Gold"
    `gold_production_quality_kpi` is a **TABLE** because it aggregates 5,552
    orders — re-running the full aggregation on every query would be slow.
    The two analysis views are lightweight enough (<=2,329 rows input) to
    recompute on every query, giving always-fresh results.

---

## Step 6 — Run Everything

```bash
# Full pipeline in one command
bin/demo dbt run
```

This runs bronze → silver → gold in dependency order (dbt resolves the DAG).
After the run, `dbt-ol` emits OpenLineage events for every completed model
directly to Marquez at `http://localhost:5020`.

```bash
# Optional: run tests
bin/demo dbt test

# Generate docs + artifacts (needed for OpenMetadata ingestion)
bin/demo dbt docs generate
```

---

## Step 7 — Verify in Metabase

Open <http://localhost:3003> and check the four auto-provisioned dashboards:

| Dashboard | What to look for |
|---|---|
| ` Production Quality KPI` | Scrap rate trend rising? OTD % dropping by plant? |
| ` Complaint & Quality Analysis` | Open complaint backlog by month; failure mode Pareto |
| ` Machine OEE & Availability` | AUTOMATIC vs STOPPED time ratio per component |
| ` Medallion Lakehouse Overview` | Row counts per layer; metadata freshness timestamps |

!!! tip "Verify metadata column propagation"
    On the Overview dashboard, the **Silver: Metadata Lineage Passthrough Check**
    card shows `MAX(_ingested_at)` (when bronze landed) vs `MAX(_transformed_at)`
    (when silver built). The gap is your pipeline latency — typically 1–3 minutes
    for a full `dbt run`.

---

## Production Dashboard — Live Example

The ` Medallion — Production Quality KPI` dashboard after a full `dbt run` — all 10 charts
populated across all three medallion layers:

![Metabase Production Quality KPI dashboard with 9 charts in a 3-column layout. Row 1 (Gold): Scrap Rate Trend line chart (planned yellow, unplanned red, Jan 2025–Jan 2026), On-Time Delivery bar chart by month/plant (Jul 2025–Jan 2026), Order Volume stacked bar by order type. Row 2 (Gold): Planned vs Unplanned Scrap stacked bar by plant (1000–6020), Order Type Distribution pie (PP01 71.33%, BP01 16.01%, BP03 6.11%, RP02 4.59%, BP02 1.96%, Total 5552), Lead Time vs Delivery Delay scatter chart. Row 3 (Silver+Bronze): Silver Orders table with order_number/plant_id/order_type columns, Silver Operations work-center scrap bar, Bronze Raw Ingestion Audit table with AuftragsNummer/Werk/AuftragsArt. Bottom: Bronze Batch Ingestion History bar.](assets/metabase-production-dashboard.png)

/// caption
**Metabase — ` Medallion — Production Quality KPI` dashboard** showing all three medallion layers
side-by-side. Row 1–2: Gold aggregated KPIs. Row 3: Silver typed records + Bronze raw audit.
///

!!! success "What the dashboard confirms"
    === "Gold row (top 2 rows)"
        - **Scrap Rate Trend** — planned scrap (yellow) vs unplanned (red) from Jan 2025 to Jan 2026
        - **OTD %** — On-Time Delivery per plant per month, multi-colour grouped bar
        - **Order Volume** — stacked by order type; PP01 dominates at 71.33% (5,552 total orders)
        - **Lead Time vs Delay** — scatter showing most orders cluster at 0 days delay or slightly negative (early delivery)

    === "Silver row (row 3 left/centre)"
        - **Silver Orders table** — `order_number`, `plant_id`, `order_type` with `sdv-id-*` keys, scrap rates as derived columns
        - **Work Center scrap bar** — `confirmed_good_qty` vs `total_scrap_confirmed` per work center

    === "Bronze row (row 3 right + bottom)"
        - **Raw Ingestion Audit** — original German field names (`AuftragsNummer`, `Werk`, `AuftragsArt`) with `_ingested_at`, `_source_file`, `_ingest_batch_id` visible
        - **Batch History bar** — single tall bar confirming all 5,552 rows landed in one batch
