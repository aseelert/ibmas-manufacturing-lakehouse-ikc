# Medallion Lakehouse — Full Stack Guide

> **See also:** [`docs/medallion-metadata-columns.md`](medallion-metadata-columns.md)
> for the focused deep-dive on `_ingested_at`, `_ingest_batch_id`, `_transformed_at`,
> and `_computed_at` — including JOIN debugging patterns and incremental rebuild recipes.

> **Audience:** engineers and demo presenters who need to understand every
> service in the local Docker stack, how data flows from raw CSVs to Gold KPIs,
> how lineage is tracked across three separate tools, and how the medallion
> metadata columns connect everything together.

!!! note "Local ports, credentials and lineage order"
    Every local port is bound to 127.0.0.1; the Metabase password is `MB_SETUP_PASSWORD` in `.env`.
    Lineage backends here are Marquez, OpenMetadata (both local containers) and IBM Manta on CPD.
    Which backend receives what, and in which order, is in
    [Your first pipeline run](getting-started/first-pipeline.md#lineage-backends-and-their-order).

---

## Table of Contents

1. [Architecture Overview](#1-architecture-overview)
2. [Service Map — Ports, Credentials, Purpose](#2-service-map)
3. [The Four Sections of the Stack](#3-the-four-sections-of-the-stack)
   - 3.1 [Marquez — Live Lineage Collector](#31-marquez-ports-5020-3002)
   - 3.2 [Metabase — BI Dashboards](#32-metabase-port-3003)
   - 3.3 [OpenMetadata — Data Catalog + dbt Lineage](#33-openmetadata-port-8595)
   - 3.4 [Manta — IBM Lineage on CPD](#34-manta-ibm-lineage-on-cpd)
4. [Lineage Flow — How Events Travel](#4-lineage-flow)
   - 4.1 [Live path: dbt → Marquez (direct)](#41-live-path-dbt-marquez-direct)
   - 4.2 [Batch path: dbt artifacts → OpenMetadata](#42-batch-path-dbt-artifacts-openmetadata)
   - 4.3 [Live path: dbt → Manta (CPD)](#43-live-path-dbt-manta-cpd)
5. [Medallion Metadata Columns — Full Reference](#5-medallion-metadata-columns)
   - 5.1 [Bronze — ingestion audit trail](#51-bronze-ingestion-audit-trail)
   - 5.2 [Silver — cleansing + lineage passthrough](#52-silver-cleansing-lineage-passthrough)
   - 5.3 [Gold — compute freshness only](#53-gold-compute-freshness-only)
   - 5.4 [Column summary table](#54-column-summary-table)
6. [Timely / Incremental Ingestion Pattern](#6-timely-incremental-ingestion-pattern)
7. [Quick-Start Commands](#7-quick-start-commands)
8. [Port Conflict Reference](#8-port-conflict-reference)

---

## 1. Architecture Overview

```
  SOURCE SYSTEMS
  ─────────────────────────────────────────────────────────────────────
  SAP ERP          → raw_sap_production_orders.csv  (5,552 rows)
  SAP ERP          → raw_sap_operations.csv          (66,496 rows)
  Babtec QMS       → raw_babtec_complaints.csv       (2,329 rows)
  OPC-UA / machine → raw_component_state.csv         (1,000 rows)

  dbt (watsonx_presto adapter)
  ─────────────────────────────────────────────────────────────────────
  seeds  →  [iceberg_data] dbt_demo_raw.*
  raw    →  [iceberg_data] dbt_demo_bronze.*   (+_ingested_at, _source_file, _ingest_batch_id)
  bronze →  [iceberg_data] dbt_demo_silver.*   (+_transformed_at, pass-through bronze cols)
  silver →  [iceberg_data] dbt_demo_gold.*     (+_computed_at)

  LOCAL DOCKER STACK  (docker/docker-compose.yml)
  ─────────────────────────────────────────────────────────────────────
  ┌──────────────────┐   OpenLineage POST   ┌─────────────────┐
  │  dbt / Spark     │ ──────────────────→  │  marquez-api    │
  └──────────────────┘   /api/v1/lineage    │     :5020       │
                                            └────────┬────────┘
                                                     │ read
                                            ┌────────▼────────┐
                                            │  marquez-web    │
                                            │     :3002       │  ← lineage graph browser
                                            └─────────────────┘

  ┌─────────────────────────────────────────────────────────────────┐
  │  metabase :3003  ← BI dashboards, 4 auto-provisioned dashboards │
  │  (connects live to watsonx.data Presto via Presto JDBC)         │
  └─────────────────────────────────────────────────────────────────┘

  ┌─────────────────────────────────────────────────────────────────┐
  │  openmetadata-server :8595  ← data catalog + dbt lineage        │
  │  om-ingestion :8097         ← Airflow scheduler for ingestion   │
  │  (lineage loaded by: bin/demo om-ingest)                        │
  └─────────────────────────────────────────────────────────────────┘

  ┌─────────────────────────────────────────────────────────────────┐
  │  IBM Manta (on CPD, no local container)  ← governed lineage     │
  │  (fed by: bin/demo dbt run, via OPENLINEAGE_MANTA_URL)          │
  └─────────────────────────────────────────────────────────────────┘
```

All services share a single Docker bridge network `lakehouse` (subnet `172.16.50.0/24`).
Every container reaches every other by its service name — no external networking needed.

---

## 2. Service Map

| Service | Host port | URL | Login | Purpose |
|---|---|---|---|---|
| **marquez-api** | `5020`, `5022` | `http://localhost:5020` | — | OpenLineage collector REST API; receives dbt/Spark events directly, persists lineage |
| **marquez-web** | `3002` | `http://localhost:3002` | — | Marquez lineage graph browser |
| **metabase** | `3003` | `http://localhost:3003` | `admin@admin.com` / `MB_SETUP_PASSWORD` from `.env` (older stacks: `admin12345`) | BI dashboards auto-provisioned over Presto |
| **openmetadata-server** | `8595`, `8596` | `http://localhost:8595` | `admin@open-metadata.org` / `admin` | Data catalog: table discovery + dbt model lineage |
| **om-ingestion** | `8097` | `http://localhost:8097` | `admin` / `admin` | Airflow instance that drives OM ingestion workflows |

### Backing stores (internal only — no host ports)

| Service | Purpose | Storage |
|---|---|---|
| **marquez-db** | PostgreSQL 16 backing Marquez | `marquez-db-data` volume |
| **metabase-db** | PostgreSQL 16 backing Metabase config | `metabase-db-data` volume |
| **om-mysql** | MySQL backing OpenMetadata entities | `om-mysql-data` volume |
| **om-elasticsearch** | ES 8.11.0 search index for OM | `om-es-data` volume |

---

## 3. The Four Sections of the Stack

### 3.1 Marquez — ports `5020`, `3002`

**Images:** `marquezproject/marquez:latest` (API) · `marquezproject/marquez-web:latest` (UI)

**What it is:** Marquez is an open-source metadata service implementing the
[OpenLineage](https://openlineage.io) specification. It stores a directed acyclic graph
of **jobs** (dbt models, Spark applications) and **datasets** (Iceberg tables, files),
linked by run-level lineage events.

**What it shows in this project:**
- Every `dbt run` emits `START` → `COMPLETE` events per model directly to Marquez.
- Marquez records: which datasets each model reads (inputs), which it writes (outputs),
  the run timestamps, and any facets (row counts, schema snapshots) emitted by dbt-ol.
- The web UI at `:3002` lets you browse namespace `dbt_lh` and click any table
  to see its upstream/downstream chain: `raw → bronze → silver → gold`.

**Backing store:** PostgreSQL 16 in `marquez-db` container (`marquez-db-data` volume).

**Health check:** `GET http://localhost:5020/api/v1/namespaces` — returns 200 when ready.

**Namespace:** Events arrive under namespace `dbt_lh` (set via
`OPENLINEAGE_NAMESPACE` env var in [`scripts/lineage/emit_openlineage.py`](https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc/blob/main/scripts/lineage/emit_openlineage.py)).

---

### 3.2 Metabase — port `3003`

**Image:** `metabase/metabase:latest`

**What it is:** BI / SQL dashboarding tool. In this project it is the primary
human-facing demo interface — every Metabase chart is a native SQL query against
the watsonx.data Presto engine, surfacing the Gold → Silver → Bronze medallion layers.

**Auto-provisioning:**

The `metabase-provision` container runs [`docker/metabase/provision.py`](https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc/blob/main/docker/metabase/provision.py)
once on first boot. It:

1. Creates the `admin@admin.com` user (skips if already set up).
2. Adds the watsonx.data Presto data source using `WXD_*` env vars from `.env`.
3. Creates **41 charts** across **4 dashboards**:

| Dashboard | Charts | Layout | Data |
|---|---|---|---|
| ` Medallion — Production Quality KPI` | 10 | 3-col 8×6 | Gold scrap/OTD trends · Silver typed orders & work-center scrap · Bronze raw audit |
| ` Medallion — Complaint & Quality Analysis` | 9 | 3-col 8×6 | Gold complaint tiers/failure modes/location · Silver open/closed trend · Bronze raw Babtec fields |
| ` Medallion — Machine OEE & Availability` | 8 | 3-col 8×6 | Gold availability %/downtime by component · Silver state durations · Bronze OPC-UA raw (trailing spaces visible) |
| ` Medallion — Medallion Lakehouse Overview` | 7 | 2-col 12×8 | Row counts per table · Metadata freshness · Silver lineage passthrough · Gold freshness · Cross-domain KPI summary |

**Chart types used:** line, stacked bar, grouped bar, pie, scatter (bubble), table.

**TLS trust:** [`docker/metabase/entrypoint.sh`](https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc/blob/main/docker/metabase/entrypoint.sh) imports
the watsonx.data CA from `certs/watsonxdata-ca.pem` into a JVM truststore before
Metabase boots — required because Metabase's Presto JDBC driver enforces TLS.

**Schema variables:**
```
WXD_SCHEMA=dbt_demo  →  dbt_demo_bronze / dbt_demo_silver / dbt_demo_gold
```
All SQL queries in `provision.py` interpolate the `BRONZE`, `SILVER`, `GOLD` Python
variables so the dashboards automatically follow any schema rename.

---

### 3.3 OpenMetadata — port `8595`

**Images:** `docker.getcollate.io/openmetadata/server:1.3.4` · `/ingestion:1.3.4`

**What it is:** Open-source data catalog that stores table schemas, column
descriptions, dbt model tags, and Bronze→Silver→Gold **column-level lineage**
extracted from `dbt docs generate` artifacts.

**Ingestion workflow:**

OpenMetadata has **no live OpenLineage HTTP endpoint** — lineage enters only
through explicit ingestion workflow runs.

```
bash docker/openmetadata/ingestion/run-ingestion.sh
```

| Pass | Config file | What happens |
|---|---|---|
| **Pass 1 — service register** (non-fatal) | [`metadata-ingestion.yaml`](https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc/blob/main/docker/openmetadata/ingestion/metadata-ingestion.yaml) | Registers the `lakehouse-watsonxdata-presto` DatabaseService entry in OM. The Presto SHOW COLUMNS call will 502 (AMS bug) — that is expected and harmless; Pass 2 provides all column metadata. |
| **Pass 2 — dbt auto-ingest** ← **canonical** | [`dbt-ingestion.yaml`](https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc/blob/main/docker/openmetadata/ingestion/dbt-ingestion.yaml) | `source.type: dbt` — reads `catalog.json` to create Database + Schema + Table entities with **all columns populated** (no live Presto needed), then reads `manifest.json` to attach model descriptions, dbt tags, and Bronze→Silver→Gold column-level lineage in a single workflow run. |
| **Pass 3 — BI lineage** (non-fatal) | [`metabase-ingestion.yaml`](https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc/blob/main/docker/openmetadata/ingestion/metabase-ingestion.yaml) | Ingests Metabase dashboards and SQL→Presto table lineage (skipped if Metabase unreachable) |
| **Pass 4 — profiler + PII** (non-fatal) | [`profiler-ingestion.yaml`](https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc/blob/main/docker/openmetadata/ingestion/profiler-ingestion.yaml) | Column stats (min/max/nulls/distinct/rowCount), 50 sample rows per table, PII auto-tags |

**Prerequisites for Pass 2 (dbt artifacts required):**
```bash
bin/demo dbt run
bin/demo dbt docs generate
# then:
bash docker/openmetadata/ingestion/run-ingestion.sh
```

**JWT token flow** ([`get_om_token.py`](https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc/blob/main/docker/openmetadata/ingestion/get_om_token.py)):
1. POST to `/api/v1/users/login` with base-64-encoded `admin` password → get **admin accessToken** (OM 1.3.4 bot-JWT workaround — the bot generateToken API is broken in 1.3.4).
2. That admin JWT is substituted into `__JWT_TOKEN__` placeholders in all YAML configs.

**Backing stores:**
- MySQL 8 (`om-mysql`) — entity storage.
- Elasticsearch 8.11.0 (`om-elasticsearch`) — full-text search and lineage graph.
- Note: ES 8.11.0 is **required** — ES 9.x is not supported by OM 1.3.x.

**Why OM doesn't receive live lineage:**
OM's ingestion architecture is pull-based (Airflow DAGs polling sources), not
push-based. The live OpenLineage events go to Marquez (push). OM gets a consistent
snapshot of lineage via `run-ingestion.sh` after each dbt run.

---

### 3.4 Manta — IBM lineage on CPD

**What it is:** the lineage service of IBM Knowledge Catalog on the CPD cluster. It is
not a local container and has no port in the Docker stack; it is reached over the CPD host.

**How dbt feeds it:** after every successful `bin/demo dbt run|build` the wrapper runs
`scripts/lineage/emit_openlineage.py`, which reads the dbt artifacts and posts OpenLineage
events to each configured backend that is up: Manta first (`OPENLINEAGE_MANTA_URL`), then
Marquez (`OPENLINEAGE_URL`). The result is one `lineage: manta=... marquez=...` line,
recorded per backend in `.state/lineage.json`.

- Manta resolves the events onto catalog assets through the Presto data source definition
  (DSD) that `bin/demo catalog` creates. `bin/demo run-all` runs `catalog --dsd-only` before
  `dbt` on a first run, and re-sends the last dbt events after `catalog`.
- Not delivered is a warning; `LINEAGE_STRICT=1` makes `dbt run` exit 1 for it.
- The dataset namespace is `presto://host:port`, the same for Marquez and Manta.

Details: [OpenLineage and Manta](governance/lineage-options.md).

---

## 4. Lineage Flow

### 4.1 Live path: dbt → Marquez (direct)

```
  1.  bin/demo dbt run
      └─ sets OPENLINEAGE_URL=http://localhost:5020

  2.  dbt runs each model:
        bronze_babtec_complaints.sql  →  START event → marquez-api :5020
        silver_babtec_complaints.sql  →  START event → marquez-api :5020
        gold_complaint_analysis.sql → START event → marquez-api :5020
        (+ COMPLETE events after each model finishes)

  3.  Marquez receives POST /api/v1/lineage  →  persists immediately

  4.  Marquez stores:
       Job "lakehouse_demo.bronze_babtec_complaints"
         inputs:  ["iceberg_data.dbt_demo_raw.raw_babtec_complaints"]
         outputs: ["iceberg_data.dbt_demo_bronze.bronze_babtec_complaints"]
       Job "lakehouse_demo.silver_babtec_complaints"
         inputs:  ["iceberg_data.dbt_demo_bronze.bronze_babtec_complaints"]
         outputs: ["iceberg_data.dbt_demo_silver.silver_babtec_complaints"]
       Job "lakehouse_demo.gold_complaint_analysis"
         inputs:  ["iceberg_data.dbt_demo_silver.silver_babtec_complaints",
                   "iceberg_data.dbt_demo_silver.silver_sap_production_orders"]
         outputs: ["iceberg_data.dbt_demo_gold.gold_complaint_analysis"]
```

The Marquez web UI at `:3002` immediately shows this graph after the dbt run completes.

### 4.2 Batch path: dbt artifacts → OpenMetadata

```
  1.  bin/demo dbt run
      bin/demo dbt docs generate
      └─ writes target/manifest.json
                 target/catalog.json
                 target/run_results.json (schema v6 — not read by OM 1.3.4)

  2.  bash docker/openmetadata/ingestion/run-ingestion.sh
      ├─ python3 get_om_token.py  →  admin JWT (OM 1.3.4 bot-JWT workaround)

      ├─ PASS 1 (service register — non-fatal):
      │   metadata ingest -c metadata-ingestion.yaml
      │   └─ registers "lakehouse-watsonxdata-presto" DatabaseService in OM
      │      (SHOW COLUMNS will 502 on AMS bug — expected; Pass 2 provides columns)

      ├─ PASS 2 (dbt auto-ingest — CANONICAL):
      │   metadata ingest -c dbt-ingestion.yaml   (source.type: dbt)
      │   └─ reads catalog.json → creates Database + Schema + Table entities
      │      with all columns populated (no SHOW COLUMNS needed)
      │      reads manifest.json → attaches:
      │        • model descriptions from schema.yml
      │        • dbt tags (bronze, sap, quality, etc.)
      │        • column-level lineage:
      │            bronze_babtec_complaints.FAUF
      │              → silver_babtec_complaints.order_number
      │                → gold_complaint_analysis.order_number
      │      (schema names from WXD_SCHEMA env var, default: dbt_lh)

      ├─ PASS 3 (BI lineage — non-fatal, skipped if Metabase unreachable):
      │   metadata ingest -c metabase-ingestion.yaml
      │   └─ Metabase dashboards + SQL→Presto table lineage

      └─ PASS 4 (profiler + sample data + PII — non-fatal):
          metadata profile -c profiler-ingestion.yaml
          └─ column stats (min/max/nulls), 50 sample rows, PII auto-tags
```

**Pass 2 is the primary ingestion mechanism.** The `source.type: dbt` connector uses
`catalog.json` as the authoritative source of table/column metadata and does not require
a live Presto connection for schema discovery. Pass 1 only ensures the service entry
exists for the profiler (Pass 4) to reference.

### 4.3 Live path: dbt → Manta (CPD)

```
  1.  bin/demo dbt run
      └─ after the run, scripts/lineage/emit_openlineage.py reads
         target/manifest.json + run_results.json and builds OpenLineage events

  2.  events are posted to each backend that is up, in order:
        Manta   →  OPENLINEAGE_MANTA_URL  (IBM Manta on CPD)
        Marquez →  OPENLINEAGE_URL        (section 4.1)

  3.  result line:  lineage: manta=... marquez=...   (.state/lineage.json)
```

Manta is not fed by `bin/demo om-ingest`; OpenMetadata (section 4.2) reads the dbt
artifacts instead. Services start with `bin/demo docker up`.

---

## 5. Medallion Metadata Columns

Every table in every layer carries underscore-prefixed metadata columns that form
a **complete audit chain** from raw CSV landing through gold aggregation. These are
**not** business columns — they are purely operational, surfaced in Metabase's
"Overview" and "Bronze" dashboard cards.

### 5.1 Bronze — ingestion audit trail

Set once at `SELECT` time by the bronze dbt model. Never modified downstream.

| Column | SQL expression | Example value | Purpose |
|---|---|---|---|
| `_ingested_at` | `current_timestamp` | `2026-04-15 08:00:31.000` | Exact moment this row was loaded into the bronze table |
| `_source_file` | string literal | `'cpdctl/raw_babtec_complaints.csv'` | Which file/feed delivered this row |
| `_ingest_batch_id` | `cast(date_format(current_date, '%Y%m%d') as varchar)` | `'20260415'` | Which pipeline run / daily batch this row belongs to |

**Rules:**
- These columns are **set once** at bronze and **never overwritten** in silver or gold.
- For sub-daily (hourly) ingestion, extend the format:
  ```sql
  cast(date_format(current_timestamp, '%Y%m%d%H%i') as varchar) as _ingest_batch_id
  -- e.g. '202604150800' for the 8am run
  ```
- They are validated by `not_null` dbt tests in [`bronze/schema.yml`](https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc/blob/main/01-dbt/models/bronze/schema.yml).

**Demo queries:**
```sql
-- How many rows per batch?
SELECT _ingest_batch_id, _source_file, COUNT(*) AS rows
FROM dbt_demo_bronze.bronze_sap_production_orders
GROUP BY _ingest_batch_id, _source_file ORDER BY _ingest_batch_id DESC;

-- Which file introduced a suspicious article?
SELECT _source_file, _ingested_at, ART_NR
FROM dbt_demo_bronze.bronze_babtec_complaints
WHERE ART_NR = '683362.0' ORDER BY _ingested_at;
```

### 5.2 Silver — cleansing + lineage passthrough

Silver **passes through all three bronze columns unchanged** and adds one new column.

| Column | Origin | What it means |
|---|---|---|
| `_ingested_at` | Bronze passthrough | Original bronze landing timestamp — unchanged |
| `_source_file` | Bronze passthrough | Original source file path — unchanged |
| `_ingest_batch_id` | Bronze passthrough | Original batch ID — unchanged |
| `_transformed_at` | **Added in silver** | When the silver cleansing/enrichment run executed |

**Why pass bronze columns through to silver?**

**1. JOIN debugging across sources.**
`silver_babtec_complaints` joins `silver_sap_production_orders` on `order_number`. If a
complaint arrived in batch `20260415` but its referenced order only arrived in
batch `20260416`, the join silently produces no rows until the next silver run.
With `_ingest_batch_id` visible on both sides:
```sql
SELECT c._ingest_batch_id AS complaint_batch,
       o._ingest_batch_id AS order_batch,
       c.complaint_number
FROM dbt_demo_silver.silver_babtec_complaints c
LEFT JOIN dbt_demo_silver.silver_sap_production_orders o
       ON c.order_number = o.order_number
WHERE o.order_number IS NULL   -- join miss
LIMIT 20;
-- If complaint_batch < order_batch, the order hasn't landed yet — wait for next run.
```

**2. Incremental silver rebuild.**
Silver can be re-processed from bronze without reading the entire bronze table:
```sql
-- Only reprocess rows from the last 2 days of bronze
WHERE _ingest_batch_id >= '20260413'
```

**3. Pipeline latency measurement.**
`_ingested_at` (when bronze landed) vs `_transformed_at` (when silver ran) = pipeline lag.
The Metabase "Silver: Metadata Lineage Passthrough Check" card shows this gap
across all four silver tables.

**4. `try_cast()` failure forensics.**
If a `try_cast(REK_ANGELEGT_AM as date)` suddenly returns `null` for a batch,
`_transformed_at` on those rows tells you which silver run introduced the problem.

### 5.3 Gold — compute freshness only

Gold aggregations **do not carry row-level lineage**. One gold row represents
hundreds of silver rows from multiple batches, so `_ingest_batch_id` has no
meaningful single value at aggregate granularity.

| Column | SQL expression | Purpose |
|---|---|---|
| `_computed_at` | `current_timestamp` | When was this aggregation computed / last refreshed? |

**Gold VIEWs vs TABLEs:**

| Table | Materialization | `_computed_at` |
|---|---|---|
| `gold_production_quality_kpi` | TABLE (PARQUET, partitioned) | Stamped at the last `dbt run` insert time |
| `gold_complaint_analysis` | VIEW | = query execution time (always `CURRENT_TIMESTAMP`) |
| `gold_machine_availability` | VIEW | = query execution time (always `CURRENT_TIMESTAMP`) |

**Use `_computed_at` to answer:** "Is this KPI stale? Rebuild gold if it's older than my SLA."
To debug a bad KPI value, drill down: `gold.reporting_month` → `silver.order_registration_date` partition → `bronze._ingest_batch_id`.

### 5.4 Column summary table

| Column | Bronze | Silver | Gold | Notes |
|---|---|---|---|---|
| `_ingested_at` | Set | Passed through | Dropped | Row-level bronze landing timestamp |
| `_source_file` | Set | Passed through | Dropped | Source file path from the feed |
| `_ingest_batch_id` | Set | Passed through | Dropped | Daily (or sub-daily) batch identifier |
| `_transformed_at` | n/a | Added | Dropped | When silver cleansing/enrichment ran |
| `_computed_at` | n/a | n/a | Added | When gold aggregation was computed |

---

## 6. Timely / Incremental Ingestion Pattern

This project's bronze models stamp `_ingest_batch_id` as `YYYYMMDD` by default —
one batch per calendar day. For multiple intra-day loads (e.g. hourly SAP deltas):

### Batch ID granularity

| Frequency | Expression | Example |
|---|---|---|
| Daily | `date_format(current_date, '%Y%m%d')` | `'20260415'` |
| Hourly | `date_format(current_timestamp, '%Y%m%d%H')` | `'2026041508'` |
| 15-min | `date_format(current_timestamp, '%Y%m%d%H%i')` | `'202604150815'` |

### The incremental rebuild chain

```
  New delta file arrives
       │
       ▼
  [BRONZE]  append new rows with fresh _ingest_batch_id
       │     _ingested_at = now
       │
       ▼
  [SILVER]  filter WHERE _ingest_batch_id >= last_processed_batch
       │     pass through _ingested_at, _source_file, _ingest_batch_id
       │     stamp _transformed_at = now
       │
       ▼
  [GOLD]    re-aggregate only affected reporting_month partitions
            stamp _computed_at = now
       │
       ▼
  [METABASE] queries see fresh data immediately
```

### Concrete end-to-end timing example

| Clock | Event | `_ingested_at` | `_transformed_at` | `_computed_at` |
|---|---|---|---|---|
| 08:00 | Morning SAP delta file lands in MinIO | — | — | — |
| 08:05 | `dbt run` (bronze layer) | `08:00:31` written | — | — |
| 08:10 | `dbt run` (silver layer) | passed through | `08:10:12` | — |
| 08:12 | `dbt run` (gold layer) | — | — | `08:12:04` |
| 08:13 | Metabase dashboard opens | fresh | fresh | fresh |
| 12:00 | Midday SAP delta file arrives | — | — | — |
| 12:05 | `dbt run` (bronze) | `12:00:18` new rows | — | — |
| 12:10 | `dbt run` (silver) | passed through | `12:10:33` | — |
| 12:12 | `dbt run` (gold) | — | — | `12:12:01` |

**Key insight:** `_ingested_at` on a silver row always shows when the row first
landed in bronze — not when silver was built. This lets you measure the true
end-to-end latency: source system → bronze → silver → gold → dashboard.

### Idempotency and re-ingestion detection

If the same CSV file is re-loaded (e.g. after a pipeline failure):
- Bronze rows get a new `_ingested_at` but the same `_ingest_batch_id` (same day).
- Silver's `WHERE _ingest_batch_id >= last_processed` picks them up and re-processes.
- Gold is rebuilt for the affected months.
- To detect duplicates before promoting to silver:
  ```sql
  SELECT _ingest_batch_id, COUNT(*) AS bronze_rows,
         COUNT(DISTINCT "AuftragsNummer") AS distinct_orders
  FROM dbt_demo_bronze.bronze_sap_production_orders
  WHERE _ingest_batch_id = '20260415'
  GROUP BY _ingest_batch_id;
  -- if bronze_rows >> typical_daily_volume, a re-ingest may have occurred
  ```

---

## 7. Quick-Start Commands

### Full stack (all services)

```bash
# Start everything
docker compose -f docker/docker-compose.yml up -d

# Lightweight (Marquez + Metabase only — skip heavy OM)
docker compose -f docker/docker-compose.yml up -d \
  marquez-db marquez-api marquez-web \
  metabase-db metabase metabase-provision

# Stop and remove (keep volumes)
docker compose -f docker/docker-compose.yml down

# Destroy everything including all data
docker compose -f docker/docker-compose.yml down -v
```

### dbt pipeline

```bash
# Run the full medallion pipeline (bronze → silver → gold)
bin/demo dbt run

# Generate dbt docs/artifacts for lineage ingestion
bin/demo dbt docs generate

# Run dbt tests
bin/demo dbt test
```

### Lineage ingestion

```bash
# Push tables + dbt lineage into OpenMetadata (requires OM running + dbt artifacts)
bin/demo dbt docs generate
bin/demo om-ingest

# Re-send the last dbt run's OpenLineage events to Manta and Marquez
.venv/bin/python scripts/lineage/emit_openlineage.py --project-dir 01-dbt
```

### Verifying Marquez

```bash
# Check Marquez namespaces
curl -s http://localhost:5020/api/v1/namespaces | python3 -m json.tool

# Mint an OM ingestion-bot token manually
python3 docker/openmetadata/ingestion/get_om_token.py
```

---

## 8. Port Conflict Reference

This project uses a dedicated port range to avoid conflicts with the sibling
project `ibmas-watsonxdata-dbt`:

| Port | Service | Note |
|---|---|---|
| `5020` | marquez-api | — |
| `5022` | marquez-api admin | — |
| `3002` | marquez-web | — |
| `3003` | metabase | — |
| `8595` | openmetadata-server | — |
| `8596` | openmetadata-server admin | — |
| `8097` | om-ingestion (Airflow) | — |
| `9230` | om-elasticsearch | — |
| `9330` | om-elasticsearch transport | — |

Ports **reserved by macOS / OrbStack** (never use): `5000` (AirPlay), `5001`/`5011` (OrbStack Apple Silicon).

The sibling project `ibmas-watsonxdata-dbt` uses: `5010`, `5012`, `3001`, `3000`, `8082`, `8585`, `8080`, `9200`, `3306`.
