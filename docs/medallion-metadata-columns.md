# Medallion Layer Metadata Columns — Design Guide

This page explains the audit columns that start with an underscore: why each layer carries specific ones, how they survive joins and aggregations, and how you could extend the pattern. It is for readers who read the tables and wonder where `_ingested_at` comes from. See [column mapping](architecture/column-mapping.md) for the full column list and the [data model](architecture/data-model.md) for the tables.

> **See also:** [Technology stack](architecture/tech-stack.md) and [Local services](operations/local-services.md) for the
> service map, and [Lineage](lineage/openlineage.md) for the Marquez integration.

This document is a focused reference on the `_` metadata columns — **why** each
layer carries specific columns, how they survive joins and aggregations, and how
the pattern scales to multiple daily ingests (incremental / timely loading).

---

## The Four Data Domains

| Source System | Raw seed | Bronze table | Silver table | Gold table/view |
|---|---|---|---|---|
| SAP Production Orders | `raw_sap_production_orders` (5,552 rows) | `bronze_sap_production_orders` | `silver_sap_production_orders` | `gold_production_quality_kpi` |
| SAP Operations (routings) | `raw_sap_operations` (66,496 rows) | `bronze_sap_operations` | `silver_sap_operations` | _(joined into gold KPIs)_ |
| Babtec Quality Complaints | `raw_babtec_complaints` (2,329 rows) | `bronze_babtec_complaints` | `silver_babtec_complaints` | `gold_complaint_analysis` |
| OPC-UA Machine States | `raw_opcua_component_states` (1,000 rows) | `bronze_opcua_component_states` | `silver_opcua_component_states` | `gold_machine_availability` |

---

## Metadata Columns Per Layer

### Bronze — the ingestion audit trail

Every bronze table adds **exactly three** underscore-prefixed columns at `SELECT` time:

| Column | Type | Value | Purpose |
|---|---|---|---|
| `_ingested_at` | `TIMESTAMP` | `current_timestamp` | When was this row physically loaded? |
| `_source_file` | `VARCHAR` | `'cpdctl/raw_babtec_complaints.csv'` (etc.) | Which file/feed introduced this row? |
| `_ingest_batch_id` | `VARCHAR` | `date_format(current_date, '%Y%m%d')` → `'20260415'` | Which pipeline run loaded this batch? |

**Rules:**
- These columns are **set once at bronze** and **never overwritten**.
- No business logic touches them — they are purely operational.
- If you re-run the same batch (idempotent re-ingest), `_ingest_batch_id` lets
  you detect the duplicate before promoting to silver.

**Demo queries that use bronze metadata:**
```sql
-- How many rows landed today?
SELECT _ingest_batch_id, COUNT(*) AS rows
FROM dbt_lh_02_bronze.bronze_sap_production_orders
GROUP BY _ingest_batch_id ORDER BY _ingest_batch_id DESC;

-- Which file introduced a suspicious article number?
SELECT _source_file, _ingested_at, ART_NR
FROM dbt_lh_02_bronze.bronze_babtec_complaints
WHERE ART_NR = '683362.0'
ORDER BY _ingested_at;
```

---

### Silver — cleansing audit + lineage passthrough

Silver tables **pass through all three bronze columns unchanged** and add one more:

| Column | Carried from | Value | Purpose |
|---|---|---|---|
| `_ingested_at` | Bronze (unchanged) | original bronze timestamp | Preserve original landing time |
| `_source_file` | Bronze (unchanged) | original bronze path | Preserve source identity |
| `_ingest_batch_id` | Bronze (unchanged) | original batch ID | Enable incremental silver rebuild |
| `_transformed_at` | Added in Silver | `current_timestamp` | When was the cleansing / enrichment run? |

**Why pass bronze columns through to silver?**

1. **JOIN debugging** — when you join `silver_babtec_complaints` ↔ `silver_sap_production_orders`
   you need to know which batch each side of the join came from. If the complaint
   arrived in batch `20260415` but the order it references is only in batch `20260416`,
   the join will silently miss rows until the next silver transform.

2. **Incremental rebuild** — silver can be rebuilt from bronze by filtering:
   ```sql
   WHERE _ingest_batch_id >= '20260414'
   -- only reprocess rows from the last 2 days of bronze
   ```

3. **Data quality debugging** — `_transformed_at` tells you exactly when the
   silver cleansing ran. If a `try_cast()` failure rate spiked after a certain
   `_transformed_at`, you know which transformation run introduced bad casts.

**Example: tracking a bad row from bronze through silver**
```sql
-- Bronze: find the raw record
SELECT autoIncID, AuftragsMenge, _ingest_batch_id, _ingested_at
FROM dbt_lh_02_bronze.bronze_sap_production_orders
WHERE autoIncID = 5552;

-- Silver: verify it survived and how it was cast
SELECT order_row_id, order_quantity, _ingest_batch_id, _ingested_at, _transformed_at
FROM dbt_lh_03_silver.silver_sap_production_orders
WHERE order_row_id = 5552;
-- _ingested_at should match bronze; _transformed_at will be later
```

---

### Gold — compute freshness only

Gold aggregations **do NOT carry row-level lineage** because the concept is undefined
at aggregate granularity (one gold row represents N silver rows from M batches).

| Column | Value | Purpose |
|---|---|---|
| `_computed_at` | `current_timestamp` | When was this aggregation computed? |

**Why NOT propagate `_ingest_batch_id` to gold?**

- A gold row for `plant_id=4000, reporting_month=2026-04-01, order_type=BP01`
  aggregates hundreds of silver rows that span multiple ingest batches.
  `_ingest_batch_id` has no meaningful single value at this granularity.
- Use `_computed_at` to answer "is this KPI stale?" (rebuild gold if
  `_computed_at` is older than your SLA).
- To debug a bad KPI value, drill down from gold → silver using the
  `reporting_month` partition and the order identifiers.

**Note on gold VIEWs vs TABLEs:**
- `gold_complaint_analysis` and `gold_machine_availability` are **VIEWs** —
  they recompute on every query so `_computed_at` = query time.
- `gold_production_quality_kpi` is a **TABLE** — it has a single
  `_computed_at` stamped when the last `dbt run` inserted those rows.

---

## Timely / Incremental Ingestion Pattern

This pattern supports intra-day ingestion (e.g. hourly delta files from SAP).

### Batch ID granularity

For **daily** loads:
```text
_ingest_batch_id = date_format(current_date, '%Y%m%d')   -- e.g. '20260415'
```

For **sub-daily** (hourly, 15-min) loads, override in the bronze model:
```sql
cast(date_format(current_timestamp, '%Y%m%d%H%i') as varchar) as _ingest_batch_id
-- e.g. '202604151200' for noon run
```

### The incremental rebuild chain

```text
New file arrives  →  bronze appended (new _ingest_batch_id)
                  ↓
Silver incremental:  MERGE/INSERT WHERE _ingest_batch_id > last_processed
                  ↓  (silver _transformed_at stamped NOW)
Gold re-partition:   re-aggregate only affected month partitions
                  ↓  (gold _computed_at stamped NOW)
Metabase queries:   see fresh data immediately
```

### Concrete timeline example

| Time | Event | bronze `_ingested_at` | silver `_transformed_at` | gold `_computed_at` |
|---|---|---|---|---|
| 08:00 | Morning SAP delta file | `2026-04-15 08:00` | — | — |
| 08:05 | dbt bronze run | written | — | — |
| 08:10 | dbt silver run | passthrough | `2026-04-15 08:10` | — |
| 08:12 | dbt gold run | — | passthrough | `2026-04-15 08:12` |
| 12:00 | Midday SAP delta file | `2026-04-15 12:00` | — | — |
| 12:05 | dbt bronze run | new rows written | — | — |
| 12:10 | dbt silver run | new rows | `2026-04-15 12:10` | — |
| 12:12 | dbt gold run | — | — | `2026-04-15 12:12` |

**Key insight:** every row in silver always carries the timestamp of **when it
was first landed in bronze** (`_ingested_at`), not when silver was built.
This lets you audit how long each delta took to flow from source to gold.

---

## Metadata Column Summary Table

| Column | Bronze | Silver | Gold | Notes |
|---|---|---|---|---|
| `_ingested_at` | Set | Passed through | Not carried | Row-level bronze landing time |
| `_source_file` | Set | Passed through | Not carried | Source file path |
| `_ingest_batch_id` | Set | Passed through | Not carried | Batch/load run identifier |
| `_transformed_at` | n/a | Added | Not carried | When silver cleansing ran |
| `_computed_at` | n/a | n/a | Added | When gold aggregation ran |

---

## How Lineage Tools See These Columns

The three lineage tools in this stack each see the metadata columns differently:

| Tool | How it sees metadata columns | Where to look |
|---|---|---|
| **Marquez** (`:3002`) | Not visible in the lineage graph — Marquez tracks job inputs/outputs at the dataset level, not individual column values. But `_ingest_batch_id` in bronze is what identifies which dbt "run" produced a dataset, matching the Marquez run ID in the UI. | Marquez Web → namespace `dbt_lh` → job `bronze_babtec_complaints` → run history |
| **OpenMetadata** (`:8595`) | After `run-ingestion.sh` Pass 1 (table discovery), OM shows `_ingested_at`, `_source_file`, `_ingest_batch_id` as columns with their dbt descriptions from `schema.yml`. Pass 2 (dbt lineage) adds column-level lineage showing `_ingested_at` flows from `bronze_babtec_complaints._ingested_at` → `silver_babtec_complaints._ingested_at`. | OM → Data Assets → `dbt_lh_03_silver.silver_babtec_complaints` → column `_ingested_at` → Lineage tab |
| **Metabase** (`:3003`) | The "Metadata Freshness" and "Lineage Passthrough" charts in the Overview dashboard query these columns directly, making pipeline health visible as a BI chart rather than a catalog tool. | ` Medallion — Medallion Lakehouse Overview` dashboard |

### Column lineage chain in OpenMetadata

```text
bronze_babtec_complaints._ingested_at
    → silver_babtec_complaints._ingested_at          (passthrough)
        (silver_babtec_complaints._transformed_at)   (new in silver, no upstream)

bronze_sap_production_orders._ingest_batch_id
    → silver_sap_production_orders._ingest_batch_id   (passthrough)
        (gold_production_quality_kpi does NOT carry this — dropped at aggregation)
```

The [dbt](https://docs.getdbt.com/) `schema.yml` column descriptions for `_ingested_at`, `_source_file`,
and `_ingest_batch_id` appear in [OpenMetadata](https://docs.open-metadata.org/) after ingestion,
so any analyst clicking on a silver column can immediately read its purpose.

---

## Metabase Dashboard — Metadata Visibility

The ` Medallion — Medallion Lakehouse Overview` dashboard includes dedicated
charts that make this metadata visible:

| Chart | What it shows |
|---|---|
| **Metadata Freshness: Last Ingest Batch per Table** | `MAX(_ingest_batch_id)` and `MAX(_ingested_at)` per bronze table — tells you if any source stopped delivering data |
| **Silver: Metadata Lineage Passthrough Check** | Compares `_ingested_at` (original bronze time) vs `_transformed_at` (silver build time) — the gap is your pipeline latency |
| **Gold: Compute Freshness (_computed_at)** | `MAX(_computed_at)` per gold table — tells you how stale the KPIs are |
| **Bronze layer raw tables** | Each domain dashboard has a bronze table card that exposes `_ingested_at`, `_source_file`, `_ingest_batch_id` side-by-side with business columns |

---

## Standard for New Tables

When adding a new data source to the medallion pipeline:

**Bronze model — always add:**
```sql
current_timestamp                                    as _ingested_at,
'path/to/source_file.csv'                            as _source_file,
cast(date_format(current_date, '%Y%m%d') as varchar) as _ingest_batch_id
```

**Silver model — always passthrough + add:**
```sql
-- from bronze CTE:
_ingested_at,
_source_file,
_ingest_batch_id,
-- new in silver:
current_timestamp as _transformed_at
```

**Gold model — only freshness:**
```sql
current_timestamp as _computed_at
```

This pattern is enforced by dbt schema tests (`not_null` on all `_` columns at bronze)
and visible in the `bronze/schema.yml` and `gold/schema.yml` column definitions.

Product documentation: [cpdctl](https://github.com/IBM/cpdctl), [Marquez](https://marquezproject.ai/docs/quickstart), [Metabase](https://www.metabase.com/docs/latest/).
