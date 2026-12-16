# SQL Query Reference

Step 9 of 9: Ask your own questions. Dashboards answer the questions somebody thought of in advance; SQL answers the rest. This page collects queries you can paste into the [watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata) query workspace or any Presto client, each with the question it answers, the real result and what the result means. It is the last step of the walkthrough: you now know the data, the tables, their meaning, their origin and how they are reported. Where to go next is below.

The settings used on this page live in `.env`; the complete file is in the [Full .env example](../configure.md#full-env-example).

Each query answers a question, and each is followed by **what you get back** and
**what it means**, because a number without an interpretation is not an answer.

## Connecting

| Setting | Value |
|---------|-------|
| Host | `$WXD_HOST` (from `.env`) |
| Port | `443` |
| Catalog | `iceberg_data` |
| User | `ibmlhapikey_<cpd-admin-user>` |
| Password | `$WXD_API_KEY` |

Table names are always fully qualified: `iceberg_data.dbt_lh_<NN_layer>.<table>`.

---

## Start here: is the data trustworthy?

Run this before believing anything else. It compares row counts at every layer
of one entity.

```sql
SELECT layer, cnt FROM (
  SELECT 'raw'    AS layer, count(*) AS cnt, 1 AS o FROM iceberg_data.dbt_lh_01_raw.raw_sap_production_orders
  UNION ALL SELECT 'bronze', count(*), 2 FROM iceberg_data.dbt_lh_02_bronze.bronze_sap_production_orders
  UNION ALL SELECT 'silver', count(*), 3 FROM iceberg_data.dbt_lh_03_silver.silver_sap_production_orders
  UNION ALL SELECT 'gold',   count(*), 4 FROM iceberg_data.dbt_lh_04_gold.gold_production_quality_kpi
) t ORDER BY o;
```

**You get back**

| layer | cnt |
|---|---|
| raw | 5552 |
| bronze | 5552 |
| silver | 5552 |
| gold | 240 |

**What it means.** Raw, Bronze and Silver must be **identical** — those layers
rename, cast and enrich but never filter. If Bronze is smaller than Raw, the
ingest dropped rows. Gold is *expected* to be much smaller because it groups by
plant, month and order type: 5,552 orders collapse into 240 summary rows. A Gold
count close to Silver would mean the grouping is broken.

---

## Production

### Which plant is losing the most material?

```sql
SELECT plant_id,
       count(*)                                     AS months,
       round(avg(avg_unplanned_scrap_rate) * 100, 2) AS unplanned_pct,
       round(avg(on_time_delivery_pct)     * 100, 1) AS otd_pct
FROM iceberg_data.dbt_lh_04_gold.gold_production_quality_kpi
GROUP BY plant_id
ORDER BY unplanned_pct DESC;
```

**You get back**

| plant_id | months | unplanned_pct | otd_pct |
|---|---|---|---|
| 4000 | 54 | 10.90 | 79.0 |
| 1000 | 37 | 2.99 | 78.7 |
| 2000 | 52 | 1.95 | 76.6 |
| 3000 | 52 | 1.68 | 74.6 |
| 5000 | 29 | 0.96 | 72.4 |

**What it means.** *Unplanned* scrap is material destroyed beyond what the
routing budgeted for — the directly addressable loss. Plant 4000 sits at 10.9%,
roughly **3.6× the next worst plant**, and that gap is far too large to be
noise; it points at a specific process or tooling problem rather than general
variation.

Note the two columns move independently: 4000 has the *best* on-time delivery
(79.0%) and the worst scrap. That is a coherent story, not a contradiction — a
plant can hit its dates by running material twice. Judging it on delivery alone
would hide the cost.

`months` is the number of plant/month/order-type rows behind each average.
Plant 5000's 29 is thin enough that its figure is less stable than 4000's 54.

### Where inside a plant is the scrap happening?

Gold answers *which plant*; Silver answers *which work centre*.

```sql
SELECT work_center,
       count(*)                                AS operations,
       sum(scrap_qty_for_operation)            AS scrap_qty,
       round(avg(scrap_qty_for_operation), 2)  AS avg_scrap_per_op,
       round(avg(scrap_rate_operation) * 100, 2) AS avg_scrap_pct
FROM iceberg_data.dbt_lh_03_silver.silver_sap_operations
WHERE scrap_qty_for_operation > 0
GROUP BY work_center
ORDER BY scrap_qty DESC
LIMIT 15;
```

**What it means.** Ranking by total scrap alone just finds the busiest station.
`avg_scrap_per_op` normalises by how many operations the centre ran, and
`avg_scrap_pct` goes further — it is scrap as a share of the quantity actually
worked, so a centre handling small batches is comparable to one handling large
ones. A centre high on percentage but low on volume is a process fault; high on
both is where the money is.

### Which orders were late, and by how much?

```sql
SELECT order_number, plant_id, order_type,
       planned_end_date, last_feedback_date,
       delivery_delay_days
FROM iceberg_data.dbt_lh_03_silver.silver_sap_production_orders
WHERE delivery_delay_days > 0
ORDER BY delivery_delay_days DESC
LIMIT 20;
```

**What it means.** `delivery_delay_days` is positive when the last feedback came
after the planned end — negative means early. Orders with a `null` here have no
feedback date at all: unknown, not on time. That distinction is why the Gold KPI
divides by `orders_with_delay_data` rather than `total_orders`.

---

## Quality

### How big is the open complaint backlog?

```sql
SELECT complaint_status,
       count(*)                    AS complaints,
       round(avg(resolution_days), 1) AS avg_days
FROM iceberg_data.dbt_lh_04_gold.gold_complaint_analysis
GROUP BY complaint_status
ORDER BY complaints DESC;
```

**You get back**

| complaint_status | complaints | avg_days |
|---|---|---|
| Abgeschlossen *(closed)* | 1260 | 8.3 |
| In Bearbeitung *(in progress)* | 1069 | 3.9 |

**What it means.** 1,069 of 2,329 complaints — **46%** — are still open. The
`avg_days` column is the trap here: open complaints show a *lower* average (3.9)
than closed ones (8.3), which looks like the team is getting faster. It is not.
For an open complaint the clock is still running, so 3.9 days is "age so far",
not "time to resolve". Only the closed figure is a resolution time.

Status values are the source system's German terms, deliberately preserved —
see [Governance Artifacts](../governance/artifacts.md) for why terms keep their
source-system names.

### Which defects repeat?

```sql
SELECT failure_mode_code, failure_mode_description,
       count(*) AS complaints
FROM iceberg_data.dbt_lh_04_gold.gold_complaint_analysis
WHERE failure_mode_code IS NOT NULL
GROUP BY failure_mode_code, failure_mode_description
ORDER BY complaints DESC
LIMIT 20;
```

**What it means.** This is a Pareto. If the top few modes carry most of the
volume, you have a small number of fixable defects. If the counts are flat, the
problem is process-wide and chasing individual modes will not move the total.

### Do complaints trace back to real orders?

```sql
SELECT count(*)                                          AS complaints,
       count(order_number)                               AS with_order,
       round(100.0 * count(order_number) / count(*), 1)  AS pct_linked
FROM iceberg_data.dbt_lh_04_gold.gold_complaint_analysis;
```

**What it means.** This is the integrity check behind the whole quality board.
Every complaint that resolves to a production order inherits that order's plant,
type and dates — which is what makes "complaint rate per plant" possible. If
`pct_linked` drops, the per-plant and per-order-type breakdowns silently become
unrepresentative.

---

## Machines

### Where does machine time actually go?

```sql
SELECT most_frequent_state,
       count(*)                          AS component_days,
       round(sum(total_duration_minutes) / 60.0, 1) AS hours,
       round(avg(availability_pct), 1)   AS avg_availability_pct
FROM iceberg_data.dbt_lh_04_gold.gold_machine_availability
GROUP BY most_frequent_state
ORDER BY hours DESC;
```

**What it means.** Read this as a data-readiness check, not a performance
report. The OPC-UA feed carries roughly one interval per component, which is far
too little to rank machines by availability — a single sample per machine would
produce an authoritative-looking league table built on nothing. The state mix is
supportable; a ranking is not.

---

## Audit and traceability

### When did each layer last load?

```sql
SELECT 'bronze' AS layer, max(_ingested_at)   AS last_load
FROM iceberg_data.dbt_lh_02_bronze.bronze_sap_production_orders
UNION ALL
SELECT 'silver', max(_transformed_at)
FROM iceberg_data.dbt_lh_03_silver.silver_sap_production_orders
UNION ALL
SELECT 'gold',   max(_computed_at)
FROM iceberg_data.dbt_lh_04_gold.gold_production_quality_kpi;
```

**What it means.** These three timestamps must ascend. Fresh Bronze with stale
Gold means the ingest ran but the transform did not — the dashboards are showing
yesterday's numbers over today's data, which is the most dangerous failure mode
because nothing looks broken.

### Which batch delivered a suspicious row?

```sql
SELECT _ingest_batch_id, _source_file,
       count(*)          AS orders,
       min(_ingested_at) AS first_seen
FROM iceberg_data.dbt_lh_03_silver.silver_sap_production_orders
WHERE plant_id = 4000
GROUP BY _ingest_batch_id, _source_file
ORDER BY first_seen DESC;
```

**What it means.** Silver deliberately carries Bronze's `_ingest_batch_id` and
`_source_file` through unchanged, so any Silver row can still be traced to the
file that delivered it. Gold cannot answer this — one Gold row summarises many
Silver rows, so "which batch?" has no single answer. Batch-level debugging
always happens at Silver. See
[Column Mapping](../architecture/column-mapping.md#the-metadata-columns).

### What did the source data look like before cleaning?

```sql
SELECT auftragsnummer, erfassungsdatum, geplanterendtermin, auftragsmenge
FROM iceberg_data.dbt_lh_02_bronze.bronze_sap_production_orders
LIMIT 10;
```

**What it means.** Bronze keeps the German column names and stores dates as
`varchar` on purpose, so it can be compared byte-for-byte against the source
file. Run the same query against `silver_sap_production_orders` to see the same rows
with English names and real `date` types — the clearest one-minute demonstration
of what the Silver layer is for.

---

## Cross-checking the two engines

The [dbt](https://docs.getdbt.com/) and [Spark](https://spark.apache.org/docs/latest/) paths build the same Gold marts independently. They should
agree exactly.

```sql
SELECT
  (SELECT count(*) FROM iceberg_data.dbt_lh_04_gold.gold_production_quality_kpi)        AS dbt_rows,
  (SELECT count(*) FROM iceberg_data.spark_lh_04_gold.spark_gold_production_quality_kpi) AS spark_rows;
```

For a real comparison, count the rows that differ rather than just the totals:

```sql
WITH d AS (SELECT plant_id, reporting_month, order_type, total_orders
           FROM iceberg_data.dbt_lh_04_gold.gold_production_quality_kpi),
     s AS (SELECT plant_id, reporting_month, order_type, total_orders
           FROM iceberg_data.spark_lh_04_gold.spark_gold_production_quality_kpi)
SELECT (SELECT count(*) FROM (SELECT * FROM d EXCEPT SELECT * FROM s)) AS only_in_dbt,
       (SELECT count(*) FROM (SELECT * FROM s EXCEPT SELECT * FROM d)) AS only_in_spark;
```

**What it means.** Both counts must be `0`. Matching row *totals* prove nothing —
during development every layer had identical counts while 473 of 1,000 rows held
different values. Only a two-way `EXCEPT` catches that.

---

## A Presto limitation to know

This deployment fails any query that resolves **two Presto views**, with
`Multiple entries with same key: AccessControlInfo{...}`. Reading the same table
twice in one query — a self-join, or `IN (SELECT ... FROM same_table)` — trips
the same defect.

A view plus any number of base tables is fine; two views together are not.

```sql
-- Fails: gold_complaint_analysis and gold_machine_availability are both views
SELECT * FROM iceberg_data.dbt_lh_04_gold.gold_complaint_analysis  a
JOIN   iceberg_data.dbt_lh_04_gold.gold_machine_availability b ON ...;
```

Rank or filter off a CTE instead of self-joining. `gold_production_quality_kpi`
is a base table, so it joins to either view without trouble.

---

Back: [Report on it](metabase.md) · Next: [Check that it works](../verify.md) or go deeper with the [command reference](../reference/commands.md)
