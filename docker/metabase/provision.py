#!/usr/bin/env python3
# -----------------------------------------------------------------------------
#  provision.py — auto-provision Metabase for the Medallion Lakehouse demo
#
#  Location  : docker/metabase/provision.py
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : Medallion Lakehouse — dbt + IKC demo
#  Author    : Alexander Seelert
# -----------------------------------------------------------------------------
"""Auto-provision Metabase for the Medallion Lakehouse medallion demo.

WHAT & WHY
  Removes the manual click-through of Metabase's first-run wizard and creates
  the demo's dashboards from a single declarative catalogue.

  Concretely it:
    1. Creates the first admin user (MB_SETUP_EMAIL / MB_SETUP_PASSWORD).
    2. Adds the watsonx.data Presto data source so the iceberg_data catalog
       and its medallion schemas are browsable immediately.
    3. Removes Metabase's bundled sample content (the "E-commerce Insights"
       dashboard and the SQLite "Sample Database") so a workshop visitor sees
       only Manufacturing material. Set MB_KEEP_SAMPLE_CONTENT=true to keep it.
    4. Reconciles the charts and dashboards below:
         · "Medallion — Complaint and Quality Analysis"      (9 charts)
         · "Medallion — Production and Plants"               (7 charts)
         · "Medallion — Machine States"                      (5 charts)
         · "Medallion — Pipeline Health and Data Quality"    (6 charts)
         · "Medallion — Medallion Story: Bronze to Gold"     (9 charts, 3x3 grid)
    5. All charts use the most appropriate visualisation type for the data
       (bar, stacked bar, line, area, pie/donut, scatter, table).

DECLARATIVE, NOT CREATE-ONLY
  The catalogue in this file is the source of truth. On every run a card is
  created if missing, updated in place if any field drifted, and archived if
  the catalogue dropped it. Dashboards are laid out from scratch each run.
  Editing a query here therefore takes effect on the next provision — which
  was NOT true of earlier revisions, where an existing card was skipped and
  retired cards accumulated forever. Cards authored by hand in the Metabase UI
  are never touched; only names matching MANAGED_CARD_PREFIXES are ours.

WHAT THE CHARTS ARE BUILT FROM
  The card catalogue was rebuilt from the source-data profile in
  docs/consume/source-data-profile.md (regenerate it with
  scripts/analysis/profile_seeds.py). That profile established which columns
  actually carry signal and which carry defects; cards the data cannot support
  were dropped rather than reworded, and the known defects are guarded in SQL.
  See the comment above the catalogue for the specific guards.

MEDALLION METADATA COLUMNS — DESIGN RATIONALE
  Every layer carries lineage metadata. These columns are KEPT through all three
  layers so that any downstream analyst can always answer:

    "When was this row first ingested, which batch loaded it, and what source
     file did it come from?"

  Bronze (_ingested_at, _source_file, _ingest_batch_id)
    • Set at ingest time by the bronze SELECT. Never modified.
    • Enables: "show me all rows from yesterday's batch", "which file introduced
      this anomaly", idempotent re-ingestion detection.

  Silver (_transformed_at passthrough of bronze cols)
    • _ingested_at, _source_file, _ingest_batch_id passed through unchanged
      so JOINs in silver still carry the audit trail.
    • _transformed_at added (when was the cleansing/enrichment run).
    • Critical for MULTIPLE DAILY INGESTS: if source delivers a delta every
      hour, _ingest_batch_id lets you confirm "all today's delta files arrived"
      and _ingested_at lets you pinpoint which load introduced bad data.

  Gold (_computed_at)
    • Aggregation blurs row-level lineage by design (one gold row = N silver rows).
    • _computed_at tells you when the aggregation was last run.
    • _ingest_batch_id is NOT propagated to gold; it would be meaningless on an
      aggregate (which batch? the latest? all?). Use the silver layer for
      batch-level debugging.

  TIMELY / INCREMENTAL INGESTION PATTERN
    Each new file appended to bronze gets a fresh _ingest_batch_id (YYYYMMDD or
    YYYYMMDDHHmm for sub-daily). Silver is rebuilt (or incrementally merged)
    by filtering WHERE _ingest_batch_id >= last_processed_batch. Gold is then
    re-computed only for the affected reporting_month partitions.
    This means:
      bronze row _ingest_batch_id='20260415_1200'  →  present in silver transform
      silver _transformed_at='2026-04-15 12:05'    →  present in gold aggregate
      gold  _computed_at='2026-04-15 12:10'         →  reflects latest data

ENV VARS READ
  Metabase side:
    MB_URL              base URL of Metabase            (default http://metabase:3000)
    MB_SETUP_EMAIL      admin email to create / log in  (default admin@admin.com)
    MB_SETUP_PASSWORD   admin password                  (default admin12345)
                        Must pass Metabase complexity rules. admin12345 passes when
                        MB_PASSWORD_COMPLEXITY=weak is set on the metabase container
                        (matches the ibmas-watsonxdata-dbt reference project defaults).
    MB_SITE_NAME        Metabase site name              (default "Medallion Lakehouse Demo")
    MB_DB_NAME          display name of the data source (default "watsonx.data (Presto)")
    MB_DB_ADD_ATTEMPTS  max add-connection retries      (default 20)
    MB_DB_ADD_INTERVAL  seconds between retries         (default 15)
    MB_DB_ADD_DEADLINE  overall wall-clock cap, seconds (default 300)
    MB_KEEP_SAMPLE_CONTENT  set true to keep Metabase's bundled sample
                        dashboard and Sample Database (default: remove them)
  watsonx.data side:
    WXD_HOST, WXD_PORT, WXD_CATALOG, WXD_USER, WXD_API_KEY, WXD_INSTANCE_ID
    MB_USE_CASES        dashboard sets to build: dbt,spark,kafka (default all three). dbt keeps its
                        names; spark / kafka are copies with " [spark]" / " [kafka]" and their own schemas.
                        Additive: sets of use cases NOT listed are left alone (MB_ARCHIVE_UNSELECTED=true
                        archives them, the old behaviour)
    WXD_SPARK_SCHEMA, WXD_KAFKA_MERGE_SCHEMA   schema prefixes of the other two (spark_lh, kafka_lh)
    WXD_SCHEMA          prefix used by dbt; e.g. "dbt_lh"
                        Gold schema   = <WXD_SCHEMA>_04_gold
                        Silver schema = <WXD_SCHEMA>_03_silver
                        Bronze schema = <WXD_SCHEMA>_02_bronze
"""
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

MB = os.environ.get("MB_URL", "http://metabase:3000")
EMAIL = os.environ.get("MB_SETUP_EMAIL", "admin@admin.com")
# admin12345 passes Metabase's complexity check when MB_PASSWORD_COMPLEXITY=weak.
# Matches the ibmas-watsonxdata-dbt reference project default.
PASSWORD = os.environ.get("MB_SETUP_PASSWORD", "admin12345")
SITE_NAME = os.environ.get("MB_SITE_NAME", "Medallion Lakehouse Demo")
DB_NAME = os.environ.get("MB_DB_NAME", "watsonx.data (Presto)")

# ---------------------------------------------------------------------------
# Schema names derived from WXD_SCHEMA (e.g. dbt_lh → dbt_lh_04_gold)
# ---------------------------------------------------------------------------
_PREFIX = os.environ.get("WXD_SCHEMA", "dbt_lh")
BRONZE = f"{_PREFIX}_02_bronze"
SILVER = f"{_PREFIX}_03_silver"
GOLD   = f"{_PREFIX}_04_gold"

# ---------------------------------------------------------------------------
# Chart catalogue
#
# Native SQL cards are used intentionally so that any BI lineage tool
# (OpenMetadata, DataHub) can resolve full table-level lineage from SQL text.
#
# Every card below was derived from the source-data profile in
# docs/consume/source-data-profile.md (regenerate with
# scripts/analysis/profile_seeds.py). Cards that the profile showed to be
# meaningless on this data were removed rather than reworded, and the
# measures with known defects carry their guard in the SQL:
#
#   • order_completion_pct exceeds 1.0 for 35.2% of orders and divides by zero
#     for 1,107 more — every yield figure is guarded with NULLIF and an
#     upper bound.
#   • resolution_days is negative for 26.1% of closed complaints (close date
#     precedes open date) — negatives are nulled, never clamped to zero, and
#     the gold resolution_tier column is deliberately NOT used because it
#     buckets negatives into "FAST".
#   • gold_machine_availability holds ~1 interval per component, so a per
#     component availability ranking is a single-sample artefact. Those cards
#     are gone; what remains reports the state mix honestly and shows the
#     coverage limit explicitly.
#
# Layout convention: charts placed left-to-right in rows of 2 or 3.
#
# WATSONX.DATA PRESTO CONSTRAINT — ONE VIEW PER QUERY
#   This deployment fails any query that resolves TWO Presto views, with
#     "Multiple entries with same key: AccessControlInfo{...}"
#   A view plus any number of base tables is fine; a view on its own is fine;
#   two views together are not. Reading the SAME table twice in one query
#   (a self-join or an IN-subquery against it) trips the identical defect.
#
#   gold_complaint_analysis and gold_machine_availability are VIEWs
#   (materialized='view'); gold_production_quality_kpi is a BASE TABLE.
#   So when writing a new card: never put those two gold marts in one query,
#   and rank or filter off a CTE instead of re-selecting the source table.
#
# ---------------------------------------------------------------------------

# Guard expressions reused across cards -------------------------------------
# Yield: null when order qty is 0, null when goods receipt exceeds the order.
YIELD_GUARD = """CASE
        WHEN order_quantity > 0
         AND goods_receipt_quantity <= order_quantity
        THEN CAST(goods_receipt_quantity AS DOUBLE) / order_quantity
    END"""

# Resolution: null when the close date precedes the open date.
RES_GUARD = "CASE WHEN resolution_days >= 0 THEN resolution_days END"


# ─── DOMAIN 1: Complaint and Quality Analysis ─────────────────────────────
# The strongest data in the set: 100% FK integrity to the order header and
# realistic categorical distributions.

COMPLAINT_CHARTS = [
    {
        "name": "Quality — Failure Mode Pareto",
        "description": "Complaint count per failure mode, largest first. Two modes account for 60.9% of every complaint raised, so this chart alone sets the quality improvement agenda.",
        "display": "bar",
        "visualization_settings": {
            "graph.dimensions": ["failure_mode"],
            "graph.metrics": ["complaints"],
            "graph.x_axis.title_text": "Failure mode",
            "graph.y_axis.title_text": "# Complaints",
            "graph.x_axis.axis_enabled": "rotate-45",
        },
        "query": f"""
SELECT
    failure_mode_description                 AS failure_mode,
    COUNT(*)                                 AS complaints,
    COUNT(CASE WHEN is_open THEN 1 END)      AS still_open,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct_of_all
FROM {GOLD}.gold_complaint_analysis
WHERE failure_mode_description IS NOT NULL
GROUP BY failure_mode_description
ORDER BY complaints DESC, failure_mode
LIMIT 12
""".strip(),
    },
    {
        "name": "Quality — How Concentrated Are the Failure Modes",
        "description": "Cumulative share of complaints held by the top N failure modes. Shows how few modes have to be fixed to move the total: the top 3 already cover 65%.",
        "display": "table",
        "visualization_settings": {
            "table.pivot": False,
            "column_settings": {},
        },
        "query": f"""
WITH ranked AS (
    SELECT
        failure_mode_description AS failure_mode,
        COUNT(*)                 AS complaints,
        ROW_NUMBER() OVER (ORDER BY COUNT(*) DESC, failure_mode_description) AS rn,
        SUM(COUNT(*)) OVER ()    AS grand_total
    FROM {GOLD}.gold_complaint_analysis
    WHERE failure_mode_description IS NOT NULL
    GROUP BY failure_mode_description
)
SELECT
    rn                                        AS rank,
    failure_mode,
    complaints,
    ROUND(100.0 * complaints / grand_total, 1) AS pct_of_all,
    ROUND(100.0 * SUM(complaints) OVER (ORDER BY rn) / grand_total, 1) AS cumulative_pct
FROM ranked
ORDER BY rn
LIMIT 15
""".strip(),
    },
    {
        "name": "Quality — Open versus Closed Complaints by Month",
        "description": "Complaints raised each month split by whether they are still in progress. The gap between the two series is the open backlog, currently 45.9% of all complaints.",
        "display": "line",
        "visualization_settings": {
            "graph.dimensions": ["complaint_month"],
            "graph.metrics": ["closed", "still_open"],
            "graph.x_axis.title_text": "Month raised",
            "graph.y_axis.title_text": "# Complaints",
            "series_settings": {
                "still_open": {"color": "#EB6834", "display": "area"},
                "closed":     {"color": "#2A78D6", "display": "area"},
            },
            "stackable.stack_type": "stacked",
        },
        "query": f"""
SELECT
    complaint_month,
    COUNT(CASE WHEN NOT is_open THEN 1 END) AS closed,
    COUNT(CASE WHEN is_open     THEN 1 END) AS still_open,
    COUNT(*)                                AS total
FROM {GOLD}.gold_complaint_analysis
WHERE complaint_month IS NOT NULL
GROUP BY complaint_month
ORDER BY complaint_month
""".strip(),
    },
    {
        "name": "Quality — Time to Close a Complaint",
        "description": "Distribution of resolution time for closed complaints. Median is 6.5 days. Complaints whose close date precedes their open date are excluded rather than counted as fast — 26.1% of closed records are affected.",
        "display": "bar",
        "visualization_settings": {
            "graph.dimensions": ["resolution_band"],
            "graph.metrics": ["complaints"],
            "graph.x_axis.title_text": "Days to close",
            "graph.y_axis.title_text": "# Complaints",
        },
        "query": f"""
SELECT
    CASE
        WHEN resolution_days <  0  THEN 'INVALID (close before open)'
        WHEN resolution_days <= 3  THEN '0-3 days'
        WHEN resolution_days <= 7  THEN '4-7 days'
        WHEN resolution_days <= 14 THEN '8-14 days'
        WHEN resolution_days <= 30 THEN '15-30 days'
        ELSE '30+ days'
    END                        AS resolution_band,
    COUNT(*)                   AS complaints,
    ROUND(AVG({RES_GUARD}), 1) AS avg_valid_days
FROM {GOLD}.gold_complaint_analysis
WHERE resolution_days IS NOT NULL
GROUP BY 1
ORDER BY
    CASE resolution_band
        WHEN 'INVALID (close before open)' THEN 0
        WHEN '0-3 days'   THEN 1
        WHEN '4-7 days'   THEN 2
        WHEN '8-14 days'  THEN 3
        WHEN '15-30 days' THEN 4
        ELSE 5
    END
""".strip(),
    },
    {
        "name": "Quality — Failure Mode by Site",
        "description": "Complaint count for each site and failure mode. The mix is near-identical across all four sites, which means site is a volume dimension rather than a failure signature.",
        "display": "table",
        "visualization_settings": {
            "table.pivot": True,
            "table.pivot_column": "failure_mode",
            "table.cell_column": "complaints",
        },
        # NOTE: the top-6 modes are ranked off the `per` CTE rather than a
        # second SELECT against gold_complaint_analysis. Reading the same
        # table twice in one query trips a watsonx.data Presto access-control
        # defect ("Multiple entries with same key: AccessControlInfo").
        "query": f"""
WITH per AS (
    SELECT
        complaint_location                 AS site,
        failure_mode_description           AS failure_mode,
        COUNT(*)                           AS complaints
    FROM {GOLD}.gold_complaint_analysis
    WHERE complaint_location IS NOT NULL
      AND failure_mode_description IS NOT NULL
    GROUP BY complaint_location, failure_mode_description
),
top_modes AS (
    SELECT
        failure_mode,
        ROW_NUMBER() OVER (ORDER BY SUM(complaints) DESC, failure_mode) AS rn
    FROM per
    GROUP BY failure_mode
)
SELECT p.site, p.failure_mode, p.complaints
FROM per p
JOIN top_modes t ON t.failure_mode = p.failure_mode
WHERE t.rn <= 6
ORDER BY p.site, p.complaints DESC, p.failure_mode
""".strip(),
    },
    {
        "name": "Quality — Complaint Rate per Plant",
        "description": "Share of each plant's production orders that attracted at least one complaint. Every complaint resolves to a known order, so this rate is exact rather than estimated.",
        "display": "bar",
        "visualization_settings": {
            "graph.dimensions": ["plant"],
            "graph.metrics": ["complaint_rate_pct"],
            "graph.x_axis.title_text": "Plant",
            "graph.y_axis.title_text": "% of orders with a complaint",
        },
        "query": f"""
SELECT
    CAST(o.plant_id AS VARCHAR)                                      AS plant,
    COUNT(*)                                                         AS orders,
    COUNT(c.order_number)                                            AS orders_with_complaint,
    ROUND(100.0 * COUNT(c.order_number) / COUNT(*), 1)               AS complaint_rate_pct
FROM {SILVER}.silver_sap_production_orders o
LEFT JOIN (
    SELECT DISTINCT order_number
    FROM {SILVER}.silver_babtec_complaints
    WHERE order_number IS NOT NULL
) c ON c.order_number = o.order_number
GROUP BY o.plant_id
ORDER BY complaint_rate_pct DESC
""".strip(),
    },
    {
        "name": "Quality — Complaint Rate per Order Type",
        "description": "Complaint rate by SAP order type. PP01 carries 71% of the order book and is the only type above a 25% complaint rate.",
        "display": "bar",
        "visualization_settings": {
            "graph.dimensions": ["order_type"],
            "graph.metrics": ["complaint_rate_pct"],
            "graph.x_axis.title_text": "Order type",
            "graph.y_axis.title_text": "% of orders with a complaint",
        },
        "query": f"""
SELECT
    o.order_type,
    COUNT(*)                                            AS orders,
    COUNT(c.order_number)                               AS orders_with_complaint,
    ROUND(100.0 * COUNT(c.order_number) / COUNT(*), 1)  AS complaint_rate_pct
FROM {SILVER}.silver_sap_production_orders o
LEFT JOIN (
    SELECT DISTINCT order_number
    FROM {SILVER}.silver_babtec_complaints
    WHERE order_number IS NOT NULL
) c ON c.order_number = o.order_number
WHERE o.order_type IS NOT NULL
GROUP BY o.order_type
ORDER BY complaint_rate_pct DESC
""".strip(),
    },
    {
        "name": "Quality — Open Backlog by Originating Department",
        "description": "Share of each department's complaints still in progress, with the median time the closed ones took. A high open rate with a short median means throughput, not difficulty.",
        "display": "bar",
        "visualization_settings": {
            "graph.dimensions": ["department"],
            "graph.metrics": ["open_pct"],
            "graph.x_axis.title_text": "Creating department",
            "graph.y_axis.title_text": "% still open",
            "graph.x_axis.axis_enabled": "rotate-45",
        },
        "query": f"""
SELECT
    creating_department                                   AS department,
    COUNT(*)                                              AS complaints,
    COUNT(CASE WHEN is_open THEN 1 END)                   AS still_open,
    ROUND(100.0 * COUNT(CASE WHEN is_open THEN 1 END) / COUNT(*), 1) AS open_pct,
    ROUND(AVG({RES_GUARD}), 1)                            AS avg_days_to_close
FROM {GOLD}.gold_complaint_analysis
WHERE creating_department IS NOT NULL
GROUP BY creating_department
HAVING COUNT(*) >= 25
ORDER BY open_pct DESC, department
LIMIT 15
""".strip(),
    },
    {
        "name": "Quality — Most Complained-About Articles",
        "description": "Articles ranked by complaint count. The curve is far flatter than the failure-mode curve, which says the problem tracks the process rather than the part.",
        "display": "table",
        "visualization_settings": {},
        "query": f"""
SELECT
    article_number,
    COUNT(*)                                                          AS complaints,
    COUNT(DISTINCT order_number)                                      AS orders_affected,
    COUNT(CASE WHEN is_open THEN 1 END)                               AS still_open,
    ROUND(AVG({RES_GUARD}), 1)                                        AS avg_days_to_close,
    MIN(failure_mode_description)                                     AS a_failure_mode
FROM {GOLD}.gold_complaint_analysis
WHERE article_number IS NOT NULL
GROUP BY article_number
ORDER BY complaints DESC, article_number
LIMIT 15
""".strip(),
    },
]


# ─── DOMAIN 2: Production and Plants ──────────────────────────────────────

PRODUCTION_CHARTS = [
    {
        "name": "Production — Order Volume by Plant and Month",
        "description": "Production orders registered each month, stacked by plant. Werk 4000 alone runs 41% of the order book.",
        "display": "bar",
        "visualization_settings": {
            "graph.dimensions": ["reporting_month", "plant"],
            "graph.metrics": ["total_orders"],
            "graph.x_axis.title_text": "Month",
            "graph.y_axis.title_text": "# Orders",
            "stackable.stack_type": "stacked",
        },
        "query": f"""
SELECT
    CAST(reporting_month AS VARCHAR)  AS reporting_month,
    CAST(plant_id AS VARCHAR)         AS plant,
    SUM(total_orders)                 AS total_orders,
    SUM(total_order_qty)              AS total_order_qty
FROM {GOLD}.gold_production_quality_kpi
GROUP BY reporting_month, plant_id
ORDER BY reporting_month, plant
LIMIT 500
""".strip(),
    },
    {
        "name": "Production — Guarded Yield by Plant",
        "description": "Median goods receipt over order quantity, per plant. Orders with a zero quantity (1,107) and orders where the receipt exceeds the order (35.2%) are excluded — including them inflates the figure above 100% and hides the real spread.",
        "display": "bar",
        "visualization_settings": {
            "graph.dimensions": ["plant"],
            "graph.metrics": ["median_yield_pct"],
            "graph.x_axis.title_text": "Plant",
            "graph.y_axis.title_text": "Median yield %",
        },
        "query": f"""
SELECT
    CAST(plant_id AS VARCHAR)                                     AS plant,
    COUNT(*)                                                      AS orders,
    COUNT({YIELD_GUARD})                                          AS orders_with_valid_yield,
    ROUND(100.0 * COUNT({YIELD_GUARD}) / COUNT(*), 1)             AS pct_measurable,
    ROUND(100 * APPROX_PERCENTILE({YIELD_GUARD}, 0.5), 1)         AS median_yield_pct,
    ROUND(100 * AVG({YIELD_GUARD}), 1)                            AS avg_yield_pct
FROM {SILVER}.silver_sap_production_orders
GROUP BY plant_id
ORDER BY plant
""".strip(),
    },
    {
        "name": "Production — Planned versus Unplanned Scrap Quantities",
        "description": "Total scrap units per plant, split by whether it was planned. Planned scrap outweighs unplanned by 73 to 1 across the whole dataset, which means it is being used as a routine buffer rather than a forecast.",
        "display": "bar",
        "visualization_settings": {
            "graph.dimensions": ["plant"],
            "graph.metrics": ["planned_scrap_qty", "unplanned_scrap_qty"],
            "graph.x_axis.title_text": "Plant",
            "graph.y_axis.title_text": "Scrap units",
            "stackable.stack_type": None,
            "series_settings": {
                "planned_scrap_qty":   {"color": "#2A78D6"},
                "unplanned_scrap_qty": {"color": "#EB6834"},
            },
        },
        "query": f"""
SELECT
    CAST(plant_id AS VARCHAR)          AS plant,
    SUM(total_planned_scrap_qty)       AS planned_scrap_qty,
    SUM(total_unplanned_scrap_qty)     AS unplanned_scrap_qty,
    SUM(total_order_qty)               AS order_qty
FROM {GOLD}.gold_production_quality_kpi
GROUP BY plant_id
ORDER BY plant
""".strip(),
    },
    {
        "name": "Production — Share of Orders Recording Unplanned Scrap",
        "description": "How often unplanned scrap actually occurs, per plant. 86.7% of orders carry planned scrap but only 20.0% ever record unplanned scrap — the two are not measuring the same thing.",
        "display": "bar",
        "visualization_settings": {
            "graph.dimensions": ["plant"],
            "graph.metrics": ["pct_with_unplanned", "pct_with_planned"],
            "graph.x_axis.title_text": "Plant",
            "graph.y_axis.title_text": "% of orders",
            "stackable.stack_type": None,
            "series_settings": {
                "pct_with_planned":   {"color": "#2A78D6"},
                "pct_with_unplanned": {"color": "#EB6834"},
            },
        },
        "query": f"""
SELECT
    CAST(plant_id AS VARCHAR)                                                 AS plant,
    COUNT(*)                                                                  AS orders,
    ROUND(100.0 * COUNT(CASE WHEN planned_scrap_qty   > 0 THEN 1 END) / COUNT(*), 1) AS pct_with_planned,
    ROUND(100.0 * COUNT(CASE WHEN unplanned_scrap_qty > 0 THEN 1 END) / COUNT(*), 1) AS pct_with_unplanned
FROM {SILVER}.silver_sap_production_orders
GROUP BY plant_id
ORDER BY plant
""".strip(),
    },
    {
        "name": "Production — On-Time Delivery by Plant and Month",
        "description": "Share of orders whose last feedback landed on or before the planned end date. Read together with the coverage column: the delay is only computable for orders that carry both dates.",
        "display": "line",
        "visualization_settings": {
            "graph.dimensions": ["reporting_month", "plant"],
            "graph.metrics": ["on_time_delivery_pct"],
            "graph.x_axis.title_text": "Month",
            "graph.y_axis.title_text": "On-time %",
        },
        "query": f"""
SELECT
    CAST(reporting_month AS VARCHAR)                                    AS reporting_month,
    CAST(plant_id AS VARCHAR)                                           AS plant,
    SUM(orders_with_delay_data)                                         AS orders_measured,
    SUM(total_orders)                                                   AS orders_total,
    ROUND(100.0 * SUM(on_time_orders) / NULLIF(SUM(orders_with_delay_data), 0), 1) AS on_time_delivery_pct
FROM {GOLD}.gold_production_quality_kpi
GROUP BY reporting_month, plant_id
HAVING SUM(orders_with_delay_data) > 0
ORDER BY reporting_month, plant
LIMIT 500
""".strip(),
    },
    {
        "name": "Production — Work Centres Ranked by Scrap per Operation",
        "description": "Scrap confirmed per operation for the busiest work centres. This is the most actionable operational dimension in the dataset: scrap per operation varies several-fold between centres.",
        "display": "table",
        "visualization_settings": {},
        "query": f"""
SELECT
    work_center,
    COUNT(*)                                                     AS operations,
    COUNT(DISTINCT order_number)                                 AS orders,
    SUM(total_scrap_confirmed)                                   AS scrap_units,
    ROUND(1.0 * SUM(total_scrap_confirmed) / COUNT(*), 2)        AS scrap_per_operation,
    ROUND(100.0 * COUNT(CASE WHEN is_operation_completed THEN 1 END) / COUNT(*), 1) AS pct_confirmed
FROM {SILVER}.silver_sap_operations
WHERE work_center IS NOT NULL
GROUP BY work_center
HAVING COUNT(*) >= 40
ORDER BY scrap_per_operation DESC, work_center
LIMIT 20
""".strip(),
    },
    {
        "name": "Production — Operation Lateness by Month",
        "description": "Operations that finished after their latest scheduled end, by month completed. Only 39% of operations carry an actual end date at all, so this covers the confirmed subset only.",
        "display": "bar",
        "visualization_settings": {
            "graph.dimensions": ["month_completed"],
            "graph.metrics": ["on_time", "late"],
            "graph.x_axis.title_text": "Month completed",
            "graph.y_axis.title_text": "# Operations",
            "stackable.stack_type": "stacked",
            "series_settings": {
                "on_time": {"color": "#2A78D6"},
                "late":    {"color": "#EB6834"},
            },
        },
        "query": f"""
SELECT
    DATE_FORMAT(actual_end_date, '%Y-%m')                                   AS month_completed,
    COUNT(*)                                                                AS operations_completed,
    COUNT(CASE WHEN actual_end_date >  scheduled_end_date THEN 1 END)       AS late,
    COUNT(CASE WHEN actual_end_date <= scheduled_end_date THEN 1 END)       AS on_time,
    ROUND(100.0 * COUNT(CASE WHEN actual_end_date > scheduled_end_date THEN 1 END)
          / NULLIF(COUNT(CASE WHEN scheduled_end_date IS NOT NULL THEN 1 END), 0), 1) AS late_pct
FROM {SILVER}.silver_sap_operations
WHERE actual_end_date IS NOT NULL
GROUP BY DATE_FORMAT(actual_end_date, '%Y-%m')
ORDER BY month_completed
""".strip(),
    },
]


# ─── DOMAIN 3: Machine States ─────────────────────────────────────────────
# Deliberately NOT called OEE. The source carries roughly one interval per
# component, so per-component availability over time is not computable.

MACHINE_CHARTS = [
    {
        "name": "Machines — Where the Logged Time Goes",
        "description": "Total logged minutes split into productive, downtime and everything else. 46.2% of logged time falls in neither bucket, so any availability figure built on this without reclassifying those states is misleading.",
        "display": "bar",
        "visualization_settings": {
            "graph.dimensions": ["state_category"],
            "graph.metrics": ["total_minutes"],
            "graph.x_axis.title_text": "State category",
            "graph.y_axis.title_text": "Minutes logged",
        },
        "query": f"""
SELECT
    state_category,
    COUNT(*)                                                       AS intervals,
    ROUND(ROUND(SUM(state_duration_minutes), 6), 1)                          AS total_minutes,
    ROUND(100.0 * SUM(state_duration_minutes)
          / SUM(SUM(state_duration_minutes)) OVER (), 1)           AS pct_of_logged_time,
    ROUND(APPROX_PERCENTILE(state_duration_minutes, 0.5), 2)       AS median_minutes
FROM {SILVER}.silver_opcua_component_states
WHERE state_duration_minutes IS NOT NULL
GROUP BY state_category
ORDER BY total_minutes DESC, state_category
""".strip(),
    },
    {
        "name": "Machines — Most Frequent Operating States",
        "description": "The operating state codes actually seen on the shop floor, by interval count and by total time held. RUNNING and AUTOMATIC dominate the count; OTHER quietly absorbs the long stalls.",
        "display": "bar",
        "visualization_settings": {
            "graph.dimensions": ["operating_state"],
            "graph.metrics": ["intervals"],
            "graph.x_axis.title_text": "Operating state",
            "graph.y_axis.title_text": "# Intervals",
            "graph.x_axis.axis_enabled": "rotate-45",
        },
        "query": f"""
SELECT
    TRIM(operating_state_short)                              AS operating_state,
    MIN(state_category)                                      AS state_category,
    COUNT(*)                                                 AS intervals,
    ROUND(ROUND(SUM(state_duration_minutes), 6), 1)                    AS total_minutes,
    ROUND(APPROX_PERCENTILE(state_duration_minutes, 0.5), 2) AS median_minutes
FROM {SILVER}.silver_opcua_component_states
GROUP BY TRIM(operating_state_short)
ORDER BY intervals DESC, operating_state
LIMIT 15
""".strip(),
    },
    {
        "name": "Machines — Operating State Vocabulary Needs a Mapping",
        "description": "The 34 raw state codes mix synonyms and two languages: AUTOMATIC next to AUTO, three RESET variants, and German codes alongside English. Until these collapse to one vocabulary, every state aggregate double-counts.",
        "display": "table",
        "visualization_settings": {},
        "query": f"""
SELECT
    CASE
        WHEN TRIM(operating_state_short) LIKE 'AUTO%'  THEN 'AUTO* family'
        WHEN TRIM(operating_state_short) LIKE 'RESET%' THEN 'RESET* family'
        WHEN TRIM(operating_state_short) LIKE 'STOP%'  THEN 'STOP* family'
        WHEN TRIM(operating_state_short) IN
             ('EINRICHTEN','GRUNDSTELLUNG','STOERUNG','AUS','NACHARBEIT','HALBAUTOMATIC')
             THEN 'German-language codes'
        ELSE 'single code'
    END                                              AS code_family,
    TRIM(operating_state_short)                      AS operating_state,
    COUNT(*)                                         AS intervals,
    ROUND(ROUND(SUM(state_duration_minutes), 6), 1)            AS total_minutes,
    MIN(state_category)                                AS mapped_category
FROM {SILVER}.silver_opcua_component_states
GROUP BY 1, TRIM(operating_state_short)
HAVING CASE
        WHEN TRIM(operating_state_short) LIKE 'AUTO%'  THEN 'AUTO* family'
        WHEN TRIM(operating_state_short) LIKE 'RESET%' THEN 'RESET* family'
        WHEN TRIM(operating_state_short) LIKE 'STOP%'  THEN 'STOP* family'
        WHEN TRIM(operating_state_short) IN
             ('EINRICHTEN','GRUNDSTELLUNG','STOERUNG','AUS','NACHARBEIT','HALBAUTOMATIC')
             THEN 'German-language codes'
        ELSE 'single code'
    END <> 'single code'
ORDER BY code_family, intervals DESC, operating_state
""".strip(),
    },
    {
        "name": "Machines — Interval Duration Distribution",
        "description": "How long a component stays in one state. Median 2.45 minutes but p90 is 34.8 and the longest single interval runs 2.4 days — the tail, not the median, is where the downtime sits.",
        "display": "bar",
        "visualization_settings": {
            "graph.dimensions": ["duration_band"],
            "graph.metrics": ["intervals"],
            "graph.x_axis.title_text": "Interval length",
            "graph.y_axis.title_text": "# Intervals",
        },
        "query": f"""
SELECT
    CASE
        WHEN state_duration_minutes <   1 THEN 'under 1 min'
        WHEN state_duration_minutes <   5 THEN '1-5 min'
        WHEN state_duration_minutes <  30 THEN '5-30 min'
        WHEN state_duration_minutes < 120 THEN '30-120 min'
        ELSE 'over 2 hours'
    END                                       AS duration_band,
    COUNT(*)                                  AS intervals,
    ROUND(ROUND(SUM(state_duration_minutes), 6), 1)     AS total_minutes
FROM {SILVER}.silver_opcua_component_states
WHERE state_duration_minutes IS NOT NULL
GROUP BY 1
ORDER BY
    CASE duration_band
        WHEN 'under 1 min'   THEN 1
        WHEN '1-5 min'       THEN 2
        WHEN '5-30 min'      THEN 3
        WHEN '30-120 min'    THEN 4
        ELSE 5
    END
""".strip(),
    },
    {
        "name": "Machines — Why There Is No Availability Ranking Here",
        "description": "Coverage check on the telemetry feed. With roughly one interval per component there is no time series to average, so a per-component availability ranking would report a single sample dressed up as a KPI. Fix the feed, then add the ranking.",
        "display": "table",
        "visualization_settings": {},
        "query": f"""
SELECT
    intervals_per_component                                    AS intervals_recorded,
    COUNT(*)                                                   AS components,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1)         AS pct_of_components
FROM (
    SELECT component_name, COUNT(*) AS intervals_per_component
    FROM {SILVER}.silver_opcua_component_states
    GROUP BY component_name
)
GROUP BY intervals_per_component
ORDER BY intervals_recorded
""".strip(),
    },
]


# ─── DOMAIN 4: Pipeline Health and Data Quality ───────────────────────────

PIPELINE_CHARTS = [
    {
        "name": "Pipeline — Data Quality Register",
        "description": "Live count of every defect the source profile identified, measured against the current warehouse contents. A blocking row means a dashboard figure built on that column is wrong, not merely imprecise.",
        "display": "table",
        "visualization_settings": {},
        "query": f"""
SELECT 'Yield above 100%' AS issue, 'blocking' AS severity,
       COUNT(CASE WHEN order_quantity > 0
                   AND goods_receipt_quantity > order_quantity THEN 1 END) AS rows_affected,
       COUNT(*) AS rows_checked, 'silver_sap_production_orders' AS source_table
FROM {SILVER}.silver_sap_production_orders
UNION ALL
SELECT 'Order quantity is zero', 'blocking',
       COUNT(CASE WHEN order_quantity <= 0 THEN 1 END), COUNT(*), 'silver_sap_production_orders'
FROM {SILVER}.silver_sap_production_orders
UNION ALL
SELECT 'Close date precedes open date', 'blocking',
       COUNT(CASE WHEN resolution_days < 0 THEN 1 END), COUNT(*), 'silver_babtec_complaints'
FROM {SILVER}.silver_babtec_complaints
UNION ALL
SELECT 'Order start precedes registration', 'watch',
       COUNT(CASE WHEN planned_start_date < order_registration_date THEN 1 END),
       COUNT(*), 'silver_sap_production_orders'
FROM {SILVER}.silver_sap_production_orders
UNION ALL
SELECT 'Operation actual end missing', 'watch',
       COUNT(CASE WHEN actual_end_date IS NULL THEN 1 END), COUNT(*), 'silver_sap_operations'
FROM {SILVER}.silver_sap_operations
UNION ALL
SELECT 'Operation scrap column is constant', 'watch',
       CASE WHEN COUNT(DISTINCT scrap_qty_for_operation) <= 1 THEN COUNT(*) ELSE 0 END,
       COUNT(*), 'silver_sap_operations'
FROM {SILVER}.silver_sap_operations
UNION ALL
SELECT 'Planned lead time over 365 days', 'watch',
       COUNT(CASE WHEN order_duration_planned_days > 365 THEN 1 END),
       COUNT(*), 'silver_sap_production_orders'
FROM {SILVER}.silver_sap_production_orders
ORDER BY severity, rows_affected DESC
""".strip(),
    },
    {
        "name": "Pipeline — Join Integrity across the Medallion",
        "description": "Referential integrity between the three joinable sources. Both foreign keys currently resolve completely; any non-zero orphan count here means an ingest introduced rows the order header does not know about.",
        "display": "table",
        "visualization_settings": {},
        "query": f"""
SELECT 'operations without a matching order' AS check_name,
       COUNT(*)                              AS orphan_rows,
       (SELECT COUNT(*) FROM {SILVER}.silver_sap_operations) AS total_rows
FROM {SILVER}.silver_sap_operations op
LEFT JOIN {SILVER}.silver_sap_production_orders o ON o.order_number = op.order_number
WHERE o.order_number IS NULL
UNION ALL
SELECT 'complaints without a matching order',
       COUNT(*),
       (SELECT COUNT(*) FROM {SILVER}.silver_babtec_complaints)
FROM {SILVER}.silver_babtec_complaints c
LEFT JOIN {SILVER}.silver_sap_production_orders o ON o.order_number = c.order_number
WHERE o.order_number IS NULL
UNION ALL
SELECT 'orders carrying at least one complaint',
       COUNT(DISTINCT c.order_number),
       (SELECT COUNT(*) FROM {SILVER}.silver_sap_production_orders)
FROM {SILVER}.silver_babtec_complaints c
UNION ALL
SELECT 'component states linked to an order',
       0,
       (SELECT COUNT(*) FROM {SILVER}.silver_opcua_component_states)
""".strip(),
    },
    {
        "name": "Pipeline — Row Counts across the Medallion",
        "description": "Row count for every Bronze table, its Silver counterpart, and the one Gold mart that is materialised as a table. Cleansing is one-to-one by design, so a gap between a Bronze/Silver pair means the transform dropped rows. gold_complaint_analysis and gold_machine_availability are views and cannot be counted here — see the note in the query.",
        "display": "bar",
        "visualization_settings": {
            "graph.dimensions": ["table_name", "layer"],
            "graph.metrics": ["row_count"],
            "graph.x_axis.title_text": "Table",
            "graph.y_axis.title_text": "Rows",
            "stackable.stack_type": None,
        },
        # NOTE: gold_complaint_analysis and gold_machine_availability are
        # deliberately absent. Both are Presto VIEWs, and this deployment
        # cannot resolve two views in a single query (see the constraint
        # documented above the catalogue). Their freshness is on the next
        # card and their contents are on the Medallion Story board.
        "query": f"""
SELECT 'bronze' AS layer, 'production_orders' AS table_name, COUNT(*) AS row_count FROM {BRONZE}.bronze_sap_production_orders
UNION ALL SELECT 'bronze', 'operations',       COUNT(*) FROM {BRONZE}.bronze_sap_operations
UNION ALL SELECT 'bronze', 'complaints',       COUNT(*) FROM {BRONZE}.bronze_babtec_complaints
UNION ALL SELECT 'bronze', 'component_states', COUNT(*) FROM {BRONZE}.bronze_opcua_component_states
UNION ALL SELECT 'silver', 'production_orders', COUNT(*) FROM {SILVER}.silver_sap_production_orders
UNION ALL SELECT 'silver', 'operations',        COUNT(*) FROM {SILVER}.silver_sap_operations
UNION ALL SELECT 'silver', 'complaints',        COUNT(*) FROM {SILVER}.silver_babtec_complaints
UNION ALL SELECT 'silver', 'component_states',  COUNT(*) FROM {SILVER}.silver_opcua_component_states
UNION ALL SELECT 'gold',   'production_quality_kpi', COUNT(*) FROM {GOLD}.gold_production_quality_kpi
ORDER BY table_name, layer
""".strip(),
    },
    {
        "name": "Pipeline — Freshness at Every Layer",
        "description": "When each layer last ran. Bronze carries the ingest timestamp, Silver the transform timestamp and Gold the computation timestamp, so a stale layer is visible immediately.",
        "display": "table",
        "visualization_settings": {},
        "query": f"""
SELECT 'bronze' AS layer, 'production_orders' AS table_name,
       CAST(MAX(_ingested_at) AS VARCHAR) AS last_run,
       COUNT(DISTINCT _ingest_batch_id)   AS batches
FROM {BRONZE}.bronze_sap_production_orders
UNION ALL SELECT 'bronze', 'operations',       CAST(MAX(_ingested_at) AS VARCHAR), COUNT(DISTINCT _ingest_batch_id) FROM {BRONZE}.bronze_sap_operations
UNION ALL SELECT 'bronze', 'complaints',       CAST(MAX(_ingested_at) AS VARCHAR), COUNT(DISTINCT _ingest_batch_id) FROM {BRONZE}.bronze_babtec_complaints
UNION ALL SELECT 'bronze', 'component_states', CAST(MAX(_ingested_at) AS VARCHAR), COUNT(DISTINCT _ingest_batch_id) FROM {BRONZE}.bronze_opcua_component_states
UNION ALL SELECT 'silver', 'production_orders', CAST(MAX(_transformed_at) AS VARCHAR), COUNT(DISTINCT _ingest_batch_id) FROM {SILVER}.silver_sap_production_orders
UNION ALL SELECT 'silver', 'operations',        CAST(MAX(_transformed_at) AS VARCHAR), COUNT(DISTINCT _ingest_batch_id) FROM {SILVER}.silver_sap_operations
UNION ALL SELECT 'silver', 'complaints',        CAST(MAX(_transformed_at) AS VARCHAR), COUNT(DISTINCT _ingest_batch_id) FROM {SILVER}.silver_babtec_complaints
UNION ALL SELECT 'silver', 'component_states',  CAST(MAX(_transformed_at) AS VARCHAR), COUNT(DISTINCT _ingest_batch_id) FROM {SILVER}.silver_opcua_component_states
UNION ALL SELECT 'gold',   'machine_availability', CAST(MAX(_computed_at) AS VARCHAR), 0 FROM {GOLD}.gold_machine_availability
UNION ALL SELECT 'gold',   'production_quality_kpi', CAST(MAX(_computed_at) AS VARCHAR), 0 FROM {GOLD}.gold_production_quality_kpi
ORDER BY layer, table_name
""".strip(),
    },
    {
        "name": "Pipeline — Column Coverage on the Operational Fields",
        "description": "How much of each analysis-critical column is actually populated. A measure built on a column below 50% coverage describes a subset, and the chart title has to say so.",
        "display": "bar",
        "visualization_settings": {
            "graph.dimensions": ["column_name"],
            "graph.metrics": ["pct_populated"],
            "graph.x_axis.title_text": "Column",
            "graph.y_axis.title_text": "% populated",
            "graph.x_axis.axis_enabled": "rotate-45",
        },
        "query": f"""
SELECT 'operations.actual_end_date' AS column_name,
       ROUND(100.0 * COUNT(actual_end_date) / COUNT(*), 1) AS pct_populated,
       COUNT(*) AS rows_checked
FROM {SILVER}.silver_sap_operations
UNION ALL
SELECT 'operations.actual_start_date',
       ROUND(100.0 * COUNT(actual_start_date) / COUNT(*), 1), COUNT(*)
FROM {SILVER}.silver_sap_operations
UNION ALL
SELECT 'orders.technical_completion_date',
       ROUND(100.0 * COUNT(technical_completion_date) / COUNT(*), 1), COUNT(*)
FROM {SILVER}.silver_sap_production_orders
UNION ALL
SELECT 'orders.last_feedback_date',
       ROUND(100.0 * COUNT(last_feedback_date) / COUNT(*), 1), COUNT(*)
FROM {SILVER}.silver_sap_production_orders
UNION ALL
SELECT 'complaints.complaint_closed_date',
       ROUND(100.0 * COUNT(complaint_closed_date) / COUNT(*), 1), COUNT(*)
FROM {SILVER}.silver_babtec_complaints
UNION ALL
SELECT 'complaints.failure_mode_description',
       ROUND(100.0 * COUNT(failure_mode_description) / COUNT(*), 1), COUNT(*)
FROM {SILVER}.silver_babtec_complaints
ORDER BY pct_populated
""".strip(),
    },
    {
        "name": "Pipeline — Ingest Batch History",
        "description": "Rows landed per ingest batch and source file. This is the audit trail that answers which load introduced a given row, and it survives all the way into Silver.",
        "display": "table",
        "visualization_settings": {},
        "query": f"""
SELECT _ingest_batch_id AS batch_id, _source_file AS source_file,
       'production_orders' AS table_name, COUNT(*) AS rows_landed,
       CAST(MAX(_ingested_at) AS VARCHAR) AS ingested_at
FROM {BRONZE}.bronze_sap_production_orders GROUP BY _ingest_batch_id, _source_file
UNION ALL
SELECT _ingest_batch_id, _source_file, 'operations', COUNT(*), CAST(MAX(_ingested_at) AS VARCHAR)
FROM {BRONZE}.bronze_sap_operations GROUP BY _ingest_batch_id, _source_file
UNION ALL
SELECT _ingest_batch_id, _source_file, 'complaints', COUNT(*), CAST(MAX(_ingested_at) AS VARCHAR)
FROM {BRONZE}.bronze_babtec_complaints GROUP BY _ingest_batch_id, _source_file
UNION ALL
SELECT _ingest_batch_id, _source_file, 'component_states', COUNT(*), CAST(MAX(_ingested_at) AS VARCHAR)
FROM {BRONZE}.bronze_opcua_component_states GROUP BY _ingest_batch_id, _source_file
ORDER BY ingested_at DESC, table_name
LIMIT 100
""".strip(),
    },
]


# ─── The medallion teaching board ─────────────────────────────────────────
# Kept as a 3x3 grid: one column per dataset, one row per layer. This is the
# demo's teaching centrepiece, so the same three datasets appear at every
# layer and the reader can watch a raw varchar extract become a typed,
# cleansed record and then a finished mart.
#
# Because these nine cards own the layer story, the four domain boards above
# are deliberately Gold-only — no concept is charted in two places.

MEDALLION_STORY_CHARTS = [
    # ── Row 1: GOLD ──────────────────────────────────────────────────────
    {
        "name": "Story · Gold — Production KPIs, Aggregated and Partitioned",
        "description": "GOLD: one row per plant, month and order type. Silver's 5,552 individual orders have become a partitioned KPI table that answers a management question directly, with no joins and no row-level detail left.",
        "display": "table",
        "visualization_settings": {},
        "query": f"""
SELECT
    CAST(reporting_month AS VARCHAR)                       AS reporting_month,
    CAST(plant_id AS VARCHAR)                              AS plant,
    order_type,
    total_orders,
    total_order_qty,
    total_planned_scrap_qty,
    total_unplanned_scrap_qty,
    ROUND(100 * avg_unplanned_scrap_rate, 2)               AS unplanned_scrap_pct,
    ROUND(100 * on_time_delivery_pct, 1)                   AS on_time_pct,
    CAST(_computed_at AS VARCHAR)                          AS computed_at
FROM {GOLD}.gold_production_quality_kpi
ORDER BY reporting_month DESC, plant, order_type
LIMIT 200
""".strip(),
    },
    {
        "name": "Story · Gold — Complaints Enriched with Order Context",
        "description": "GOLD: every complaint carries the plant, order type and planned quantity of the order that caused it, joined in at build time. The analyst never has to write the join, and days_order_to_complaint exists only at this layer.",
        "display": "table",
        "visualization_settings": {},
        "query": f"""
SELECT
    complaint_number,
    order_number,
    CAST(complaint_created_date AS VARCHAR)  AS created,
    failure_mode_description                 AS failure_mode,
    complaint_location                       AS site,
    is_open,
    CASE WHEN resolution_days >= 0 THEN resolution_days END AS resolution_days,
    CAST(order_plant_id AS VARCHAR)          AS order_plant,
    order_type,
    order_planned_qty,
    days_order_to_complaint
FROM {GOLD}.gold_complaint_analysis
ORDER BY complaint_created_date DESC, complaint_number, order_number
LIMIT 200
""".strip(),
    },
    {
        "name": "Story · Gold — Machine Availability, Rolled Up per Day",
        "description": "GOLD: component states aggregated to one row per component and day, with availability already divided out. Note how few rows survive the rollup — that thinness is the finding, not a bug in the model.",
        "display": "table",
        "visualization_settings": {},
        "query": f"""
SELECT
    component_name,
    CAST(state_date AS VARCHAR)              AS state_date,
    total_intervals,
    ROUND(total_duration_minutes, 1)         AS total_minutes,
    ROUND(productive_minutes, 1)             AS productive_minutes,
    ROUND(downtime_minutes, 1)               AS downtime_minutes,
    ROUND(100 * availability_pct, 1)         AS availability_pct,
    most_frequent_state
FROM {GOLD}.gold_machine_availability
ORDER BY total_duration_minutes DESC, component_name, state_date
LIMIT 200
""".strip(),
    },

    # ── Row 2: SILVER ────────────────────────────────────────────────────
    {
        "name": "Story · Silver — Production Orders, Typed and Enriched",
        "description": "SILVER: German column names are now English, varchar dates are real dates, and derived measures exist that Bronze cannot express — scrap rates, planned duration and delivery delay. The Bronze audit columns ride along unchanged.",
        "display": "table",
        "visualization_settings": {},
        "query": f"""
SELECT
    order_number,
    CAST(plant_id AS VARCHAR)                  AS plant,
    order_type,
    CAST(order_registration_date AS VARCHAR)   AS registered,
    CAST(planned_end_date AS VARCHAR)          AS planned_end,
    order_quantity,
    goods_receipt_quantity,
    ROUND(100 * scrap_rate_planned, 2)         AS planned_scrap_pct,
    ROUND(100 * scrap_rate_unplanned, 2)       AS unplanned_scrap_pct,
    order_duration_planned_days,
    delivery_delay_days,
    _ingest_batch_id
FROM {SILVER}.silver_sap_production_orders
ORDER BY order_registration_date DESC, order_number
LIMIT 200
""".strip(),
    },
    {
        "name": "Story · Silver — Complaints, Typed with Lifecycle Flags",
        "description": "SILVER: REK_ANGELEGT_AM and REK_BEENDET_AM are now dates, REK_STATUS has become the boolean is_open, and resolution_days is derived. This is also where the negative-duration defect becomes visible for the first time.",
        "display": "table",
        "visualization_settings": {},
        "query": f"""
SELECT
    complaint_number,
    order_number,
    CAST(complaint_created_date AS VARCHAR) AS created,
    CAST(complaint_closed_date  AS VARCHAR) AS closed,
    complaint_status,
    is_open,
    resolution_days,
    CASE WHEN resolution_days < 0 THEN 'defect: closed before opened' END AS data_quality_flag,
    failure_mode_description                AS failure_mode,
    complaint_location                      AS site,
    _ingest_batch_id
FROM {SILVER}.silver_babtec_complaints
ORDER BY complaint_created_date DESC, complaint_number, order_number
LIMIT 200
""".strip(),
    },
    {
        "name": "Story · Silver — Machine States, Typed with Durations",
        "description": "SILVER: the two varchar timestamps become real timestamps, their difference becomes state_duration_minutes, and each raw code is mapped to a productive / downtime / other category. None of that exists in Bronze.",
        "display": "table",
        "visualization_settings": {},
        "query": f"""
SELECT
    component_name,
    CAST(CAST(state_start_ts AS TIMESTAMP) AS VARCHAR) AS state_start,
    CAST(CAST(state_end_ts AS TIMESTAMP) AS VARCHAR)   AS state_end,
    operating_state_short                    AS state_code,
    state_category,
    is_productive,
    is_downtime,
    ROUND(state_duration_minutes, 2)         AS duration_minutes,
    _ingest_batch_id
FROM {SILVER}.silver_opcua_component_states
ORDER BY state_duration_minutes DESC, component_name, state_start_ts
LIMIT 200
""".strip(),
    },

    # ── Row 3: BRONZE ────────────────────────────────────────────────────
    {
        "name": "Story · Bronze — Raw SAP Production Orders",
        "description": "BRONZE: the SAP extract exactly as it landed. Original German column names, every date still a varchar, nothing cleansed or rejected — plus the three audit columns that make the row traceable to its file and batch.",
        "display": "table",
        "visualization_settings": {},
        "query": f"""
SELECT
    auftragsnummer,
    werk,
    auftragsart,
    erfassungsdatum,
    geplanterstarttermin,
    geplanterendtermin,
    auftragsmenge,
    wareneingangsmenge,
    eingeplanterausschuss,
    ungeplanterausschuss,
    _source_file,
    _ingest_batch_id,
    CAST(_ingested_at AS VARCHAR) AS ingested_at
FROM {BRONZE}.bronze_sap_production_orders
LIMIT 200
""".strip(),
    },
    {
        "name": "Story · Bronze — Raw Babtec Complaints",
        "description": "BRONZE: the Babtec quality extract as delivered. REK_STATUS is still free text, both date columns are varchar, and FAUF is the untyped string that Silver will turn into the join to the order header.",
        "display": "table",
        "visualization_settings": {},
        "query": f"""
SELECT
    rek_vorgang_nr,
    fauf,
    rek_angelegt_am,
    rek_beendet_am,
    rek_status,
    rekt_bez,
    fh_bez,
    abteilung_ersteller,
    reklamation_benutzer_standort,
    _source_file,
    _ingest_batch_id,
    CAST(_ingested_at AS VARCHAR) AS ingested_at
FROM {BRONZE}.bronze_babtec_complaints
LIMIT 200
""".strip(),
    },
    {
        "name": "Story · Bronze — Raw OPC-UA Component States",
        "description": "BRONZE: shop-floor telemetry as emitted. Start and end are varchar with millisecond precision, state codes carry trailing whitespace, and there is no duration column — Silver computes all of it.",
        "display": "table",
        "visualization_settings": {},
        "query": f"""
SELECT
    component_type_name,
    component_state_start,
    component_state_end,
    operating_state_short,
    operating_state_description,
    _source_file,
    _ingest_batch_id,
    CAST(_ingested_at AS VARCHAR) AS ingested_at
FROM {BRONZE}.bronze_opcua_component_states
LIMIT 200
""".strip(),
    },
]


# ---------------------------------------------------------------------------
# Dashboard definitions — charts grouped per domain
# ---------------------------------------------------------------------------

# Explanatory markdown panel pinned to the top of every board: a reader must
# be able to tell what the numbers mean without asking the person who built it.
PANEL_W = 24   # full dashboard grid width
PANEL_H = 3    # grid rows the panel occupies

DASHBOARDS = [
    {
        "name": "Medallion — Complaint and Quality Analysis",
        "description": "The strongest data in the lakehouse: every complaint resolves to the production order that caused it. Failure-mode concentration, open backlog, resolution speed and complaint rate by plant, order type and department.",
        "panel": "### Complaint and Quality Analysis \u2014 how to read this board\n\nBabtec complaints joined to the SAP order that caused them, from `gold_complaint_analysis`. This join is what makes the board useful: every complaint carries its order's plant, type and dates.\n\n- **Failure mode Pareto** and **how concentrated are the failure modes** answer one question together: is quality loss driven by a few repeat defects (fix those first) or spread thin (a process problem, not a defect problem)?\n- **Complaint rate per plant / per order type** are rates, not counts. A high-volume plant will always have more complaints; only the rate says whether it is actually worse.\n- **Time to close** and **open backlog by department** separate intake from throughput. A growing backlog with steady intake means closure has slowed, not that quality has.\n- **Open versus closed by month** is the fastest read on whether the team is keeping up.\n\nA complaint counted here always resolves to a real production order, so any bar can be traced to the orders behind it.",
        "charts": COMPLAINT_CHARTS,
        "cols": 3,
        "card_w": 8, "card_h": 6,
    },
    {
        "name": "Medallion — Production and Plants",
        "description": "Order volume, yield, scrap accounting and operation lateness across the six plants. Yield is guarded so that zero-quantity orders and goods receipts larger than the order do not inflate it.",
        "panel": "### Production and Plants \u2014 how to read this board\n\nOrder volume, yield, scrap and lateness across the six plants, from `gold_production_quality_kpi`.\n\n- **Guarded yield** divides goods receipt by order quantity, but only for orders with a non-zero quantity and a receipt no larger than the order. Without that guard, cancelled and over-delivered orders push yield above 100%.\n- **Planned vs unplanned scrap** is the important split. Planned scrap is what the routing budgeted for; unplanned scrap is the addressable cost. Watch the unplanned series, not the total.\n- **Share of orders recording unplanned scrap** counts *orders affected*, not quantity \u2014 a few large events and many small ones look identical by quantity but very different here.\n- **Work centres ranked by scrap per operation** normalises by operation count, so a busy station does not top the list purely by volume.\n\nRising unplanned scrap or falling on-time delivery in a single plant/month cell is the signal worth chasing; the Silver and Bronze layers on the Medallion Story board show the rows behind any figure.",
        "charts": PRODUCTION_CHARTS,
        "cols": 3,
        "card_w": 8, "card_h": 6,
    },
    {
        "name": "Medallion — Machine States",
        "description": "OPC-UA shop-floor telemetry reported honestly. Deliberately not an OEE board: the feed carries about one interval per component, so the state mix and the coverage limit are shown instead of an availability ranking that a single sample cannot support.",
        "panel": "### Machine States \u2014 how to read this board, and its limit\n\nOPC-UA shop-floor telemetry from `gold_machine_availability`, reported honestly.\n\n**This is deliberately not an OEE board.** The feed carries roughly one interval per component, which is far too little to support an availability ranking \u2014 a single sample per machine would produce a league table that looks authoritative and means nothing. The card *Why there is no availability ranking here* shows that coverage limit directly.\n\nWhat the data does support:\n\n- **Where the logged time goes** \u2014 the state mix across all logged intervals.\n- **Most frequent operating states** and **interval duration distribution** \u2014 whether stoppages are many-and-brief or few-and-long, which points at very different causes.\n- **Operating state vocabulary needs a mapping** \u2014 the raw state codes are not yet normalised to a controlled vocabulary. Until they are, state categories are approximate.\n\nTreat this board as a data-readiness assessment for machine analytics, not as a machine performance report.",
        "charts": MACHINE_CHARTS,
        "cols": 3,
        "card_w": 8, "card_h": 6,
    },
    {
        "name": "Medallion — Pipeline Health and Data Quality",
        "description": "Whether the numbers on the other boards can be trusted: the live data-quality register, referential integrity between the sources, row counts and freshness at every medallion layer, and column coverage on the operational fields.",
        "panel": "### Pipeline Health and Data Quality \u2014 can the other boards be trusted?\n\nThis board exists to qualify every other board. Check it first when a number looks wrong.\n\n- **Data quality register** \u2014 known defects in the source extracts, measured live rather than asserted. The largest is operation date validity: 21,713 of 66,496 operations have an end before their start, and it is the *scheduled* dates that are mostly wrong (18,682) rather than the actual ones (3,031).\n- **Join integrity across the medallion** \u2014 whether complaints still resolve to orders, and operations to their headers. A drop here invalidates the Complaint board specifically.\n- **Row counts across the medallion** \u2014 Bronze and Silver should match unless a filter is intended; Gold is smaller because it aggregates.\n- **Freshness at every layer** and **ingest batch history** \u2014 when each layer last loaded, and whether every expected batch arrived. A stale Gold layer with fresh Bronze means the transform did not run.\n- **Column coverage** \u2014 null rates on the operational fields, so a metric built on a sparse column is not mistaken for a real trend.\n\nThese are observations about the source systems, not pipeline faults. The dbt suite encodes them as warnings so a known source defect does not block every build.",
        "charts": PIPELINE_CHARTS,
        "cols": 2,
        "card_w": 12, "card_h": 7,
    },
    {
        "name": "Medallion — Medallion Story: Bronze to Gold",
        "description": "Follows the same three datasets through every medallion layer, one layer per row. Read bottom to top to watch a raw varchar extract become a typed, cleansed record and then a finished reporting mart. The four domain boards are Gold-only so that the layer story lives here and nowhere else.",
        "panel": "### Medallion Story \u2014 the same data at all three layers\n\nOne dataset per column, one medallion layer per row. **Read bottom to top:** Bronze \u2192 Silver \u2192 Gold.\n\n- **Bronze** \u2014 exactly as delivered. German SAP column names, untranslated Babtec fields, OPC-UA strings with trailing whitespace, everything stored as varchar. Nothing is corrected, so the raw source can always be reconstructed.\n- **Silver** \u2014 names translated, types cast, whitespace stripped, durations and lifecycle flags derived. Analysable per row, but not yet aggregated. This is the layer to drill into when a Gold number looks wrong.\n- **Gold** \u2014 aggregated and partitioned marts, ready to report with no further calculation.\n\nThe four domain boards are Gold-only by design, so the layer story lives here and nowhere else. Following one column upward shows exactly what each layer contributes \u2014 and how much cleaning a raw extract actually needs before it can be trusted.",
        "charts": MEDALLION_STORY_CHARTS,
        "cols": 3,
        "card_w": 8, "card_h": 7,
    },
]

# ---------------------------------------------------------------------------
# One dashboard set per use case
#
# The catalogue above is written once, against the dbt schemas, and is NOT edited per track.
# For every other use case the same cards and dashboards are copied with the schema prefix
# swapped (dbt_lh_0N_* -> spark_lh_0N_* / kafka_lh_0N_*), so each set reads only its own
# tables and the three sets are equal by construction. The dbt set keeps its original names;
# the others carry a " [spark]" / " [kafka]" suffix.
#
# Kafka has no `_ingested_at / _source_file / _ingest_batch_id` on bronze (the Connect sink
# writes one `_kafka_metadata` struct instead). A bronze table of that track is therefore read
# through a subselect that derives the three audit columns from the struct, so the SAME SQL
# works unchanged:  _ingested_at = Kafka record time, _source_file = topic,
# _ingest_batch_id = YYYYMMDD of the record time.
#
# MB_USE_CASES (default "dbt,spark,kafka") picks the sets to build. Additive: a set of a use case
# that is NOT in the list is left untouched (run-all spark must not archive the dbt dashboards).
# MB_ARCHIVE_UNSELECTED=true restores the old behaviour (archive the sets that dropped out).
# ---------------------------------------------------------------------------
import copy
import re

USE_CASES = [u.strip().lower() for u in os.environ.get("MB_USE_CASES", "dbt,spark,kafka").split(",") if u.strip()]
_UNKNOWN = sorted(set(USE_CASES) - {"dbt", "spark", "kafka"})
if _UNKNOWN:
    sys.exit(f"[provision] MB_USE_CASES: unknown use case(s) {_UNKNOWN} (dbt | spark | kafka)")

_TRACK_PREFIX = {
    "dbt":   _PREFIX,
    "spark": os.environ.get("WXD_SPARK_SCHEMA", "").strip() or "spark_lh",
    "kafka": os.environ.get("WXD_KAFKA_MERGE_SCHEMA", "").strip() or "kafka_lh",
}

_KAFKA_TS = "from_unixtime(_kafka_metadata.timestamp / 1000.0)"


def _kafka_bronze(m):
    """`<kafka bronze schema>.bronze_x` -> a subselect with the three audit columns derived."""
    return (f"(SELECT *, CAST({_KAFKA_TS} AS TIMESTAMP) AS _ingested_at, "
            f"_kafka_metadata.topic AS _source_file, "
            f"date_format({_KAFKA_TS}, '%Y%m%d') AS _ingest_batch_id "
            f"FROM {m.group(0)}) AS {m.group(1)}")


def _retarget(text, track):
    """Swap the dbt schema prefix for the track's; Kafka bronze also gets its audit columns."""
    if track == "dbt" or not isinstance(text, str):
        return text
    out = re.sub(rf"\b{re.escape(_PREFIX)}_0([1-4])_", lambda m: f"{_TRACK_PREFIX[track]}_0{m.group(1)}_", text)
    if track == "kafka":
        out = re.sub(rf"\b{re.escape(_TRACK_PREFIX['kafka'])}_02_bronze\.(bronze_\w+)", _kafka_bronze, out)
    return out


def _chart_for(chart, track):
    if track == "dbt":
        return chart
    c = copy.deepcopy(chart)
    c["name"] = f"{chart['name']} [{track}]"
    c["query"] = _retarget(chart["query"], track)
    if c.get("description"):
        c["description"] = _retarget(chart["description"], track)
    return c


def _dashboard_for(dash, track):
    if track == "dbt":
        return dash
    d = copy.deepcopy(dash)
    d["name"] = f"{dash['name']} [{track}]"
    d["charts"] = [_chart_for(c, track) for c in dash["charts"]]
    d["description"] = f"[{track} tables: {_TRACK_PREFIX[track]}_0N_*] " + (dash.get("description") or "")
    return d


ARCHIVE_UNSELECTED = os.environ.get("MB_ARCHIVE_UNSELECTED", "").strip().lower() in {"1", "true", "yes"}


def _track_of(name):
    """The use case a card/dashboard name belongs to: ' [spark]' / ' [kafka]' suffix, else dbt."""
    for t in ("spark", "kafka"):
        if name.endswith(f" [{t}]"):
            return t
    return "dbt"


def _unselected_track(name):
    """True when the name belongs to a use case this run does not build (never archived then)."""
    return not ARCHIVE_UNSELECTED and _track_of(name) not in USE_CASES


_BASE_DASHBOARDS = DASHBOARDS
DASHBOARDS = [_dashboard_for(d, t) for t in USE_CASES for d in _BASE_DASHBOARDS]

# Flat list of all charts (for creation; dashboards reference them by name)
ALL_CHARTS = [c for d in DASHBOARDS for c in d["charts"]]


# ---------------------------------------------------------------------------
# HTTP helpers (stdlib only)
# ---------------------------------------------------------------------------

def req(path, data=None, headers=None, method=None):
    url = MB + path
    body = json.dumps(data).encode() if data is not None else None
    hdrs = {"Content-Type": "application/json"}
    if headers:
        hdrs.update(headers)
    request = urllib.request.Request(url, data=body, headers=hdrs, method=method)
    with urllib.request.urlopen(request, timeout=30) as resp:
        raw = resp.read().decode()
        return json.loads(raw) if raw else {}


# ---------------------------------------------------------------------------
# Bootstrap helpers
# ---------------------------------------------------------------------------

def wait_for_metabase():
    deadline = time.time() + 300
    attempt = 0
    while time.time() < deadline:
        try:
            print(f"[provision] checking Metabase health at {MB} (attempt {attempt})...")
            req("/api/health")
            print("[provision] Metabase is healthy [OK]")
            return
        except Exception as exc:  # noqa: BLE001
            remaining = int(deadline - time.time())
            print(f"[provision] waiting for Metabase (~{remaining}s left)... {exc}")
            time.sleep(5)
            attempt += 1
    sys.exit("[provision] Metabase never became healthy within 300s")


def get_session():
    """Return a session id, creating the admin user on first run (idempotent)."""
    props = req("/api/session/properties")
    if not props.get("has-user-setup"):
        token = props.get("setup-token")
        setup_payload = {
            "token": token,
            "user": {
                "first_name": "Admin",
                "last_name": "User",
                "email": EMAIL,
                "password": PASSWORD,
                "site_name": SITE_NAME,
            },
            "prefs": {"site_name": SITE_NAME, "allow_tracking": False},
        }
        try:
            session = req("/api/setup", setup_payload).get("id")
        except urllib.error.HTTPError as exc:
            sys.exit(f"[provision] setup failed: {exc.read().decode()}")
        print(f"[provision] admin user created: {EMAIL}")
        return session

    try:
        session = req("/api/session", {"username": EMAIL, "password": PASSWORD}).get("id")
    except urllib.error.HTTPError as exc:
        sys.exit(
            "[provision] Metabase already set up but login failed for "
            f"{EMAIL} — check MB_SETUP_EMAIL / MB_SETUP_PASSWORD: {exc.read().decode()}"
        )
    print(f"[provision] logged in as existing admin: {EMAIL}")
    return session


def database_exists(session):
    resp = req("/api/database", headers={"X-Metabase-Session": session})
    databases = resp.get("data", resp) if isinstance(resp, dict) else resp
    return any(db.get("name") == DB_NAME for db in databases)


def get_database_id(session):
    resp = req("/api/database", headers={"X-Metabase-Session": session})
    databases = resp.get("data", resp) if isinstance(resp, dict) else resp
    for db in databases:
        if db.get("name") == DB_NAME:
            return db["id"]
    return None


# ---------------------------------------------------------------------------
# Content creation
# ---------------------------------------------------------------------------

# Sentinel Metabase substitutes when it serves back a saved password via GET.
# If we see this we MUST push the real key or every query will fail with
# AMSAccessDeniedException / "Failed to get zen instance token".
_MB_PASS_SENTINEL = "**MetabasePass**"

# Must match entrypoint.sh's TRUSTSTORE/STOREPASS exactly — that script builds
# this JKS from the cluster CA and trusts it JVM-wide via JAVA_TOOL_OPTIONS,
# which works but is invisible in the database's own connection details (not
# visible/auditable via the Metabase UI or API, and silently ungrounded if the
# entrypoint's cert import ever fails). Setting it explicitly here too makes
# the trust store an explicit, visible part of the connection instead of an
# implicit JVM-wide side effect.
#
# Field names come from the shipped driver's own schema, not guesswork —
# extracted from metabase/presto-jdbc/metabase-plugin.yaml inside metabase.jar
# (`unzip -p /app/metabase.jar metabase/presto-jdbc/metabase-plugin.yaml`).
# "ssl-truststore" is NOT the toggle — it's the secret/file field itself;
# the boolean the edit form actually reads is "ssl-use-truststore". Stuffing
# SSLTrustStorePath/Password into "additional-options" (an earlier attempt)
# is silently accepted by the JDBC driver but leaves the Admin > Databases
# edit form showing the toggle off with an empty path, since the UI has no
# way to know a raw JDBC option string represents its truststore fields.
_TRUSTSTORE_PATH = "/tmp/wxd-truststore.jks"
_TRUSTSTORE_PASSWORD = "changeit"


def _presto_ssl_truststore_fields() -> dict:
    """First-class connection-detail fields for the JKS trust store, using the
    driver's real property names (see comment above _TRUSTSTORE_PATH)."""
    return {
        "ssl-use-keystore": False,
        "ssl-use-truststore": True,
        "ssl-truststore-options": "local",
        "ssl-truststore-path": _TRUSTSTORE_PATH,
        "ssl-truststore-password": {"value": _TRUSTSTORE_PASSWORD},
    }


def _presto_additional_options(instance_id: str) -> str:
    """Build the presto-jdbc 'additional-options' query string: just the
    LhInstanceId routing header — the trust store is set via first-class
    fields (_presto_ssl_truststore_fields), not this free-text option box."""
    if not instance_id:
        return ""
    header = urllib.parse.quote(f"LhInstanceId:{instance_id}", safe="")
    return f"customHeaders={header}"


def repair_database_credentials(session):
    """Detect and fix the **MetabasePass** sentinel left by Metabase's GET redaction.

    WHY THIS HAPPENS
      Metabase never returns real passwords in GET /api/database responses — it
      replaces them with the string "**MetabasePass**". If anything (the UI Save
      button, a PUT that round-trips a GET payload, a tool that reads-then-writes)
      submits that sentinel value back, Metabase stores it literally and the JDBC
      driver sends it to Presto as the API key — causing:
        AMSAccessDeniedException: Failed to get zen instance token: unable to find
        instance with given instance id

    FIX
      Every provision run checks for the sentinel and, if found, pushes the real
      WXD_API_KEY from the environment back into the database record.
    """
    headers = {"X-Metabase-Session": session}
    api_key = os.environ.get("WXD_API_KEY", "").strip()
    if not api_key:
        print("[provision] WARNING: WXD_API_KEY not set — cannot repair credentials")
        return

    resp = req("/api/database", headers=headers)
    databases = resp.get("data", resp) if isinstance(resp, dict) else resp
    for db in databases:
        if db.get("name") != DB_NAME:
            continue
        details = db.get("details", {})
        if details.get("password") != _MB_PASS_SENTINEL:
            print(f"[provision] DB credentials OK for '{DB_NAME}' — no repair needed")
            return

        print(
            f"[provision] DETECTED **MetabasePass** sentinel in '{DB_NAME}' (id={db['id']}) "
            "— patching real WXD_API_KEY back..."
        )
        # Build the correct details with the real key
        instance_id = os.environ.get("WXD_INSTANCE_ID", "").strip()
        new_details = {
            "host":     os.environ.get("WXD_HOST", details.get("host", "")),
            "port":     int(os.environ.get("WXD_PORT", details.get("port", 443))),
            "catalog":  os.environ.get("WXD_CATALOG", details.get("catalog", "iceberg_data")),
            "user":     os.environ.get("WXD_USER", details.get("user", "ibmlhapikey_cpadmin")),
            "password": api_key,
            "ssl":      True,
            **_presto_ssl_truststore_fields(),
        }
        if instance_id:
            new_details["additional-options"] = _presto_additional_options(instance_id)
        schema = os.environ.get("WXD_METABASE_SCHEMA", "").strip()
        if schema:
            new_details["schema"] = schema

        try:
            req(
                f"/api/database/{db['id']}",
                {"engine": "presto-jdbc", "name": DB_NAME, "details": new_details},
                headers=headers,
                method="PUT",
            )
            print(f"[provision] credentials repaired for '{DB_NAME}'. [OK]")
        except urllib.error.HTTPError as exc:
            print(f"[provision] WARNING: credential repair failed: {exc.read().decode()[:300]}")
        return

    print(f"[provision] DB '{DB_NAME}' not found — skipping credential repair")


# ---------------------------------------------------------------------------
# Reconciliation
#
# Earlier revisions of this script were create-only: a card that already
# existed by name was skipped, so editing its SQL here changed nothing in a
# running Metabase and stale cards accumulated forever. Provisioning is now
# DECLARATIVE — the catalogue above is the single source of truth:
#
#   • a card in the catalogue but not in Metabase  -> created
#   • a card in both, with any field changed        -> updated in place
#     (the card keeps its id, so dashboard placement and any bookmark survive)
#   • a card Metabase has that the catalogue dropped -> archived, if it is one
#     of ours (see MANAGED_CARD_PREFIXES). Cards authored by hand in the UI
#     are never touched.
#   • a dashboard not in the catalogue              -> archived, same rule
#   • dashcards are rewritten on every run, so reordering or resizing a board
#     here takes effect on the next provision.
#
# Archiving rather than deleting is deliberate: everything stays recoverable
# from Metabase's archive, and nothing is destroyed by a config typo.
# ---------------------------------------------------------------------------

# Only cards and dashboards whose name starts with one of these is ours to
# archive. "Gold · ", "Silver · ", "Bronze · " and "Overview — " are the
# prefixes used by the pre-rebuild catalogue and are listed so that the first
# run after the rebuild cleans them up.
MANAGED_CARD_PREFIXES = (
    "Quality — ", "Production — ", "Machines — ", "Pipeline — ", "Story · ",
    "Gold · ", "Silver · ", "Bronze · ", "Overview — ",
)
MANAGED_DASHBOARD_PREFIXES = ("Medallion — ", "Medallion Lakehouse — ")
# per-use-case copies are named "<original name> [spark]" / "[kafka]", so they start with the same prefixes

# Metabase ships an "E-commerce Insights" dashboard on the bundled Sample
# Database. Both are noise in a workshop instance, so they are removed unless
# MB_KEEP_SAMPLE_CONTENT=true.
SAMPLE_DASHBOARD_NAMES = {"E-commerce Insights"}
SAMPLE_DATABASE_NAMES  = {"Sample Database"}
KEEP_SAMPLE = os.environ.get("MB_KEEP_SAMPLE_CONTENT", "").lower() in ("1", "true", "yes")


def _is_managed(name, prefixes):
    return any(name.startswith(p) for p in prefixes)


def remove_sample_content(session):
    """Archive Metabase's bundled sample dashboard and drop the Sample Database."""
    if KEEP_SAMPLE:
        print("[provision] MB_KEEP_SAMPLE_CONTENT set — leaving sample content in place.")
        return
    headers = {"X-Metabase-Session": session}

    try:
        for d in req("/api/dashboard", headers=headers):
            if d.get("name") in SAMPLE_DASHBOARD_NAMES and not d.get("archived"):
                req(f"/api/dashboard/{d['id']}", {"archived": True},
                    headers=headers, method="PUT")
                print(f"[provision] archived sample dashboard '{d['name']}'")
    except Exception as exc:  # noqa: BLE001
        print(f"[provision] WARNING: sample dashboard cleanup skipped: {exc}")

    try:
        for db in req("/api/database", headers=headers).get("data", []):
            if db.get("name") in SAMPLE_DATABASE_NAMES:
                req(f"/api/database/{db['id']}", headers=headers, method="DELETE")
                print(f"[provision] removed sample data source '{db['name']}'")
    except Exception as exc:  # noqa: BLE001
        print(f"[provision] WARNING: sample database cleanup skipped: {exc}")


def _card_payload(spec, db_id):
    return {
        "name": spec["name"],
        "description": spec.get("description"),
        "display": spec.get("display", "table"),
        "visualization_settings": spec.get("visualization_settings", {}),
        "dataset_query": {
            "type": "native",
            "native": {"query": spec["query"]},
            "database": db_id,
        },
    }


def _stored_query(detail):
    """Return the native SQL Metabase currently holds for a card.

    The payload shape moved between versions and both are still in the wild:
      * legacy  -> dataset_query.native.query
      * v0.50+  -> dataset_query.stages[-1].native   (MBQL lib shape)
    v0.63 also mirrors the legacy shape under `legacy_query`. Writes still use
    the legacy shape, which every version accepts.
    """
    for source in (detail.get("dataset_query"), detail.get("legacy_query")):
        if not isinstance(source, dict):
            continue
        native = source.get("native")
        if isinstance(native, dict) and native.get("query"):
            return native["query"]
        if isinstance(native, str) and native:
            return native
        stages = source.get("stages")
        if isinstance(stages, list):
            for stage in reversed(stages):
                if isinstance(stage, dict):
                    inner = stage.get("native")
                    if isinstance(inner, str) and inner:
                        return inner
                    if isinstance(inner, dict) and inner.get("query"):
                        return inner["query"]
    return ""


def _card_differs(existing, spec, db_id, headers):
    """True when any field this script owns has drifted from the catalogue.

    Two subtleties, both learned the hard way:

    * Only the keys this catalogue actually sets are compared. Metabase adds
      defaults of its own to visualization_settings, and comparing the whole
      dict would report every card as changed on every run.
    * The /api/card LIST endpoint omits the native query text, so the SQL has
      to be read from the per-card detail endpoint — and read through
      _stored_query(), because the payload shape differs between Metabase
      versions. Comparing against the list payload, or assuming one shape,
      silently reports every card as changed on every run.
    """
    if existing.get("description") != spec.get("description"):
        return True
    if existing.get("display") != spec.get("display", "table"):
        return True
    wanted_vs   = spec.get("visualization_settings", {})
    existing_vs = existing.get("visualization_settings") or {}
    if any(existing_vs.get(k) != v for k, v in wanted_vs.items()):
        return True
    try:
        detail = req(f"/api/card/{existing['id']}", headers=headers)
    except urllib.error.HTTPError:
        return True  # cannot read it back — safest to rewrite
    if _stored_query(detail).strip() != spec["query"].strip():
        return True
    return False


def ensure_all_content(session, db_id):
    """Reconcile Metabase against the catalogue above. Idempotent."""
    headers = {"X-Metabase-Session": session}

    remove_sample_content(session)

    wanted_cards = {c["name"] for c in ALL_CHARTS}
    wanted_dashboards = {d["name"] for d in DASHBOARDS}

    # ── Cards: create, update, archive ────────────────────────────────────
    existing_cards = [c for c in req("/api/card", headers=headers) if not c.get("archived")]
    by_name = {c["name"]: c for c in existing_cards}
    name_to_id = {}
    created = updated = unchanged = 0

    for spec in ALL_CHARTS:
        payload = _card_payload(spec, db_id)
        existing = by_name.get(spec["name"])
        if existing is None:
            try:
                card = req("/api/card", payload, headers=headers)
                name_to_id[spec["name"]] = card["id"]
                created += 1
                print(f"[provision] created chart '{spec['name']}' (id={card['id']})")
            except urllib.error.HTTPError as exc:
                print(f"[provision] WARNING: could not create chart '{spec['name']}': "
                      f"{exc.read().decode()[:300]}")
            continue

        name_to_id[spec["name"]] = existing["id"]
        if _card_differs(existing, spec, db_id, headers):
            try:
                req(f"/api/card/{existing['id']}", payload, headers=headers, method="PUT")
                updated += 1
                print(f"[provision] updated chart '{spec['name']}' (id={existing['id']})")
            except urllib.error.HTTPError as exc:
                print(f"[provision] WARNING: could not update chart '{spec['name']}': "
                      f"{exc.read().decode()[:300]}")
        else:
            unchanged += 1

    archived_cards = 0
    for card in existing_cards:
        name = card["name"]
        if name in wanted_cards:
            continue
        if not _is_managed(name, MANAGED_CARD_PREFIXES):
            continue  # hand-authored in the UI — leave it alone
        if _unselected_track(name):
            continue  # another use case's set: not part of this run
        try:
            req(f"/api/card/{card['id']}", {"archived": True}, headers=headers, method="PUT")
            archived_cards += 1
            print(f"[provision] archived retired chart '{name}' (id={card['id']})")
        except urllib.error.HTTPError as exc:
            print(f"[provision] WARNING: could not archive '{name}': "
                  f"{exc.read().decode()[:300]}")

    print(f"[provision] charts: {created} created, {updated} updated, "
          f"{unchanged} unchanged, {archived_cards} archived.")

    # ── Dashboards: create, update, lay out, archive ──────────────────────
    all_dashboards = [d for d in req("/api/dashboard", headers=headers) if not d.get("archived")]
    dash_by_name = {d["name"]: d for d in all_dashboards}

    for dash_spec in DASHBOARDS:
        dash_name = dash_spec["name"]
        cols   = dash_spec["cols"]
        card_w = dash_spec["card_w"]
        card_h = dash_spec["card_h"]
        dash_desc = dash_spec.get("description")

        dashboard = dash_by_name.get(dash_name)
        if dashboard is None:
            dashboard = req("/api/dashboard",
                            {"name": dash_name, "description": dash_desc},
                            headers=headers)
            print(f"[provision] created dashboard '{dash_name}' (id={dashboard['id']})")
        elif dashboard.get("description") != dash_desc:
            req(f"/api/dashboard/{dashboard['id']}", {"description": dash_desc},
                headers=headers, method="PUT")
            print(f"[provision] updated description for dashboard '{dash_name}'")

        chart_ids = [name_to_id[c["name"]] for c in dash_spec["charts"]
                     if c["name"] in name_to_id]
        dash_detail = req(f"/api/dashboard/{dashboard['id']}", headers=headers)
        current = dash_detail.get("dashcards", [])

        # Reuse an existing dashcard id where the card is already placed, so
        # Metabase treats this as a move rather than a delete-and-recreate.
        existing_dashcard = {c.get("card_id"): c for c in current}
        # A dashcard with card_id None is the explanatory markdown panel.
        prev_panel = next((c for c in current if c.get("card_id") is None), None)
        panel_text = dash_spec.get("panel")
        row_offset = PANEL_H if panel_text else 0

        layout = []
        if panel_text:
            layout.append({
                "id": prev_panel["id"] if prev_panel else -99,
                "card_id": None,
                "row": 0,
                "col": 0,
                "size_x": PANEL_W,
                "size_y": PANEL_H,
                "visualization_settings": {
                    "virtual_card": {
                        "name": None,
                        "display": "text",
                        "visualization_settings": {},
                        "dataset_query": {},
                        "archived": False,
                    },
                    "text": panel_text,
                    "dashcard.background": False,
                },
            })
        for i, cid in enumerate(chart_ids):
            prev = existing_dashcard.get(cid)
            layout.append({
                "id": prev["id"] if prev else -(i + 1),
                "card_id": cid,
                "row": (i // cols) * card_h + row_offset,
                "col": (i % cols) * card_w,
                "size_x": card_w,
                "size_y": card_h,
            })

        # Compare placement per card rather than the order the API returned
        # the dashcards in — that order is not stable and an ordered compare
        # rewrites the layout on every run.
        panel_current = (
            prev_panel or {}
        ).get("visualization_settings", {}).get("text")
        same = (
            {c.get("card_id") for c in current if c.get("card_id")} == set(chart_ids)
            and len(current) == len(chart_ids) + (1 if panel_text else 0)
            and panel_current == panel_text
            and all(
                existing_dashcard[l["card_id"]].get(k) == l[k]
                for l in layout
                if l["card_id"] is not None
                for k in ("row", "col", "size_x", "size_y")
            )
        )
        if same:
            print(f"[provision] dashboard '{dash_name}' already laid out "
                  f"({len(chart_ids)} charts).")
            continue

        req(f"/api/dashboard/{dashboard['id']}/cards", {"cards": layout},
            headers=headers, method="PUT")
        print(f"[provision] laid out '{dash_name}' with {len(layout)} chart(s). [OK]")

    archived_dashboards = 0
    for d in all_dashboards:
        name = d["name"]
        if name in wanted_dashboards:
            continue
        if not _is_managed(name, MANAGED_DASHBOARD_PREFIXES):
            continue
        if _unselected_track(name):
            continue  # another use case's set: not part of this run
        try:
            req(f"/api/dashboard/{d['id']}", {"archived": True},
                headers=headers, method="PUT")
            archived_dashboards += 1
            print(f"[provision] archived retired dashboard '{name}' (id={d['id']})")
        except urllib.error.HTTPError as exc:
            print(f"[provision] WARNING: could not archive dashboard '{name}': "
                  f"{exc.read().decode()[:300]}")
    if archived_dashboards:
        print(f"[provision] dashboards: {archived_dashboards} archived.")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def build_presto_details():
    """Presto connection details built from the current WXD_* env values."""
    instance_id = os.environ.get("WXD_INSTANCE_ID", "").strip()
    details = {
        "host": os.environ["WXD_HOST"],
        "port": int(os.environ.get("WXD_PORT", "443")),
        "catalog": os.environ.get("WXD_CATALOG", "iceberg_data"),
        "user": os.environ.get("WXD_USER", "ibmlhapikey_cpadmin"),
        "password": os.environ["WXD_API_KEY"],
        "ssl": True,
        **_presto_ssl_truststore_fields(),
    }
    if instance_id:
        details["additional-options"] = _presto_additional_options(instance_id)
    schema = os.environ.get("WXD_METABASE_SCHEMA", "").strip()
    if schema:
        details["schema"] = schema
    return details


def refresh_database_credentials(session, db_id):
    """PUT the current .env connection details onto the existing data source."""
    details = build_presto_details()
    try:
        req(f"/api/database/{db_id}", {"engine": "presto-jdbc", "details": details},
            headers={"X-Metabase-Session": session}, method="PUT")
        print(f"[provision] data source '{DB_NAME}' (id={db_id}) credentials refreshed from .env. [OK]")
    except urllib.error.HTTPError as exc:
        print(f"[provision] WARNING: could not refresh data-source credentials: {exc.read().decode()[:300]}")


def main():
    wait_for_metabase()
    session = get_session()

    if database_exists(session):
        print(f"[provision] data source '{DB_NAME}' already exists — verifying demo content.")
        # Push the CURRENT .env values into the existing data source every run.
        # `bin/demo setup --rotate-api-key` mints a new API key and the Presto
        # host / instance id change when the engine is re-created; a data source
        # created earlier would keep the old values and every chart would fail
        # with AMS_CANNOT_GET_TOKEN. This also overwrites a stored
        # **MetabasePass** sentinel, so it supersedes repair_database_credentials.
        db_id = get_database_id(session)
        refresh_database_credentials(session, db_id)
        ensure_all_content(session, db_id)
        print(f"[provision] done — open http://localhost:3003  (login: {EMAIL} / {PASSWORD})")
        return

    details = build_presto_details()

    db_payload = {
        "engine": "presto-jdbc",
        "name": DB_NAME,
        "details": details,
        "is_full_sync": True,
    }

    headers_auth = {"X-Metabase-Session": session}
    attempts      = int(os.environ.get("MB_DB_ADD_ATTEMPTS", "20"))
    interval      = int(os.environ.get("MB_DB_ADD_INTERVAL", "15"))
    db_add_deadline = time.time() + int(os.environ.get("MB_DB_ADD_DEADLINE", "300"))
    print(
        f"[provision] adding Presto data source '{DB_NAME}' "
        f"({details['host']}:{details['port']}, up to {attempts} attempts / "
        f"~{int(db_add_deadline - time.time())}s)..."
    )
    for attempt in range(1, attempts + 1):
        if time.time() > db_add_deadline:
            sys.exit("[provision] deadline reached while adding data source")
        try:
            print(f"[provision] add attempt {attempt}/{attempts}")
            created = req("/api/database", db_payload, headers=headers_auth)
            db_id   = created["id"]
            print(f"[provision] data source added (id={db_id}). [OK]")
            break
        except urllib.error.HTTPError as exc:
            err = exc.read().decode()[:300]
            print(f"[provision] attempt {attempt} failed: {err}")
            if attempt < attempts:
                time.sleep(interval)
    else:
        sys.exit(f"[provision] could not add data source after {attempts} attempts")

    ensure_all_content(session, db_id)
    print(f"[provision] done — open http://localhost:3003  (login: {EMAIL} / {PASSWORD})")
    print(f"[provision] dashboards created:")
    for d in DASHBOARDS:
        print(f"  • {d['name']}  ({len(d['charts'])} charts)")


if __name__ == "__main__":
    main()
