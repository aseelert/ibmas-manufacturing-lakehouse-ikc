# SQL Query Catalogue

This is the long list of ready-made queries over the gold, silver and bronze tables, grouped by topic. It is for readers who want a query for a specific question, for example scrap, delays or complaints; the shorter, explained set is the [SQL query reference](queries.md), and the tables are described in the [data model](../architecture/data-model.md).

The settings used on this page live in `.env`; the complete file is in the [Full .env example](../configure.md#full-env-example).

> All queries use fully-qualified table names:
> **`iceberg_data.dbt_lh_<NN_layer>.<table>`**
>
> Paste directly into the **watsonx.data SQL editor** or any Presto-compatible client.
> The schema prefix `dbt_lh` matches `WXD_SCHEMA` in your `.env`.
> Adjust it if you used a different prefix.

---

## Gold Layer — Production Quality KPI

### Scrap Rate Trend by Plant (monthly)

*Used in [Metabase](https://www.metabase.com/docs/latest/): "Production — Scrap Rate Trend by Plant (monthly)" · line chart*

```sql
SELECT
    CAST(reporting_month AS VARCHAR)          AS reporting_month,
    CAST(plant_id AS VARCHAR)                 AS plant_id,
    order_type,
    total_orders,
    ROUND(avg_planned_scrap_rate   * 100, 2)  AS planned_scrap_pct,
    ROUND(avg_unplanned_scrap_rate * 100, 2)  AS unplanned_scrap_pct
FROM iceberg_data.dbt_lh_04_gold.gold_production_quality_kpi
ORDER BY reporting_month ASC, plant_id
LIMIT 500;
```

### On-Time Delivery % by Plant / Month

*Used in Metabase: "Production — On-Time Delivery % by Plant/Month" · bar chart*

```sql
SELECT
    CAST(reporting_month AS VARCHAR)           AS reporting_month,
    CAST(plant_id AS VARCHAR)                  AS plant_id,
    order_type,
    ROUND(on_time_delivery_pct * 100, 1)       AS on_time_delivery_pct,
    total_orders,
    late_orders,
    on_time_orders,
    ROUND(avg_delivery_delay_days, 1)          AS avg_delay_days
FROM iceberg_data.dbt_lh_04_gold.gold_production_quality_kpi
WHERE on_time_delivery_pct IS NOT NULL
ORDER BY reporting_month DESC, plant_id
LIMIT 500;
```

### Order Volume by Plant & Type

*Used in Metabase: "Production — Order Volume by Plant & Type" · stacked bar*

```sql
SELECT
    CAST(reporting_month AS VARCHAR)          AS reporting_month,
    CAST(plant_id AS VARCHAR)                 AS plant_id,
    order_type,
    total_orders,
    total_order_qty,
    total_goods_receipt_qty,
    ROUND(avg_order_completion_pct * 100, 1)  AS completion_pct
FROM iceberg_data.dbt_lh_04_gold.gold_production_quality_kpi
ORDER BY reporting_month DESC, total_orders DESC
LIMIT 500;
```

### Planned vs Unplanned Scrap Totals by Plant

*Used in Metabase: "Production — Planned vs Unplanned Scrap Totals" · stacked bar*

```sql
SELECT
    CAST(plant_id AS VARCHAR)           AS plant_id,
    SUM(total_planned_scrap_qty)        AS total_planned_scrap_qty,
    SUM(total_unplanned_scrap_qty)      AS total_unplanned_scrap_qty,
    SUM(total_order_qty)                AS total_order_qty,
    SUM(total_goods_receipt_qty)        AS total_goods_receipt_qty
FROM iceberg_data.dbt_lh_04_gold.gold_production_quality_kpi
GROUP BY plant_id
ORDER BY plant_id;
```

### Order Type Distribution

*Used in Metabase: "Production — Order Type Distribution" · pie chart*

```sql
SELECT
    order_type,
    SUM(total_orders) AS order_count
FROM iceberg_data.dbt_lh_04_gold.gold_production_quality_kpi
GROUP BY order_type
ORDER BY order_count DESC;
```

### Lead Time vs Delivery Delay (scatter)

*Used in Metabase: "Production — Lead Time vs Delivery Delay" · scatter / bubble*

```sql
SELECT
    CAST(plant_id AS VARCHAR)             AS plant_id,
    order_type,
    CAST(reporting_month AS VARCHAR)      AS reporting_month,
    ROUND(avg_planned_lead_time_days, 1)  AS avg_planned_lead_time_days,
    ROUND(avg_delivery_delay_days, 1)     AS avg_delivery_delay_days,
    total_orders
FROM iceberg_data.dbt_lh_04_gold.gold_production_quality_kpi
WHERE avg_planned_lead_time_days IS NOT NULL
  AND avg_delivery_delay_days    IS NOT NULL
ORDER BY reporting_month DESC
LIMIT 300;
```

### Full KPI Summary (latest month per plant)

```sql
SELECT
    CAST(plant_id AS VARCHAR)                         AS plant_id,
    order_type,
    CAST(MAX(reporting_month) AS VARCHAR)             AS latest_month,
    SUM(total_orders)                                 AS total_orders,
    ROUND(AVG(avg_planned_scrap_rate)   * 100, 2)     AS avg_planned_scrap_pct,
    ROUND(AVG(avg_unplanned_scrap_rate) * 100, 2)     AS avg_unplanned_scrap_pct,
    ROUND(AVG(on_time_delivery_pct)     * 100, 1)     AS avg_otd_pct,
    ROUND(AVG(avg_delivery_delay_days), 1)            AS avg_delay_days
FROM iceberg_data.dbt_lh_04_gold.gold_production_quality_kpi
GROUP BY plant_id, order_type
ORDER BY plant_id, order_type;
```

---

## Gold Layer — Complaint Analysis

### Monthly Volume & Resolution Tier

*Used in Metabase: "Complaints — Monthly Volume & Resolution Tier" · stacked bar*

```sql
SELECT
    CAST(complaint_month AS VARCHAR)  AS complaint_month,
    resolution_tier,
    complaint_category,
    COUNT(*)                          AS complaint_count,
    ROUND(AVG(resolution_days), 1)    AS avg_resolution_days
FROM iceberg_data.dbt_lh_04_gold.gold_complaint_analysis
GROUP BY
    complaint_month,
    resolution_tier,
    complaint_category
ORDER BY complaint_month ASC, complaint_count DESC
LIMIT 500;
```

### Open vs Closed Status

*Used in Metabase: "Complaints — Open vs Closed" · pie chart*

```sql
SELECT
    CASE WHEN is_open THEN 'Open' ELSE 'Closed' END  AS complaint_status,
    COUNT(*)                                          AS count
FROM iceberg_data.dbt_lh_04_gold.gold_complaint_analysis
GROUP BY is_open;
```

### Top 20 Failure Modes

*Used in Metabase: "Complaints — Failure Mode Frequency" · horizontal bar*

```sql
SELECT
    failure_mode_description,
    failure_mode_code,
    COUNT(*)                                          AS complaint_count,
    ROUND(AVG(resolution_days), 1)                    AS avg_resolution_days,
    SUM(CASE WHEN is_open THEN 1 ELSE 0 END)          AS open_complaints
FROM iceberg_data.dbt_lh_04_gold.gold_complaint_analysis
WHERE failure_mode_description IS NOT NULL
GROUP BY
    failure_mode_description,
    failure_mode_code
ORDER BY complaint_count DESC
LIMIT 20;
```

### Resolution Tier Distribution

*Used in Metabase: "Complaints — Resolution Days Distribution" · grouped bar*

```sql
SELECT
    resolution_tier,
    complaint_category,
    COUNT(*)                        AS count,
    ROUND(AVG(resolution_days), 1)  AS avg_days
FROM iceberg_data.dbt_lh_04_gold.gold_complaint_analysis
GROUP BY
    resolution_tier,
    complaint_category
ORDER BY
    CASE resolution_tier
        WHEN 'FAST (<=3 days)'      THEN 1
        WHEN 'NORMAL (4-14 days)'   THEN 2
        WHEN 'SLOW (15-30 days)'    THEN 3
        WHEN 'ESCALATED (>30 days)' THEN 4
        ELSE 5
    END;
```

### Complaint Backlog by Location & Month

*Used in Metabase: "Overview — Complaint Backlog" · stacked bar*

```sql
SELECT
    complaint_month,
    complaint_location,
    COUNT(*)  AS open_complaints
FROM iceberg_data.dbt_lh_04_gold.gold_complaint_analysis
WHERE is_open = TRUE
  AND complaint_month IS NOT NULL
GROUP BY
    complaint_month,
    complaint_location
ORDER BY complaint_month ASC
LIMIT 200;
```

### Department × Failure Mode Cross-Tab

*Used in Metabase: "Complaints — Dept vs Failure Mode" · table*

```sql
SELECT
    creating_department,
    failure_mode_description,
    COUNT(*)                                           AS complaint_count,
    SUM(CASE WHEN is_open THEN 1 ELSE 0 END)           AS open_count,
    ROUND(AVG(resolution_days), 1)                     AS avg_resolution_days,
    ROUND(AVG(days_order_to_complaint), 1)             AS avg_days_order_to_complaint
FROM iceberg_data.dbt_lh_04_gold.gold_complaint_analysis
WHERE creating_department    IS NOT NULL
  AND failure_mode_description IS NOT NULL
GROUP BY
    creating_department,
    failure_mode_description
ORDER BY complaint_count DESC
LIMIT 30;
```

---

## Gold Layer — Machine Availability (OEE)

### Availability % per Component per Day

*Used in Metabase: "Machine — Availability % per Component per Day" · line*

```sql
SELECT
    component_name,
    CAST(state_date AS VARCHAR)        AS state_date,
    state_month,
    ROUND(availability_pct * 100, 2)   AS availability_pct,
    ROUND(downtime_pct     * 100, 2)   AS downtime_pct,
    ROUND(productive_minutes, 0)       AS productive_minutes,
    ROUND(downtime_minutes,   0)       AS downtime_minutes,
    most_frequent_state,
    total_intervals
FROM iceberg_data.dbt_lh_04_gold.gold_machine_availability
ORDER BY state_date DESC, component_name
LIMIT 500;
```

### Productive vs Downtime by Month

*Used in Metabase: "Machine — Downtime vs Productive Time by Month" · stacked bar*

```sql
SELECT
    state_month,
    ROUND(SUM(productive_minutes), 0)          AS total_productive_min,
    ROUND(SUM(downtime_minutes),   0)          AS total_downtime_min,
    ROUND(SUM(other_minutes),      0)          AS total_other_min,
    COUNT(DISTINCT component_name)             AS components_tracked,
    ROUND(AVG(availability_pct) * 100, 2)      AS avg_availability_pct
FROM iceberg_data.dbt_lh_04_gold.gold_machine_availability
WHERE state_month IS NOT NULL
GROUP BY state_month
ORDER BY state_month ASC;
```

### Average Availability Ranking by Component

*Used in Metabase: "Machine — Average Availability by Component" · bar ranking*

```sql
SELECT
    component_name,
    ROUND(AVG(availability_pct) * 100, 2)   AS avg_availability_pct,
    ROUND(AVG(downtime_pct)     * 100, 2)   AS avg_downtime_pct,
    ROUND(SUM(productive_minutes), 0)       AS total_productive_min,
    ROUND(SUM(downtime_minutes),   0)       AS total_downtime_min,
    COUNT(*)                                AS days_observed
FROM iceberg_data.dbt_lh_04_gold.gold_machine_availability
GROUP BY component_name
ORDER BY avg_availability_pct DESC
LIMIT 30;
```

### Fleet Availability Summary (last 30 days)

*Used in Metabase: "Overview — Machine Fleet Availability Summary" · stacked bar*

```sql
SELECT
    component_name,
    ROUND(AVG(availability_pct) * 100, 2)  AS avg_avail_pct,
    ROUND(AVG(downtime_pct)     * 100, 2)  AS avg_downtime_pct,
    COUNT(*)                               AS days_observed
FROM iceberg_data.dbt_lh_04_gold.gold_machine_availability
WHERE state_date >= DATE_ADD('day', -30, CURRENT_DATE)
GROUP BY component_name
ORDER BY avg_avail_pct DESC
LIMIT 20;
```

---

## Silver Layer — Production Orders

### Scrap Rate Distribution (with derived KPIs)

*Used in Metabase: "Production — Silver Orders: Scrap Rate Distribution" · table*

```sql
SELECT
    order_number,
    CAST(plant_id AS VARCHAR)             AS plant_id,
    order_type,
    order_quantity,
    goods_receipt_quantity,
    planned_scrap_qty,
    unplanned_scrap_qty,
    ROUND(scrap_rate_planned,     4)      AS scrap_rate_planned,
    ROUND(scrap_rate_unplanned,   4)      AS scrap_rate_unplanned,
    ROUND(order_completion_pct,   4)      AS order_completion_pct,
    delivery_delay_days,
    order_duration_planned_days,
    _ingested_at,
    _ingest_batch_id,
    _transformed_at
FROM iceberg_data.dbt_lh_03_silver.silver_sap_production_orders
ORDER BY order_registration_date DESC
LIMIT 200;
```

### Operations: Scrap by Work Center

*Used in Metabase: "Production — Silver Operations: Scrap by Work Center" · stacked bar*

```sql
SELECT
    work_center,
    SUM(total_scrap_confirmed)            AS total_scrap_confirmed,
    SUM(confirmed_good_qty)               AS confirmed_good_qty,
    COUNT(*)                              AS operation_count,
    ROUND(AVG(scrap_rate_operation), 4)   AS avg_scrap_rate
FROM iceberg_data.dbt_lh_03_silver.silver_sap_operations
WHERE work_center IS NOT NULL
GROUP BY work_center
ORDER BY total_scrap_confirmed DESC
LIMIT 30;
```

---

## Silver Layer — Complaints

### Typed Date Fields & Derived Flags

*Used in Metabase: "Complaints — Silver: Typed Date Fields & Derived Flags" · table*

```sql
SELECT
    complaint_number,
    order_number,
    complaint_created_date,
    complaint_closed_date,
    complaint_category,
    complaint_status,
    is_open,
    resolution_days,
    complaint_year,
    complaint_month,
    failure_mode_code,
    failure_mode_description,
    creating_department,
    quality_manager_department,
    complaint_location,
    _ingested_at,
    _ingest_batch_id,
    _transformed_at
FROM iceberg_data.dbt_lh_03_silver.silver_babtec_complaints
ORDER BY complaint_created_date DESC
LIMIT 200;
```

### Monthly Open vs Closed Trend

*Used in Metabase: "Complaints — Silver: Monthly Open vs Closed Trend" · area line*

```sql
SELECT
    complaint_month,
    SUM(CASE WHEN is_open       THEN 1 ELSE 0 END)  AS open_count,
    SUM(CASE WHEN NOT is_open   THEN 1 ELSE 0 END)  AS closed_count,
    COUNT(*)                                        AS total_count
FROM iceberg_data.dbt_lh_03_silver.silver_babtec_complaints
WHERE complaint_month IS NOT NULL
GROUP BY complaint_month
ORDER BY complaint_month ASC;
```

---

## Silver Layer — Machine States

### Typed Timestamps & Duration

*Used in Metabase: "Machine — Silver States: Typed Timestamps & Duration" · table*

```sql
SELECT
    component_name,
    CAST(state_start_ts AS VARCHAR)         AS state_start_ts,
    CAST(state_end_ts   AS VARCHAR)         AS state_end_ts,
    operating_state_short,
    operating_state_description,
    ROUND(state_duration_minutes, 2)        AS state_duration_minutes,
    state_category,
    is_productive,
    is_downtime,
    state_date,
    state_month,
    _ingested_at,
    _ingest_batch_id,
    _transformed_at
FROM iceberg_data.dbt_lh_03_silver.silver_opcua_component_states
ORDER BY state_start_ts DESC
LIMIT 200;
```

### State Duration Histogram by Category

*Used in Metabase: "Machine — Silver: State Duration Histogram" · bar*

```sql
SELECT
    operating_state_short,
    state_category,
    COUNT(*)                                 AS total_intervals,
    ROUND(AVG(state_duration_minutes), 2)    AS avg_duration_min,
    ROUND(MAX(state_duration_minutes), 2)    AS max_duration_min,
    ROUND(SUM(state_duration_minutes), 0)    AS total_minutes
FROM iceberg_data.dbt_lh_03_silver.silver_opcua_component_states
WHERE operating_state_short IS NOT NULL
GROUP BY
    operating_state_short,
    state_category
ORDER BY total_intervals DESC
LIMIT 30;
```

### State Category Distribution (for pie chart)

*Used in Metabase: "Machine — State Category Distribution" · pie*

```sql
SELECT
    state_category,
    ROUND(SUM(state_duration_minutes), 0)   AS total_minutes,
    COUNT(*)                                AS interval_count,
    COUNT(DISTINCT component_name)          AS components
FROM iceberg_data.dbt_lh_03_silver.silver_opcua_component_states
WHERE state_category IS NOT NULL
GROUP BY state_category;
```

---

## Bronze Layer — Raw Ingestion Audit

### Production Orders: Raw + Metadata Columns

*Used in Metabase: "Production — Bronze: Raw Ingestion Audit" · table*

```sql
SELECT
    "AuftragsNummer",
    "Werk",
    "AuftragsArt",
    "AuftragsMenge",
    "WarenEingangsMenge",
    "eingeplanterAusschuss",
    "ungeplanterAusschuss",
    "BasisMengenEinheit",
    "ErfassungsDatum",
    "geplanterStartTermin",
    "geplanterEndTermin",
    _ingested_at,
    _source_file,
    _ingest_batch_id
FROM iceberg_data.dbt_lh_02_bronze.bronze_sap_production_orders
ORDER BY _ingested_at DESC
LIMIT 200;
```

### Batch Ingestion History (rows per batch)

*Used in Metabase: "Production — Bronze: Batch Ingestion History" · bar*

```sql
SELECT
    _ingest_batch_id,
    _source_file,
    COUNT(*)              AS rows_ingested,
    MIN(_ingested_at)     AS first_ingested,
    MAX(_ingested_at)     AS last_ingested
FROM iceberg_data.dbt_lh_02_bronze.bronze_sap_production_orders
GROUP BY _ingest_batch_id, _source_file
ORDER BY _ingest_batch_id DESC;
```

### Complaints: Raw Babtec Fields (untranslated)

*Used in Metabase: "Complaints — Bronze: Raw Babtec Fields" · table*

```sql
SELECT
    "REK_VORGANG_NR",
    "FAUF",
    "REK_ANGELEGT_AM",
    "REK_BEENDET_AM",
    "REKT_BEZ",
    "REK_STATUS",
    "ART_NR",
    "FH_MC",
    "FH_BEZ",
    "ABTEILUNG_ERSTELLER",
    "ABTEILUNG_QMANAGER",
    "REKLAMATION_BENUTZER_STANDORT",
    _ingested_at,
    _source_file,
    _ingest_batch_id
FROM iceberg_data.dbt_lh_02_bronze.bronze_babtec_complaints
ORDER BY _ingested_at DESC
LIMIT 200;
```

### Component States: Trailing Spaces Visible

*Used in Metabase: "Machine — Bronze: Raw OPC-UA State Records" · table*
*(demonstrates why TRIM() is needed in silver)*

```sql
SELECT
    component_type_name,
    component_state_start,
    component_state_end,
    operating_state_short,
    LENGTH(operating_state_short)        AS raw_state_len,
    LENGTH(TRIM(operating_state_short))  AS trimmed_state_len,
    operating_state_description,
    _ingested_at,
    _source_file,
    _ingest_batch_id
FROM iceberg_data.dbt_lh_02_bronze.bronze_opcua_component_states
ORDER BY _ingested_at DESC
LIMIT 200;
```

---

## Overview — Metadata Freshness Queries

### Row Counts Across All Layers

*Used in Metabase: "Overview — Medallion Layer Row Counts" · bar chart*

```sql
SELECT 'bronze_sap_production_orders'    AS table_name, 'Bronze' AS layer,
       COUNT(*) AS row_count
FROM   iceberg_data.dbt_lh_02_bronze.bronze_sap_production_orders

UNION ALL
SELECT 'bronze_babtec_complaints',          'Bronze', COUNT(*)
FROM   iceberg_data.dbt_lh_02_bronze.bronze_babtec_complaints

UNION ALL
SELECT 'bronze_opcua_component_states',    'Bronze', COUNT(*)
FROM   iceberg_data.dbt_lh_02_bronze.bronze_opcua_component_states

UNION ALL
SELECT 'bronze_sap_operations',          'Bronze', COUNT(*)
FROM   iceberg_data.dbt_lh_02_bronze.bronze_sap_operations

UNION ALL
SELECT 'silver_sap_production_orders',   'Silver', COUNT(*)
FROM   iceberg_data.dbt_lh_03_silver.silver_sap_production_orders

UNION ALL
SELECT 'silver_babtec_complaints',          'Silver', COUNT(*)
FROM   iceberg_data.dbt_lh_03_silver.silver_babtec_complaints

UNION ALL
SELECT 'silver_opcua_component_states',    'Silver', COUNT(*)
FROM   iceberg_data.dbt_lh_03_silver.silver_opcua_component_states

UNION ALL
SELECT 'silver_sap_operations',          'Silver', COUNT(*)
FROM   iceberg_data.dbt_lh_03_silver.silver_sap_operations

UNION ALL
SELECT 'gold_production_quality_kpi', 'Gold',  COUNT(*)
FROM   iceberg_data.dbt_lh_04_gold.gold_production_quality_kpi

ORDER BY row_count DESC;
```

### Metadata Freshness: Last Ingest Batch per Bronze Table

*Used in Metabase: "Overview — Metadata Freshness" · table*

```sql
SELECT
    'bronze_sap_production_orders'   AS table_name,
    MAX(_ingest_batch_id)        AS last_batch,
    MAX(_ingested_at)            AS last_ingested_at,
    COUNT(*)                     AS total_rows
FROM iceberg_data.dbt_lh_02_bronze.bronze_sap_production_orders

UNION ALL
SELECT 'bronze_babtec_complaints',
    MAX(_ingest_batch_id), MAX(_ingested_at), COUNT(*)
FROM iceberg_data.dbt_lh_02_bronze.bronze_babtec_complaints

UNION ALL
SELECT 'bronze_opcua_component_states',
    MAX(_ingest_batch_id), MAX(_ingested_at), COUNT(*)
FROM iceberg_data.dbt_lh_02_bronze.bronze_opcua_component_states

UNION ALL
SELECT 'bronze_sap_operations',
    MAX(_ingest_batch_id), MAX(_ingested_at), COUNT(*)
FROM iceberg_data.dbt_lh_02_bronze.bronze_sap_operations

ORDER BY last_ingested_at DESC;
```

### Silver Lineage Passthrough Check

*Used in Metabase: "Overview — Silver: Metadata Lineage Passthrough Check" · table*
*(Gap between `last_bronze_ingest` and `last_transformed` = pipeline latency)*

```sql
SELECT
    'silver_sap_production_orders'   AS table_name,
    COUNT(*)                     AS total_rows,
    MAX(_ingest_batch_id)        AS last_batch,
    MAX(_ingested_at)            AS last_bronze_ingest,
    MAX(_transformed_at)         AS last_transformed
FROM iceberg_data.dbt_lh_03_silver.silver_sap_production_orders

UNION ALL
SELECT 'silver_babtec_complaints',
    COUNT(*), MAX(_ingest_batch_id), MAX(_ingested_at), MAX(_transformed_at)
FROM iceberg_data.dbt_lh_03_silver.silver_babtec_complaints

UNION ALL
SELECT 'silver_opcua_component_states',
    COUNT(*), MAX(_ingest_batch_id), MAX(_ingested_at), MAX(_transformed_at)
FROM iceberg_data.dbt_lh_03_silver.silver_opcua_component_states

UNION ALL
SELECT 'silver_sap_operations',
    COUNT(*), MAX(_ingest_batch_id), MAX(_ingested_at), MAX(_transformed_at)
FROM iceberg_data.dbt_lh_03_silver.silver_sap_operations

ORDER BY last_bronze_ingest DESC;
```

### Gold Compute Freshness

*Used in Metabase: "Overview — Gold: Compute Freshness" · table*

```sql
-- gold_production_quality_kpi is a base table; the other two are VIEWS.
-- This deployment fails any query resolving two Presto views at once
-- (Multiple entries with same key: AccessControlInfo{...}), so the freshness
-- of each view is checked on its own rather than in one UNION.
SELECT
    'gold_production_quality_kpi' AS gold_table,
    COUNT(*)                      AS row_count,
    MAX(_computed_at)             AS last_computed
FROM iceberg_data.dbt_lh_04_gold.gold_production_quality_kpi;

-- run separately:
SELECT COUNT(*) AS row_count FROM iceberg_data.dbt_lh_04_gold.gold_complaint_analysis;

-- and separately again:
SELECT COUNT(*) AS row_count FROM iceberg_data.dbt_lh_04_gold.gold_machine_availability;
```

---

## Ad-hoc Debug Queries

### Trace a specific order through all layers

```sql
-- Replace 'sdv-id-UKGzHC' with any order number from the data

-- Bronze
SELECT 'bronze' AS layer, "AuftragsNummer", "Werk", "AuftragsMenge",
       _ingested_at, _ingest_batch_id
FROM iceberg_data.dbt_lh_02_bronze.bronze_sap_production_orders
WHERE "AuftragsNummer" = 'sdv-id-UKGzHC'

UNION ALL
-- Silver
SELECT 'silver', order_number, CAST(plant_id AS VARCHAR), CAST(order_quantity AS VARCHAR),
       _ingested_at, _ingest_batch_id
FROM iceberg_data.dbt_lh_03_silver.silver_sap_production_orders
WHERE order_number = 'sdv-id-UKGzHC'

UNION ALL
-- Gold (this order contributes to its reporting month aggregate)
SELECT 'gold', CAST(plant_id AS VARCHAR),
       CAST(reporting_month AS VARCHAR), CAST(total_orders AS VARCHAR),
       _computed_at, CAST(NULL AS VARCHAR)
FROM iceberg_data.dbt_lh_04_gold.gold_production_quality_kpi
WHERE plant_id = (
    SELECT plant_id FROM iceberg_data.dbt_lh_03_silver.silver_sap_production_orders
    WHERE order_number = 'sdv-id-UKGzHC' LIMIT 1
)
LIMIT 1;
```

### Find complaints for a specific order

```sql
SELECT
    complaint_number,
    complaint_created_date,
    complaint_closed_date,
    resolution_tier,
    failure_mode_description,
    creating_department,
    resolution_days,
    is_open
FROM iceberg_data.dbt_lh_04_gold.gold_complaint_analysis
WHERE order_number = 'sdv-id-UKGzHC'
ORDER BY complaint_created_date;
```

### Check trailing-space issue (Bronze vs Silver)

```sql
-- Shows why TRIM() in silver matters
SELECT
    b.operating_state_short                          AS bronze_raw,
    LENGTH(b.operating_state_short)                  AS bronze_len,
    s.operating_state_short                          AS silver_trimmed,
    LENGTH(s.operating_state_short)                  AS silver_len
FROM iceberg_data.dbt_lh_02_bronze.bronze_opcua_component_states b
JOIN iceberg_data.dbt_lh_03_silver.silver_opcua_component_states s
  ON b.component_type_name  = s.component_name
 AND b.component_state_start = CAST(s.state_start_ts AS VARCHAR)
WHERE LENGTH(b.operating_state_short) > LENGTH(TRIM(b.operating_state_short))
LIMIT 10;
```

Product documentation: [IBM watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata).
