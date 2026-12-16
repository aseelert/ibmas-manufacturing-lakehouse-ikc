-- Story · Gold — Production KPIs, Aggregated and Partitioned
-- Dashboard: Medallion — Medallion Story: Bronze to Gold   Use case: spark   Tables: iceberg_data.spark_lh_0N_*
-- GOLD: one row per plant, month and order type. Silver's 5,552 individual orders have become a 
-- partitioned KPI table that answers a management question directly, with no joins and no row-level 
-- detail left.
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
FROM iceberg_data.spark_lh_04_gold.gold_production_quality_kpi
ORDER BY reporting_month DESC, plant, order_type
LIMIT 200;
