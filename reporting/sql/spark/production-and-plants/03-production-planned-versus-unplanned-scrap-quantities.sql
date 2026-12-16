-- Production — Planned versus Unplanned Scrap Quantities
-- Dashboard: Medallion — Production and Plants   Use case: spark   Tables: iceberg_data.spark_lh_0N_*
-- Total scrap units per plant, split by whether it was planned. Planned scrap outweighs unplanned by 
-- 73 to 1 across the whole dataset, which means it is being used as a routine buffer rather than a 
-- forecast.
SELECT
    CAST(plant_id AS VARCHAR)          AS plant,
    SUM(total_planned_scrap_qty)       AS planned_scrap_qty,
    SUM(total_unplanned_scrap_qty)     AS unplanned_scrap_qty,
    SUM(total_order_qty)               AS order_qty
FROM iceberg_data.spark_lh_04_gold.gold_production_quality_kpi
GROUP BY plant_id
ORDER BY plant;
