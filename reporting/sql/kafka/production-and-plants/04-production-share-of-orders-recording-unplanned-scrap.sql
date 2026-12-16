-- Production — Share of Orders Recording Unplanned Scrap
-- Dashboard: Medallion — Production and Plants   Use case: kafka   Tables: iceberg_data.kafka_lh_0N_*
-- How often unplanned scrap actually occurs, per plant. 86.7% of orders carry planned scrap but only 
-- 20.0% ever record unplanned scrap — the two are not measuring the same thing.
SELECT
    CAST(plant_id AS VARCHAR)                                                 AS plant,
    COUNT(*)                                                                  AS orders,
    ROUND(100.0 * COUNT(CASE WHEN planned_scrap_qty   > 0 THEN 1 END) / COUNT(*), 1) AS pct_with_planned,
    ROUND(100.0 * COUNT(CASE WHEN unplanned_scrap_qty > 0 THEN 1 END) / COUNT(*), 1) AS pct_with_unplanned
FROM iceberg_data.kafka_lh_03_silver.silver_sap_production_orders
GROUP BY plant_id
ORDER BY plant;
