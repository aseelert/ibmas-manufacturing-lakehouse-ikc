-- Production — Order Volume by Plant and Month
-- Dashboard: Medallion — Production and Plants   Use case: spark   Tables: iceberg_data.spark_lh_0N_*
-- Production orders registered each month, stacked by plant. Werk 4000 alone runs 41% of the order 
-- book.
SELECT
    CAST(reporting_month AS VARCHAR)  AS reporting_month,
    CAST(plant_id AS VARCHAR)         AS plant,
    SUM(total_orders)                 AS total_orders,
    SUM(total_order_qty)              AS total_order_qty
FROM iceberg_data.spark_lh_04_gold.gold_production_quality_kpi
GROUP BY reporting_month, plant_id
ORDER BY reporting_month, plant
LIMIT 500;
