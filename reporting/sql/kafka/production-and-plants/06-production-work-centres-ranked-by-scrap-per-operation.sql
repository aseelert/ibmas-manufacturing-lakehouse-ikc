-- Production — Work Centres Ranked by Scrap per Operation
-- Dashboard: Medallion — Production and Plants   Use case: kafka   Tables: iceberg_data.kafka_lh_0N_*
-- Scrap confirmed per operation for the busiest work centres. This is the most actionable operational 
-- dimension in the dataset: scrap per operation varies several-fold between centres.
SELECT
    work_center,
    COUNT(*)                                                     AS operations,
    COUNT(DISTINCT order_number)                                 AS orders,
    SUM(total_scrap_confirmed)                                   AS scrap_units,
    ROUND(1.0 * SUM(total_scrap_confirmed) / COUNT(*), 2)        AS scrap_per_operation,
    ROUND(100.0 * COUNT(CASE WHEN is_operation_completed THEN 1 END) / COUNT(*), 1) AS pct_confirmed
FROM iceberg_data.kafka_lh_03_silver.silver_sap_operations
WHERE work_center IS NOT NULL
GROUP BY work_center
HAVING COUNT(*) >= 40
ORDER BY scrap_per_operation DESC, work_center
LIMIT 20;
