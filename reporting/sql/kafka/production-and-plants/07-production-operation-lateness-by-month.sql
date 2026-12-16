-- Production — Operation Lateness by Month
-- Dashboard: Medallion — Production and Plants   Use case: kafka   Tables: iceberg_data.kafka_lh_0N_*
-- Operations that finished after their latest scheduled end, by month completed. Only 39% of 
-- operations carry an actual end date at all, so this covers the confirmed subset only.
SELECT
    DATE_FORMAT(actual_end_date, '%Y-%m')                                   AS month_completed,
    COUNT(*)                                                                AS operations_completed,
    COUNT(CASE WHEN actual_end_date >  scheduled_end_date THEN 1 END)       AS late,
    COUNT(CASE WHEN actual_end_date <= scheduled_end_date THEN 1 END)       AS on_time,
    ROUND(100.0 * COUNT(CASE WHEN actual_end_date > scheduled_end_date THEN 1 END)
          / NULLIF(COUNT(CASE WHEN scheduled_end_date IS NOT NULL THEN 1 END), 0), 1) AS late_pct
FROM iceberg_data.kafka_lh_03_silver.silver_sap_operations
WHERE actual_end_date IS NOT NULL
GROUP BY DATE_FORMAT(actual_end_date, '%Y-%m')
ORDER BY month_completed;
