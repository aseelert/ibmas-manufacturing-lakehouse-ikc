-- Machines — Most Frequent Operating States
-- Dashboard: Medallion — Machine States   Use case: spark   Tables: iceberg_data.spark_lh_0N_*
-- The operating state codes actually seen on the shop floor, by interval count and by total time held. 
-- RUNNING and AUTOMATIC dominate the count; OTHER quietly absorbs the long stalls.
SELECT
    TRIM(operating_state_short)                              AS operating_state,
    MIN(state_category)                                      AS state_category,
    COUNT(*)                                                 AS intervals,
    ROUND(ROUND(SUM(state_duration_minutes), 6), 1)                    AS total_minutes,
    ROUND(APPROX_PERCENTILE(state_duration_minutes, 0.5), 2) AS median_minutes
FROM iceberg_data.spark_lh_03_silver.silver_opcua_component_states
GROUP BY TRIM(operating_state_short)
ORDER BY intervals DESC, operating_state
LIMIT 15;
