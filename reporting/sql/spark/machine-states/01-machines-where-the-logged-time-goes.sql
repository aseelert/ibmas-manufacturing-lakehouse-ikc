-- Machines — Where the Logged Time Goes
-- Dashboard: Medallion — Machine States   Use case: spark   Tables: iceberg_data.spark_lh_0N_*
-- Total logged minutes split into productive, downtime and everything else. 46.2% of logged time falls 
-- in neither bucket, so any availability figure built on this without reclassifying those states is 
-- misleading.
SELECT
    state_category,
    COUNT(*)                                                       AS intervals,
    ROUND(ROUND(SUM(state_duration_minutes), 6), 1)                          AS total_minutes,
    ROUND(100.0 * SUM(state_duration_minutes)
          / SUM(SUM(state_duration_minutes)) OVER (), 1)           AS pct_of_logged_time,
    ROUND(APPROX_PERCENTILE(state_duration_minutes, 0.5), 2)       AS median_minutes
FROM iceberg_data.spark_lh_03_silver.silver_opcua_component_states
WHERE state_duration_minutes IS NOT NULL
GROUP BY state_category
ORDER BY total_minutes DESC, state_category;
