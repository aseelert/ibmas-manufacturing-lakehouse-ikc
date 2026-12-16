-- Machines — Why There Is No Availability Ranking Here
-- Dashboard: Medallion — Machine States   Use case: spark   Tables: iceberg_data.spark_lh_0N_*
-- Coverage check on the telemetry feed. With roughly one interval per component there is no time 
-- series to average, so a per-component availability ranking would report a single sample dressed up 
-- as a KPI. Fix the feed, then add the ranking.
SELECT
    intervals_per_component                                    AS intervals_recorded,
    COUNT(*)                                                   AS components,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1)         AS pct_of_components
FROM (
    SELECT component_name, COUNT(*) AS intervals_per_component
    FROM iceberg_data.spark_lh_03_silver.silver_opcua_component_states
    GROUP BY component_name
)
GROUP BY intervals_per_component
ORDER BY intervals_recorded;
