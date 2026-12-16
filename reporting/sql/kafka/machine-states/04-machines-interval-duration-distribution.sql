-- Machines — Interval Duration Distribution
-- Dashboard: Medallion — Machine States   Use case: kafka   Tables: iceberg_data.kafka_lh_0N_*
-- How long a component stays in one state. Median 2.45 minutes but p90 is 34.8 and the longest single 
-- interval runs 2.4 days — the tail, not the median, is where the downtime sits.
SELECT
    CASE
        WHEN state_duration_minutes <   1 THEN 'under 1 min'
        WHEN state_duration_minutes <   5 THEN '1-5 min'
        WHEN state_duration_minutes <  30 THEN '5-30 min'
        WHEN state_duration_minutes < 120 THEN '30-120 min'
        ELSE 'over 2 hours'
    END                                       AS duration_band,
    COUNT(*)                                  AS intervals,
    ROUND(ROUND(SUM(state_duration_minutes), 6), 1)     AS total_minutes
FROM iceberg_data.kafka_lh_03_silver.silver_opcua_component_states
WHERE state_duration_minutes IS NOT NULL
GROUP BY 1
ORDER BY
    CASE duration_band
        WHEN 'under 1 min'   THEN 1
        WHEN '1-5 min'       THEN 2
        WHEN '5-30 min'      THEN 3
        WHEN '30-120 min'    THEN 4
        ELSE 5
    END;
