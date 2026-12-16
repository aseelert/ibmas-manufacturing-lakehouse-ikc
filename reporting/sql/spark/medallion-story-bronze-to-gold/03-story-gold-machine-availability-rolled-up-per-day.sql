-- Story · Gold — Machine Availability, Rolled Up per Day
-- Dashboard: Medallion — Medallion Story: Bronze to Gold   Use case: spark   Tables: iceberg_data.spark_lh_0N_*
-- GOLD: component states aggregated to one row per component and day, with availability already 
-- divided out. Note how few rows survive the rollup — that thinness is the finding, not a bug in the 
-- model.
SELECT
    component_name,
    CAST(state_date AS VARCHAR)              AS state_date,
    total_intervals,
    ROUND(total_duration_minutes, 1)         AS total_minutes,
    ROUND(productive_minutes, 1)             AS productive_minutes,
    ROUND(downtime_minutes, 1)               AS downtime_minutes,
    ROUND(100 * availability_pct, 1)         AS availability_pct,
    most_frequent_state
FROM iceberg_data.spark_lh_04_gold.gold_machine_availability
ORDER BY total_duration_minutes DESC, component_name, state_date
LIMIT 200;
