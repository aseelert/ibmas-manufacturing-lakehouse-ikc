-- Story · Silver — Machine States, Typed with Durations
-- Dashboard: Medallion — Medallion Story: Bronze to Gold   Use case: spark   Tables: iceberg_data.spark_lh_0N_*
-- SILVER: the two varchar timestamps become real timestamps, their difference becomes 
-- state_duration_minutes, and each raw code is mapped to a productive / downtime / other category. 
-- None of that exists in Bronze.
SELECT
    component_name,
    CAST(CAST(state_start_ts AS TIMESTAMP) AS VARCHAR) AS state_start,
    CAST(CAST(state_end_ts AS TIMESTAMP) AS VARCHAR)   AS state_end,
    operating_state_short                    AS state_code,
    state_category,
    is_productive,
    is_downtime,
    ROUND(state_duration_minutes, 2)         AS duration_minutes,
    _ingest_batch_id
FROM iceberg_data.spark_lh_03_silver.silver_opcua_component_states
ORDER BY state_duration_minutes DESC, component_name, state_start_ts
LIMIT 200;
