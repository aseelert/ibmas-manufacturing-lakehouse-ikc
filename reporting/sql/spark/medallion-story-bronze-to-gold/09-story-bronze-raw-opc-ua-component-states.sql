-- Story · Bronze — Raw OPC-UA Component States
-- Dashboard: Medallion — Medallion Story: Bronze to Gold   Use case: spark   Tables: iceberg_data.spark_lh_0N_*
-- BRONZE: shop-floor telemetry as emitted. Start and end are varchar with millisecond precision, state 
-- codes carry trailing whitespace, and there is no duration column — Silver computes all of it.
SELECT
    component_type_name,
    component_state_start,
    component_state_end,
    operating_state_short,
    operating_state_description,
    _source_file,
    _ingest_batch_id,
    CAST(_ingested_at AS VARCHAR) AS ingested_at
FROM iceberg_data.spark_lh_02_bronze.bronze_opcua_component_states
LIMIT 200;
