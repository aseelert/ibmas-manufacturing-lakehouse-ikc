-- Story · Bronze — Raw OPC-UA Component States
-- Dashboard: Medallion — Medallion Story: Bronze to Gold   Use case: kafka   Tables: iceberg_data.kafka_lh_0N_*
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
FROM (SELECT *, CAST(from_unixtime(_kafka_metadata.timestamp / 1000.0) AS TIMESTAMP) AS _ingested_at, _kafka_metadata.topic AS _source_file, date_format(from_unixtime(_kafka_metadata.timestamp / 1000.0), '%Y%m%d') AS _ingest_batch_id FROM iceberg_data.kafka_lh_02_bronze.bronze_opcua_component_states) AS bronze_opcua_component_states
LIMIT 200;
