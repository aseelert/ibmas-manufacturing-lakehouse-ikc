-- Pipeline — Ingest Batch History
-- Dashboard: Medallion — Pipeline Health and Data Quality   Use case: kafka   Tables: iceberg_data.kafka_lh_0N_*
-- Rows landed per ingest batch and source file. This is the audit trail that answers which load 
-- introduced a given row, and it survives all the way into Silver.
SELECT _ingest_batch_id AS batch_id, _source_file AS source_file,
       'production_orders' AS table_name, COUNT(*) AS rows_landed,
       CAST(MAX(_ingested_at) AS VARCHAR) AS ingested_at
FROM (SELECT *, CAST(from_unixtime(_kafka_metadata.timestamp / 1000.0) AS TIMESTAMP) AS _ingested_at, _kafka_metadata.topic AS _source_file, date_format(from_unixtime(_kafka_metadata.timestamp / 1000.0), '%Y%m%d') AS _ingest_batch_id FROM iceberg_data.kafka_lh_02_bronze.bronze_sap_production_orders) AS bronze_sap_production_orders GROUP BY _ingest_batch_id, _source_file
UNION ALL
SELECT _ingest_batch_id, _source_file, 'operations', COUNT(*), CAST(MAX(_ingested_at) AS VARCHAR)
FROM (SELECT *, CAST(from_unixtime(_kafka_metadata.timestamp / 1000.0) AS TIMESTAMP) AS _ingested_at, _kafka_metadata.topic AS _source_file, date_format(from_unixtime(_kafka_metadata.timestamp / 1000.0), '%Y%m%d') AS _ingest_batch_id FROM iceberg_data.kafka_lh_02_bronze.bronze_sap_operations) AS bronze_sap_operations GROUP BY _ingest_batch_id, _source_file
UNION ALL
SELECT _ingest_batch_id, _source_file, 'complaints', COUNT(*), CAST(MAX(_ingested_at) AS VARCHAR)
FROM (SELECT *, CAST(from_unixtime(_kafka_metadata.timestamp / 1000.0) AS TIMESTAMP) AS _ingested_at, _kafka_metadata.topic AS _source_file, date_format(from_unixtime(_kafka_metadata.timestamp / 1000.0), '%Y%m%d') AS _ingest_batch_id FROM iceberg_data.kafka_lh_02_bronze.bronze_babtec_complaints) AS bronze_babtec_complaints GROUP BY _ingest_batch_id, _source_file
UNION ALL
SELECT _ingest_batch_id, _source_file, 'component_states', COUNT(*), CAST(MAX(_ingested_at) AS VARCHAR)
FROM (SELECT *, CAST(from_unixtime(_kafka_metadata.timestamp / 1000.0) AS TIMESTAMP) AS _ingested_at, _kafka_metadata.topic AS _source_file, date_format(from_unixtime(_kafka_metadata.timestamp / 1000.0), '%Y%m%d') AS _ingest_batch_id FROM iceberg_data.kafka_lh_02_bronze.bronze_opcua_component_states) AS bronze_opcua_component_states GROUP BY _ingest_batch_id, _source_file
ORDER BY ingested_at DESC, table_name
LIMIT 100;
