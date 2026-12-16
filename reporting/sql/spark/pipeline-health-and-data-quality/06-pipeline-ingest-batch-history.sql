-- Pipeline — Ingest Batch History
-- Dashboard: Medallion — Pipeline Health and Data Quality   Use case: spark   Tables: iceberg_data.spark_lh_0N_*
-- Rows landed per ingest batch and source file. This is the audit trail that answers which load 
-- introduced a given row, and it survives all the way into Silver.
SELECT _ingest_batch_id AS batch_id, _source_file AS source_file,
       'production_orders' AS table_name, COUNT(*) AS rows_landed,
       CAST(MAX(_ingested_at) AS VARCHAR) AS ingested_at
FROM iceberg_data.spark_lh_02_bronze.bronze_sap_production_orders GROUP BY _ingest_batch_id, _source_file
UNION ALL
SELECT _ingest_batch_id, _source_file, 'operations', COUNT(*), CAST(MAX(_ingested_at) AS VARCHAR)
FROM iceberg_data.spark_lh_02_bronze.bronze_sap_operations GROUP BY _ingest_batch_id, _source_file
UNION ALL
SELECT _ingest_batch_id, _source_file, 'complaints', COUNT(*), CAST(MAX(_ingested_at) AS VARCHAR)
FROM iceberg_data.spark_lh_02_bronze.bronze_babtec_complaints GROUP BY _ingest_batch_id, _source_file
UNION ALL
SELECT _ingest_batch_id, _source_file, 'component_states', COUNT(*), CAST(MAX(_ingested_at) AS VARCHAR)
FROM iceberg_data.spark_lh_02_bronze.bronze_opcua_component_states GROUP BY _ingest_batch_id, _source_file
ORDER BY ingested_at DESC, table_name
LIMIT 100;
