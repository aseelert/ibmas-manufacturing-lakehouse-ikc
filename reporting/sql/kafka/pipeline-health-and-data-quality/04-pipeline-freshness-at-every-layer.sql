-- Pipeline — Freshness at Every Layer
-- Dashboard: Medallion — Pipeline Health and Data Quality   Use case: kafka   Tables: iceberg_data.kafka_lh_0N_*
-- When each layer last ran. Bronze carries the ingest timestamp, Silver the transform timestamp and 
-- Gold the computation timestamp, so a stale layer is visible immediately.
SELECT 'bronze' AS layer, 'production_orders' AS table_name,
       CAST(MAX(_ingested_at) AS VARCHAR) AS last_run,
       COUNT(DISTINCT _ingest_batch_id)   AS batches
FROM (SELECT *, CAST(from_unixtime(_kafka_metadata.timestamp / 1000.0) AS TIMESTAMP) AS _ingested_at, _kafka_metadata.topic AS _source_file, date_format(from_unixtime(_kafka_metadata.timestamp / 1000.0), '%Y%m%d') AS _ingest_batch_id FROM iceberg_data.kafka_lh_02_bronze.bronze_sap_production_orders) AS bronze_sap_production_orders
UNION ALL SELECT 'bronze', 'operations',       CAST(MAX(_ingested_at) AS VARCHAR), COUNT(DISTINCT _ingest_batch_id) FROM (SELECT *, CAST(from_unixtime(_kafka_metadata.timestamp / 1000.0) AS TIMESTAMP) AS _ingested_at, _kafka_metadata.topic AS _source_file, date_format(from_unixtime(_kafka_metadata.timestamp / 1000.0), '%Y%m%d') AS _ingest_batch_id FROM iceberg_data.kafka_lh_02_bronze.bronze_sap_operations) AS bronze_sap_operations
UNION ALL SELECT 'bronze', 'complaints',       CAST(MAX(_ingested_at) AS VARCHAR), COUNT(DISTINCT _ingest_batch_id) FROM (SELECT *, CAST(from_unixtime(_kafka_metadata.timestamp / 1000.0) AS TIMESTAMP) AS _ingested_at, _kafka_metadata.topic AS _source_file, date_format(from_unixtime(_kafka_metadata.timestamp / 1000.0), '%Y%m%d') AS _ingest_batch_id FROM iceberg_data.kafka_lh_02_bronze.bronze_babtec_complaints) AS bronze_babtec_complaints
UNION ALL SELECT 'bronze', 'component_states', CAST(MAX(_ingested_at) AS VARCHAR), COUNT(DISTINCT _ingest_batch_id) FROM (SELECT *, CAST(from_unixtime(_kafka_metadata.timestamp / 1000.0) AS TIMESTAMP) AS _ingested_at, _kafka_metadata.topic AS _source_file, date_format(from_unixtime(_kafka_metadata.timestamp / 1000.0), '%Y%m%d') AS _ingest_batch_id FROM iceberg_data.kafka_lh_02_bronze.bronze_opcua_component_states) AS bronze_opcua_component_states
UNION ALL SELECT 'silver', 'production_orders', CAST(MAX(_transformed_at) AS VARCHAR), COUNT(DISTINCT _ingest_batch_id) FROM iceberg_data.kafka_lh_03_silver.silver_sap_production_orders
UNION ALL SELECT 'silver', 'operations',        CAST(MAX(_transformed_at) AS VARCHAR), COUNT(DISTINCT _ingest_batch_id) FROM iceberg_data.kafka_lh_03_silver.silver_sap_operations
UNION ALL SELECT 'silver', 'complaints',        CAST(MAX(_transformed_at) AS VARCHAR), COUNT(DISTINCT _ingest_batch_id) FROM iceberg_data.kafka_lh_03_silver.silver_babtec_complaints
UNION ALL SELECT 'silver', 'component_states',  CAST(MAX(_transformed_at) AS VARCHAR), COUNT(DISTINCT _ingest_batch_id) FROM iceberg_data.kafka_lh_03_silver.silver_opcua_component_states
UNION ALL SELECT 'gold',   'machine_availability', CAST(MAX(_computed_at) AS VARCHAR), 0 FROM iceberg_data.kafka_lh_04_gold.gold_machine_availability
UNION ALL SELECT 'gold',   'production_quality_kpi', CAST(MAX(_computed_at) AS VARCHAR), 0 FROM iceberg_data.kafka_lh_04_gold.gold_production_quality_kpi
ORDER BY layer, table_name;
