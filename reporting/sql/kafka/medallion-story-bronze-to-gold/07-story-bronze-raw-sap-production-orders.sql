-- Story · Bronze — Raw SAP Production Orders
-- Dashboard: Medallion — Medallion Story: Bronze to Gold   Use case: kafka   Tables: iceberg_data.kafka_lh_0N_*
-- BRONZE: the SAP extract exactly as it landed. Original German column names, every date still a 
-- varchar, nothing cleansed or rejected — plus the three audit columns that make the row traceable to 
-- its file and batch.
SELECT
    auftragsnummer,
    werk,
    auftragsart,
    erfassungsdatum,
    geplanterstarttermin,
    geplanterendtermin,
    auftragsmenge,
    wareneingangsmenge,
    eingeplanterausschuss,
    ungeplanterausschuss,
    _source_file,
    _ingest_batch_id,
    CAST(_ingested_at AS VARCHAR) AS ingested_at
FROM (SELECT *, CAST(from_unixtime(_kafka_metadata.timestamp / 1000.0) AS TIMESTAMP) AS _ingested_at, _kafka_metadata.topic AS _source_file, date_format(from_unixtime(_kafka_metadata.timestamp / 1000.0), '%Y%m%d') AS _ingest_batch_id FROM iceberg_data.kafka_lh_02_bronze.bronze_sap_production_orders) AS bronze_sap_production_orders
LIMIT 200;
