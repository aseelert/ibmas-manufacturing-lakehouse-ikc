-- Story · Bronze — Raw SAP Production Orders
-- Dashboard: Medallion — Medallion Story: Bronze to Gold   Use case: spark   Tables: iceberg_data.spark_lh_0N_*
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
FROM iceberg_data.spark_lh_02_bronze.bronze_sap_production_orders
LIMIT 200;
