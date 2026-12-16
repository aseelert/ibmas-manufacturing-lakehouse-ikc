-- Story · Bronze — Raw Babtec Complaints
-- Dashboard: Medallion — Medallion Story: Bronze to Gold   Use case: kafka   Tables: iceberg_data.kafka_lh_0N_*
-- BRONZE: the Babtec quality extract as delivered. REK_STATUS is still free text, both date columns 
-- are varchar, and FAUF is the untyped string that Silver will turn into the join to the order header.
SELECT
    rek_vorgang_nr,
    fauf,
    rek_angelegt_am,
    rek_beendet_am,
    rek_status,
    rekt_bez,
    fh_bez,
    abteilung_ersteller,
    reklamation_benutzer_standort,
    _source_file,
    _ingest_batch_id,
    CAST(_ingested_at AS VARCHAR) AS ingested_at
FROM (SELECT *, CAST(from_unixtime(_kafka_metadata.timestamp / 1000.0) AS TIMESTAMP) AS _ingested_at, _kafka_metadata.topic AS _source_file, date_format(from_unixtime(_kafka_metadata.timestamp / 1000.0), '%Y%m%d') AS _ingest_batch_id FROM iceberg_data.kafka_lh_02_bronze.bronze_babtec_complaints) AS bronze_babtec_complaints
LIMIT 200;
