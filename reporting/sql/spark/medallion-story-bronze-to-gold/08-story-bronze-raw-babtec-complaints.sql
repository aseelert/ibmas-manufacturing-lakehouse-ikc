-- Story · Bronze — Raw Babtec Complaints
-- Dashboard: Medallion — Medallion Story: Bronze to Gold   Use case: spark   Tables: iceberg_data.spark_lh_0N_*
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
FROM iceberg_data.spark_lh_02_bronze.bronze_babtec_complaints
LIMIT 200;
