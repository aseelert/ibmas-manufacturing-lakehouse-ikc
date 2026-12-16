{{
    config(
        materialized='table',
        tags=['bronze', 'babtec', 'quality', 'complaints'],
        properties={"format": "'PARQUET'"}
    )
}}

/*
  bronze_babtec_complaints
  ─────────────────────────────────────────────────────────────────────────────
  Raw ingestion of Babtec quality complaints into the bronze layer.
  NO business logic, NO type casting — columns arrive exactly as in the seed.
  Adds three metadata columns: _ingested_at, _source_file, _ingest_batch_id.

  Notes:
    • REK_BEENDET_AM is 47% null — open complaints have no close date by design
    • FAUF links to production orders (100% join coverage)
    • REKA_GRUND may contain multi-line free text with special characters

  Source: raw_babtec_complaints (2,329 rows, Babtec quality management data)
*/

select
    -- Source identity
    autoIncID,

    -- Complaint identifiers
    REK_VORGANG_NR,
    FAUF,

    -- Dates (strings; typed in silver)
    REK_ANGELEGT_AM,
    REK_BEENDET_AM,

    -- Classification
    REKT_BEZ,
    REK_STATUS,
    ART_NR,
    ART_BEZ1,
    FH_MC,
    FH_BEZ,

    -- Organizational
    ABTEILUNG_ERSTELLER,
    ABTEILUNG_ERSTELLER_CoC,
    ABTEILUNG_QMANAGER,
    REKLAMATION_BENUTZER_STANDORT,

    -- Free text
    REKA_GRUND,

    -- Ingestion metadata
    current_timestamp                                    as _ingested_at,
    'cpdctl/raw_babtec_complaints.csv'                    as _source_file,
    cast(date_format(current_date, '%Y%m%d') as varchar) as _ingest_batch_id

from {{ source('raw', 'raw_babtec_complaints') }}
