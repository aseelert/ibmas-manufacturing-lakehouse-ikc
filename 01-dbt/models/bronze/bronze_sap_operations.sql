{{
    config(
        materialized='table',
        tags=['bronze', 'sap', 'operations'],
        properties={"format": "'PARQUET'"}
    )
}}

/*
  bronze_sap_operations
  ─────────────────────────────────────────────────────────────────────────────
  Raw ingestion of SAP operation steps into the bronze layer.
  NO business logic, NO type casting — columns arrive exactly as in the seed.
  Adds three metadata columns: _ingested_at, _source_file, _ingest_batch_id.

  Notes:
    • AusschussmengeZumVorgang is always 0 at operation step level — retained for audit
    • IstStartVorgang / IstEndeVorgang are 61% null (operations not yet started)
    • 100% join coverage to raw_sap_production_orders on AuftragsNummer

  Source: raw_sap_operations (66,496 rows, SAP operation routing data)
*/

select
    -- Source identity
    autoIncID,
    WerksNummer,
    AuftragsNummer,
    Vorgangsnummer,

    -- Work center
    Arbeitsplatz,
    ParalleleFolge,
    Kurzbezeichnung,
    VerantwortlicherZumArbeitsplatz,

    -- Quantities
    MengeZumVorgang,
    GutmengeGesamtRueckgemeldet,
    AusschussmengeZumVorgang,
    AusschussGesamtRueckgemeldet,
    MengenEinheitZumVorgang,

    -- Description
    KurztextZumVorgang,

    -- Scheduled dates (strings; typed in silver)
    SpaetesterTerminierterDurchfuehrStart,
    SpaetesteTerminierteDurchfuehrEnde,

    -- Actual dates (strings; typed in silver)
    IstStartVorgang,
    IstEndeVorgang,

    -- Ingestion metadata
    current_timestamp                                    as _ingested_at,
    'cpdctl/raw_sap_operations.csv'                       as _source_file,
    cast(date_format(current_date, '%Y%m%d') as varchar) as _ingest_batch_id

from {{ source('raw', 'raw_sap_operations') }}
