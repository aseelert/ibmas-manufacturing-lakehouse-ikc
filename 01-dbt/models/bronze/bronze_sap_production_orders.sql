{{
    config(
        materialized='table',
        tags=['bronze', 'sap', 'production'],
        properties={"format": "'PARQUET'"}
    )
}}

/*
  bronze_sap_production_orders
  ─────────────────────────────────────────────────────────────────────────────
  Raw ingestion of SAP production orders into the bronze layer.
  NO business logic, NO type casting — columns arrive exactly as in the seed.
  Adds three metadata columns: _ingested_at, _source_file, _ingest_batch_id.

  All 23 source columns are kept (Abschlussdatum and TagesDatum are mostly empty,
  but bronze is a faithful copy of the CSV).

  Source: raw_sap_production_orders (5,552 rows, SAP plant data)
*/

select
    -- Source identity
    autoIncID,
    Werk,
    AuftragsNummer,

    -- Order dates (strings; typed in silver)
    ErfassungsDatum,
    geplanterStartTermin,
    geplanterEndTermin,
    ersteRueckMeldung,
    letzteRueckMeldung,
    Lieferdatum,
    technischesAbschlussdatum,
    Abschlussdatum,
    TagesDatum,

    -- Quantities
    AuftragsMenge,
    WarenEingangsMenge,
    eingeplanterAusschuss,
    ungeplanterAusschuss,

    -- Descriptors
    BasisMengenEinheit,
    Auftragsfreigabe,
    BedarfKomponente,
    AuftragsArt,
    Disponent,
    FertigungsSteuerer,
    PruefLos,

    -- Ingestion metadata
    current_timestamp                                    as _ingested_at,
    'cpdctl/raw_sap_production_orders.csv'                as _source_file,
    cast(date_format(current_date, '%Y%m%d') as varchar) as _ingest_batch_id

from {{ source('raw', 'raw_sap_production_orders') }}
