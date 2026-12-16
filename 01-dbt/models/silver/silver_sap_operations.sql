{{
    config(
        materialized='table',
        tags=['silver', 'sap', 'operations'],
        properties={
            "format": "'PARQUET'"
        }
    )
}}

/*
  silver_sap_operations
  ─────────────────────────────────────────────────────────────────────────────
  Cleaned, typed SAP operation steps with English column names.
  All German column names translated to snake_case.
  Derived fields:
    • operation_duration_scheduled_hrs — hours between scheduled start and end
    • operation_duration_actual_hrs    — hours between actual start and end
    • is_operation_started             — boolean flag (actual start not null)
    • is_operation_completed           — boolean flag (actual end not null)
    • scrap_rate_operation             — step-level scrap confirmed / planned qty

  No partitioning: scheduled_start_date is 38.6% null — a partition column with
  >50% nulls creates a large null-partition file alongside every real partition,
  doubling file count and wasting Iceberg metadata on a 4 GB Presto coordinator.
  At 66k rows PARQUET columnar scan is fast without partitions at demo scale.

  Source: bronze_sap_operations
*/

with source as (
    select * from {{ ref('bronze_sap_operations') }}
),

typed as (
    select
        -- Identifiers
        autoIncID                                                    as operation_row_id,
        cast(WerksNummer as integer)                                 as plant_id,
        trim(AuftragsNummer)                                         as order_number,
        cast(Vorgangsnummer as integer)                              as operation_number,

        -- Work center
        trim(Arbeitsplatz)                                           as work_center,

        -- Quantities
        cast(MengeZumVorgang as integer)                             as operation_quantity,
        cast(GutmengeGesamtRueckgemeldet as integer)                 as confirmed_good_qty,
        cast(AusschussmengeZumVorgang as integer)                    as scrap_qty_for_operation,
        cast(cast(AusschussGesamtRueckgemeldet as double) as integer) as total_scrap_confirmed,
        trim(MengenEinheitZumVorgang)                                as operation_uom,

        -- Description
        trim(KurztextZumVorgang)                                     as operation_description,

        -- Scheduled dates
        try_cast(SpaetesterTerminierterDurchfuehrStart as timestamp) as scheduled_start_date,
        try_cast(SpaetesteTerminierteDurchfuehrEnde as timestamp)    as scheduled_end_date,

        -- Actual dates (61% null for not-yet-started operations)
        try_cast(IstStartVorgang as timestamp)                       as actual_start_date,
        try_cast(IstEndeVorgang as timestamp)                        as actual_end_date,

        -- Ingestion passthrough
        _ingested_at,
        _source_file,
        _ingest_batch_id

    from source
),

enriched as (
    select
        *,

        -- Scheduled duration in hours
        case
            when scheduled_start_date is not null and scheduled_end_date is not null
            then cast(date_diff('minute', scheduled_start_date, scheduled_end_date) as double) / 60.0
            else null
        end                                                          as operation_duration_scheduled_hrs,

        -- Actual duration in hours
        case
            when actual_start_date is not null and actual_end_date is not null
            then cast(date_diff('minute', actual_start_date, actual_end_date) as double) / 60.0
            else null
        end                                                          as operation_duration_actual_hrs,

        -- Status flags
        case when actual_start_date is not null then true else false end  as is_operation_started,
        case when actual_end_date is not null then true else false end    as is_operation_completed,

        -- Step-level scrap rate (using total confirmed scrap vs planned qty)
        case
            when operation_quantity > 0
            then cast(total_scrap_confirmed as double) / cast(operation_quantity as double)
            else null
        end                                                          as scrap_rate_operation,

        -- Silver metadata
        current_timestamp                                            as _transformed_at

    from typed
)

select * from enriched
