{{
    config(
        materialized='table',
        tags=['silver', 'babtec', 'quality', 'complaints'],
        properties={
            "format": "'PARQUET'",
            "partitioning": "ARRAY['month(complaint_created_date)']"
        }
    )
}}

/*
  silver_babtec_complaints
  ─────────────────────────────────────────────────────────────────────────────
  Cleaned, typed Babtec quality complaints with English column names.
  Derived fields:
    • resolution_days     — calendar days from creation to closure (null = open)
    • is_open             — true when complaint has no close date
    • complaint_year      — year of creation for trend analysis
    • complaint_month     — YYYY-MM string for monthly grouping

  Note: 47% of complaints are open (REK_BEENDET_AM null). FAUF links
  100% of complaints to silver_sap_production_orders.order_number.

  Partition: month(complaint_created_date)
  Source: bronze_babtec_complaints
*/

with source as (
    select * from {{ ref('bronze_babtec_complaints') }}
),

typed as (
    select
        -- Identifiers
        autoIncID                                              as complaint_row_id,
        trim(REK_VORGANG_NR)                                   as complaint_number,
        trim(FAUF)                                             as order_number,

        -- Dates
        try_cast(REK_ANGELEGT_AM as date)                      as complaint_created_date,
        try_cast(REK_BEENDET_AM as date)                       as complaint_closed_date,

        -- Classification (trimmed)
        trim(REKT_BEZ)                                         as complaint_category,
        trim(REK_STATUS)                                       as complaint_status,
        trim(cast(ART_NR as varchar))                          as article_number,
        trim(FH_MC)                                            as failure_mode_code,
        trim(FH_BEZ)                                           as failure_mode_description,

        -- Organizational (trimmed)
        trim(ABTEILUNG_ERSTELLER)                              as creating_department,
        trim(ABTEILUNG_QMANAGER)                               as quality_manager_department,
        trim(REKLAMATION_BENUTZER_STANDORT)                    as complaint_location,

        -- Free text
        REKA_GRUND                                             as complaint_reason_text,

        -- Ingestion passthrough
        _ingested_at,
        _source_file,
        _ingest_batch_id

    from source
),

enriched as (
    select
        *,

        -- Resolution time in calendar days (null for open complaints)
        case
            when complaint_closed_date is not null and complaint_created_date is not null
            then date_diff('day', complaint_created_date, complaint_closed_date)
            else null
        end                                                    as resolution_days,

        -- Open complaint flag
        case when complaint_closed_date is null then true else false end  as is_open,

        -- Time dimensions for aggregation
        year(complaint_created_date)                           as complaint_year,
        date_format(complaint_created_date, '%Y-%m')           as complaint_month,

        -- Silver metadata
        current_timestamp                                      as _transformed_at

    from typed
)

select * from enriched
