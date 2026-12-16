{{
    config(
        materialized='table',
        tags=['silver', 'sap', 'production'],
        properties={
            "format": "'PARQUET'",
            "partitioning": "ARRAY['month(order_registration_date)']"
        }
    )
}}

/*
  silver_sap_production_orders
  ─────────────────────────────────────────────────────────────────────────────
  Cleaned, typed, and enriched SAP production orders.
  All German column names translated to English snake_case.
  Derived business fields:
    • order_duration_planned_days — calendar days between planned start and end
    • delivery_delay_days         — days between planned end and last feedback
                                    (positive = late, negative = early)
    • scrap_rate_planned          — planned scrap / order quantity (null if qty=0)
    • scrap_rate_unplanned        — unplanned scrap / order quantity (null if qty=0)
    • order_completion_pct        — goods receipt / order quantity (null if qty=0)

  Partition: month(order_registration_date)
  Source: bronze_sap_production_orders
*/

with source as (
    select * from {{ ref('bronze_sap_production_orders') }}
),

typed as (
    select
        -- Identifiers
        autoIncID                                          as order_row_id,
        cast(Werk as integer)                              as plant_id,
        trim(AuftragsNummer)                               as order_number,

        -- Date columns — cast from string to date
        try_cast(ErfassungsDatum as date)                  as order_registration_date,
        try_cast(geplanterStartTermin as date)             as planned_start_date,
        try_cast(geplanterEndTermin as date)               as planned_end_date,
        try_cast(ersteRueckMeldung as date)                as first_feedback_date,
        try_cast(letzteRueckMeldung as date)               as last_feedback_date,
        try_cast(technischesAbschlussdatum as date)        as technical_completion_date,

        -- Quantities
        cast(AuftragsMenge as integer)                     as order_quantity,
        cast(WarenEingangsMenge as integer)                as goods_receipt_quantity,
        cast(eingeplanterAusschuss as integer)             as planned_scrap_qty,
        cast(ungeplanterAusschuss as integer)              as unplanned_scrap_qty,

        -- Descriptors (trimmed)
        trim(BasisMengenEinheit)                           as unit_of_measure,
        trim(AuftragsArt)                                  as order_type,
        -- Disponent/FertigungsSteuerer stored as NNN.0 floats in source CSV
        cast(Disponent as integer)                         as planner_id,
        cast(FertigungsSteuerer as integer)                as production_controller_id,
        cast(PruefLos as bigint)                           as inspection_lot,

        -- Ingestion passthrough
        _ingested_at,
        _source_file,
        _ingest_batch_id

    from source
),

enriched as (
    select
        *,

        -- Duration from planned start to planned end (days)
        case
            when planned_start_date is not null and planned_end_date is not null
            then date_diff('day', planned_start_date, planned_end_date)
            else null
        end                                                as order_duration_planned_days,

        -- Delivery delay: days between planned end and last feedback
        -- Positive = late delivery, negative = early
        case
            when planned_end_date is not null and last_feedback_date is not null
            then date_diff('day', planned_end_date, last_feedback_date)
            else null
        end                                                as delivery_delay_days,

        -- Planned scrap rate (avoid division by zero for qty=0 orders)
        case
            when order_quantity > 0
            then cast(planned_scrap_qty as double) / cast(order_quantity as double)
            else null
        end                                                as scrap_rate_planned,

        -- Unplanned scrap rate
        case
            when order_quantity > 0
            then cast(unplanned_scrap_qty as double) / cast(order_quantity as double)
            else null
        end                                                as scrap_rate_unplanned,

        -- Order completion percentage (goods received vs planned)
        case
            when order_quantity > 0
            then cast(goods_receipt_quantity as double) / cast(order_quantity as double)
            else null
        end                                                as order_completion_pct,

        -- Silver metadata
        current_timestamp                                  as _transformed_at

    from typed
)

select * from enriched
