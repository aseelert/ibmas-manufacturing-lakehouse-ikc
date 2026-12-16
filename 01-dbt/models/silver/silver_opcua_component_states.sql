{{
    config(
        materialized='table',
        tags=['silver', 'opcua', 'machine', 'availability'],
        properties={
            "format": "'PARQUET'",
            "partitioning": "ARRAY['month(state_start_ts)']"
        }
    )
}}

/*
  silver_opcua_component_states
  ─────────────────────────────────────────────────────────────────────────────
  Cleaned, typed OPC-UA machine/component state intervals with English names.
  Key transformations:
    • Trim trailing spaces from operating_state_short (source quirk)
    • Cast string timestamps to TIMESTAMP
    • Compute state_duration_minutes from start/end
    • Classify each state as productive, downtime, or idle

  Productive states : RUNNING, AUTOMATIC, HALBAUTOMATIC, PRODUCING, AUTO
  Downtime states   : STOPPED, ABORTED, STOPPEDMACH, STOERUNG, INTERRUPTED
  Other             : RESET, IDLE, MANUAL, WAITING, etc.

  Partition: month(state_start_ts) — 18 months; day() would create 333 tiny files (OOM risk on 4 GB Presto)
  Source: bronze_opcua_component_states
*/

with source as (
    select * from {{ ref('bronze_opcua_component_states') }}
),

typed as (
    select
        -- Component identity
        row_id                                                        as state_row_id,
        trim(component_type_name)                                     as component_name,

        -- State window (cast from string to timestamp)
        try_cast(component_state_start as timestamp)                  as state_start_ts,
        try_cast(component_state_end as timestamp)                    as state_end_ts,

        -- State codes (trim trailing spaces from source)
        trim(operating_state_short)                                   as operating_state_short,
        trim(operating_state_description)                             as operating_state_description,

        -- Ingestion passthrough
        _ingested_at,
        _source_file,
        _ingest_batch_id

    from source
),

enriched as (
    select
        *,

        -- Duration in minutes
        case
            when state_start_ts is not null and state_end_ts is not null
            then cast(date_diff('second', state_start_ts, state_end_ts) as double) / 60.0
            else null
        end                                                           as state_duration_minutes,

        -- State classification for OEE calculation
        case
            when trim(operating_state_short) in (
                'RUNNING', 'AUTOMATIC', 'HALBAUTOMATIC', 'PRODUCING', 'AUTO'
            ) then 'PRODUCTIVE'
            when trim(operating_state_short) in (
                'STOPPED', 'ABORTED', 'STOPPEDMACH', 'STOERUNG', 'INTERRUPTED'
            ) then 'DOWNTIME'
            else 'OTHER'
        end                                                           as state_category,

        -- Boolean shorthand flags
        case
            when trim(operating_state_short) in (
                'RUNNING', 'AUTOMATIC', 'HALBAUTOMATIC', 'PRODUCING', 'AUTO'
            ) then true else false
        end                                                           as is_productive,

        case
            when trim(operating_state_short) in (
                'STOPPED', 'ABORTED', 'STOPPEDMACH', 'STOERUNG', 'INTERRUPTED'
            ) then true else false
        end                                                           as is_downtime,

        -- Date dimensions for aggregation
        cast(state_start_ts as date)                                  as state_date,
        date_format(state_start_ts, '%Y-%m')                          as state_month,

        -- Silver metadata
        current_timestamp                                             as _transformed_at

    from typed
)

select * from enriched
