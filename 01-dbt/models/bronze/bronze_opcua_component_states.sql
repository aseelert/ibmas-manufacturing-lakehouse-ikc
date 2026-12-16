{{
    config(
        materialized='table',
        tags=['bronze', 'opcua', 'machine', 'availability'],
        properties={"format": "'PARQUET'"}
    )
}}

/*
  bronze_opcua_component_states
  ─────────────────────────────────────────────────────────────────────────────
  Raw ingestion of OPC-UA machine/component state log into the bronze layer.
  NO business logic, NO type casting — columns arrive exactly as in the seed.
  Adds three metadata columns: _ingested_at, _source_file, _ingest_batch_id.

  Notes:
    • "row_id" (pandas index artifact) is kept: bronze is a faithful copy of every CSV column
    • operating_state_short has trailing spaces — trimmed in silver
    • Duration between state_start and state_end is computed in silver

  Source: raw_opcua_component_states (1,000 rows, OPC-UA shop floor telemetry)
*/

select
    row_id,

    -- Component identifier
    component_type_name,

    -- State time window (strings; typed in silver)
    component_state_start,
    component_state_end,

    -- State codes (trailing spaces stripped in silver)
    operating_state_short,
    operating_state_description,

    -- Ingestion metadata
    current_timestamp                                    as _ingested_at,
    'cpdctl/raw_component_state.csv'                        as _source_file,
    cast(date_format(current_date, '%Y%m%d') as varchar) as _ingest_batch_id

from {{ source('raw', 'raw_opcua_component_states') }}
