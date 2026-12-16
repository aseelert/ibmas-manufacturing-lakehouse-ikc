{{ config(severity='warn') }}

/*
  assert_operation_dates_valid
  ─────────────────────────────────────────────────────────────────────────────
  Custom singular test: verifies that operation date windows are logically
  consistent in silver_sap_operations:
    1. Scheduled end >= scheduled start (when both are present)
    2. Actual end >= actual start (when both are present)

  Severity: WARN (not ERROR) — the source SAP extract genuinely violates this
  in 21,713 of 66,496 operations (33%), so failing the build would block every
  run on a known source-data defect. Breakdown as of 2026-09-03:

      scheduled_end < scheduled_start   18,682   (the dominant defect)
      actual_end    < actual_start       3,031

  Note it is the SCHEDULED dates that are mostly wrong, not the actual ones —
  planning writes back an end date without re-deriving it from the start.
  This is a data quality observation, not a pipeline failure, and it is the
  evidence behind the "Operation Date Window" governance rule in IKC.

  Returns rows that FAIL the assertion. 0 rows = clean.
*/

select
    operation_row_id,
    order_number,
    operation_number,
    scheduled_start_date,
    scheduled_end_date,
    actual_start_date,
    actual_end_date,
    'scheduled_end_before_start' as failure_reason
from {{ ref('silver_sap_operations') }}
where scheduled_start_date is not null
  and scheduled_end_date is not null
  and scheduled_end_date < scheduled_start_date

union all

select
    operation_row_id,
    order_number,
    operation_number,
    scheduled_start_date,
    scheduled_end_date,
    actual_start_date,
    actual_end_date,
    'actual_end_before_start' as failure_reason
from {{ ref('silver_sap_operations') }}
where actual_start_date is not null
  and actual_end_date is not null
  and actual_end_date < actual_start_date
