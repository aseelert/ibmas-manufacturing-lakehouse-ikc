/*
  assert_scrap_rate_non_negative
  ─────────────────────────────────────────────────────────────────────────────
  Custom singular test: verifies that no silver_sap_production_orders row has a
  negative scrap rate (planned or unplanned). Scrap is always >= 0 by definition.

  A negative value would indicate a data entry error in SAP or a seed import
  issue. This test catches both planned and unplanned scrap anomalies.

  Returns rows that FAIL the assertion (i.e. negative scrap rates found).
  The test passes when this query returns 0 rows.
*/

select
    order_number,
    order_quantity,
    planned_scrap_qty,
    unplanned_scrap_qty,
    scrap_rate_planned,
    scrap_rate_unplanned,
    'negative_scrap_rate_planned'  as failure_reason
from {{ ref('silver_sap_production_orders') }}
where order_quantity > 0
  and scrap_rate_planned < 0

union all

select
    order_number,
    order_quantity,
    planned_scrap_qty,
    unplanned_scrap_qty,
    scrap_rate_planned,
    scrap_rate_unplanned,
    'negative_scrap_rate_unplanned' as failure_reason
from {{ ref('silver_sap_production_orders') }}
where order_quantity > 0
  and scrap_rate_unplanned < 0
