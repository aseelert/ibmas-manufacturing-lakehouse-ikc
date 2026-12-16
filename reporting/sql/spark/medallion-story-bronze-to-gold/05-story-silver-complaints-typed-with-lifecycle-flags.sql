-- Story · Silver — Complaints, Typed with Lifecycle Flags
-- Dashboard: Medallion — Medallion Story: Bronze to Gold   Use case: spark   Tables: iceberg_data.spark_lh_0N_*
-- SILVER: REK_ANGELEGT_AM and REK_BEENDET_AM are now dates, REK_STATUS has become the boolean is_open, 
-- and resolution_days is derived. This is also where the negative-duration defect becomes visible for 
-- the first time.
SELECT
    complaint_number,
    order_number,
    CAST(complaint_created_date AS VARCHAR) AS created,
    CAST(complaint_closed_date  AS VARCHAR) AS closed,
    complaint_status,
    is_open,
    resolution_days,
    CASE WHEN resolution_days < 0 THEN 'defect: closed before opened' END AS data_quality_flag,
    failure_mode_description                AS failure_mode,
    complaint_location                      AS site,
    _ingest_batch_id
FROM iceberg_data.spark_lh_03_silver.silver_babtec_complaints
ORDER BY complaint_created_date DESC, complaint_number, order_number
LIMIT 200;
