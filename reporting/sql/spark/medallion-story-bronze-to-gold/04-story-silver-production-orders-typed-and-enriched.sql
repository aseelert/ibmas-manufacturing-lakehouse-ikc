-- Story · Silver — Production Orders, Typed and Enriched
-- Dashboard: Medallion — Medallion Story: Bronze to Gold   Use case: spark   Tables: iceberg_data.spark_lh_0N_*
-- SILVER: German column names are now English, varchar dates are real dates, and derived measures 
-- exist that Bronze cannot express — scrap rates, planned duration and delivery delay. The Bronze 
-- audit columns ride along unchanged.
SELECT
    order_number,
    CAST(plant_id AS VARCHAR)                  AS plant,
    order_type,
    CAST(order_registration_date AS VARCHAR)   AS registered,
    CAST(planned_end_date AS VARCHAR)          AS planned_end,
    order_quantity,
    goods_receipt_quantity,
    ROUND(100 * scrap_rate_planned, 2)         AS planned_scrap_pct,
    ROUND(100 * scrap_rate_unplanned, 2)       AS unplanned_scrap_pct,
    order_duration_planned_days,
    delivery_delay_days,
    _ingest_batch_id
FROM iceberg_data.spark_lh_03_silver.silver_sap_production_orders
ORDER BY order_registration_date DESC, order_number
LIMIT 200;
