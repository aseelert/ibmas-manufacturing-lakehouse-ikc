-- Pipeline — Data Quality Register
-- Dashboard: Medallion — Pipeline Health and Data Quality   Use case: spark   Tables: iceberg_data.spark_lh_0N_*
-- Live count of every defect the source profile identified, measured against the current warehouse 
-- contents. A blocking row means a dashboard figure built on that column is wrong, not merely 
-- imprecise.
SELECT 'Yield above 100%' AS issue, 'blocking' AS severity,
       COUNT(CASE WHEN order_quantity > 0
                   AND goods_receipt_quantity > order_quantity THEN 1 END) AS rows_affected,
       COUNT(*) AS rows_checked, 'silver_sap_production_orders' AS source_table
FROM iceberg_data.spark_lh_03_silver.silver_sap_production_orders
UNION ALL
SELECT 'Order quantity is zero', 'blocking',
       COUNT(CASE WHEN order_quantity <= 0 THEN 1 END), COUNT(*), 'silver_sap_production_orders'
FROM iceberg_data.spark_lh_03_silver.silver_sap_production_orders
UNION ALL
SELECT 'Close date precedes open date', 'blocking',
       COUNT(CASE WHEN resolution_days < 0 THEN 1 END), COUNT(*), 'silver_babtec_complaints'
FROM iceberg_data.spark_lh_03_silver.silver_babtec_complaints
UNION ALL
SELECT 'Order start precedes registration', 'watch',
       COUNT(CASE WHEN planned_start_date < order_registration_date THEN 1 END),
       COUNT(*), 'silver_sap_production_orders'
FROM iceberg_data.spark_lh_03_silver.silver_sap_production_orders
UNION ALL
SELECT 'Operation actual end missing', 'watch',
       COUNT(CASE WHEN actual_end_date IS NULL THEN 1 END), COUNT(*), 'silver_sap_operations'
FROM iceberg_data.spark_lh_03_silver.silver_sap_operations
UNION ALL
SELECT 'Operation scrap column is constant', 'watch',
       CASE WHEN COUNT(DISTINCT scrap_qty_for_operation) <= 1 THEN COUNT(*) ELSE 0 END,
       COUNT(*), 'silver_sap_operations'
FROM iceberg_data.spark_lh_03_silver.silver_sap_operations
UNION ALL
SELECT 'Planned lead time over 365 days', 'watch',
       COUNT(CASE WHEN order_duration_planned_days > 365 THEN 1 END),
       COUNT(*), 'silver_sap_production_orders'
FROM iceberg_data.spark_lh_03_silver.silver_sap_production_orders
ORDER BY severity, rows_affected DESC;
