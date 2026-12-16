-- Pipeline — Column Coverage on the Operational Fields
-- Dashboard: Medallion — Pipeline Health and Data Quality   Use case: kafka   Tables: iceberg_data.kafka_lh_0N_*
-- How much of each analysis-critical column is actually populated. A measure built on a column below 
-- 50% coverage describes a subset, and the chart title has to say so.
SELECT 'operations.actual_end_date' AS column_name,
       ROUND(100.0 * COUNT(actual_end_date) / COUNT(*), 1) AS pct_populated,
       COUNT(*) AS rows_checked
FROM iceberg_data.kafka_lh_03_silver.silver_sap_operations
UNION ALL
SELECT 'operations.actual_start_date',
       ROUND(100.0 * COUNT(actual_start_date) / COUNT(*), 1), COUNT(*)
FROM iceberg_data.kafka_lh_03_silver.silver_sap_operations
UNION ALL
SELECT 'orders.technical_completion_date',
       ROUND(100.0 * COUNT(technical_completion_date) / COUNT(*), 1), COUNT(*)
FROM iceberg_data.kafka_lh_03_silver.silver_sap_production_orders
UNION ALL
SELECT 'orders.last_feedback_date',
       ROUND(100.0 * COUNT(last_feedback_date) / COUNT(*), 1), COUNT(*)
FROM iceberg_data.kafka_lh_03_silver.silver_sap_production_orders
UNION ALL
SELECT 'complaints.complaint_closed_date',
       ROUND(100.0 * COUNT(complaint_closed_date) / COUNT(*), 1), COUNT(*)
FROM iceberg_data.kafka_lh_03_silver.silver_babtec_complaints
UNION ALL
SELECT 'complaints.failure_mode_description',
       ROUND(100.0 * COUNT(failure_mode_description) / COUNT(*), 1), COUNT(*)
FROM iceberg_data.kafka_lh_03_silver.silver_babtec_complaints
ORDER BY pct_populated;
