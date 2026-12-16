-- Pipeline — Row Counts across the Medallion
-- Dashboard: Medallion — Pipeline Health and Data Quality   Use case: spark   Tables: iceberg_data.spark_lh_0N_*
-- Row count for every Bronze table, its Silver counterpart, and the one Gold mart that is materialised 
-- as a table. Cleansing is one-to-one by design, so a gap between a Bronze/Silver pair means the 
-- transform dropped rows. gold_complaint_analysis and gold_machine_availability are views and cannot 
-- be counted here — see the note in the query.
SELECT 'bronze' AS layer, 'production_orders' AS table_name, COUNT(*) AS row_count FROM iceberg_data.spark_lh_02_bronze.bronze_sap_production_orders
UNION ALL SELECT 'bronze', 'operations',       COUNT(*) FROM iceberg_data.spark_lh_02_bronze.bronze_sap_operations
UNION ALL SELECT 'bronze', 'complaints',       COUNT(*) FROM iceberg_data.spark_lh_02_bronze.bronze_babtec_complaints
UNION ALL SELECT 'bronze', 'component_states', COUNT(*) FROM iceberg_data.spark_lh_02_bronze.bronze_opcua_component_states
UNION ALL SELECT 'silver', 'production_orders', COUNT(*) FROM iceberg_data.spark_lh_03_silver.silver_sap_production_orders
UNION ALL SELECT 'silver', 'operations',        COUNT(*) FROM iceberg_data.spark_lh_03_silver.silver_sap_operations
UNION ALL SELECT 'silver', 'complaints',        COUNT(*) FROM iceberg_data.spark_lh_03_silver.silver_babtec_complaints
UNION ALL SELECT 'silver', 'component_states',  COUNT(*) FROM iceberg_data.spark_lh_03_silver.silver_opcua_component_states
UNION ALL SELECT 'gold',   'production_quality_kpi', COUNT(*) FROM iceberg_data.spark_lh_04_gold.gold_production_quality_kpi
ORDER BY table_name, layer;
