-- Pipeline — Join Integrity across the Medallion
-- Dashboard: Medallion — Pipeline Health and Data Quality   Use case: kafka   Tables: iceberg_data.kafka_lh_0N_*
-- Referential integrity between the three joinable sources. Both foreign keys currently resolve 
-- completely; any non-zero orphan count here means an ingest introduced rows the order header does not 
-- know about.
SELECT 'operations without a matching order' AS check_name,
       COUNT(*)                              AS orphan_rows,
       (SELECT COUNT(*) FROM iceberg_data.kafka_lh_03_silver.silver_sap_operations) AS total_rows
FROM iceberg_data.kafka_lh_03_silver.silver_sap_operations op
LEFT JOIN iceberg_data.kafka_lh_03_silver.silver_sap_production_orders o ON o.order_number = op.order_number
WHERE o.order_number IS NULL
UNION ALL
SELECT 'complaints without a matching order',
       COUNT(*),
       (SELECT COUNT(*) FROM iceberg_data.kafka_lh_03_silver.silver_babtec_complaints)
FROM iceberg_data.kafka_lh_03_silver.silver_babtec_complaints c
LEFT JOIN iceberg_data.kafka_lh_03_silver.silver_sap_production_orders o ON o.order_number = c.order_number
WHERE o.order_number IS NULL
UNION ALL
SELECT 'orders carrying at least one complaint',
       COUNT(DISTINCT c.order_number),
       (SELECT COUNT(*) FROM iceberg_data.kafka_lh_03_silver.silver_sap_production_orders)
FROM iceberg_data.kafka_lh_03_silver.silver_babtec_complaints c
UNION ALL
SELECT 'component states linked to an order',
       0,
       (SELECT COUNT(*) FROM iceberg_data.kafka_lh_03_silver.silver_opcua_component_states);
