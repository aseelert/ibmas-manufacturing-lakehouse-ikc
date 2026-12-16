-- Quality — Complaint Rate per Plant
-- Dashboard: Medallion — Complaint and Quality Analysis   Use case: kafka   Tables: iceberg_data.kafka_lh_0N_*
-- Share of each plant's production orders that attracted at least one complaint. Every complaint 
-- resolves to a known order, so this rate is exact rather than estimated.
SELECT
    CAST(o.plant_id AS VARCHAR)                                      AS plant,
    COUNT(*)                                                         AS orders,
    COUNT(c.order_number)                                            AS orders_with_complaint,
    ROUND(100.0 * COUNT(c.order_number) / COUNT(*), 1)               AS complaint_rate_pct
FROM iceberg_data.kafka_lh_03_silver.silver_sap_production_orders o
LEFT JOIN (
    SELECT DISTINCT order_number
    FROM iceberg_data.kafka_lh_03_silver.silver_babtec_complaints
    WHERE order_number IS NOT NULL
) c ON c.order_number = o.order_number
GROUP BY o.plant_id
ORDER BY complaint_rate_pct DESC;
