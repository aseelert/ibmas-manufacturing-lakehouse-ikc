-- Quality — Complaint Rate per Order Type
-- Dashboard: Medallion — Complaint and Quality Analysis   Use case: kafka   Tables: iceberg_data.kafka_lh_0N_*
-- Complaint rate by SAP order type. PP01 carries 71% of the order book and is the only type above a 
-- 25% complaint rate.
SELECT
    o.order_type,
    COUNT(*)                                            AS orders,
    COUNT(c.order_number)                               AS orders_with_complaint,
    ROUND(100.0 * COUNT(c.order_number) / COUNT(*), 1)  AS complaint_rate_pct
FROM iceberg_data.kafka_lh_03_silver.silver_sap_production_orders o
LEFT JOIN (
    SELECT DISTINCT order_number
    FROM iceberg_data.kafka_lh_03_silver.silver_babtec_complaints
    WHERE order_number IS NOT NULL
) c ON c.order_number = o.order_number
WHERE o.order_type IS NOT NULL
GROUP BY o.order_type
ORDER BY complaint_rate_pct DESC;
