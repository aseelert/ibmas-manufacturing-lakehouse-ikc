-- Production — Guarded Yield by Plant
-- Dashboard: Medallion — Production and Plants   Use case: kafka   Tables: iceberg_data.kafka_lh_0N_*
-- Median goods receipt over order quantity, per plant. Orders with a zero quantity (1,107) and orders 
-- where the receipt exceeds the order (35.2%) are excluded — including them inflates the figure above 
-- 100% and hides the real spread.
SELECT
    CAST(plant_id AS VARCHAR)                                     AS plant,
    COUNT(*)                                                      AS orders,
    COUNT(CASE
        WHEN order_quantity > 0
         AND goods_receipt_quantity <= order_quantity
        THEN CAST(goods_receipt_quantity AS DOUBLE) / order_quantity
    END)                                          AS orders_with_valid_yield,
    ROUND(100.0 * COUNT(CASE
        WHEN order_quantity > 0
         AND goods_receipt_quantity <= order_quantity
        THEN CAST(goods_receipt_quantity AS DOUBLE) / order_quantity
    END) / COUNT(*), 1)             AS pct_measurable,
    ROUND(100 * APPROX_PERCENTILE(CASE
        WHEN order_quantity > 0
         AND goods_receipt_quantity <= order_quantity
        THEN CAST(goods_receipt_quantity AS DOUBLE) / order_quantity
    END, 0.5), 1)         AS median_yield_pct,
    ROUND(100 * AVG(CASE
        WHEN order_quantity > 0
         AND goods_receipt_quantity <= order_quantity
        THEN CAST(goods_receipt_quantity AS DOUBLE) / order_quantity
    END), 1)                            AS avg_yield_pct
FROM iceberg_data.kafka_lh_03_silver.silver_sap_production_orders
GROUP BY plant_id
ORDER BY plant;
