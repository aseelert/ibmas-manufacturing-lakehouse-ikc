-- Production — On-Time Delivery by Plant and Month
-- Dashboard: Medallion — Production and Plants   Use case: kafka   Tables: iceberg_data.kafka_lh_0N_*
-- Share of orders whose last feedback landed on or before the planned end date. Read together with the 
-- coverage column: the delay is only computable for orders that carry both dates.
SELECT
    CAST(reporting_month AS VARCHAR)                                    AS reporting_month,
    CAST(plant_id AS VARCHAR)                                           AS plant,
    SUM(orders_with_delay_data)                                         AS orders_measured,
    SUM(total_orders)                                                   AS orders_total,
    ROUND(100.0 * SUM(on_time_orders) / NULLIF(SUM(orders_with_delay_data), 0), 1) AS on_time_delivery_pct
FROM iceberg_data.kafka_lh_04_gold.gold_production_quality_kpi
GROUP BY reporting_month, plant_id
HAVING SUM(orders_with_delay_data) > 0
ORDER BY reporting_month, plant
LIMIT 500;
