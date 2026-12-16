-- Story · Gold — Complaints Enriched with Order Context
-- Dashboard: Medallion — Medallion Story: Bronze to Gold   Use case: kafka   Tables: iceberg_data.kafka_lh_0N_*
-- GOLD: every complaint carries the plant, order type and planned quantity of the order that caused 
-- it, joined in at build time. The analyst never has to write the join, and days_order_to_complaint 
-- exists only at this layer.
SELECT
    complaint_number,
    order_number,
    CAST(complaint_created_date AS VARCHAR)  AS created,
    failure_mode_description                 AS failure_mode,
    complaint_location                       AS site,
    is_open,
    CASE WHEN resolution_days >= 0 THEN resolution_days END AS resolution_days,
    CAST(order_plant_id AS VARCHAR)          AS order_plant,
    order_type,
    order_planned_qty,
    days_order_to_complaint
FROM iceberg_data.kafka_lh_04_gold.gold_complaint_analysis
ORDER BY complaint_created_date DESC, complaint_number, order_number
LIMIT 200;
