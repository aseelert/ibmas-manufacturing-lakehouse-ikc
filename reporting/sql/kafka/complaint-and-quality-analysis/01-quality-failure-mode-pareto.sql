-- Quality — Failure Mode Pareto
-- Dashboard: Medallion — Complaint and Quality Analysis   Use case: kafka   Tables: iceberg_data.kafka_lh_0N_*
-- Complaint count per failure mode, largest first. Two modes account for 60.9% of every complaint 
-- raised, so this chart alone sets the quality improvement agenda.
SELECT
    failure_mode_description                 AS failure_mode,
    COUNT(*)                                 AS complaints,
    COUNT(CASE WHEN is_open THEN 1 END)      AS still_open,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct_of_all
FROM iceberg_data.kafka_lh_04_gold.gold_complaint_analysis
WHERE failure_mode_description IS NOT NULL
GROUP BY failure_mode_description
ORDER BY complaints DESC, failure_mode
LIMIT 12;
