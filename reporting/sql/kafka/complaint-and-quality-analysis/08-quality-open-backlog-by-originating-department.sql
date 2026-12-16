-- Quality — Open Backlog by Originating Department
-- Dashboard: Medallion — Complaint and Quality Analysis   Use case: kafka   Tables: iceberg_data.kafka_lh_0N_*
-- Share of each department's complaints still in progress, with the median time the closed ones took. 
-- A high open rate with a short median means throughput, not difficulty.
SELECT
    creating_department                                   AS department,
    COUNT(*)                                              AS complaints,
    COUNT(CASE WHEN is_open THEN 1 END)                   AS still_open,
    ROUND(100.0 * COUNT(CASE WHEN is_open THEN 1 END) / COUNT(*), 1) AS open_pct,
    ROUND(AVG(CASE WHEN resolution_days >= 0 THEN resolution_days END), 1)                            AS avg_days_to_close
FROM iceberg_data.kafka_lh_04_gold.gold_complaint_analysis
WHERE creating_department IS NOT NULL
GROUP BY creating_department
HAVING COUNT(*) >= 25
ORDER BY open_pct DESC, department
LIMIT 15;
