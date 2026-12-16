-- Quality — Time to Close a Complaint
-- Dashboard: Medallion — Complaint and Quality Analysis   Use case: kafka   Tables: iceberg_data.kafka_lh_0N_*
-- Distribution of resolution time for closed complaints. Median is 6.5 days. Complaints whose close 
-- date precedes their open date are excluded rather than counted as fast — 26.1% of closed records are 
-- affected.
SELECT
    CASE
        WHEN resolution_days <  0  THEN 'INVALID (close before open)'
        WHEN resolution_days <= 3  THEN '0-3 days'
        WHEN resolution_days <= 7  THEN '4-7 days'
        WHEN resolution_days <= 14 THEN '8-14 days'
        WHEN resolution_days <= 30 THEN '15-30 days'
        ELSE '30+ days'
    END                        AS resolution_band,
    COUNT(*)                   AS complaints,
    ROUND(AVG(CASE WHEN resolution_days >= 0 THEN resolution_days END), 1) AS avg_valid_days
FROM iceberg_data.kafka_lh_04_gold.gold_complaint_analysis
WHERE resolution_days IS NOT NULL
GROUP BY 1
ORDER BY
    CASE resolution_band
        WHEN 'INVALID (close before open)' THEN 0
        WHEN '0-3 days'   THEN 1
        WHEN '4-7 days'   THEN 2
        WHEN '8-14 days'  THEN 3
        WHEN '15-30 days' THEN 4
        ELSE 5
    END;
