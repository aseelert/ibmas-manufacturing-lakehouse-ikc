-- Quality — How Concentrated Are the Failure Modes
-- Dashboard: Medallion — Complaint and Quality Analysis   Use case: spark   Tables: iceberg_data.spark_lh_0N_*
-- Cumulative share of complaints held by the top N failure modes. Shows how few modes have to be fixed 
-- to move the total: the top 3 already cover 65%.
WITH ranked AS (
    SELECT
        failure_mode_description AS failure_mode,
        COUNT(*)                 AS complaints,
        ROW_NUMBER() OVER (ORDER BY COUNT(*) DESC, failure_mode_description) AS rn,
        SUM(COUNT(*)) OVER ()    AS grand_total
    FROM iceberg_data.spark_lh_04_gold.gold_complaint_analysis
    WHERE failure_mode_description IS NOT NULL
    GROUP BY failure_mode_description
)
SELECT
    rn                                        AS rank,
    failure_mode,
    complaints,
    ROUND(100.0 * complaints / grand_total, 1) AS pct_of_all,
    ROUND(100.0 * SUM(complaints) OVER (ORDER BY rn) / grand_total, 1) AS cumulative_pct
FROM ranked
ORDER BY rn
LIMIT 15;
