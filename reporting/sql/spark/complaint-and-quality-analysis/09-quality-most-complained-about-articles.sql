-- Quality — Most Complained-About Articles
-- Dashboard: Medallion — Complaint and Quality Analysis   Use case: spark   Tables: iceberg_data.spark_lh_0N_*
-- Articles ranked by complaint count. The curve is far flatter than the failure-mode curve, which says 
-- the problem tracks the process rather than the part.
SELECT
    article_number,
    COUNT(*)                                                          AS complaints,
    COUNT(DISTINCT order_number)                                      AS orders_affected,
    COUNT(CASE WHEN is_open THEN 1 END)                               AS still_open,
    ROUND(AVG(CASE WHEN resolution_days >= 0 THEN resolution_days END), 1)                                        AS avg_days_to_close,
    MIN(failure_mode_description)                                     AS a_failure_mode
FROM iceberg_data.spark_lh_04_gold.gold_complaint_analysis
WHERE article_number IS NOT NULL
GROUP BY article_number
ORDER BY complaints DESC, article_number
LIMIT 15;
