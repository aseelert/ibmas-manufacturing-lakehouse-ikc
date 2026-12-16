-- Quality — Open versus Closed Complaints by Month
-- Dashboard: Medallion — Complaint and Quality Analysis   Use case: spark   Tables: iceberg_data.spark_lh_0N_*
-- Complaints raised each month split by whether they are still in progress. The gap between the two 
-- series is the open backlog, currently 45.9% of all complaints.
SELECT
    complaint_month,
    COUNT(CASE WHEN NOT is_open THEN 1 END) AS closed,
    COUNT(CASE WHEN is_open     THEN 1 END) AS still_open,
    COUNT(*)                                AS total
FROM iceberg_data.spark_lh_04_gold.gold_complaint_analysis
WHERE complaint_month IS NOT NULL
GROUP BY complaint_month
ORDER BY complaint_month;
