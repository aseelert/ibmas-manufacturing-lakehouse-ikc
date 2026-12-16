-- Quality — Failure Mode by Site
-- Dashboard: Medallion — Complaint and Quality Analysis   Use case: spark   Tables: iceberg_data.spark_lh_0N_*
-- Complaint count for each site and failure mode. The mix is near-identical across all four sites, 
-- which means site is a volume dimension rather than a failure signature.
WITH per AS (
    SELECT
        complaint_location                 AS site,
        failure_mode_description           AS failure_mode,
        COUNT(*)                           AS complaints
    FROM iceberg_data.spark_lh_04_gold.gold_complaint_analysis
    WHERE complaint_location IS NOT NULL
      AND failure_mode_description IS NOT NULL
    GROUP BY complaint_location, failure_mode_description
),
top_modes AS (
    SELECT
        failure_mode,
        ROW_NUMBER() OVER (ORDER BY SUM(complaints) DESC, failure_mode) AS rn
    FROM per
    GROUP BY failure_mode
)
SELECT p.site, p.failure_mode, p.complaints
FROM per p
JOIN top_modes t ON t.failure_mode = p.failure_mode
WHERE t.rn <= 6
ORDER BY p.site, p.complaints DESC, p.failure_mode;
