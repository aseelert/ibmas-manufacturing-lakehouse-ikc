-- Machines — Operating State Vocabulary Needs a Mapping
-- Dashboard: Medallion — Machine States   Use case: spark   Tables: iceberg_data.spark_lh_0N_*
-- The 34 raw state codes mix synonyms and two languages: AUTOMATIC next to AUTO, three RESET variants, 
-- and German codes alongside English. Until these collapse to one vocabulary, every state aggregate 
-- double-counts.
SELECT
    CASE
        WHEN TRIM(operating_state_short) LIKE 'AUTO%'  THEN 'AUTO* family'
        WHEN TRIM(operating_state_short) LIKE 'RESET%' THEN 'RESET* family'
        WHEN TRIM(operating_state_short) LIKE 'STOP%'  THEN 'STOP* family'
        WHEN TRIM(operating_state_short) IN
             ('EINRICHTEN','GRUNDSTELLUNG','STOERUNG','AUS','NACHARBEIT','HALBAUTOMATIC')
             THEN 'German-language codes'
        ELSE 'single code'
    END                                              AS code_family,
    TRIM(operating_state_short)                      AS operating_state,
    COUNT(*)                                         AS intervals,
    ROUND(ROUND(SUM(state_duration_minutes), 6), 1)            AS total_minutes,
    MIN(state_category)                                AS mapped_category
FROM iceberg_data.spark_lh_03_silver.silver_opcua_component_states
GROUP BY 1, TRIM(operating_state_short)
HAVING CASE
        WHEN TRIM(operating_state_short) LIKE 'AUTO%'  THEN 'AUTO* family'
        WHEN TRIM(operating_state_short) LIKE 'RESET%' THEN 'RESET* family'
        WHEN TRIM(operating_state_short) LIKE 'STOP%'  THEN 'STOP* family'
        WHEN TRIM(operating_state_short) IN
             ('EINRICHTEN','GRUNDSTELLUNG','STOERUNG','AUS','NACHARBEIT','HALBAUTOMATIC')
             THEN 'German-language codes'
        ELSE 'single code'
    END <> 'single code'
ORDER BY code_family, intervals DESC, operating_state;
