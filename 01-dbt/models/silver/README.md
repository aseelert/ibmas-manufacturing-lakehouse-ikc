# Silver Layer

**Purpose:** Cleaned, deduplicated, enriched models. Business logic begins here:
- Null handling and coalescing
- Join lookups (e.g. enrich complaints with production-order context)
- Derived columns (e.g. durations, scrap rates)
- Standardized date/time formats

**Naming:** `silver_<entity>.sql`
**Schema:** `dbt_lh_03_silver` (override with `WXD_SILVER_SCHEMA`)
**Materialization:** `table` (PARQUET/Iceberg), partitioned where it helps (`ARRAY['month(<date>)']`)

## Adding a new silver model

```sql
{{ config(
    materialized='table',
    properties={"format": "'PARQUET'"}
) }}

SELECT
    b.entity_id,
    b.col_a,
    -- cleaning / enrichment
    coalesce(b.col_b, 'UNKNOWN') as col_b_clean,
    current_timestamp             as _processed_at
FROM {{ ref('bronze_<entity>') }} b
WHERE b.entity_id IS NOT NULL
```
