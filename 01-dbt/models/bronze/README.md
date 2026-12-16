# Bronze Layer

**Purpose:** 1:1 copy of the raw tables - no business logic, only type casting and renaming
to snake_case (plus `_ingested_at`). The raw tables are loaded by `bin/demo ingest`, never by `dbt seed`.
Where the source is known to be unusable a column is excluded and said so in the model header (for
example the always-null `Abschlussdatum`).

**Naming:** `bronze_<entity>.sql`
**Schema:** `dbt_lh_02_bronze` (override with `WXD_BRONZE_SCHEMA`)
**Materialization:** `table` (PARQUET/Iceberg)

## Adding a new bronze model

1. Add the source table to `bronze_sources.yml`
2. Create `bronze_<entity>.sql` with:
   ```sql
   {{ config(
       materialized='table',
       properties={"format": "'PARQUET'"}
   ) }}

   SELECT
       cast(id as varchar)        as entity_id,
       cast(col_a as varchar)     as col_a,
       cast(updated_at as timestamp) as updated_at,
       current_timestamp          as _ingested_at
   FROM {{ source('raw', 'raw_<entity>') }}
   ```
3. Add tests in `schema.yml`
