# Gold Layer

**Purpose:** Business-ready aggregations and analytical marts for reporting and IKC enrichment.
Models in this layer are named after the business question they answer.

**Naming:** `gold_<business_question>.sql`
**Schema:** `dbt_lh_04_gold` (override with `WXD_GOLD_SCHEMA`)
**Materialization:** set **per model**. `dbt_project.yml` defaults the gold folder to
`WXD_GOLD_MATERIALIZED` (`view` when unset), but a `config(materialized=...)` in the model wins, so the env
variable only affects a gold model that sets none. Today: `gold_production_quality_kpi` = `table`
(partitioned PARQUET), `gold_complaint_analysis` and `gold_machine_availability` = `view`.

**One view per query:** this Presto fails any query that resolves two views (or reads the same table twice)
with `Multiple entries with same key: AccessControlInfo{...}`. A gold model that reads another view, or a
consumer that joins two gold views, hits it - build on silver tables or a CTE instead.

**Note:** `CREATE MATERIALIZED VIEW` is NOT supported on Presto Iceberg — always use `view` or `table`.

## Example gold model

```sql
{{ config(materialized='view', tags=['gold']) }}

SELECT
    date_trunc('month', complaint_created_date) AS month,
    count(*)                                    AS complaints
FROM {{ ref('silver_babtec_complaints') }}
GROUP BY 1
```

Document every model and column in `schema.yml`: `bin/demo catalog` pushes those descriptions into CPD
(dbt is the source of truth; an undocumented model is left blank there).
