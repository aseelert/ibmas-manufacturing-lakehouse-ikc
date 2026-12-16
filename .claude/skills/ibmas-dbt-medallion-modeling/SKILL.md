---
name: ibmas-dbt-medallion-modeling
description: "Use when writing or modifying dbt models for the bronze/silver/gold medallion layers against watsonx.data Presto/Iceberg in this project. Covers schema-naming overrides, PARQUET/materialized-view quirks, and semantic model limits. Triggers on phrases like: 'add a dbt model', 'gold view', 'dbt schema', 'iceberg table properties', 'materialized view presto', 'dbt seed', 'dbt test'."
---

# dbt Medallion Modeling (Presto + Iceberg on watsonx.data)

## Always go through the wrapper

```bash
bin/demo dbt run --select bronze        # never call bare `dbt` — .env won't load
bin/demo dbt test --select silver+
bin/demo dbt run --threads 2             # use 2 threads if cluster is under load
```

## Schema naming is env-driven and taken verbatim

`dbt_project.yml` sets `+schema:` per layer from `WXD_{RAW,BRONZE,SILVER,GOLD}_SCHEMA`
(falling back to `{WXD_SCHEMA}_<layer>`, default prefix `dbt_lh`). Critically,
`macros/generate_schema_name.sql` is overridden so a model's `+schema` is used
**verbatim** — dbt's stock behavior of prefixing with the target schema is disabled:
```sql
{% macro generate_schema_name(custom_schema_name, node) -%}
  {%- if custom_schema_name is none -%}{{ target.schema }}
  {%- else -%}{{ custom_schema_name | trim }}{%- endif -%}
{%- endmacro %}
```
Changing the whole demo's schema prefix is a single `WXD_SCHEMA` edit in `.env` — never
hand-edit `+schema:` values in `dbt_project.yml` to rename the demo.

## Iceberg tables: PARQUET only, with a quoting gotcha

This project explicitly requires PARQUET, never ORC:
```python
config(
    materialized='table',
    properties={"format": "'PARQUET'", "partitioning": "ARRAY['month(complaint_created_date)']"},
)
```
Note the **inner single quotes** inside the Python string — the `dbt-watsonx-presto`
adapter needs them literally; dropping them breaks table creation.

## `CREATE MATERIALIZED VIEW` is NOT supported on Presto Iceberg

Fails with `NOT_SUPPORTED`. Use a regular `view` or a `table`. There is no
`materialized_view` macro in `01-dbt/macros/` (only `generate_schema_name.sql` and
`drop_demo_schemas.sql`).

## Gold layer materialization

Set **per model**: `gold_production_quality_kpi` is a `table`, `gold_complaint_analysis` and
`gold_machine_availability` are `view`s. `dbt_project.yml` defaults the gold folder to
`WXD_GOLD_MATERIALIZED` (`view`), but a model's own `config(materialized=...)` wins, so the env var
changes only a gold model that sets none.

## One view per query

This Presto fails any query that resolves **two views** with `Multiple entries with same key:
AccessControlInfo{...}` - and so does reading the **same table twice** in one query (self-join,
`IN (SELECT ... FROM same_table)`). A view plus base tables is fine. Rank or filter off a CTE, and do
not make a gold model read another view.

## Semantic models are inert here

`models/semantic_models.yml` is validated by `dbt parse` only — **MetricFlow is not
installed**, so `dbt sl` / metric queries will not run. Don't propose semantic-layer
queries as if they work; treat the file as schema documentation only.

## Testing

"Tests" = `dbt test` against `models/**/schema.yml` + `models/bronze/bronze_sources.yml`
— there is no separate application test suite in this project.

## Cross-path parity discipline

When adding a feature to the dbt path, check whether the Spark path
(`02-spark/spark/load_medallion.py`, submitted by `bin/demo spark submit`) needs the same
change to stay in parity - gold must match exactly. Row counts do not prove it; compare the
results with `EXCEPT` both ways.

## Document what you add

Every model and column gets a description in the layer's `schema.yml`. `bin/demo catalog` pushes
those into CPD (dbt is the source of truth; an undocumented model is left blank there and warned
about). Raw data is never loaded with `dbt seed`: `bin/demo ingest` does it.
