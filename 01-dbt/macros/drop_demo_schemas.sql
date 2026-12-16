{% macro drop_demo_schemas(dry_run=False, include='all', keep_raw=False) %}
  {#
    Drop every schema this demo creates, in BOTH engines, including every
    table inside them.

      dbt path    dbt_lh_01_raw, _02_bronze, _03_silver, _04_gold
      Spark path  spark_lh_01_raw, _02_bronze, _03_silver, _04_gold

    The Spark path writes separate namespaces so the two engines can run side
    by side without colliding. A wipe that cleared only the dbt side left the
    Spark tables behind, so a later parity check would compare fresh dbt output
    against stale Spark output and silently pass.

    The Kafka shift-left path (kafka_lh_02_bronze|03_silver|04_gold) is not handled here: its bronze
    schema is written by the Connect sink, so bin/demo reset and scripts/ops/drop_schema.sh --kafka
    own it and drop only the add-on's known tables.

    Called by bin/demo reset as the dbt-native cleanup path:
      bin/demo dbt run-operation drop_demo_schemas
      bin/demo dbt run-operation drop_demo_schemas --args '{dry_run: true}'

    Why a wrapper macro?
      dbt's drop_schema macro requires a proper Relation object (needs
      relation.information_schema() to exist). Passing --args from the CLI
      only gives a string/dict — this macro constructs real Relation objects
      internally via api.Relation.create so drop_schema works correctly.

    What it does:
      For each schema (dbt_lh_01_raw ... dbt_lh_04_gold, spark_lh_01_raw ...):
        1. Build a Relation object: database=iceberg_data, schema=<name>
        2. Call drop_schema(relation) — the adapter macro:
             a. Runs SHOW TABLES via information_schema query
             b. Calls DROP TABLE IF EXISTS for every table found
             c. Calls DROP SCHEMA IF EXISTS <schema>
  #}

  {%- set catalog  = var('wxd_catalog',  env_var('WXD_CATALOG',  'iceberg_data')) -%}
  {%- set prefix   = var('wxd_schema',   env_var('WXD_SCHEMA',   'dbt_lh'))       -%}
  {%- set dbt_raw  = env_var('WXD_INGEST_SCHEMA', prefix ~ '_01_raw') -%}

  {#- Spark writes its own namespaces so the two engines can run side by side.
     Honour the same per-layer overrides the Spark job reads, so a customised
     deployment is wiped just as completely. -#}
  {%- set spark_prefix = var('wxd_spark_schema',
                             env_var('WXD_SPARK_SCHEMA', 'spark_lh')) -%}
  {%- set spark_raw    = env_var('WXD_SPARK_RAW_SCHEMA',    spark_prefix ~ '_01_raw')    -%}
  {%- set spark_bronze = env_var('WXD_SPARK_BRONZE_SCHEMA', spark_prefix ~ '_02_bronze') -%}
  {%- set spark_silver = env_var('WXD_SPARK_SILVER_SCHEMA', spark_prefix ~ '_03_silver') -%}
  {%- set spark_gold   = env_var('WXD_SPARK_GOLD_SCHEMA',   spark_prefix ~ '_04_gold')   -%}

  {%- set dbt_schemas = [
      prefix ~ '_01_raw',
      prefix ~ '_02_bronze',
      prefix ~ '_03_silver',
      prefix ~ '_04_gold',
  ] -%}
  {%- if dbt_raw not in dbt_schemas -%}{%- do dbt_schemas.append(dbt_raw) -%}{%- endif -%}
  {%- set spark_schemas = [spark_raw, spark_bronze, spark_silver, spark_gold] -%}

  {#- `include` lets a reset keep one engine's output while wiping the other:
        all    both namespaces (default)
        dbt    only dbt_lh_*     — keeps the Spark tables
        spark  only spark_lh_*   — keeps the dbt tables
     Dropping only one side is a deliberate choice, not an accident: a parity
     check that compares fresh output against a stale other side passes
     silently, so the caller has to say which it means. -#}
  {%- if include == 'dbt' -%}
    {%- set schemas = dbt_schemas -%}
  {%- elif include == 'spark' -%}
    {%- set schemas = spark_schemas -%}
  {%- elif include == 'all' -%}
    {%- set schemas = dbt_schemas + spark_schemas -%}
  {%- else -%}
    {{ exceptions.raise_compiler_error("drop_demo_schemas: include must be 'all', 'dbt' or 'spark', got " ~ include) }}
  {%- endif -%}

  {#- keep_raw spares the ingested dbt raw tables (the slow upload + cpdctl ingest result).
     Both the conventional <prefix>_01_raw and the configured WXD_INGEST_SCHEMA are kept.
     The Spark raw schema is only a copy of them, so it is still dropped. -#}
  {%- if keep_raw -%}
    {%- set raw_names = [prefix ~ '_01_raw', dbt_raw] -%}
    {%- set kept = [] -%}
    {%- for s in schemas -%}
      {%- if s not in raw_names -%}{%- do kept.append(s) -%}{%- endif -%}
    {%- endfor -%}
    {%- set schemas = kept -%}
    {{ log("drop_demo_schemas: keep_raw=true - sparing " ~ raw_names | join(', '), info=True) }}
  {%- endif -%}

  {{ log("drop_demo_schemas: catalog=" ~ catalog ~ "  include=" ~ include ~ "  dbt=" ~ prefix ~ "  spark=" ~ spark_prefix, info=True) }}
  {{ log("drop_demo_schemas: schemas=" ~ schemas | join(', '), info=True) }}

  {%- if dry_run -%}
    {{ log("DRY RUN — no changes will be made", info=True) }}
    {%- for s in schemas -%}
      {{ log("  Would drop schema: " ~ catalog ~ "." ~ s ~ " (+ all tables inside)", info=True) }}
    {%- endfor -%}
  {%- else -%}
    {%- for s in schemas -%}
      {%- set rel = api.Relation.create(database=catalog, schema=s) -%}
      {{ log("Dropping schema: " ~ rel, info=True) }}
      {%- do drop_schema(rel) -%}
      {{ log("  Done: " ~ catalog ~ "." ~ s, info=True) }}
    {%- endfor -%}
    {{ log("drop_demo_schemas: all schemas dropped.", info=True) }}
  {%- endif -%}

{% endmacro %}
