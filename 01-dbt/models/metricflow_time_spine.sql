{{
    config(
        materialized='table',
        meta={'is_time_spine': true}
    )
}}

/*
  metricflow_time_spine
  ─────────────────────────────────────────────────────────────────────────────
  Required time spine model for MetricFlow semantic layer validation.
  Generates a date-grain spine over the range of the Manufacturing demo dataset.

  NOTE: MetricFlow / dbt sl cannot execute on this Presto deployment.
  This model exists solely to satisfy `dbt parse` validation requirements
  imposed by the semantic_models.yml definitions.
*/

with date_spine as (
    select
        cast(
            date_add('day', seq.n, date '2020-01-01')
            as date
        ) as date_day
    from (
        select t1.n1 + t2.n2 * 10 + t3.n3 * 100 + t4.n4 * 1000 as n
        from (values (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) t1(n1)
        cross join (values (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) t2(n2)
        cross join (values (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) t3(n3)
        cross join (values (0),(1),(2),(3),(4),(5),(6),(7)) t4(n4)
    ) seq
    where date_add('day', seq.n, date '2020-01-01') <= date '2027-12-31'
)

select date_day from date_spine
