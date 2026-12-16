{{
    config(
        materialized='view',
        tags=['gold', 'opcua', 'machine', 'availability', 'oee']
    )
}}

/*
  gold_machine_availability
  ─────────────────────────────────────────────────────────────────────────────
  OEE-style machine availability analysis per component and per day.
  Aggregates silver_opcua_component_states into availability KPIs.

  Metrics produced (per component + date):
    • total_intervals           — count of state records in this day
    • total_duration_minutes    — total logged time in minutes
    • productive_minutes        — time in PRODUCTIVE states
    • downtime_minutes          — time in DOWNTIME states
    • other_minutes             — time in OTHER states (IDLE, WAITING, etc.)
    • availability_pct          — productive_minutes / total_duration_minutes
    • downtime_pct              — downtime_minutes / total_duration_minutes
    • avg_productive_interval   — average duration of PRODUCTIVE intervals
    • avg_downtime_interval     — average duration of DOWNTIME intervals
    • distinct_states           — count of distinct state codes seen in this day
    • most_frequent_state       — the single most common state code that day

  Materialized as VIEW — always reflects latest silver data on query.
  Source: silver_opcua_component_states
*/

with states as (
    select * from {{ ref('silver_opcua_component_states') }}
),

daily as (
    select
        component_name,
        state_date,
        state_month,

        -- Interval counts
        count(*)                                                       as total_intervals,
        count(case when is_productive then 1 end)                      as productive_intervals,
        count(case when is_downtime then 1 end)                        as downtime_intervals,

        -- Duration aggregates (minutes)
        sum(state_duration_minutes)                                    as total_duration_minutes,
        sum(case when is_productive then state_duration_minutes end)   as productive_minutes,
        sum(case when is_downtime  then state_duration_minutes end)    as downtime_minutes,
        sum(
            case when not is_productive and not is_downtime
            then state_duration_minutes end
        )                                                              as other_minutes,

        -- Average interval durations per category
        avg(case when is_productive then state_duration_minutes end)   as avg_productive_interval_min,
        avg(case when is_downtime   then state_duration_minutes end)   as avg_downtime_interval_min,

        -- State variety
        count(distinct operating_state_short)                          as distinct_states

    from states
    where state_date is not null
    group by
        component_name,
        state_date,
        state_month
),

-- Most frequent state per component per day (approximated via max_by workaround)
state_counts as (
    select
        component_name,
        state_date,
        operating_state_short,
        count(*) as state_count,
        row_number() over (
            partition by component_name, state_date
            order by count(*) desc, operating_state_short asc
        ) as rn
    from states
    where state_date is not null
    group by component_name, state_date, operating_state_short
),

top_state as (
    select component_name, state_date, operating_state_short as most_frequent_state
    from state_counts
    where rn = 1
),

final as (
    select
        d.component_name,
        d.state_date,
        d.state_month,
        d.total_intervals,
        d.productive_intervals,
        d.downtime_intervals,
        d.total_duration_minutes,
        d.productive_minutes,
        d.downtime_minutes,
        d.other_minutes,
        d.avg_productive_interval_min,
        d.avg_downtime_interval_min,
        d.distinct_states,
        t.most_frequent_state,

        -- Availability percentage
        case
            when d.total_duration_minutes > 0
            then cast(d.productive_minutes as double) / cast(d.total_duration_minutes as double)
            else null
        end                                                            as availability_pct,

        -- Downtime percentage
        case
            when d.total_duration_minutes > 0
            then cast(d.downtime_minutes as double) / cast(d.total_duration_minutes as double)
            else null
        end                                                            as downtime_pct,

        -- Gold metadata
        current_timestamp                                              as _computed_at

    from daily d
    left join top_state t
        on d.component_name = t.component_name
        and d.state_date = t.state_date
)

select * from final
