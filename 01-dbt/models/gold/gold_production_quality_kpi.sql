{{
    config(
        materialized='table',
        tags=['gold', 'kpi', 'quality', 'production'],
        properties={
            "format": "'PARQUET'",
            "partitioning": "ARRAY['month(reporting_month)']"
        }
    )
}}

/*
  gold_production_quality_kpi
  ─────────────────────────────────────────────────────────────────────────────
  Headline KPI table: per-plant, per-month production quality metrics.
  Aggregates silver_sap_production_orders into a single analytical table.

  Metrics produced:
    • total_orders            — count of production orders in this period
    • orders_with_quantity    — orders with order_quantity > 0
    • total_order_qty         — sum of planned quantities
    • total_goods_receipt_qty — sum of goods received
    • total_planned_scrap_qty — sum of planned scrap across orders
    • total_unplanned_scrap_qty — sum of unplanned scrap
    • avg_planned_scrap_rate  — average planned scrap rate (non-zero qty orders)
    • avg_unplanned_scrap_rate — average unplanned scrap rate (non-zero qty orders)
    • avg_order_completion_pct — average goods receipt / planned qty
    • on_time_orders          — orders delivered on or before planned end
    • late_orders             — orders where last feedback > planned end
    • on_time_delivery_pct    — on_time_orders / orders with both dates
    • avg_planned_lead_time_days — average planned order duration in days
    • avg_delivery_delay_days — average delivery delay (positive = late)

  Partition: month(reporting_month)
  Source: silver_sap_production_orders
*/

with orders as (
    select * from {{ ref('silver_sap_production_orders') }}
),

monthly as (
    select
        plant_id,
        -- Reporting month is the first day of the order registration month
        date_trunc('month', order_registration_date)       as reporting_month,
        order_type,

        -- Order counts
        count(*)                                           as total_orders,
        count(case when order_quantity > 0 then 1 end)     as orders_with_quantity,

        -- Quantity aggregates
        sum(order_quantity)                                as total_order_qty,
        sum(goods_receipt_quantity)                        as total_goods_receipt_qty,
        sum(planned_scrap_qty)                             as total_planned_scrap_qty,
        sum(unplanned_scrap_qty)                           as total_unplanned_scrap_qty,

        -- Average scrap rates (only for orders with quantity > 0)
        avg(case when order_quantity > 0 then scrap_rate_planned end)    as avg_planned_scrap_rate,
        avg(case when order_quantity > 0 then scrap_rate_unplanned end)  as avg_unplanned_scrap_rate,

        -- Average completion pct
        avg(case when order_quantity > 0 then order_completion_pct end)  as avg_order_completion_pct,

        -- On-time delivery (delivery_delay_days <= 0 means on time or early)
        count(
            case
                when delivery_delay_days is not null and delivery_delay_days <= 0
                then 1
            end
        )                                                  as on_time_orders,
        count(
            case
                when delivery_delay_days is not null and delivery_delay_days > 0
                then 1
            end
        )                                                  as late_orders,
        count(
            case when delivery_delay_days is not null then 1 end
        )                                                  as orders_with_delay_data,

        -- Lead time and delay averages
        avg(order_duration_planned_days)                   as avg_planned_lead_time_days,
        avg(delivery_delay_days)                           as avg_delivery_delay_days

    from orders
    where order_registration_date is not null
    group by
        plant_id,
        date_trunc('month', order_registration_date),
        order_type
),

final as (
    select
        *,
        -- On-time delivery percentage
        case
            when orders_with_delay_data > 0
            then cast(on_time_orders as double) / cast(orders_with_delay_data as double)
            else null
        end                                                as on_time_delivery_pct,

        -- Gold metadata
        current_timestamp                                  as _computed_at

    from monthly
)

select * from final
