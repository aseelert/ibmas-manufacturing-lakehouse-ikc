{{
    config(
        materialized='view',
        tags=['gold', 'quality', 'complaints']
    )
}}

/*
  gold_complaint_analysis
  ─────────────────────────────────────────────────────────────────────────────
  Complaints enriched with production order context. Provides a denormalized
  analytical view for complaint dashboards and failure mode analysis.

  Joins silver_babtec_complaints → silver_sap_production_orders on order_number.
  All complaints have 100% join coverage to orders.

  Analytical use cases:
    • Complaint rate per order type
    • Failure mode distribution by plant / location
    • Open vs closed breakdown
    • Resolution time analysis
    • Trending by complaint month

  Materialized as VIEW — recomputed on each query for always-fresh results.
  Source: silver_babtec_complaints, silver_sap_production_orders
*/

with complaints as (
    select * from {{ ref('silver_babtec_complaints') }}
),

orders as (
    select
        order_number,
        plant_id,
        order_type,
        unit_of_measure,
        order_quantity,
        planned_start_date,
        planned_end_date,
        order_registration_date,
        scrap_rate_planned,
        scrap_rate_unplanned
    from {{ ref('silver_sap_production_orders') }}
),

enriched as (
    select
        -- Complaint identity
        c.complaint_number,
        c.order_number,

        -- Complaint dates and lifecycle
        c.complaint_created_date,
        c.complaint_closed_date,
        c.complaint_category,
        c.complaint_status,
        c.is_open,
        c.resolution_days,
        c.complaint_year,
        c.complaint_month,

        -- Failure classification
        c.failure_mode_code,
        c.failure_mode_description,
        c.article_number,

        -- Organizational
        c.creating_department,
        c.quality_manager_department,
        c.complaint_location,
        c.complaint_reason_text,

        -- From the linked production order
        o.plant_id                          as order_plant_id,
        o.order_type                        as order_type,
        o.order_quantity                    as order_planned_qty,
        o.unit_of_measure                   as order_uom,
        o.order_registration_date           as order_registered_date,
        o.planned_start_date                as order_planned_start,
        o.planned_end_date                  as order_planned_end,
        o.scrap_rate_planned                as order_scrap_rate_planned,
        o.scrap_rate_unplanned              as order_scrap_rate_unplanned,

        -- Days between order registration and complaint creation
        case
            when c.complaint_created_date is not null
             and o.order_registration_date is not null
            then date_diff('day', o.order_registration_date, c.complaint_created_date)
            else null
        end                                 as days_order_to_complaint,

        -- Resolution tier bucketing for reporting
        case
            when c.is_open then 'OPEN'
            when c.resolution_days <= 3  then 'FAST (<=3 days)'
            when c.resolution_days <= 14 then 'NORMAL (4-14 days)'
            when c.resolution_days <= 30 then 'SLOW (15-30 days)'
            else 'ESCALATED (>30 days)'
        end                                 as resolution_tier

    from complaints c
    left join orders o
        on c.order_number = o.order_number
)

select * from enriched
