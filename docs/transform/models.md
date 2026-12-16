# Model Documentation

This page documents the [dbt](https://docs.getdbt.com/) models of the medallion lakehouse layer by layer: bronze, silver and gold, with the source of each model and its purpose. It is for readers who want to change or extend a model. Read the [dbt reference path](../transform/dbt.md) first; the columns of every table are on [column mapping](../architecture/column-mapping.md).

## Bronze Layer

Models that copy the raw tables unchanged (no casting, no business logic) and add three audit columns.

| Model | Source | Purpose |
|-------|--------|---------|
| `bronze_sap_production_orders` | `raw_sap_production_orders` | Production order headers |
| `bronze_sap_operations` | `raw_sap_operations` | Operation steps per order |
| `bronze_babtec_complaints` | `raw_babtec_complaints` | Quality complaints |
| `bronze_opcua_component_states` | `raw_opcua_component_states` | Machine state telemetry |

### bronze_sap_production_orders

```sql
-- Key columns
order_id          VARCHAR     -- SAP production order number
material_number   VARCHAR     -- Material/part number
planned_quantity  INTEGER     -- Planned production quantity
actual_quantity   INTEGER     -- Actual produced quantity
planned_finish    DATE        -- Planned completion date
actual_finish     DATE        -- Actual completion date
_ingested_at      TIMESTAMP   -- Ingestion timestamp
_ingest_batch_id  VARCHAR     -- Batch ID for traceability
```

---

## Silver Layer

Models with business logic and derived calculations.

| Model | Sources | Purpose |
|-------|---------|---------|
| `silver_sap_production_orders` | `bronze_sap_production_orders` | Enriched orders with KPIs |
| `silver_babtec_complaints` | `bronze_babtec_complaints` | Complaint analytics |
| `silver_opcua_component_states` | `bronze_opcua_component_states` | Machine state analysis |

### silver_sap_production_orders

```sql
-- Derived columns
scrap_rate_percent    DECIMAL   -- (planned - actual) / planned * 100
delivery_delay_days   INTEGER   -- DATE_DIFF(actual_finish, planned_finish)
is_late               BOOLEAN   -- delivery_delay_days > 0
_transformed_at       TIMESTAMP -- Transformation timestamp
```

### silver_babtec_complaints

```sql
-- Derived columns
resolution_days   INTEGER   -- Days from complaint to resolution
is_open           BOOLEAN   -- Resolution date is null
severity_score    INTEGER   -- Calculated severity 1-5
_transformed_at   TIMESTAMP -- Transformation timestamp
```

---

## Gold Layer

Aggregated KPI marts for business consumption.

| Model | Sources | Purpose | Materialization |
|-------|---------|---------|-----------------|
| `gold_production_quality_kpi` | `silver_sap_production_orders` | Daily production KPIs | view/table |
| `gold_complaint_analysis` | `silver_babtec_complaints` | Quality analytics | view |
| `gold_machine_availability` | `silver_opcua_component_states` | OEE metrics | view |

### gold_production_quality_kpi

```sql
-- Aggregated by production_date
production_date    DATE      -- Date of production
total_orders       INTEGER   -- Count of orders
total_produced     INTEGER   -- Sum of actual_quantity
avg_scrap_rate     DECIMAL   -- Average scrap rate %
late_orders        INTEGER   -- Count of delayed orders
on_time_rate       DECIMAL   -- On-time delivery percentage
_computed_at       TIMESTAMP -- Computation timestamp
```

---

## Testing

All models have data quality tests defined in `schema.yml`:

| Test Type | Example |
|-----------|---------|
| `unique` | `order_id` must be unique |
| `not_null` | Required columns |
| `accepted_range` | `scrap_rate_percent` between 0-100 |
| `relationships` | FK references valid |

Run tests:

```bash
bin/demo dbt test
bin/demo dbt test --select silver_sap_production_orders
```

---

## Generating Documentation

```bash
bin/demo dbt docs generate
bin/demo dbt docs serve
```

Opens interactive documentation at [localhost:8080](http://localhost:8080).
