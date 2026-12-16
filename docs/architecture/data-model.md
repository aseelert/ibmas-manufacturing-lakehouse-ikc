# Data Model & Entity Relationships

## Medallion Architecture Overview

```mermaid
flowchart LR
    subgraph raw["Raw Layer (dbt_lh_01_raw)"]
        r1[raw_babtec_complaints]
        r2[raw_sap_production_orders]
        r3[raw_sap_operations]
        r4[raw_component_state]
    end

    subgraph bronze["Bronze Layer (dbt_lh_02_bronze)"]
        b1[bronze_babtec_complaints]
        b2[bronze_sap_production_orders]
        b3[bronze_sap_operations]
        b4[bronze_opcua_component_states]
    end

    subgraph silver["Silver Layer (dbt_lh_03_silver)"]
        s1[silver_babtec_complaints]
        s2[silver_sap_production_orders]
        s3[silver_sap_operations]
        s4[silver_opcua_component_states]
    end

    subgraph gold["Gold Layer (dbt_lh_04_gold)"]
        g1[gold_production_quality_kpi]
        g2[gold_complaint_analysis]
        g3[gold_operations_by_order]
    end

    r1 --> b1 --> s1 --> g2
    r2 --> b2 --> s2 --> g1
    r3 --> b3 --> s3 --> g1
    r4 --> b4 --> s4
    s2 --> g3
    s3 --> g3

    classDef rawStyle fill:#e8f4f8,stroke:#0066cc,stroke-width:2px
    classDef bronzeStyle fill:#fff7e6,stroke:#d4a574,stroke-width:2px
    classDef silverStyle fill:#f5f5f5,stroke:#b0b0b0,stroke-width:2px
    classDef goldStyle fill:#fff9e6,stroke:#ffd700,stroke-width:3px

    class r1,r2,r3,r4 rawStyle
    class b1,b2,b3,b4 bronzeStyle
    class s1,s2,s3,s4 silverStyle
    class g1,g2,g3 goldStyle
```

## Entity Relationship Diagram (Silver Layer)

```mermaid
erDiagram
    SILVER_PRODUCTION_ORDERS ||--o{ SILVER_OPERATIONS : "has many"
    SILVER_PRODUCTION_ORDERS ||--o{ SILVER_COMPLAINTS : "may have"
    SILVER_OPERATIONS }o--|| SILVER_COMPONENT_STATES : "uses"

    SILVER_PRODUCTION_ORDERS {
        string auftrag_id PK "Production order ID"
        string werk "Plant code"
        string material_nr "Material number"
        string bezeichnung "Material description"
        decimal menge_soll "Target quantity"
        string einheit "Unit of measure"
        date start_datum "Start date"
        date ende_datum "End date"
        string status "Order status"
        timestamp _ingested_at "Audit timestamp"
    }

    SILVER_OPERATIONS {
        string vorgang_id PK "Operation ID"
        string auftrag_id FK "Production order (FK)"
        int arbeitsgang_nr "Operation step number"
        string arbeitsplatz "Work center"
        string bezeichnung "Operation description"
        decimal dauer_plan "Planned duration (hrs)"
        decimal dauer_ist "Actual duration (hrs)"
        date start_datum "Start date"
        date ende_datum "End date"
        string status "Operation status"
        timestamp _ingested_at "Audit timestamp"
    }

    SILVER_COMPLAINTS {
        string reklamation_id PK "Complaint ID"
        string auftrag_id FK "Production order (FK)"
        string fehlertyp "Error type"
        string beschreibung "Description"
        string prioritaet "Priority (high/medium/low)"
        date meldedatum "Reported date"
        date erledigt_datum "Resolved date"
        string status "Complaint status"
        timestamp _ingested_at "Audit timestamp"
    }

    SILVER_COMPONENT_STATES {
        bigint id PK "State record ID"
        string component_id "Component/machine ID"
        string state "Machine state (running/idle/fault)"
        timestamp timestamp "Observation timestamp"
        decimal value "Sensor value"
        string unit "Value unit"
        timestamp _ingested_at "Audit timestamp"
    }
```

## Table Relationships

### Primary Keys and Foreign Keys

| Table | Primary Key | Foreign Keys | Relationships |
|-------|-------------|--------------|---------------|
| **silver_sap_production_orders** | `auftrag_id` | - | Parent to operations & complaints |
| **silver_sap_operations** | `vorgang_id` | `auftrag_id` → production_orders | Child of orders, uses components |
| **silver_babtec_complaints** | `reklamation_id` | `auftrag_id` → production_orders | Child of orders |
| **silver_opcua_component_states** | `id` | - | Referenced by operations (implicit) |

### Join Patterns

**Common Query: Operations with Order Details**
```sql
SELECT 
    po.auftrag_id,
    po.bezeichnung AS order_description,
    po.menge_soll,
    op.arbeitsgang_nr,
    op.bezeichnung AS operation_name,
    op.dauer_plan,
    op.dauer_ist,
    op.status
FROM silver_sap_production_orders po
INNER JOIN silver_sap_operations op
    ON po.auftrag_id = op.auftrag_id
WHERE po.werk = 'PLANT01'
ORDER BY po.start_datum DESC, op.arbeitsgang_nr;
```

**Common Query: Orders with Quality Issues**
```sql
SELECT 
    po.auftrag_id,
    po.material_nr,
    po.bezeichnung,
    COUNT(c.reklamation_id) AS complaint_count,
    SUM(CASE WHEN c.prioritaet = 'high' THEN 1 ELSE 0 END) AS high_priority_count
FROM silver_sap_production_orders po
LEFT JOIN silver_babtec_complaints c
    ON po.auftrag_id = c.auftrag_id
GROUP BY po.auftrag_id, po.material_nr, po.bezeichnung
HAVING COUNT(c.reklamation_id) > 0
ORDER BY complaint_count DESC;
```

## Gold Layer Marts

### gold_production_quality_kpi

Aggregates production orders with operation metrics.

```sql
SELECT
    po.werk,
    po.material_nr,
    po.bezeichnung,
    COUNT(DISTINCT po.auftrag_id) AS total_orders,
    SUM(po.menge_soll) AS total_quantity,
    COUNT(DISTINCT op.vorgang_id) AS total_operations,
    AVG(op.dauer_ist) AS avg_operation_duration,
    SUM(op.dauer_ist) AS total_production_time
FROM silver_sap_production_orders po
LEFT JOIN silver_sap_operations op
    ON po.auftrag_id = op.auftrag_id
GROUP BY po.werk, po.material_nr, po.bezeichnung;
```

**Columns:**
- `werk` - Plant code
- `material_nr` - Material number
- `bezeichnung` - Material description
- `total_orders` - Count of production orders
- `total_quantity` - Sum of target quantities
- `total_operations` - Count of operation steps
- `avg_operation_duration` - Average operation duration (hours)
- `total_production_time` - Total time spent (hours)

### gold_complaint_analysis

Quality complaint metrics by order and error type.

```sql
SELECT
    po.werk,
    c.fehlertyp,
    c.prioritaet,
    COUNT(c.reklamation_id) AS complaint_count,
    COUNT(DISTINCT c.auftrag_id) AS affected_orders,
    AVG(DATEDIFF(c.erledigt_datum, c.meldedatum)) AS avg_resolution_days
FROM silver_babtec_complaints c
INNER JOIN silver_sap_production_orders po
    ON c.auftrag_id = po.auftrag_id
GROUP BY po.werk, c.fehlertyp, c.prioritaet;
```

**Columns:**
- `werk` - Plant code
- `fehlertyp` - Error/defect type
- `prioritaet` - Priority level
- `complaint_count` - Total number of complaints
- `affected_orders` - Number of orders affected
- `avg_resolution_days` - Average days to resolve

### gold_operations_by_order

Detailed operations breakdown per production order.

```sql
SELECT
    po.auftrag_id,
    po.werk,
    po.material_nr,
    po.bezeichnung AS order_description,
    op.arbeitsgang_nr,
    op.bezeichnung AS operation_name,
    op.dauer_plan AS planned_hours,
    op.dauer_ist AS actual_hours,
    (op.dauer_ist - op.dauer_plan) AS variance_hours,
    op.status
FROM silver_sap_production_orders po
INNER JOIN silver_sap_operations op
    ON po.auftrag_id = op.auftrag_id;
```

**Columns:**
- `auftrag_id` - Production order ID
- `werk` - Plant code
- `material_nr` - Material number
- `order_description` - Order description
- `arbeitsgang_nr` - Operation sequence number
- `operation_name` - Operation description
- `planned_hours` - Planned duration
- `actual_hours` - Actual duration
- `variance_hours` - Difference (actual - planned)
- `status` - Operation status

## Data Types and Constraints

### Bronze Layer
- **All columns**: `VARCHAR` (raw strings from CSV)
- **Audit column**: `_ingested_at TIMESTAMP` (added by dbt)

### Silver Layer
- **Type casting applied**: strings → proper types (DATE, DECIMAL, INTEGER)
- **Nullability**: Based on business rules
- **Constraints**: None enforced at DB level (data quality via dbt tests)

### Gold Layer
- **Materialization**: `VIEW` by default (set `WXD_GOLD_MATERIALIZED=table` for tables)
- **Refresh**: On-demand via `bin/demo dbt run`

## Audit Metadata

All bronze, silver, and gold tables include:

```sql
_ingested_at TIMESTAMP
```

- **Purpose**: Track when data entered the lakehouse
- **Source**: Set by dbt macro at bronze creation
- **Preserved**: Through silver and gold layers
- **Use case**: Data lineage, debugging, incremental loads

## Sample Queries

### Find High-Value Orders with Issues

```sql
SELECT 
    po.auftrag_id,
    po.material_nr,
    po.bezeichnung,
    po.menge_soll * 1000 AS estimated_value_eur,
    COUNT(DISTINCT c.reklamation_id) AS complaint_count,
    STRING_AGG(DISTINCT c.fehlertyp, ', ') AS error_types
FROM silver_sap_production_orders po
LEFT JOIN silver_babtec_complaints c
    ON po.auftrag_id = c.auftrag_id
WHERE po.menge_soll > 100
GROUP BY po.auftrag_id, po.material_nr, po.bezeichnung, po.menge_soll
ORDER BY estimated_value_eur DESC;
```

### Calculate Production Efficiency

```sql
WITH efficiency AS (
    SELECT
        po.werk,
        op.arbeitsplatz,
        SUM(op.dauer_plan) AS total_planned_hours,
        SUM(op.dauer_ist) AS total_actual_hours,
        (SUM(op.dauer_ist) / NULLIF(SUM(op.dauer_plan), 0)) * 100 AS efficiency_pct
    FROM silver_sap_operations op
    INNER JOIN silver_sap_production_orders po
        ON op.auftrag_id = po.auftrag_id
    WHERE op.ende_datum >= CURRENT_DATE - INTERVAL '30' DAY
    GROUP BY po.werk, op.arbeitsplatz
)
SELECT
    werk,
    arbeitsplatz,
    ROUND(total_planned_hours, 2) AS planned_hrs,
    ROUND(total_actual_hours, 2) AS actual_hrs,
    ROUND(efficiency_pct, 2) AS efficiency
FROM efficiency
WHERE total_planned_hours > 0
ORDER BY efficiency_pct DESC;
```

## Next Steps

- Add dbt tests for referential integrity
- Implement slowly changing dimensions (Type 2 SCD) if needed
- Add incremental models for large fact tables
- Create semantic layer via dbt metrics
