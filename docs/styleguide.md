# Documentation Style Guide

This page showcases the enhanced styling and features of the Medallion Lakehouse documentation.

---

## Typography

### Headings Hierarchy

# Heading 1 — Main Page Title

## Heading 2 — Major Sections

### Heading 3 — Subsections

#### Heading 4 — Minor Sections

##### Heading 5 — Details

###### Heading 6 — Fine Print

### Text Formatting

Regular paragraph text with **bold emphasis**, *italic text*, ***bold italic***, and ~~strikethrough~~.

You can also use `inline code` for technical terms, commands, or file paths like `models/bronze/bronze_sap_production_orders.sql`.

---

## Code Blocks

### Bash Commands

```bash
# Start the full stack
docker compose -f docker/docker-compose.yml up -d

# Run dbt pipeline
bin/demo dbt run

# Check table counts
bin/demo dbt run-operation check_table_counts
```

### SQL Queries

```sql
-- Production quality KPI — Gold layer
SELECT
    order_id,
    material_number,
    scrap_rate_header,
    delivery_delay_days,
    _computed_at
FROM iceberg_data.dbt_lh_04_gold.gold_production_quality_kpi
WHERE order_date >= CURRENT_DATE - INTERVAL '30' DAY
ORDER BY order_date DESC;
```

### Python Code

```python
def calculate_scrap_rate(good_qty: float, scrap_qty: float) -> float:
    """Calculate scrap rate as percentage."""
    total = good_qty + scrap_qty
    if total == 0:
        return 0.0
    return (scrap_qty / total) * 100
```

### YAML Configuration

```yaml
models:
  lakehouse_demo:
    bronze:
      +materialized: table
      +schema: bronze
      +properties:
        format: "'PARQUET'"
```

---

## Tables

### Basic Table

| Layer | Schema | Tables | Purpose |
|-------|--------|--------|---------|
| Raw | `dbt_lh_01_raw` | 4 | Ingested CSV data, no transformations |
| Bronze | `dbt_lh_02_bronze` | 4 | Type-cast, add metadata columns |
| Silver | `dbt_lh_03_silver` | 4 | Cleaned, enriched, business logic applied |
| Gold | `dbt_lh_04_gold` | 3 | Aggregated KPIs, BI-ready marts |

### Detailed Data Lineage Table

| Source | Bronze Model | Silver Model | Gold Model | Transformations |
|--------|--------------|--------------|------------|-----------------|
| `raw_sap_production_orders` | `bronze_sap_production_orders` | `silver_sap_production_orders` | `gold_production_quality_kpi` | Scrap rate calculation, delivery delay |
| `raw_sap_operations` | `bronze_sap_operations` | `silver_sap_operations` | `gold_production_quality_kpi` | Operation-level scrap rate |
| `raw_babtec_complaints` | `bronze_babtec_complaints` | `silver_babtec_complaints` | `gold_complaint_analysis` | Resolution days, status enrichment |
| `raw_component_state` | `bronze_opcua_component_states` | `silver_opcua_component_states` | `gold_machine_availability` | OEE calculation, duration aggregation |

---

## Lists

### Unordered Lists

- **Data Sources**
    - SAP ERP Production Orders (5,552 rows)
    - SAP ERP Operations (66,496 rows)
    - Babtec QMS Complaints (2,329 rows)
    - OPC-UA Machine States (1,000 rows)

### Ordered Lists

1. **Setup Phase**
    1. Convert Excel to CSV
    2. Normalize delimiters
    3. Validate row counts
2. **Upload Phase**
    1. Upload to MinIO
    2. Verify S3 paths
3. **Ingestion Phase**
    1. Run cpdctl ingestion
    2. Create Iceberg raw tables
4. **Transformation Phase**
    1. Bronze: Type-cast + metadata
    2. Silver: Clean + enrich
    3. Gold: Aggregate KPIs

### Task List

- [x] Setup MinIO object storage
- [x] Ingest raw data via cpdctl
- [x] Run Bronze layer transformations
- [x] Run Silver layer transformations
- [x] Run Gold layer aggregations
- [x] Generate OpenLineage events
- [ ] Configure metadata enrichment
- [ ] Publish to Data Product Hub

---

## Admonitions (Callouts)

!!! note "Information"
    This is a note admonition. Use it for helpful information that enhances understanding.

!!! tip "Pro Tip"
    Run `bin/demo setup && bin/demo upload && bin/demo ingest --wait` to prepare all data in one go.

!!! warning "Important"
    Always use `bin/demo dbt` instead of bare `dbt` to ensure correct environment variables are loaded.

!!! danger "Critical"
    Never run `DROP SCHEMA` commands against production watsonx.data instances.

!!! success "Success"
    All 16 tables are now visible in OpenMetadata and queryable via Presto!

!!! example "Example"
    ```bash
    # Check that all raw tables exist
    bin/demo dbt run-operation check_raw_tables
    ```

!!! quote "Reference"
    "The medallion architecture provides a progressive refinement strategy for data quality."
    — Delta Lake Best Practices Guide

---

## Tabs

=== "Lightweight Stack"

    Start only Marquez and Metabase for quick iteration:

    ```bash
    docker compose -f docker/docker-compose.yml up -d \
      marquez-db marquez-api marquez-web \
      metabase-db metabase metabase-provision
    ```

=== "Full Stack"

    Start the complete stack including OpenMetadata:

    ```bash
    docker compose -f docker/docker-compose.yml up -d
    ```

=== "Minimal (No Docker)"

    If you only want to run dbt against an existing watsonx.data cluster:

    ```bash
    # Just run dbt — assumes cluster is already configured
    source .env
    bin/demo dbt run
    ```

---

## Links

- [Internal Page Link](pipeline.md)
- [Internal Section Link](#typography)
- [External Link](https://www.ibm.com/watsonx)
- [Repository Link](https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc)

---

## Blockquotes

> **Medallion Architecture Philosophy**
>
> Data flows through progressive refinement:
> Raw → Bronze (typed) → Silver (enriched) → Gold (aggregated).
> Each layer adds value and maintains full lineage.

---

## Diagrams

### Mermaid Flowchart

```mermaid
flowchart LR
    CSV[CSV Files] --> |bin/demo upload| MinIO[MinIO S3]
    MinIO --> |cpdctl| RAW[Raw Tables]
    RAW --> |dbt bronze| BRONZE[Bronze Tables]
    BRONZE --> |dbt silver| SILVER[Silver Tables]
    SILVER --> |dbt gold| GOLD[Gold Tables]
    GOLD --> |Presto SQL| METABASE[Metabase BI]
    
    BRONZE -.-> |OpenLineage| MARQUEZ[Marquez]
    SILVER -.-> |OpenLineage| MARQUEZ
    GOLD -.-> |OpenLineage| MARQUEZ
```

### Mermaid Entity Relationship

```mermaid
erDiagram
    PRODUCTION_ORDERS ||--o{ OPERATIONS : contains
    PRODUCTION_ORDERS {
        string order_id PK
        string material_number
        date order_date
        int planned_quantity
        int good_quantity
        int scrap_quantity
    }
    
    OPERATIONS {
        string operation_id PK
        string order_id FK
        string work_center
        int operation_number
        int good_quantity
        int scrap_quantity
    }
    
    COMPLAINTS {
        string complaint_id PK
        string order_id FK
        date complaint_date
        string status
        date resolution_date
    }
    
    PRODUCTION_ORDERS ||--o{ COMPLAINTS : "may have"
```

---

## Horizontal Rules

Use horizontal rules to separate major sections:

---

## Keyboard Keys

Use <kbd>Ctrl</kbd> + <kbd>C</kbd> to copy, <kbd>Ctrl</kbd> + <kbd>V</kbd> to paste.

Navigate documentation with:
- <kbd>Alt</kbd> + <kbd>←</kbd> — Previous page
- <kbd>Alt</kbd> + <kbd>→</kbd> — Next page
- <kbd>Alt</kbd> + <kbd>H</kbd> — Home page

---

## Images

![Architecture Overview](assets/marquez-dataops.png)

*Figure 1: Marquez DataOps showing complete lineage tracking*

---

## Custom Utilities

<div class="text-center">
    Centered text using utility class
</div>

<div class="mt-4 mb-4">
    Custom spacing utilities for better layout control
</div>

---

## Footnotes

Here's a statement with a footnote reference[^1].

And another with a longer footnote[^2].

[^1]: This is the first footnote content.

[^2]: 
    This footnote has multiple paragraphs.
    
    It provides extended context and references.

---

## Abbreviations

The HTML specification is maintained by the W3C.

*[HTML]: Hyper Text Markup Language
*[W3C]: World Wide Web Consortium
*[SAP]: Systems Applications and Products
*[ERP]: Enterprise Resource Planning
*[OEE]: Overall Equipment Effectiveness
*[QMS]: Quality Management System
*[KPI]: Key Performance Indicator

---

## Emoji Support

Headings are plain text. Status and emphasis come from Material admonitions and tables, not emoji.

- Manufacturing data
- BI dashboards
- Data transformation
- Quality checks
- Performance metrics
- Governance

---

## Technical Details Tables

### watsonx.data Connection Details

| Parameter | Value | Notes |
|-----------|-------|-------|
| **Host** | `cpd-cpd-instance.apps.cluster.example.com` | CPD cluster endpoint |
| **Port** | `443` | HTTPS |
| **Engine** | `WXD_PRESTO_ENGINE_ID` in `.env` | Drifts on re-provision; `bin/demo setup` re-discovers it |
| **Catalog** | `iceberg_data` | Iceberg catalog name |
| **Schema** | `dbt_lh_*` | Bronze/Silver/Gold schemas |
| **Auth** | Bearer token | From `.env` file |
| **TLS** | Required | CA cert in `certs/watsonxdata-ca.pem` |

---

## Color Indicators

Use admonitions for color-coded status indicators:

!!! success inline "Healthy"
    All 16 tables ingested

!!! warning inline "Degraded"  
    Lineage incomplete

!!! danger inline "Failed"
    Ingestion error

---

This comprehensive style guide demonstrates all the enhanced typography, layout, and interactive features available in the documentation.
