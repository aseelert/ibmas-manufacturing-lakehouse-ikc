# Data Model and Entity Relationships

Step 4 of 9: The tables you get. After the transformation you have eleven tables in three layers, and this page is the map. It shows which raw table feeds which bronze, silver and gold table, how the tables relate, and which hidden audit columns tell you when and from which file a row arrived. Use it whenever you wonder where a number comes from. It follows [Transform it](../transform/dbt.md); the next step adds meaning to the columns.

## The tables at a glance

The demo builds eleven tables on top of four raw tables, in the schemas `dbt_lh_01_raw`, `dbt_lh_02_bronze`, `dbt_lh_03_silver` and `dbt_lh_04_gold` of the `iceberg_data` catalog. The picture shows which table feeds which; click a box to open the page that explains it.

--8<-- "docs/snippets/model-lineage.html"

Two things are worth noticing. The machine states stand alone: they are not linked to an order, so their gold table is separate. And `silver_sap_operations` feeds no gold table; it is there for your own queries and for the [reporting SQL](../consume/reporting-sql-dbt.md).

## What each layer holds

Each row below is one table. Row counts are those of the demo data.

| Source | Raw table | Bronze | Silver | Gold |
|---|---|---|---|---|
| SAP production orders (5,552 rows) | `raw_sap_production_orders` | `bronze_sap_production_orders` | `silver_sap_production_orders` | `gold_production_quality_kpi`, `gold_complaint_analysis` |
| SAP operations (66,496 rows) | `raw_sap_operations` | `bronze_sap_operations` | `silver_sap_operations` | none |
| Babtec complaints (2,329 rows) | `raw_babtec_complaints` | `bronze_babtec_complaints` | `silver_babtec_complaints` | `gold_complaint_analysis` |
| OPC-UA machine states (1,000 rows) | `raw_opcua_component_states` | `bronze_opcua_component_states` | `silver_opcua_component_states` | `gold_machine_availability` |

* **Bronze** copies the raw table as it is: no type casting, no business logic, German column names kept, three audit columns added.
* **Silver** renames the columns to English snake case, casts the types and derives columns such as scrap rates, delivery delays and the state category.
* **Gold** aggregates or joins silver into the marts the dashboards read.

## How the silver tables relate

The silver tables share one business key, the order number. The diagram shows the keys that exist in the tables; the database enforces none of them, data quality is checked by [dbt](https://docs.getdbt.com/) tests.

```mermaid
erDiagram
    SILVER_SAP_PRODUCTION_ORDERS ||--o{ SILVER_SAP_OPERATIONS : "order_number"
    SILVER_SAP_PRODUCTION_ORDERS ||--o{ SILVER_BABTEC_COMPLAINTS : "order_number"
    SILVER_SAP_PRODUCTION_ORDERS {
        string order_number
        int plant_id
        date order_registration_date
    }
    SILVER_SAP_OPERATIONS {
        string order_number
        string operation_number
        string work_center
    }
    SILVER_BABTEC_COMPLAINTS {
        string complaint_number
        string order_number
        string complaint_status
    }
    SILVER_OPCUA_COMPONENT_STATES {
        string component_name
        timestamp state_start_ts
        string state_category
    }
```

`order_number` is the natural key of an order (the SAP `AuftragsNummer`). `order_row_id` is only a surrogate row id from the export and is not unique per order. The full column lists with descriptions are in the `schema.yml` files under `01-dbt/models/`, and on [column mapping](column-mapping.md).

## Gold marts

The three gold models answer the three questions of the dashboards. Two are views and one is a table: each model sets its own `materialized`, and that wins over the `WXD_GOLD_MATERIALIZED` default.

| Gold model | Grain | Built as | Reads |
|---|---|---|---|
| `gold_production_quality_kpi` | one row per plant, month and order type | table | `silver_sap_production_orders` |
| `gold_complaint_analysis` | one row per complaint, with its order | view | `silver_babtec_complaints`, `silver_sap_production_orders` |
| `gold_machine_availability` | one row per component and day | view | `silver_opcua_component_states` |

The head of the KPI table model shows how a gold model is configured (full file: `01-dbt/models/gold/gold_production_quality_kpi.sql`).

```sql title="01-dbt/models/gold/gold_production_quality_kpi.sql (lines 1 to 40)"
--8<-- "01-dbt/models/gold/gold_production_quality_kpi.sql:1:40"
```

!!! note "One view per query"
    This [Presto](https://www.ibm.com/docs/en/watsonx/watsonxdata) engine fails a query that resolves two views, and a query that reads the same table twice. A view together with base tables is fine. When you write your own query over gold, join a view only with tables.

## Audit columns

Every layer carries columns that say when and from where a row came. This is a short overview; the reasons and the exceptions are on [metadata columns](../medallion-metadata-columns.md).

| Layer | Audit columns |
|---|---|
| Bronze | `_ingested_at`, `_source_file`, `_ingest_batch_id` |
| Silver | the three bronze columns, passed through, plus `_transformed_at` |
| Gold | `_computed_at` on the aggregated tables; row-level lineage ends at the aggregation |

---

Back: [Transform it](../transform/dbt.md) · Next: [Govern it](../governance/ikc.md)
