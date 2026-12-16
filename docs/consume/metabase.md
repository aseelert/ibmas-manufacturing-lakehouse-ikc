# Metabase Dashboards

Step 8 of 9: Report on it. A lakehouse earns its keep when someone looks at the result. This step opens five ready-made dashboards in [Metabase](https://www.metabase.com/docs/latest/): scrap rates, on-time delivery, complaints and machine availability, all drawn from the gold tables you built. You will see what each board shows and how it is created from code, so it is the same on every machine. You need the local services from the [Quick start](../quickstart.md); the last step shows how to ask your own questions.

The settings used on this page live in `.env`; the complete file is in the [Full .env example](../configure.md#full-env-example).

## Overview

Metabase connects to [watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata) Presto and provides self-service analytics on the Gold marts. Dashboards are professional, human-readable visualizations without technical jargon.

**Access**: [localhost:3003](http://localhost:3003)  
**Credentials**: `admin@admin.com` and the password `bin/demo docker up` wrote to `.env` as `MB_SETUP_PASSWORD` (a Metabase created earlier keeps its own password)

## Available Dashboards

Five dashboards are provisioned automatically by `docker/metabase/provision.py`. The catalogue in
that file is the source of truth — see [Provisioning](#provisioning) below.

Every card was rebuilt from the [source data profile](source-data-profile.md), which established
which columns actually carry signal. Cards the data cannot support were removed rather than
reworded, and the known defects are guarded in the card SQL.

### Every board explains itself

![Metabase Production dashboard: scrap rate trend, on-time delivery, order volume by plant, order type donut with 5,552 orders](../assets/metabase-production-dashboard.png)

On the real boards, an explanatory panel sits above the charts (the screenshot shows the charts only).

Each dashboard opens with a full-width markdown panel that states what the board shows, how to
read it, and where it is not to be trusted. A chart title says *what* is plotted; the panel says
what the result **means** and what would make it misleading — the guarded yield calculation on
Production, the single-sample coverage limit on Machine States, the scheduled-vs-actual date
defect on Pipeline Health.

The panels are part of the provisioning catalogue (`"panel"` on each entry in `DASHBOARDS`), so a
fresh `provision.py` run reproduces them exactly. Editing the text in the Metabase UI works, but
the next provisioning run restores the catalogue version — change it in `provision.py` to make it
stick.

### Medallion — Complaint and Quality Analysis

The strongest data in the lakehouse: every complaint resolves to the production order that caused
it, with 100% referential integrity.

| Card | Shows |
|---|---|
| Failure Mode Pareto | Complaint count per failure mode — two modes cover 60.9% of all complaints |
| How Concentrated Are the Failure Modes | Cumulative share held by the top N modes |
| Open versus Closed Complaints by Month | Monthly intake split by lifecycle state |
| Time to Close a Complaint | Resolution bands, with invalid durations shown separately |
| Failure Mode by Site | Pivot of the top six modes across the four sites |
| Complaint Rate per Plant | Share of each plant's orders that attracted a complaint |
| Complaint Rate per Order Type | Same rate by SAP order type |
| Open Backlog by Originating Department | Open share and average close time per department |
| Most Complained-About Articles | Article ranking with orders affected |

### Medallion — Production and Plants

| Card | Shows |
|---|---|
| Order Volume by Plant and Month | Registered orders, stacked by plant |
| Guarded Yield by Plant | Median goods receipt over order quantity, defect-guarded |
| Planned versus Unplanned Scrap Quantities | The 73:1 imbalance between the two |
| Share of Orders Recording Unplanned Scrap | How often unplanned scrap actually occurs |
| On-Time Delivery by Plant and Month | With the measurable-order count alongside |
| Work Centres Ranked by Scrap per Operation | The most actionable operational dimension |
| Operation Lateness by Month | On-time versus late, over the confirmed subset |

### Medallion — Machine States

Deliberately **not** an OEE board. The OPC-UA feed carries roughly one interval per component, so
a per-component availability ranking would report a single sample dressed up as a KPI.

| Card | Shows |
|---|---|
| Where the Logged Time Goes | Productive / downtime / other split of logged minutes |
| Most Frequent Operating States | State codes by interval count and time held |
| Operating State Vocabulary Needs a Mapping | The synonym and two-language collisions |
| Interval Duration Distribution | Where the downtime tail actually sits |
| Why There Is No Availability Ranking Here | Intervals-per-component coverage check |

### Medallion — Pipeline Health and Data Quality

Whether the numbers on the other boards can be trusted.

| Card | Shows |
|---|---|
| Data Quality Register | Live count of every defect the profile identified |
| Join Integrity across the Medallion | Orphan rows on both foreign keys |
| Row Counts across Bronze, Silver and Gold | Row count at every layer |
| Freshness at Every Layer | Last ingest, transform and computation timestamp |
| Column Coverage on the Operational Fields | Populated share of the analysis-critical columns |
| Ingest Batch History | Rows landed per batch and source file |

### Medallion — Medallion Story: Bronze to Gold

The teaching centrepiece: a 3×3 grid, one column per dataset and one row per layer. Read bottom to
top to watch a raw varchar extract become a typed, cleansed record and then a finished mart.

|  | Production | Complaints | Machine states |
|---|---|---|---|
| **Gold** | Aggregated and partitioned KPIs | Enriched with order context | Rolled up per day |
| **Silver** | Typed and enriched | Typed with lifecycle flags | Typed with durations |
| **Bronze** | Raw SAP extract | Raw Babtec extract | Raw OPC-UA extract |

The four domain boards are Gold-only by design, so the layer story lives here and nowhere else.

## Provisioning

`docker/metabase/provision.py` is **declarative**, not create-only. On every run:

- a card in the catalogue but missing in Metabase is **created**
- a card whose SQL, display type, description or visualization settings drifted is **updated in
  place**, keeping its id so dashboard placement and bookmarks survive
- a card the catalogue no longer lists is **archived**, provided its name matches
  `MANAGED_CARD_PREFIXES` — cards authored by hand in the UI are never touched
- dashboards are laid out from scratch, so reordering or resizing takes effect immediately

Metabase's bundled sample content (the *E-commerce Insights* dashboard and the SQLite *Sample
Database*) is removed so a workshop visitor sees only Medallion material. Set
`MB_KEEP_SAMPLE_CONTENT=true` to keep it.

```bash
# Re-run provisioning after editing the catalogue
docker compose --env-file .env -f docker/docker-compose.yml up metabase-provision
```

The `metabase-provision` service mounts `docker/metabase/provision.py` read-only and exits when it
finishes, so re-running it is safe at any time.

## Creating Questions

### From Gold Tables

1. Click **New → Question**
2. Select **watsonx.data (Presto)** database
3. Choose a Gold table:
   - `iceberg_data.dbt_lh_04_gold.gold_production_quality_kpi`
   - `iceberg_data.dbt_lh_04_gold.gold_complaint_analysis`
   - `iceberg_data.dbt_lh_04_gold.gold_machine_availability`
4. Use the visual query builder or switch to SQL

### Example SQL

```sql
-- Monthly unplanned scrap rate by plant
SELECT
    CAST(reporting_month AS VARCHAR)          AS reporting_month,
    CAST(plant_id AS VARCHAR)                 AS plant,
    SUM(total_orders)                         AS orders,
    ROUND(100 * AVG(avg_unplanned_scrap_rate), 2) AS unplanned_scrap_pct
FROM iceberg_data.dbt_lh_04_gold.gold_production_quality_kpi
GROUP BY reporting_month, plant_id
ORDER BY reporting_month DESC, plant
```

!!! warning "Guard the yield before charting it"
    `order_completion_pct` exceeds 1.0 for 35.2% of orders and divides by zero for 1,107 more.
    Any yield card needs the guard the provisioned charts use:

    ```sql
    CASE
        WHEN order_quantity > 0
         AND goods_receipt_quantity <= order_quantity
        THEN CAST(goods_receipt_quantity AS DOUBLE) / order_quantity
    END
    ```

!!! danger "One view per query"
    This watsonx.data Presto deployment fails any query that resolves **two Presto views**:

    ```text
    Multiple entries with same key: AccessControlInfo{...}
    ```

    A view plus any number of base tables is fine, and a view on its own is fine — two views
    together are not. Reading the **same table twice** in one query (a self-join, or
    `IN (SELECT ... FROM the_same_table)`) trips the identical defect; rank or filter off a CTE
    instead.

    | Gold mart | Materialisation | Safe to combine? |
    |---|---|---|
    | `gold_production_quality_kpi` | base table | yes, with anything |
    | `gold_complaint_analysis` | view | not with `gold_machine_availability` |
    | `gold_machine_availability` | view | not with `gold_complaint_analysis` |

## Best Practices

### Professional Titles

| Avoid | Use Instead |
|-------|-------------|
| "Scrap Rate KPI" | "Production Quality: Defect Rate" |
| "OTD Chart" | "On-Time Delivery Performance" |
| "Gold Table Query" | "Daily Production Summary" |

### Descriptions

Every question should have a description explaining:
- What the metric measures
- Why it matters to the business
- How to interpret the visualization

### No Technical Icons

- Avoid AI/robot icons
- Use professional chart types
- Keep visualizations business-focused

## Troubleshooting

### Connection Failed

```bash
# Refresh credentials
bin/demo rotate

# Or repair manually
bin/demo metabase-repair
```

### Tables Not Visible

1. Check schema filter in database settings
2. Verify tables exist: `bin/demo dbt run`
3. Sync database metadata in Metabase

### SSL Errors

JKS truststore may be stale:

```bash
# Restart Metabase to rebuild JKS
docker restart lakehouse-metabase
```

## Access Control

Default admin account has full access. For production:

1. Create additional users
2. Set up groups and permissions
3. Restrict access to sensitive tables

## Next Steps

- [SQL Queries Reference](queries.md) — Query examples for all tables
- [Gold Layer Documentation](../transform/models.md#gold-layer) — Table schemas

Product documentation: [dbt](https://docs.getdbt.com/).

---

Back: [See the lineage](../lineage/openlineage.md) · Next: [Ask your own questions](queries.md)
