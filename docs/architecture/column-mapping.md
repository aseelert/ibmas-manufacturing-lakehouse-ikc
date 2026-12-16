# Column Mapping Across the Medallion

Every column, layer by layer, for one entity — SAP production orders — plus the
metadata columns that make a row traceable back to the file it arrived in.

The other three entities (operations, complaints, component states) follow the
same rules; this page uses one chain end to end so the pattern is visible rather
than described.

## The shape of the change

```mermaid
flowchart LR
    R["<b>Raw</b><br/>23 columns<br/>German names<br/>dates as varchar"]
    B["<b>Bronze</b><br/>21 columns<br/>German names kept<br/>+3 audit columns"]
    S["<b>Silver</b><br/>27 columns<br/>English names<br/>typed + 5 derived"]
    G["<b>Gold</b><br/>19 columns<br/>aggregated<br/>1 row per plant/month/type"]

    R -->|"drop 2 unused<br/>add audit trail"| B
    B -->|"translate, cast,<br/>derive"| S
    S -->|"GROUP BY<br/>plant, month, type"| G
```

Row counts move `5552 → 5552 → 5552 → 240`. Bronze and Silver are row-preserving
by design; only Gold aggregates.

## Raw to Bronze

Bronze keeps the German column names and the varchar dates **on purpose**. Its
job is to land the extract unaltered and stamp it, not to interpret it — so a
Bronze row can always be compared against the source file byte for byte.

| Raw column | Type | Bronze column | Type | Note |
|---|---|---|---|---|
| `autoincid` | bigint | `autoincid` | bigint | source surrogate key |
| `werk` | integer | `werk` | integer | plant |
| `auftragsnummer` | varchar | `auftragsnummer` | varchar | order number |
| `erfassungsdatum` | varchar | `erfassungsdatum` | varchar | still text |
| `geplanterstarttermin` | varchar | `geplanterstarttermin` | varchar | still text |
| `geplanterendtermin` | varchar | `geplanterendtermin` | varchar | still text |
| `ersterueckmeldung` | varchar | `ersterueckmeldung` | varchar | still text |
| `letzterueckmeldung` | varchar | `letzterueckmeldung` | varchar | still text |
| `technischesabschlussdatum` | varchar | `technischesabschlussdatum` | varchar | still text |
| `auftragsmenge` | integer | `auftragsmenge` | integer | order quantity |
| `wareneingangsmenge` | integer | `wareneingangsmenge` | integer | goods receipt |
| `eingeplanterausschuss` | integer | `eingeplanterausschuss` | integer | planned scrap |
| `ungeplanterausschuss` | integer | `ungeplanterausschuss` | integer | unplanned scrap |
| `basismengeneinheit` | varchar | `basismengeneinheit` | varchar | unit of measure |
| `auftragsart` | varchar | `auftragsart` | varchar | order type |
| `disponent` | double | `disponent` | double | planner |
| `fertigungssteuerer` | double | `fertigungssteuerer` | double | production controller |
| `prueflos` | bigint | `prueflos` | bigint | inspection lot |
| `auftragsfreigabe` | varchar | *(dropped)* | | never populated |
| `bedarfkomponente` | varchar | *(dropped)* | | never populated |
| `lieferdatum` | varchar | *(dropped)* | | superseded by feedback dates |
| `abschlussdatum` | varchar | *(dropped)* | | duplicate of technical completion |
| `tagesdatum` | varchar | *(dropped)* | | extract run date, not order data |
| | | **`_ingested_at`** | timestamp(tz) | **added** |
| | | **`_source_file`** | varchar | **added** |
| | | **`_ingest_batch_id`** | varchar | **added** |

## Bronze to Silver

Silver is where the extract becomes analysable: names translated, dates cast,
and five measures derived so that every consumer computes them the same way.

| Bronze column | Silver column | Type change | What happened |
|---|---|---|---|
| `autoincid` | `order_row_id` | — | renamed only |
| `werk` | `plant_id` | — | renamed only |
| `auftragsnummer` | `order_number` | — | renamed + `trim()` |
| `erfassungsdatum` | `order_registration_date` | varchar → **date** | `try_cast` |
| `geplanterstarttermin` | `planned_start_date` | varchar → **date** | `try_cast` |
| `geplanterendtermin` | `planned_end_date` | varchar → **date** | `try_cast` |
| `ersterueckmeldung` | `first_feedback_date` | varchar → **date** | `try_cast` |
| `letzterueckmeldung` | `last_feedback_date` | varchar → **date** | `try_cast` |
| `technischesabschlussdatum` | `technical_completion_date` | varchar → **date** | `try_cast` |
| `auftragsmenge` | `order_quantity` | — | renamed only |
| `wareneingangsmenge` | `goods_receipt_quantity` | — | renamed only |
| `eingeplanterausschuss` | `planned_scrap_qty` | — | renamed only |
| `ungeplanterausschuss` | `unplanned_scrap_qty` | — | renamed only |
| `basismengeneinheit` | `unit_of_measure` | — | renamed + `trim()` |
| `auftragsart` | `order_type` | — | renamed only |
| `disponent` | `planner_id` | double → **integer** | cast |
| `fertigungssteuerer` | `production_controller_id` | double → **integer** | cast |
| `prueflos` | `inspection_lot` | — | renamed only |

### Derived in Silver

These five do not exist upstream. They are computed once here so a dashboard,
a governance rule and an ad-hoc query all agree on the definition:

| Silver column | Type | Definition |
|---|---|---|
| `order_duration_planned_days` | bigint | `date_diff('day', planned_start_date, planned_end_date)` |
| `delivery_delay_days` | bigint | `date_diff('day', planned_end_date, last_feedback_date)` — positive means late |
| `scrap_rate_planned` | double | `planned_scrap_qty / order_quantity`, null when quantity is 0 |
| `scrap_rate_unplanned` | double | `unplanned_scrap_qty / order_quantity`, null when quantity is 0 |
| `order_completion_pct` | double | `goods_receipt_quantity / order_quantity`, null when quantity is 0 |

!!! note "`try_cast`, not `cast`"
    Every date conversion uses `try_cast`. The SAP extract contains malformed
    date strings; a plain `cast` would abort the whole model on the first one,
    so a single bad row would take out the layer. `try_cast` yields `null`
    instead, the row survives with its other fields intact, and the null shows
    up in the Pipeline Health board's column-coverage card rather than as a
    failed build.

!!! note "Why the zero-quantity guard matters"
    Cancelled orders carry `order_quantity = 0`. Dividing by that yields
    infinity, which then poisons any average built on it. The Silver models
    return `null` instead, so an aggregate skips the row rather than reporting a
    nonsense rate.

## Silver to Gold

Gold groups by `plant_id`, `reporting_month` and `order_type` — 5,552 order rows
become 240 KPI rows. Every measure is an aggregate; no order-level column
survives.

| Gold column | Type | Built from |
|---|---|---|
| `plant_id` | integer | group key |
| `reporting_month` | **date** | `date_trunc('month', order_registration_date)` — group key |
| `order_type` | varchar | group key |
| `total_orders` | bigint | `count(*)` |
| `orders_with_quantity` | bigint | count where `order_quantity > 0` — the denominator guard |
| `total_order_qty` | bigint | `sum(order_quantity)` |
| `total_goods_receipt_qty` | bigint | `sum(goods_receipt_quantity)` |
| `total_planned_scrap_qty` | bigint | `sum(planned_scrap_qty)` |
| `total_unplanned_scrap_qty` | bigint | `sum(unplanned_scrap_qty)` |
| `avg_planned_scrap_rate` | double | `avg(scrap_rate_planned)` |
| `avg_unplanned_scrap_rate` | double | `avg(scrap_rate_unplanned)` |
| `avg_order_completion_pct` | double | `avg(order_completion_pct)` |
| `on_time_orders` | bigint | count where `delivery_delay_days <= 0` |
| `late_orders` | bigint | count where `delivery_delay_days > 0` |
| `orders_with_delay_data` | bigint | count where `delivery_delay_days is not null` |
| `avg_planned_lead_time_days` | double | `avg(order_duration_planned_days)` |
| `avg_delivery_delay_days` | double | `avg(delivery_delay_days)` |
| `on_time_delivery_pct` | double | `on_time_orders / orders_with_delay_data` |

!!! warning "`orders_with_delay_data`, not `total_orders`"
    On-time delivery divides by the orders that actually have delay data, not by
    every order. An order with no feedback date has unknown lateness; counting it
    as on-time would inflate the KPI exactly when reporting is worst.

## The metadata columns

Five audit columns carry the answer to "where did this row come from, and when?"
They are the reason a wrong number can be traced to a file rather than argued
about.

```mermaid
flowchart LR
    subgraph BR["Bronze"]
        M1["_ingested_at<br/>_source_file<br/>_ingest_batch_id"]
    end
    subgraph SI["Silver"]
        M2["_ingested_at<br/>_source_file<br/>_ingest_batch_id<br/><b>_transformed_at</b>"]
    end
    subgraph GO["Gold"]
        M3["<b>_computed_at</b>"]
    end
    M1 -->|"passed through<br/>unchanged"| M2
    M2 -->|"row lineage ends<br/>at aggregation"| M3
```

| Column | Added at | Type | Meaning |
|---|---|---|---|
| `_ingested_at` | Bronze | timestamp(tz) | When this row landed. Never modified afterwards. |
| `_source_file` | Bronze | varchar | Which file delivered it. |
| `_ingest_batch_id` | Bronze | varchar | Which load run it belongs to. |
| `_transformed_at` | Silver | timestamp(tz) | When cleansing last ran. |
| `_computed_at` | Gold | timestamp(tz) | When the aggregate was last rebuilt. |

### Why Bronze metadata survives into Silver

Silver passes all three Bronze columns through unchanged rather than replacing
them with `_transformed_at`. That is what makes a Silver row still answerable:

- *"Which delivery introduced this bad value?"* → `_ingest_batch_id`
- *"Did today's hourly deltas all arrive?"* → group by `_ingest_batch_id`
- *"Is this row from the file we just fixed?"* → `_source_file`

### Why Gold drops them

One Gold row summarises many Silver rows, so `_ingest_batch_id` has no single
answer — "which batch?" is not a question an aggregate can answer. Propagating
it would mean either picking one arbitrarily or exploding the grain. Gold
therefore carries only `_computed_at`, and batch-level debugging is done one
layer down.

```sql
-- Which batch loaded the rows behind a suspicious Gold figure?
SELECT _ingest_batch_id, _source_file,
       count(*) AS orders, min(_ingested_at) AS first_seen
FROM iceberg_data.dbt_lh_03_silver.silver_sap_production_orders
WHERE plant_id = 1000
  AND date_trunc('month', order_registration_date) = DATE '2026-04-01'
GROUP BY _ingest_batch_id, _source_file
ORDER BY first_seen;
```

## Checking the mapping yourself

The tables above were generated from the live catalog, not written by hand:

```bash
bin/demo dbt run          # rebuild every layer
bin/demo dbt docs generate # refresh catalog.json from the live tables
```

`DESCRIBE` against any layer returns exactly the columns listed here:

```sql
DESCRIBE iceberg_data.dbt_lh_03_silver.silver_sap_production_orders;
```
