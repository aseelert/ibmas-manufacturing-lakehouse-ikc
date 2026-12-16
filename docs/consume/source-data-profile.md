# Source Data Profile

Step 1 of 9: The data. Every demo starts with data, and this one starts with a factory. Four exports from three systems (SAP production orders and operations, Babtec quality complaints, OPC-UA machine states) are the raw material, and they are not clean: dates are text, names are German, and some rows break simple rules. This page shows what is in the files and which defects the rest of the demo has to handle, so you know what "good" looks like later. You need nothing installed to read it; the next step brings the files into the lakehouse.

Every number on this page was computed directly from `01-dbt/seeds/*.csv` with no sampling.

<div class="dashboard-embed">
  <iframe style="width:100%;height:640px;border:1px solid var(--md-default-fg-color--lightest);border-radius:8px" src="../../assets/dashboards/source-data-profile.html"
          title="Medallion Shop-Floor Data Map — interactive source data profile"
          loading="lazy"></iframe>
</div>

[Open the profile full screen](../assets/dashboards/source-data-profile.html){ .md-button .md-button--primary target=_blank }

---

## The join model

Three of the four sources form one clean star. `AuftragsNummer` is the production-order key.

| Relationship | Left | Right | Match | Cardinality |
|---|---:|---:|---|---|
| `production_orders` → `operations` | 5,552 | 66,496 | **100%**, zero orphans | 1 : 1–67 |
| `production_orders` → `complaints` (`FAUF`) | 5,552 | 2,329 | **100% FK** | 1 : 0–8 |
| `operations` → `complaints` | 66,496 | 2,329 | indirect, via order | — |
| anything → `component_state` | — | 1,000 | **no key exists** | none |

1,403 orders (25.3%) carry at least one complaint. 885 carry exactly one; 15 carry six or more.

!!! warning "Two key traps"
    `autoIncID` is **not** unique in the order header — 2,055 of 5,552 rows repeat a value, so it
    cannot serve as the primary key. `AuftragsNummer` is the real key.

    `REK_VORGANG_NR` also repeats: 670 complaint numbers span 2,329 rows, because a complaint
    carries multiple position lines.

```mermaid
erDiagram
    PRODUCTION_ORDERS ||--|{ OPERATIONS : "AuftragsNummer · 100%"
    PRODUCTION_ORDERS ||--o{ COMPLAINTS : "FAUF · 100% FK"
    COMPONENT_STATE {
        string component_type_name "975 values, no FK"
    }
    PRODUCTION_ORDERS {
        string AuftragsNummer PK
        string Werk "6 plants"
        string AuftragsArt "5 types"
    }
    OPERATIONS {
        string AuftragsNummer FK
        string Arbeitsplatz "812 work centres"
    }
    COMPLAINTS {
        string FAUF FK
        string FH_BEZ "70 failure modes"
    }
```

## Grain and keys

| Table | Grain | Unique key | Rows |
|---|---|---|---:|
| `raw_sap_production_orders` | one order | `AuftragsNummer` | 5,552 |
| `raw_sap_operations` | order × operation step | `autoIncID` | 66,496 |
| `raw_babtec_complaints` | one complaint position line | `autoIncID` | 2,329 |
| `raw_opcua_component_states` | component × interval | `row_id` | 1,000 |

## What the data says

**Failure modes are a textbook Pareto.** `Funktion` (38.2%) and `Prüfdurchführung` (22.7%) together
account for **60.9%** of all 2,329 complaints. The top three reach 65.1% and the top ten 79.8%,
leaving a 60-mode tail sharing the last fifth.

**Site is a volume dimension, not a failure signature.** Querfurt carries 73.8% of complaints, but
the failure-mode mix is near-identical across all four sites.

**Plant volume is heavily skewed.** Werk 4000 runs 41% of the order book (2,289 orders) and carries
47% of complaints. Werk 1000 has the highest complaint rate (32.3%) on modest volume; Werk 5000 is
the cleanest profile — 20.0% complaints, 97.2% median yield, 7.1% scrap.

**Planned scrap is a buffer, not a forecast.** 86.7% of orders carry planned scrap but only 20.0%
record unplanned scrap. In units the imbalance is 345,320 planned against 4,718 unplanned — a 73:1 ratio.

**Machine time is mostly unclassified.** Of 354.8 logged hours: 29.9% productive, 23.9% downtime,
**46.2% neither**. Availability KPIs are meaningless until `RESET`, `IDLE`, `MANUAL` and `WAITING`
are deliberately bucketed.

## Signal test

Whether the joined columns actually move together, tested across all 5,552 orders with their
rolled-up operations and complaints:

| Relationship | Pearson r | Reading |
|---|---:|---|
| planned scrap → unplanned scrap | 0.233 | weak |
| operation count → complaint count | 0.150 | weak |
| late operations → complaint count | 0.097 | none |
| lead days → complaint count | 0.040 | none |
| order quantity → complaint count | 0.022 | none |
| scrap rate → complaint count | 0.014 | noise |

Orders with a complaint are bigger (82 vs 59 units) and longer (12 vs 8 operations) — that is
exposure, not causation: more steps means more chances to raise a ticket. Scrap rate is
**identical** between the two groups (12.5% vs 13.1%).

!!! danger "These seeds are synthetic — structure is trustworthy, values are not"
    Free-text fields contain random German sentences, the 975 component names are faker company
    names (`Adams LLC`, `Aguirre-Villa`), and order numbers are `sdv-id-` placeholders.

    Build and validate the pipeline, the joins and the dashboard layouts against this data. Do not
    present any correlation, trend or root-cause finding from it as a business insight. Volume,
    cardinality and distribution shapes are realistic enough to size questions; the relationships
    between columns are not.

## Data quality — fix before building on it

| Issue | Scale | Severity | Action |
|---|---|---|---|
| Yield above 100% | 35.2% of orders | **blocking** | `WarenEingangsMenge` exceeds `AuftragsMenge`. Null the ratio rather than showing it. |
| Order quantity is zero | 1,107 orders | **blocking** | Every rate metric is undefined. Exclude from yield and scrap-rate measures. |
| Negative resolution time | 323 complaints (26.1%) | **blocking** | `REK_BEENDET_AM` precedes `REK_ANGELEGT_AM`. Null the duration, do not clamp to zero. |
| `autoIncID` repeats in orders | 2,055 of 5,552 | **blocking** | Never use as a key. |
| Component states unjoinable | 1,000 rows | **blocking** | No FK to order, work centre or article. Keep as a standalone view. |
| `AusschussmengeZumVorgang` constant | always `0` | watch | Zero variance across 66,496 rows — drop the column. |
| Operation actuals missing | 61% null | watch | Cycle time and lateness computable for only 39% of operations. |
| Lead time is bimodal | 44.5% over 365 days | watch | Median 0 days, p95 902 days, one planned end in Feb 2029. |
| Complaint close date missing | 46.9% null | watch | Expected — 45.9% of complaints are genuinely open. |
| Order start precedes registration | 8.3% of orders | watch | Backdated or retrospectively entered orders. |

## Model changes this implies

- Add a **guarded yield** to `silver_sap_production_orders`: null when `AuftragsMenge = 0` and null when
  the ratio exceeds 1 — that removes 35.2% bad values and 1,107 divide-by-zeros in one expression.
- Null `resolution_days` when negative in `silver_babtec_complaints`; 323 rows currently drag the median down.
- Drop `AusschussmengeZumVorgang` from `bronze_sap_operations` — it is constant.
- Add an **operating-state mapping seed** so `AUTOMATIC`/`AUTO`, the three `RESET*` variants and the
  German codes (`EINRICHTEN`, `GRUNDSTELLUNG`, `STOERUNG`) collapse to one vocabulary before
  `gold_machine_availability` computes availability.
- Materialise the order-grain rollup as a **table, not a view** — it is the base for most questions
  and re-joins 66k operation rows on every query.

## What this data supports

| Verdict | Scope |
|---|---|
| **Ready now** | Complaint analytics end to end — Pareto, lifecycle, site and department breakdowns, complaint-to-order attribution. |
| **Ready after cleanup** | Plant and order-type comparison, scrap accounting, operation lateness. |
| **Not ready** | OEE and machine availability (one interval per component, no time series) and anything predictive. |

## Regenerating this profile

```bash
# Recompute every figure on this page from the dbt seeds
.venv/bin/python scripts/analysis/profile_seeds.py
```

The script writes `scripts/analysis/seed_profile.json` and then refreshes the embedded copy of that
data inside `docs/assets/dashboards/source-data-profile.html`, which MkDocs serves as a static
asset. The prose figures on this page are not generated — check them against the rebuilt page after
a seed change.

Product documentation: [dbt](https://docs.getdbt.com/).

---

Next: [Bring it in](../architecture/data-flow.md)
