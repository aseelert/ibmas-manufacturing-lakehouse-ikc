# seeds/ — Source CSV Files

These CSV files are the **raw source data** for the Manufacturing Lakehouse demo.

## ⚠️ These are NOT loaded via `dbt seed`

`dbt seed` is disabled for this project (no `seeds:` block in `dbt_project.yml`).
The Presto engine on CPD has a 4 GB memory limit that OOMKills the coordinator
when loading large CSV files via INSERT...VALUES statements.

## ✅ How to load them

Use **cpdctl native ingestion** — the IBM-supported path that writes directly to
Iceberg PARQUET files via Spark, with no Presto memory pressure:

```bash
# 1. Upload CSVs to MinIO object storage (one-time)
bin/demo upload

# 2. Submit all 4 ingestion jobs and wait for completion
bin/demo ingest --wait

# 3. Then run dbt
bin/demo dbt run --threads 1
```

The ingestion script is at [`scripts/ingest/cpdctl_ingest.py`](../../scripts/ingest/cpdctl_ingest.py).

## Files

| File | Rows | Description |
|------|------|-------------|
| `raw_sap_production_orders.csv` | 5,552 | SAP production orders |
| `raw_sap_operations.csv` | 66,496 | SAP operation steps per order |
| `raw_babtec_complaints.csv` | 2,329 | Babtec quality complaints |
| `raw_component_state.csv` | 1,000 | OPC-UA machine state telemetry |

## Data notes

- `raw_component_state.csv`: first column renamed from `Unnamed: 0` → `row_id` (pandas artefact, dropped in bronze)
- `raw_sap_operations.csv`: `Disponent`, `FertigungsSteuerer` stored as `NNN.0` floats → `double` in cpdctl schema
- `raw_babtec_complaints.csv`: `ART_NR` stored as `NNNNNN.0` → `double` in cpdctl schema
- `raw_sap_production_orders.csv`: `Abschlussdatum` is 100% null in source data
