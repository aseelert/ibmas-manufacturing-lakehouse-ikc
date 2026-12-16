# Ingestion Scripts

Loading raw CSVs into watsonx.data Iceberg tables via the cpdctl native
ingestion service.

## Scripts

| Script | Purpose | Usage |
|--------|---------|-------|
| `cpdctl_ingest.py` | Submit ingestion jobs for the four demo tables (skips tables that already match) | `bin/demo ingest [options]` |

## Quick Start

```bash
# Upload CSVs to MinIO first (one-time)
bin/demo upload

# Submit all four ingestion jobs and wait for completion
bin/demo ingest --wait

# Check status of a previous batch
bin/demo ingest --status --batch <batch-id>

# Ingest a single table only
bin/demo ingest --table raw_sap_operations --wait
```

## Why cpdctl Instead of dbt seed

dbt seed sends CSV data as parameterized Presto INSERT...VALUES statements
against the 4 GB Presto coordinator on CPD, which OOMKills for anything over
~5,000 rows at the adapter's default batch size. The cpdctl native ingestion
path:

1. Reads CSVs directly from MinIO object storage (no Presto memory pressure).
2. Uses Spark to write Iceberg PARQUET files in one pass.
3. Appears in the watsonx.data console → Data manager → Ingestion (history).

## Tables Loaded

All four source CSVs are ingested into the `dbt_lh_01_raw` schema (or the
`WXD_INGEST_SCHEMA` value from `.env`):

| Table | Rows | Source | Description |
|-------|------|--------|-------------|
| `raw_sap_production_orders` | 5,552 | SAP | Production orders with planned/actual dates |
| `raw_sap_operations` | 66,496 | SAP | Operation steps per production order |
| `raw_babtec_complaints` | 2,329 | Babtec | Quality complaints and reclamations |
| `raw_component_state` | 1,000 | OPC-UA | Machine state telemetry events |

## Options

| Option | Meaning |
|--------|---------|
| `--wait` | Poll after submission until all jobs finish (uses `--interval` and `--timeout`) |
| `--parallel N` | Jobs at once, 1-4 (default: **2**; 4 contends for Spark executor slots and has failed with a bare `user_error`) |
| `--force` | Reload every table (DROP + ingest) even when it already matches (`WXD_INGEST_FORCE=1`) |
| `--keep-data` | Never DROP: skip every table that exists (warns when its row count differs from the local CSV). `run-all --keep-data` passes this |
| `--check` | Plan only, change nothing. Exit 0 = every table current, **3** = something would load |
| `--table NAME` | Ingest only this table (one of the four table names above) |
| `--status` | Do not submit; report status of an existing batch's jobs |
| `--batch ID` | Batch identifier (default: current Unix timestamp; no spaces) |
| `--interval SECONDS` | Seconds between status polls when waiting (default: 20) |
| `--timeout SECONDS` | Max seconds to wait for all jobs to finish (default: 900) |

## Environment Variables

All read from `.env`:

| Variable | Purpose | Default |
|----------|---------|---------|
| **Required** | | |
| `WXD_API_KEY` | CPD API key for cpdctl authentication | — |
| `WXD_CPD_HOST` | CPD cluster hostname | `cpd-cpd-instance.apps.cluster.example.com` |
| `WXD_CPD_USERNAME` | CPD username (usually `cpadmin`) | `cpadmin` |
| `WXD_INSTANCE_ID` | watsonx.data instance ID | — |
| `WXD_SPARK_ENGINE_ID` | Spark engine ID for ingestion | — |
| `WXD_SPARK_INPUT_BASE` | S3/MinIO path to CSVs (set by `bin/demo upload`) | `s3a://bucket/lakehouse_demo/raw` |
| **Optional** | | |
| `WXD_SPARK_CATALOG` | Iceberg catalog name | `iceberg_data` |
| `WXD_INGEST_SCHEMA` | Target schema for raw tables | `dbt_lh_01_raw` |
| `WXD_INGEST_BATCH_ID` | Custom batch identifier | Unix timestamp |
| `WXD_INGEST_STORAGE_NAME` | Object storage connection name (if not using default) | — |
| `WXD_SSL_VERIFY` | TLS certificate verification | `certs/watsonxdata-ca.pem` |
| `WXD_CPDCTL_PROFILE` | cpdctl config profile name | `wxd-demo` |
| `WXD_INGEST_FORCE` | `1` = same as `--force` | — |

## Prerequisites

1. **cpdctl installed and on PATH**  
   Downloaded by `bin/demo setup` into `bin/cpdctl` (v1.8.233, SHA-256 checked against a pin per
   platform; nothing goes to `/usr/local/bin`), or install manually:  
   https://github.com/IBM/cpdctl/releases

2. **Valid WXD_API_KEY in .env**  
   A rejected key is never replaced silently. `bin/demo rotate` mints a new one (it asks);
   the other holders (Metabase, MCP servers, the CPD connection) then need the new key too:
   ```bash
   bin/demo rotate
   ```

3. **CSVs uploaded to MinIO**  
   Run once per data refresh:
   ```bash
   bin/demo upload
   ```
   The script expects them at:
   ```
   s3://<WXD_SPARK_ASSET_BUCKET>/<WXD_SPARK_ASSET_PREFIX>/raw/raw_sap_operations.csv
   ```
   (Note: cpdctl uses `s3://` not `s3a://`; the script auto-converts.)

4. **Python dependencies**  
   Installed by `bin/demo setup`:
   - `python-dotenv` (optional, for `.env` loading)
   - `requests` (optional, for pre-flight API key validation)
   - `prestodb` (optional, for pre-creating the target schema via Presto)

## How It Works

1. **Authentication**: Validates `WXD_API_KEY` against CPD, then syncs it into
   the cpdctl config profile so cpdctl can authenticate to the ingestion service.

2. **Schema pre-creation**: Best-effort attempt to create the target schema
   (`dbt_lh_01_raw`) via Presto so it lands at the catalog warehouse root with
   no `.db` suffix. Non-fatal; cpdctl will create it if this fails.

3. **Plan, then drop**: a table is skipped when it exists, its row count equals the local
   CSV's and the CSV's sha256 matches the manifest `.state/ingest.json` (`--keep-data`: skipped
   whenever it exists; `--force`: never skipped). Every table that is loaded begins with
   `DROP TABLE IF EXISTS iceberg_data.dbt_lh_01_raw.<table>`, because cpdctl appends and
   would duplicate rows. A job counts as gone only after two consecutive "not found" answers.

4. **Parallel submission**: With `--parallel N` (default 2), the jobs run concurrently via
   ThreadPoolExecutor. Each thread:
   - Drops the target table
   - Calls `cpdctl wx-data ingestion create` with the CSV path and schema
   - Polls the job's status every 20 seconds until terminal (FINISHED / FAILED)

5. **Explicit schemas**: Each CSV has an explicit Spark StructType schema
   defined in `TABLE_SCHEMAS` (inside the script) to ensure correct types:
   - Dates stored as strings → `"string"` (bronze models cast with `try_cast`)
   - Float-looking integers (NNN.0) → `"double"` (silver casts to integer)
   - True integers → `"integer"`
   - Auto-generated `row_id` columns → `"integer"` (kept in bronze)

## Verification

After ingestion completes, verify the tables landed in Iceberg:

```bash
# Query row counts via dbt
bin/demo dbt run-operation check_raw_counts

# Or query Presto directly
presto --catalog iceberg_data --schema dbt_lh_01_raw --execute "
  SELECT 'raw_sap_production_orders' AS table, COUNT(*) AS rows FROM raw_sap_production_orders
  UNION ALL
  SELECT 'raw_sap_operations', COUNT(*) FROM raw_sap_operations
  UNION ALL
  SELECT 'raw_babtec_complaints', COUNT(*) FROM raw_babtec_complaints
  UNION ALL
  SELECT 'raw_component_state', COUNT(*) FROM raw_component_state
"
```

Expected output:

```
| table                        | rows   |
|------------------------------|--------|
| raw_sap_production_orders    | 5,552  |
| raw_sap_operations           | 66,496 |
| raw_babtec_complaints        | 2,329  |
| raw_component_state          | 1,000  |
```

## Errors and Gotchas

| Error | Cause | Fix |
|-------|-------|-----|
| `WXD_API_KEY rejected (401)` | API key expired or incorrect | Run `bin/demo rotate` to fetch a fresh key |
| `cpdctl not found on PATH` | cpdctl binary missing | Run `bin/demo setup` or install manually from GitHub releases |
| `timed out after Ns` | Submission took longer than the table-specific timeout | Normal for `raw_sap_operations` (66k rows); re-run with `--batch <id> --status --wait` to continue polling |
| `Job ended with status 'failed'` | Spark ingestion failed (upstream Spark/Iceberg error) | Check the watsonx.data console → Data manager → Ingestion for the error message |
| `Could not drop <table>` (warning) | Presto connection failed or table does not exist | Non-fatal; cpdctl will overwrite or fail cleanly if the table truly cannot be dropped |
| Exit code 124 | cpdctl subprocess timed out | Increase the table's timeout in `TABLE_SUBMIT_TIMEOUTS` or `TABLE_WAIT_TIMEOUTS` inside the script |

## Console Verification

The script prints a direct link to the watsonx.data console after submission:

```
Console: https://<cpd-host>/watsonx-data/#/data-manager?instanceId=<id>
         → Data manager → Ingestion (history)
```

Each job appears with:
- **Job ID**: `ingest-<table>-<batch>`
- **Status**: SUBMITTED → RUNNING → FINISHED (or FAILED)
- **Details**: Click the job row to see the Spark application logs

## Next Step

Once all four raw tables are loaded, run the bronze layer:

```bash
bin/demo dbt run --select bronze --threads 1
```

The bronze models (`models/bronze/bronze_*.sql`) read these raw tables, cast
columns to their correct Iceberg types, and add an `_ingested_at` timestamp.
