# Data Scripts

Convert source data files (Excel, semicolon-delimited CSVs) into upload-ready
comma-delimited CSVs for dbt seeds, then stage them in MinIO/S3 object storage
where cpdctl and Spark can ingest them into watsonx.data Iceberg tables. These
scripts handle delimiter detection, multiline field cleanup, naming conventions,
and S3 upload verification.

## Scripts

| Script | Purpose | Usage |
|--------|---------|-------|
| `excel_to_csv.py` | Convert Excel workbooks to `raw_*.csv` seeds (one per sheet) | `bin/demo excel` |
| `csv_to_seeds.py` | Convert semicolon-delimited source CSVs to comma-delimited seeds | `bin/demo setup` (automatic) |
| `upload_assets.py` | Upload CSVs + PySpark app to MinIO for cluster ingestion | `bin/demo upload` |

## Quick Start

```bash
# 1. Place source files
data/input/excel/*.xlsx         # Excel workbooks (multi-sheet supported)
data/input/csv/*.csv            # semicolon-delimited SAP/Babtec CSVs

# 2. Convert to dbt seeds (both steps run automatically during bin/demo setup)
bin/demo excel                  # Excel → 01-dbt/seeds/raw_<sheet>.csv
bin/demo setup                  # also runs csv_to_seeds.py (semicolon → comma)

# 3. Upload to MinIO for cpdctl ingestion
bin/demo upload                 # seeds + PySpark app → s3://iceberg-bucket/lakehouse_demo/
```

## Why This Pipeline Exists

Source data from SAP and Babtec systems uses non-standard formats:

- Semicolon delimiters instead of commas
- Latin-1 encoding instead of UTF-8
- Multiline quoted fields (embedded newlines in cells)
- Generic Excel sheet names ("Sheet1", "Sheet2") that need slugification

The dbt seed loader and cpdctl ingestion tool expect clean comma-delimited UTF-8
CSVs with no multiline fields. This pipeline normalizes everything automatically
so the upstream Bronze layer ingestion never sees the quirks of the source
systems. The upload step puts the normalized seeds into MinIO where the cluster
(running inside OpenShift) can read them — the Spark engine and cpdctl cannot
see local filesystem paths.

## Processing Order

1. **excel_to_csv.py** — Excel workbooks → one `raw_<sheet_name>.csv` per
   sheet in `01-dbt/seeds/`, with snake_case names derived from sheet names
   (spaces → underscores, CamelCase → snake_case). Drops fully empty rows/columns.
   Normalizes "Unnamed: 0" columns to "row_id", removes other "Unnamed: N" columns.

2. **csv_to_seeds.py** — semicolon-delimited CSVs in `data/input/csv/` →
   comma-delimited CSVs in `01-dbt/seeds/`. Auto-detects delimiter (`;`, `,`,
   `\t`, `|`), strips embedded newlines from quoted fields, validates row counts.
   Uses a hardcoded filename map (Babtec, SAPHeader, SAPVorgangZuFauf) to
   produce `raw_babtec_complaints.csv`, `raw_sap_production_orders.csv`,
   `raw_sap_operations.csv`.

3. **upload_assets.py** — all `01-dbt/seeds/raw_*.csv` files + the PySpark
   medallion app → MinIO under `s3://<bucket>/<prefix>/raw/` and
   `s3://<bucket>/<prefix>/app/`. Every upload is verified by comparing local
   byte size against the S3 `head_object` ContentLength. Spawns an `oc
   port-forward` automatically when the MinIO endpoint is localhost and the port
   is not open.

---

## excel_to_csv.py

Convert an Excel file to one upload-ready CSV per sheet, placing them in
`01-dbt/seeds/` with the naming pattern `raw_<sheet_name>.csv` (lowercase,
spaces→underscores, CamelCase split). Drops fully empty rows/columns and
normalizes "Unnamed: 0" to "row_id". Handles both single-sheet and multi-sheet
workbooks.

### What It Reads

- Excel workbooks (`.xlsx`, `.xls`) in `data/input/excel/` (default) or a path
  passed as a positional argument

### What It Writes

- `01-dbt/seeds/raw_<sheet_slug>.csv` — one CSV per sheet (comma-delimited,
  no index column)

When the sheet name is generic ("Sheet1", "Sheet2") and the workbook has only
one sheet, the slug is derived from the filename instead of the sheet name. For
multi-sheet workbooks with generic sheet names, both file stem and sheet slug
are combined: `raw_<file_stem>_<sheet_slug>.csv`.

### Options

| Option | Meaning |
|--------|---------|
| `xlsx` (positional) | Path to Excel file (required) |
| `--output-dir PATH` | Output directory (default: `01-dbt/seeds`) |
| `--name SLUG` | Override the output filename slug (single-sheet only). Output will be `raw_<SLUG>.csv` instead of deriving from the file/sheet name. Example: `--name component_state` → `raw_component_state.csv` |

### Usage

```bash
# Convert all Excel files in data/input/excel/
bin/demo excel

# Convert one specific file (auto-invoked by bin/demo setup)
.venv/bin/python scripts/data/excel_to_csv.py data/input/excel/your_file.xlsx

# Override output filename (single-sheet workbooks only)
.venv/bin/python scripts/data/excel_to_csv.py data/input/excel/ComponentState.xlsx \
  --name component_state

# Custom output directory
.venv/bin/python scripts/data/excel_to_csv.py data/input/excel/report.xlsx \
  --output-dir /tmp/seeds
```

### Prerequisites

- Python packages: `pandas`, `openpyxl` (installed by `bin/demo setup`)
- Source Excel files in `data/input/excel/` (or pass explicit path)

### Naming Logic

Sheet names are slugified via:

1. Convert to lowercase
2. Replace whitespace and hyphens with underscores
3. Remove all non-alphanumeric characters except underscores
4. Collapse multiple underscores to one
5. Strip leading/trailing underscores

When the sheet name is generic (`/^sheet\d*$/i` — "Sheet1", "sheet2", etc.) and
the workbook has only one sheet, the filename stem is used instead. For
multi-sheet workbooks with generic names, the output is
`raw_<file_stem>_<sheet_slug>.csv` to avoid collisions.

Example transformations:

| Filename | Sheet Name | Output CSV |
|----------|------------|------------|
| `ComponentState - generated.xlsx` | Sheet1 (single-sheet) | `raw_component_state.csv` |
| `Report 2026-05-26.xlsx` | Production Orders | `raw_production_orders.csv` |
| `Data.xlsx` | Sheet1, Sheet2 (multi-sheet) | `raw_data_sheet1.csv`, `raw_data_sheet2.csv` |

### Gotchas

| Issue | Cause | Fix |
|-------|-------|-----|
| `ImportError: No module named 'openpyxl'` | Missing dependencies | Run `bin/demo setup` to install pandas + openpyxl |
| `--name only works for single-sheet` | Tried to override name for a multi-sheet workbook | Use `--name` only for single-sheet workbooks, or split the workbook |
| Empty output CSV (0 rows) | All rows/columns were empty after dropna | Check source Excel — may be blank or formatting-only |
| Output filename collision | Multiple sheets with identical slugified names | Rename sheets in Excel, or split into separate workbooks |

**Repo root resolution**: `Path(__file__).resolve().parent.parent` climbs one
level up from `scripts/data/` to `scripts/`, then one more level up to the repo
root (line 79).

---

## csv_to_seeds.py

Convert semicolon-delimited source CSVs to comma-delimited dbt seed files. SAP
and Babtec systems export CSVs with semicolons as delimiters and may include
multiline quoted fields (embedded newlines). dbt seed and cpdctl expect clean
comma-delimited CSV files with single-line cells. This script auto-detects the
delimiter, strips embedded newlines, validates row counts, and writes
cleaned-up output files.

### What It Reads

- `data/input/csv/*.csv` — source CSVs (semicolon-delimited, Latin-1 encoding)
- Hardcoded filename map:
  - `Babtec - generated.csv` → `raw_babtec_complaints.csv`
  - `SAPHeader - generated.csv` → `raw_sap_production_orders.csv`
  - `SAPVorgangZuFauf - generated.csv` → `raw_sap_operations.csv`

### What It Writes

- `01-dbt/seeds/raw_*.csv` — comma-delimited, UTF-8, single-line cells, no
  fully empty rows/columns

### Processing Steps

1. Auto-detect CSV delimiter (`;`, `,`, `\t`, `|`) by counting occurrences in
   the first 5 lines
2. Read with detected delimiter, Latin-1 encoding, `on_bad_lines="skip"`
3. Strip embedded newlines from all string columns (`\r\n` → space)
4. Drop fully empty rows and columns
5. Write comma-delimited output
6. Validate: count rows in output file and compare to DataFrame row count (warn
   on mismatch)

### Usage

```bash
# Auto-invoked by bin/demo setup
bin/demo setup

# Direct invocation (converts all files defined in FILE_MAP)
.venv/bin/python scripts/data/csv_to_seeds.py
```

### Prerequisites

- Python package: `pandas` (installed by `bin/demo setup`)
- Source CSVs in `data/input/csv/` matching the hardcoded filename map

### Gotchas

| Issue | Cause | Fix |
|-------|-------|-----|
| `ImportError: No module named 'pandas'` | Missing dependency | Run `bin/demo setup` |
| `Source file not found (skipping)` | File missing from `data/input/csv/` | Place the source CSV there, or update `FILE_MAP` in the script |
| `Row count mismatch` warning | Empty rows survived dropna, or bad lines skipped | Inspect source CSV for formatting issues |
| Latin-1 decoding errors | Source CSV uses a different encoding | Update line 85 (`encoding="latin-1"`) to match source |

**Repo root resolution**: `Path(__file__).resolve().parent.parent` (line 121)
climbs from `scripts/data/` → `scripts/` → repo root.

**Hardcoded filename map**: The script only processes files listed in `FILE_MAP`
(lines 43-47). Add new mappings there if additional source CSVs need conversion.

---

## upload_assets.py

Upload data assets (CSVs + optional PySpark app) to S3-compatible object storage
(MinIO). Stages the PySpark application (`spark/load_medallion.py`) and
the raw CSV seeds (`seeds/raw_*.csv`) into the object store where the
watsonx.data Spark engine and cpdctl can read them. The Spark job runs inside
the cluster and can only see data in MinIO/S3, so this uploader is the bridge
that makes local repo assets visible to the remote engine. Unchanged files are
skipped: a file is current when its sha256 and size match the manifest
`.state/upload.json` (kept per endpoint/bucket/prefix) **and** the remote object still has that
size; otherwise it is uploaded (overwrite-by-key). Every upload is verified by comparing the
local byte size against the `head_object` ContentLength returned by MinIO. The MinIO route is
HTTPS-only: an `http://` endpoint is rewritten to `https://`.

### What It Reads

- `.env` — all `WXD_OBJECT_STORE_*` and `WXD_SPARK_ASSET_*` variables
- `02-spark/spark/load_medallion.py` — PySpark medallion job (uploaded to
  `<prefix>/app/`)
- `01-dbt/seeds/raw_*.csv` — all CSVs matching this glob (uploaded to
  `<prefix>/raw/`)
- OpenShift secrets (if explicit creds not in `.env`) —
  `ibm-lh-minio-secret/LH_S3_ACCESS_KEY` and `LH_S3_SECRET_KEY` via `oc`

### What It Writes

- S3 objects: `s3://<bucket>/<prefix>/app/load_medallion.py`
- S3 objects: `s3://<bucket>/<prefix>/raw/<each_seed>.csv`
- Prints: `WXD_SPARK_APPLICATION` and `WXD_SPARK_INPUT_BASE` S3A paths (for
  copy-paste into `.env` or Spark submit script)

### Environment Variables Read

| Variable | Meaning | Default |
|----------|---------|---------|
| `WXD_OBJECT_STORE_ENDPOINT` | S3 endpoint URL | required |
| `WXD_SPARK_ASSET_BUCKET` | Target bucket | `iceberg-bucket` |
| `WXD_SPARK_ASSET_PREFIX` | Key prefix for assets | `lakehouse_demo` |
| `WXD_OBJECT_STORE_REGION` | S3 region | `us-east-1` |
| `WXD_SSL_VERIFY` | TLS trust for MinIO too (`scripts/lib/tls.py`: CA bundle → OS store; `false` = off) | `certs/watsonxdata-ca.pem` |
| `WXD_OBJECT_STORE_ACCESS_KEY` | Explicit S3 access key (if unset, read from OCP secret) | — |
| `WXD_OBJECT_STORE_SECRET_KEY` | Explicit S3 secret key (if unset, read from OCP secret) | — |
| `WXD_OPENSHIFT_NAMESPACE` | Namespace for secret/port-forward | `cpd-instance` |
| *(oc login)* | every `oc` call uses `.state/kubeconfig`, logged in with the `.env` credentials (`scripts/lib/oc_env.py`); `WXD_OPENSHIFT_CONTEXT` is no longer read | — |
| `WXD_OBJECT_STORE_SECRET_NAME` | Secret holding MinIO creds | `ibm-lh-minio-secret` |
| `WXD_OBJECT_STORE_ACCESS_KEY_NAME` | Key inside secret for access key | `LH_S3_ACCESS_KEY` |
| `WXD_OBJECT_STORE_SECRET_KEY_NAME` | Key inside secret for secret key | `LH_S3_SECRET_KEY` |
| `WXD_OBJECT_STORE_AUTO_PORT_FORWARD` | Auto `oc port-forward` when endpoint is localhost | `true` |
| `WXD_OBJECT_STORE_SERVICE` | k8s service name to forward | `ibm-lh-lakehouse-minio-svc` |
| `WXD_OBJECT_STORE_SERVICE_PORT` | Service port to forward | `9000` |

### Options

| Option | Meaning |
|--------|---------|
| `--bucket NAME` / `--prefix PREFIX` | Override `WXD_SPARK_ASSET_BUCKET` / `_PREFIX` |
| `--force` | Re-upload everything (`WXD_UPLOAD_FORCE=1`) |
| `--check` | Plan only, write nothing. Exit 0 = all current, **3** = something would upload |
| `--print-env` | Always print the `WXD_SPARK_APPLICATION` / `WXD_SPARK_INPUT_BASE` lines |

### Usage

```bash
# Upload CSVs + PySpark app (recommended invocation)
bin/demo upload

# Would anything upload? (read-only)
bin/demo upload --check

# Direct invocation
.venv/bin/python scripts/data/upload_assets.py
```

### Prerequisites

- `.env` with `WXD_OBJECT_STORE_ENDPOINT`, `WXD_SPARK_ASSET_BUCKET`,
  `WXD_SPARK_ASSET_PREFIX` (all written by `prepare_env.py`)
- Either: explicit `WXD_OBJECT_STORE_ACCESS_KEY` / `SECRET_KEY` in `.env`
- OR: the private `.state/kubeconfig` (logged in by `bin/demo setup`/`upload` from the `.env`
  `WXD_OC_*` credentials) so the script can read `ibm-lh-minio-secret`
- Python package: `boto3` (installed by `bin/demo setup`)
- Port 9000 open on localhost (if MinIO endpoint is `localhost:9000` and
  port-forward is needed)

### How It Works

1. Load `.env` via `python-dotenv`
2. Resolve S3 credentials — use explicit env vars if set, otherwise read
   `ibm-lh-minio-secret` via `oc get secret` (against `.state/kubeconfig`)
3. Check if MinIO endpoint is `localhost:<port>` and the port is not open — if
   so, spawn `oc port-forward svc/ibm-lh-lakehouse-minio-svc <port>:9000` in
   the background (logs to first writable directory: `$AIRFLOW_HOME/logs`,
   `logs/`, or `/tmp`)
4. Create boto3 S3 client with 10s connect timeout, 60s read timeout, 2 retries
5. Upload PySpark app: `02-spark/spark/load_medallion.py` →
   `s3://<bucket>/<prefix>/app/load_medallion.py`
6. Upload all CSVs: `01-dbt/seeds/raw_*.csv` →
   `s3://<bucket>/<prefix>/raw/<filename>`; files whose sha256/size match the manifest
   and the remote object are skipped (`--force` uploads all)
7. Verify each upload: `head_object()` ContentLength must match local file size
8. Print S3A paths for consumption by Spark submit script
9. Terminate port-forward process (if one was spawned)

### Gotchas

| Issue | Cause | Fix |
|-------|-------|-----|
| `Missing dependency 'boto3'` | `.venv` incomplete | Run `bin/demo setup` |
| `Missing MinIO credentials` | The `.env` oc login failed or is unset, and explicit keys are not in `.env` | Check `WXD_OPENSHIFT_API` / `WXD_OC_USER` / `WXD_OC_PASSWORD` (never `oc login` by hand - the default kubeconfig is not used), or set `WXD_OBJECT_STORE_ACCESS_KEY` / `SECRET_KEY` |
| `Timed out waiting for localhost:9000` | Port-forward failed to start | Check the `.env` oc login (`.state/kubeconfig`), or inspect `logs/minio-port-forward.log` |
| `Upload verification failed` | Local byte size ≠ remote ContentLength | Network corruption, or MinIO rejected the object; re-run |
| `Unable to open a writable MinIO port-forward log` | All candidate log directories are read-only | Set `WXD_OBJECT_STORE_PORT_FORWARD_LOG=/writable/path/pf.log` in `.env` |
| Port-forward process leaks | Script interrupted before cleanup | Kill manually: `pkill -f 'oc.*port-forward.*minio'` |

**Repo root resolution**: `Path(__file__).resolve().parents[2]` climbs two
levels from `scripts/data/` → `scripts/` → repo root (line 96).

**Port-forward design**: The port-forward process is spawned in the background
with stdout/stderr redirected to a log file. The script polls for 15 seconds
(0.5s intervals) until the port is open, then proceeds. On normal exit (success
or known error), the process is terminated via `process.terminate()` in the
`finally` block (line 348). If the script is interrupted (Ctrl-C), the
port-forward may leak — kill it manually with the pkill command above.

**S3 config**: `connect_timeout=10`, `read_timeout=60`, `retries=2` (line
301-305) prevent a stalled MinIO from hanging the upload indefinitely. Total max
time per upload: 10 + (60 × 3 retries) = 190 seconds.

**Overwrite semantics**: `s3.upload_file()` uses PutObject, which is
overwrite-by-key, but only files that changed (or are missing remotely) are
uploaded; `--force` replaces every object. No versioning or backup of prior objects.
