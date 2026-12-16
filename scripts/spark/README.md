# Spark Scripts

Submitting and monitoring Spark medallion jobs on the watsonx.data native Spark
engine, building bronze → silver → gold Iceberg tables equivalent to the dbt
path.

## Scripts

| Script | Purpose | Usage |
|--------|---------|-------|
| `submit_job.py` | Submit the Spark medallion application to watsonx.data | `bin/demo spark submit` |
| `check_status.py` | Check a Spark application's status via REST API | `bin/demo spark status <app_id>` |
| `merge_parity.py` | EXCEPT parity queries, dbt vs Kafka MERGE medallion (print, or `--run` read-only on Presto) | `python scripts/spark/merge_parity.py` |
| `monitor/server.py` + `monitor/index.html` | Read-only web UI: running / completed / failed applications, name, script, what each does | `bin/demo spark monitor` |

## Spark monitor

`bin/demo spark monitor` serves a single-page UI on <http://127.0.0.1:8791> (`--port`, or
`WXD_SPARK_MONITOR_PORT`; `--no-open`; `--check` = one pass, print the counts, exit). Stdlib server,
no new dependencies, no lock, nothing is stopped or submitted. Three sources, all from `.env`:

| Source | Used for |
|---|---|
| Engine REST API `/lakehouse/api/v3/spark_engines/{id}/applications[/{id}]` | counts, name, state, timings, exit code, `state_details`, script and conf |
| Spark UI proxy `…/applications/{id}/ui/api/v1/applications/{sparkAppId}/{jobs,stages,allexecutors,sql}` | live jobs, stages, executors, SQL — **RUNNING applications only** |
| `oc` on the private `.state/kubeconfig` (`icpdsupport/sparkEngineId=<engine>`) | driver/worker pods and their logs |

Limits worth knowing:

- A finished application has no Spark UI: the proxy answers 404 until the history server is started
  (`POST …/spark_engines/{id}/history_server` with body `{}`). The drawer says so instead of showing nothing.
- "What it does" is **inferred** from the application name, the script file name and conf
  (`describe()` in `server.py`), not read from the job. An unknown script shows its path.
- Credentials in the conf (e.g. `spark.openlineage.transport.auth.apiKey`) and in pod logs are redacted
  before they leave the server; the pod-log endpoint only serves pods carrying this engine's label.

## Quick Start

```bash
# Submit (dry-run by default — prints payload, does not contact CPD)
bin/demo spark submit

# Real submit — launches the job and polls until terminal state
bin/demo spark submit --submit
# (older form, still honoured on the command line — NOT from .env)
WXD_SPARK_DRY_RUN=false bin/demo spark submit

# Check status manually
bin/demo spark status <app_id>
```

## Why Spark (Optional Path)

The dbt path (`bin/demo dbt run`) is the primary workflow for this demo. The
Spark path is an **optional alternative** demonstrating distributed ETL on the
same source data. Both paths produce byte-identical Gold tables.

Use the Spark path when:
- Scale requires distributed processing (millions of rows, complex joins).
- Python libraries are needed for transformations (pandas, scikit-learn).
- Integration with ML workflows (feature engineering, model training).
- The presentation needs to show both SQL (dbt) and PySpark approaches.

## Spark vs dbt Gold Parity

The Spark application (`02-spark/spark/load_medallion.py`) writes all
three gold marts as Iceberg/PARQUET tables — not views — so they are directly
queryable by Presto, Metabase, and OpenMetadata, just like the dbt Gold layer.

Both paths produce identical output:
- **Bronze**: raw → typed columns + `_ingested_at`
- **Silver**: cleaned, enriched, deduplicated
- **Gold**: `gold_production_quality_kpi`, `gold_complaint_analysis`, `gold_machine_availability`

The Spark path owns four schemas: `spark_lh_01_raw`, `spark_lh_02_bronze`, `spark_lh_03_silver`
and `spark_lh_04_gold` (prefix `WXD_SPARK_SCHEMA`). `spark_lh_01_raw` is loaded by
`bin/demo ingest --target spark` from the same uploaded CSVs as the dbt raw; `load_medallion.py` only reads
it and builds bronze, silver and gold. Table names are the same as in the dbt path (`bronze_<source>`,
`silver_<source>`, `gold_*`); only the schema tells the paths apart.

## Kafka merge mode (`--mode merge`)

Optional Kafka add-on (`docs/kafka.md`). Kafka Connect's Iceberg sink appends typed rows straight into the
**bronze** tables `iceberg_data.${WXD_KAFKA_SCHEMA}.bronze_<source>` (default `kafka_lh_02_bronze`); the
Kafka path has no raw layer. `02-spark/spark/merge_medallion.py` only reads that bronze and `MERGE INTO`s
silver, then gold; it never writes bronze. `load_medallion.py` (rebuild with `createOrReplace`) is untouched
and stays the default mode.

```bash
bin/demo spark submit --mode merge                      # dry run: redacted payload only
bin/demo spark submit --mode merge --submit             # really submit and poll
bin/demo spark submit --mode merge --submit --entities sap_operations --no-gold
bin/demo spark submit --mode merge --submit --full-refresh   # ignore the watermark, re-merge everything
python scripts/spark/merge_parity.py                    # print the EXCEPT parity SQL
python scripts/spark/merge_parity.py --run              # run it on Presto (read only)
```

**Staging**: the application is read from S3 like `load_medallion.py`. `merge_medallion.py` must sit
next to it (`.../app/merge_medallion.py`); the URI is `WXD_SPARK_MERGE_APPLICATION` or
`WXD_SPARK_APPLICATION` with the file name swapped. `bin/demo upload` has to stage the file.

**Target schemas** (never the dbt ones, the job refuses to start otherwise):

| Track | Schemas | Table names |
|---|---|---|
| dbt | `dbt_lh_02_bronze\|03_silver\|04_gold` | `bronze_x`, `silver_x`, `gold_x` |
| Spark rebuild | `spark_lh_02_bronze\|03_silver\|04_gold` | same names as dbt |
| **Kafka merge** | bronze `kafka_lh_02_bronze` (`WXD_KAFKA_SCHEMA`, written by the sink); the job writes `kafka_lh_03_silver` and `kafka_lh_04_gold` | same names as dbt, plus `merge_state` in the silver schema |

Overrides: `WXD_KAFKA_MERGE_SCHEMA` (base, default `kafka_lh`), `WXD_KAFKA_MERGE_SILVER_SCHEMA` /
`WXD_KAFKA_MERGE_GOLD_SCHEMA`; the bronze schema is `WXD_KAFKA_SCHEMA`.

**Merge keys** (business key; autoIncID is NOT unique in `raw_sap_production_orders`: 3 497 distinct values
over 5 552 rows, `AuftragsNummer` is unique):

| Entity | Bronze key | Silver key |
|---|---|---|
| `sap_production_orders` | `AuftragsNummer` | `order_number` |
| `sap_operations` | `autoIncID` | `operation_row_id` |
| `babtec_complaints` | `autoIncID` | `complaint_row_id` |
| `component_state` | `row_id` (kept in bronze, dbt drops it) | `state_row_id` (extra silver column) |

Gold grain: `kpi` = (`plant_id`, `reporting_month`, `order_type`); `machine_availability` =
(`component_name`, `state_date`); `complaint_analysis` has no unique grain (`complaint_number` repeats)
and is replaced atomically with one overwrite snapshot.

**Incremental strategy**: per entity the job stores the last processed bronze snapshot id in
`<silver schema>.merge_state`. A run reads `start-snapshot-id` (exclusive) .. `end-snapshot-id` = the current
snapshot (Iceberg append-only incremental scan; the Kafka sink only appends), keeps the newest row per key
(highest `_kafka_metadata.offset`/`_kafka_offset` when the sink adds it, otherwise an arbitrary but
deterministic winner and a warning), derives silver from that batch with the dbt silver logic and merges it
(bronze is not rewritten, so it can hold duplicates), then advances the watermark. A crash before the
watermark moves only repeats an idempotent MERGE.
A missing, expired or rolled-back watermark snapshot, a missing target table or `--full-refresh` re-merges the
whole bronze table. Gold is recomputed from the full silver table, merged on the mart grain, and groups that
no longer exist are deleted; marts are rebuilt only when a silver input changed (or `--full-refresh`).
`--gold-mode overwrite` always replaces atomically. Tables are Iceberg format-version 2, PARQUET,
copy-on-write (no delete files for Presto to trip over).

**Parity**: `merge_parity.py` prints (or `--run`s) per silver and gold table the row counts and a two-way
`EXCEPT` over the shared business columns cast to VARCHAR, `_`-columns and `state_row_id` excluded. Silver is
included on purpose (the duration bugs lived there). Row counts alone prove nothing. The two directions are
separate statements: a Presto query that resolves two views (`gold_complaint_analysis`,
`gold_machine_availability` are dbt views) fails. Both sides must be loaded from the same seed CSVs. If a
double column differs, re-check with `ABS(a - b) > 1e-6` before calling it drift.

| Env (merge mode) | Meaning | Default |
|---|---|---|
| `WXD_KAFKA_SCHEMA` | Kafka bronze schema (sink target, merge source) | `kafka_lh_02_bronze` |
| `WXD_KAFKA_MERGE_ENTITIES` | comma list | all four |
| `WXD_KAFKA_MERGE_FULL_REFRESH` | ignore the watermark | `false` |
| `WXD_KAFKA_MERGE_GOLD` / `_GOLD_MODE` | build gold / `merge` or `overwrite` | `true` / `merge` |
| `WXD_KAFKA_MERGE_ALLOW_DBT_SCHEMAS` | allow writing into dbt schemas (do not) | `false` |
| `WXD_SPARK_INGEST_BATCH_ID` | stamped on silver rows | `kafka-merge-<UTC timestamp>` |

[unverified] on a cluster (written without a submit): the Iceberg
incremental read options, `MERGE ... <=>` on partitioned gold, `DELETE ... NOT EXISTS` (falls back to
overwrite), and silver timestamp parity (Spark `timestamptz` vs dbt `timestamp`).

## OpenLineage Integration

dbt emits OpenLineage events to the **local Docker Marquez instance** running
on `localhost:5020` (via `OPENLINEAGE_URL` in `.env`). Spark executor pods run
**inside the cpd-instance cluster** and cannot reach `localhost`. Therefore:

- **dbt lineage** → `http://localhost:5020/api/v1/lineage` (workstation Docker)
- **Spark lineage** → `http://marquez.cpd-instance.svc.cluster.local:5000/api/v1/lineage` (OCP service)

With `OPENLINEAGE_MANTA_URL` set, lineage goes to Manta instead (ZenApiKey auth, `watsonx.data-spark://` namespace);
the Marquez wiring below applies otherwise. Only a real submit takes the run lock and a normal log; a dry run is read-only.

`submit_job.py` automatically injects the in-cluster service URL when
`OPENLINEAGE_URL` is set to `localhost` or an HTTPS OCP route. Browse Spark
lineage at:

```
https://marquez-web.apps.cluster.example.com
```

The Spark jobs appear under the `spark_lh` namespace by default (`WXD_SPARK_SCHEMA`, or
`OPENLINEAGE_SPARK_NAMESPACE` if set), separate from dbt's `dbt_lh`.

## submit_job.py

Submits the Spark medallion application (`load_medallion.py`) to the
watsonx.data Spark engine REST API.

### Mode

- **Dry-run (default)**: Prints the redacted payload and exits without
  contacting watsonx.data. Pass `--submit` (or `WXD_SPARK_DRY_RUN=false` on the
  command line) to actually submit. `WXD_SPARK_DRY_RUN=false` in `.env` alone no
  longer submits — older setups wrote it there for everyone.
- **Real submit**: POSTs the application to the engine, prints the application
  ID and UI links, then polls until terminal state by default. Disable polling
  with `WXD_SPARK_WAIT=false`.

### What It Does

1. **Assembles the submission payload** with:
   - Application URI (`WXD_SPARK_APPLICATION` from `.env`)
   - Spark configuration (executor/driver cores and memory)
   - Runtime environment variables propagated to driver and executors via every
     prefix the engine might honor (`spark.executorEnv`, `spark.driverEnv`,
     `spark.kubernetes.driverEnv`, `spark.yarn.appMasterEnv`)
   - watsonx.data API key as `spark.hadoop.wxd.apiKey` (ZenApiKey-encoded)

2. **Injects OpenLineage configuration** when `OPENLINEAGE_URL` is set:
   - Downloads `io.openlineage:openlineage-spark_2.12` from Maven Central
   - Registers `OpenLineageSparkListener` as a Spark listener
   - Configures transport to POST to Marquez (`http://marquez.cpd-instance.svc.cluster.local:5000`)
   - Auto-substitutes the in-cluster service URL when `OPENLINEAGE_URL` is
     `localhost` or an HTTPS route (because executor pods cannot reach the
     workstation)

3. **Pre-creates Spark namespaces** (best-effort) via Presto so they land at
   the catalog warehouse root with **no `.db` suffix**. If Spark created them
   itself they would appear as `spark_lh_02_bronze.db/` on disk. Non-fatal; the
   job can still create its own namespaces.

4. **Submits the application** via POST to the engine's `/applications` endpoint.

5. **Polls until terminal state** (FINISHED / FAILED / KILLED) when
   `WXD_SPARK_WAIT=true` (the default for real submits).

### Options

| Option | Meaning |
|--------|---------|
| `--dry-run` | Print the redacted payload without contacting watsonx.data (the default; always wins) |
| `--submit` | Really submit the application (the explicit opt-in) |
| `--mode merge` | Submit `merge_medallion.py` (Kafka bronze -> MERGE INTO silver/gold) instead of `load_medallion.py`; see "Kafka merge mode" |
| `--entities L` / `--full-refresh` / `--no-gold` / `--gold-mode merge\|overwrite` | Merge mode only |
| `--validate-config` | Validate that the local Spark application path exists, print the payload, and exit |
| `--poll-interval S` / `--poll-timeout S` | After a real submit: seconds between state polls (default 15) / longest wait for a terminal state (default 1800) |

### Environment Variables

All read from `.env`:

| Variable | Purpose | Default |
|----------|---------|---------|
| **Required** | | |
| `WXD_SPARK_ENGINE_ID` | Spark engine ID (drifts on re-provision; taken from the endpoint path when unset) | — |
| `WXD_SPARK_BEARER_TOKEN` or `WXD_ZEN_API_KEY` or `WXD_CPD_USERNAME`+`WXD_CPD_API_KEY` | Authentication for Spark REST API | — |
| `WXD_SPARK_APPLICATION` | S3 path to the Spark app (set by `bin/demo upload`) | `s3a://bucket/lakehouse_demo/app/load_medallion.py` |
| `WXD_SPARK_INPUT_BASE` | S3 path to raw CSVs (set by `bin/demo upload`) | `s3a://bucket/lakehouse_demo/raw` |
| `WXD_INSTANCE_ID` | watsonx.data instance ID | — |
| **Optional sizing** | | |
| `WXD_SPARK_EXECUTOR_CORES` | Executor cores | `1` |
| `WXD_SPARK_EXECUTOR_MEMORY` | Executor memory | `2G` |
| `WXD_SPARK_DRIVER_CORES` | Driver cores | `1` |
| `WXD_SPARK_DRIVER_MEMORY` | Driver memory | `2G` |
| **OpenLineage (optional)** | | |
| `OPENLINEAGE_URL` | Marquez API URL (enables lineage when set) | — |
| `OPENLINEAGE_SPARK_URL` | Explicit in-cluster Marquez URL override (if set, takes precedence) | auto-substituted to `http://marquez.cpd-instance.svc.cluster.local:5000` |
| `OPENLINEAGE_NAMESPACE` | Lineage namespace for dbt (Spark uses `OPENLINEAGE_SPARK_NAMESPACE`) | — |
| `OPENLINEAGE_SPARK_NAMESPACE` | Lineage namespace for Spark jobs | `spark_lh` (`WXD_SPARK_SCHEMA`) |
| `OPENLINEAGE_SPARK_JAR_VERSION` | OpenLineage Spark listener JAR version (`latest` = newest on Maven Central) | `1.55.0` |
| `OPENLINEAGE_SPARK_SCALA` | Scala build of the JAR (the Spark 4.0 engine takes 2.13) | `2.13` |
| `OPENLINEAGE_SPARK_ENABLED` | Enable/disable OpenLineage | `true` when `OPENLINEAGE_URL` is set |
| **Control** | | |
| `WXD_SPARK_DRY_RUN` | `false` **on the command line** submits (same as `--submit`); a `.env` value alone does not | `true` |
| `WXD_SPARK_WAIT` | Poll until terminal state after submit | `true` |
| `WXD_SPARK_CATALOG` | Iceberg catalog name | `iceberg_data` |
| `WXD_SPARK_SCHEMA` | Schema prefix for bronze/silver/gold | `spark_lh` |
| `WXD_SPARK_BRONZE_SCHEMA` | Bronze schema name | `{WXD_SPARK_SCHEMA}_bronze` |
| `WXD_SPARK_SILVER_SCHEMA` | Silver schema name | `{WXD_SPARK_SCHEMA}_silver` |
| `WXD_SPARK_GOLD_SCHEMA` | Gold schema name | `{WXD_SPARK_SCHEMA}_gold` |
| `WXD_SPARK_INGEST_BATCH_ID` | Batch identifier propagated to the app | `spark_lh_batch` |
| `WXD_SSL_VERIFY` | TLS certificate verification | `certs/watsonxdata-ca.pem` |

## check_status.py

Queries the status of a single Spark application via the watsonx.data REST API
and prints the current state (SUBMITTED / RUNNING / FINISHED / FAILED / KILLED)
plus the full response body (with secrets redacted) and UI links.

### Usage

```bash
bin/demo spark status <app_id>
```

The application ID is printed by `submit_job.py` after a real submission.
Alternatively, set `WXD_SPARK_APPLICATION_ID` in `.env` and omit the argument.

### What It Does

1. **GETs the application** from the Spark engine's `/applications/<app_id>` endpoint.
2. **Redacts secrets** from the response (e.g., `spark.hadoop.wxd.apiKey`).
3. **Prints the state** and full JSON response.
4. **Prints UI links** to the Spark application UI and watsonx.data console.

### Environment Variables

All read from `.env`:

| Variable | Purpose | Default |
|----------|---------|---------|
| **Required** | | |
| `WXD_SPARK_ENGINE_ID` | Spark engine ID | — |
| `WXD_SPARK_BEARER_TOKEN` or `WXD_ZEN_API_KEY` or `WXD_CPD_USERNAME`+`WXD_CPD_API_KEY` | Authentication for Spark REST API | — |
| `WXD_INSTANCE_ID` | watsonx.data instance ID | — |
| **Optional** | | |
| `WXD_SPARK_APPLICATION_ID` | Application ID to check (if not given as CLI arg) | — |
| `WXD_SPARK_APPLICATIONS_ENDPOINT` | Full URL to the engine's `/applications` endpoint | `https://<cpd-host>/lakehouse/api/v3/spark_engines/<engine>/applications` |
| `WXD_SSL_VERIFY` | TLS certificate verification | `certs/watsonxdata-ca.pem` |

## Prerequisites

1. **Python dependencies**  
   Installed by `bin/demo setup`:
   - `requests` (required)
   - `python-dotenv` (optional, for `.env` loading)
   - `prestodb` (optional, for namespace pre-creation in `submit_job.py`)

2. **Valid Spark REST authentication**  
   One of:
   - `WXD_SPARK_BEARER_TOKEN` (CPD bearer token)
   - `WXD_ZEN_API_KEY` (ZenApiKey-encoded string)
   - `WXD_CPD_USERNAME` + `WXD_CPD_API_KEY` (the script derives a ZenApiKey)

   Refresh the bearer token with:
   ```bash
   bin/demo token      # bin/demo rotate only when the API key itself is rejected
   ```

3. **Running Spark engine**  
   Spark has no `wxdengine` CR — check it in the watsonx.data console or via
   `GET /lakehouse/api/v3/spark_engines`. The engine ID drifts when the engine is
   re-provisioned; `bin/demo setup` rebuilds `watsonx_data/spark_details.json` and
   rewrites `WXD_SPARK_ENGINE_ID` / `WXD_SPARK_APPLICATIONS_ENDPOINT`. There are no
   built-in defaults: without them `submit` stops and says so.

4. **CSVs uploaded to MinIO**  
   The Spark application reads from `WXD_SPARK_INPUT_BASE`:
   ```bash
   bin/demo upload
   ```

## Errors and Gotchas

| Error / Issue | Cause | Fix |
|---------------|-------|-----|
| "dry run only; pass --submit" | Dry-run is the default to prevent accidental submissions | `bin/demo spark submit --submit` |
| `WXD_SPARK_APPLICATIONS_ENDPOINT / WXD_INSTANCE_ID not set in .env` | Spark engine discovery did not run or failed — there are no built-in engine/instance defaults any more | `bin/demo setup` |
| `Missing required environment variable: WXD_SPARK_BEARER_TOKEN` | No valid authentication found | Run `bin/demo rotate` to refresh credentials |
| Application state stuck at SUBMITTED | Engine may be overloaded or pods not scheduling | Check `oc get pods -n cpd-instance` for Spark driver pods; increase `WXD_SPARK_WAIT` timeout or poll manually |
| Application ends in FAILED (user_error) | Runtime error in the Spark application | Check the OCP Marquez job list at `https://marquez-web.apps.cluster.example.com` for which table/step failed — the Spark REST API returns only `user_error` with no stack trace |
| Iceberg error: cannot change column type | Spark tried to overwrite an existing gold table with a changed column type (e.g., `timestamptz → date`) | Iceberg does not allow non-promotable type changes on existing tables. Drop the table once: `DROP TABLE spark_lh_04_gold.gold_production_quality_kpi;` then re-run the Spark job |
| Bronze/silver succeed but gold fails mid-write | One gold table's column type changed and Iceberg rejected the overwrite | Drop **only the failing table** (diagnose which from Marquez), then re-run — bronze/silver tables are already written and will be skipped |
| Application UI link returns 404 | Application may have expired or been cleaned up by the engine | Check the watsonx.data console → Infrastructure manager → Spark engines → Applications tab for the full list |
| `OPENLINEAGE_URL` is `localhost` but no lineage appears | Spark executor pods cannot reach `localhost` — they run inside the OCP cluster | The script auto-substitutes `http://marquez.cpd-instance.svc.cluster.local:5000` when `OPENLINEAGE_URL` is `localhost` or an HTTPS route. Browse lineage at `https://marquez-web.apps.cluster.example.com` |
| TypeError: `prestodb` not installed | `submit_job.py` tried to pre-create schemas via Presto but the package is missing | Non-fatal — the script will skip namespace pre-creation and print a warning. Spark will create the schemas itself (with `.db` suffix on disk) |

## Verification

After the Spark job finishes successfully, verify the Gold tables:

```bash
# Query via dbt
bin/demo dbt run-operation list_gold_tables

# Or query Presto directly
presto --catalog iceberg_data --schema spark_lh_04_gold --execute "
  SELECT 'gold_production_quality_kpi' AS table, COUNT(*) AS rows FROM gold_production_quality_kpi
  UNION ALL
  SELECT 'gold_complaint_analysis', COUNT(*) FROM gold_complaint_analysis
  UNION ALL
  SELECT 'gold_machine_availability', COUNT(*) FROM gold_machine_availability
"
```

Expected output (counts match the dbt Gold layer):

```
| table                           | rows |
|---------------------------------|------|
| gold_production_quality_kpi     | ...  |
| gold_complaint_analysis         | ...  |
| gold_machine_availability       | ...  |
```

### Parity Check

The Gold output is byte-identical between dbt and Spark. To verify:

```sql
-- Compare row counts
SELECT 'dbt' AS source, COUNT(*) AS cnt FROM dbt_lh_04_gold.gold_production_quality_kpi
UNION ALL
SELECT 'spark', COUNT(*) FROM spark_lh_04_gold.gold_production_quality_kpi;

-- Compare content hash (all columns, all rows)
SELECT MD5(CAST(ROW(*) AS VARCHAR)) AS hash
FROM dbt_lh_04_gold.gold_production_quality_kpi
ORDER BY auftragsnummer;

SELECT MD5(CAST(ROW(*) AS VARCHAR)) AS hash
FROM spark_lh_04_gold.gold_production_quality_kpi
ORDER BY auftragsnummer;
```

Identical hashes confirm parity.

## Lineage Verification

Browse the OpenLineage DAG at:

```
https://marquez-web.apps.cluster.example.com
```

1. Select the `spark_lh` namespace (or `OPENLINEAGE_SPARK_NAMESPACE`).
2. Find the `watsonxdata-medallion-spark-demo` job.
3. Expand the lineage graph to see:
   - **Inputs**: `raw_sap_production_orders`, `raw_sap_operations`, `raw_babtec_complaints`, `raw_component_state`
   - **Outputs**: `spark_lh_02_bronze.*`, `spark_lh_03_silver.*`, `spark_lh_04_gold.*`

The Spark lineage is separate from the dbt lineage (which appears under the
`default` or `manufacturing-demo` namespace) because Spark emits to the in-cluster
Marquez while dbt emits to the local Docker Marquez.

## Next Step

After verifying the Spark Gold tables, connect Metabase or OpenMetadata to
query them alongside the dbt Gold tables, or run the IKC governance workflow
to assign data classes and business terms:

```bash
bin/demo governance
```

The governance artifacts are schema-agnostic — they apply to any table with
the target column names, including both `dbt_lh_04_gold.*` and
`spark_lh_04_gold.*`.
