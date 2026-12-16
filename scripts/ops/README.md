# Cleanup Scripts

Drop the raw Iceberg schema before a re-ingestion. For a full wipe use `bin/demo reset`.

## Scripts

| Script | Purpose | Usage |
|--------|---------|-------|
| `drop_schema.sh` | Drop the raw schema only (every table in it, then the schema) | `bash scripts/ops/drop_schema.sh [--dry-run] [--yes]` |

## Quick Start

```bash
bash scripts/ops/drop_schema.sh --dry-run   # list the schema and its tables, drop nothing
bash scripts/ops/drop_schema.sh             # asks for the word DELETE
bin/demo ingest --wait

bin/demo reset --dry-run                        # the full wipe: inventory only
```

To reload the raw tables you usually do not need this script: `bin/demo ingest --force` does
DROP + load per table, and plain `bin/demo ingest` skips tables that already match.

## drop_schema.sh

### Options

| Option | Meaning |
|--------|---------|
| `--dry-run` | Print schema and tables, drop nothing, never prompts |
| `--yes`, `-y` | Skip the typed `DELETE`. Required when stdin is not a terminal - a piped run is refused without it |

An unknown option exits 2.

### Which schema

Read from `.env` (an exported value wins): `WXD_INGEST_SCHEMA`, else `${WXD_SCHEMA}_raw`
(`WXD_SCHEMA` default `dbt_lh`), in catalog `WXD_CATALOG` (default `iceberg_data`).
Names that are not plain identifiers are refused.

### How it drops

It does **not** use dbt and not `DROP SCHEMA ... CASCADE`. It connects to Presto with `prestodb`
(`WXD_HOST`, `WXD_PORT`, `WXD_USER`, `WXD_API_KEY`, `WXD_INSTANCE_ID`; TLS through
`scripts/lib/tls.py`) and runs `SHOW TABLES` -> `DROP TABLE IF EXISTS` for each -> `DROP SCHEMA IF EXISTS`,
then reads `SHOW SCHEMAS` back. Each statement is retried (the Presto authenticator sometimes
answers a random 500 while the engine is RUNNING).

Exit codes: **0** the schema is gone (or never existed), **1** the drop failed, could not be
verified, or the run was refused (no `.env`, no `.venv`, non-interactive without `--yes`, answer
other than `DELETE`), **2** bad option.

### What is not dropped

Bronze, silver and gold (`dbt_lh_02_bronze`, `_silver`, `_gold`), anything outside the raw
schema, local files, Docker volumes, dbt artifacts, and the upload/ingest manifests in `.state/`.
After a drop, `bin/demo ingest` sees the missing tables and loads them again.

### Prerequisites

- `.env` and `.venv` from `bin/demo setup`
- A working Presto connection (`bin/demo dbt debug`) and `DROP SCHEMA` rights on the catalog

## bin/demo reset

`bin/demo reset` is the full teardown and has its own gate (typed `DELETE`, one prompt). It drops
the dbt schemas with the project's `drop_demo_schemas` dbt macro
(`01-dbt/macros/drop_demo_schemas.sql`), not with this script, and reads the result back.
All options, what it never touches, and the verify verdicts: `bin/demo help reset`.

| Command | What it drops |
|---------|---------------|
| `bash scripts/ops/drop_schema.sh` | The raw schema only |
| `bin/demo reset` | dbt and Spark schemas, IKC subtree, CPD catalog/project/connections/DSDs, reporting PostgreSQL, Docker volumes, generated files and `.env` (backed up); `.venv` only with `--wipe-venv`. Only objects with this demo's owner marker are deleted |
| `bin/demo reset --dry-run` | Nothing; prints the inventory |
| `bin/demo reset --keep-data` | Like `reset`, but keeps the uploaded seeds, `.env` and the ingested raw tables (`${WXD_SCHEMA}_raw` / `WXD_INGEST_SCHEMA`). Rebuild: `bin/demo run-all --from setup --skip upload --skip ingest` |
| `bin/demo reset --keep-upload` | Keeps `01-dbt/seeds/raw_*.csv`, `bin/cpdctl` and `.env`. Rebuild: `bin/demo run-all --from setup --skip upload` |
| `bin/demo reset --keep-remote --keep-docker` | Nothing on the cluster and no volumes: local files only |
| `bin/demo reset --keep-wxd` (alias `--skip-wxd`) | Keeps **only** the dbt schemas; Spark, IKC, CPD, reporting and Docker are still deleted - not a local-only reset |

`reset` never touches MinIO objects, running Spark applications or Manta lineage.

## Recommended workflow

Data changed, columns unchanged:

```bash
bin/demo upload            # changed files only
bin/demo ingest --wait     # tables whose CSV changed are dropped and reloaded
bin/demo dbt run --threads 1
```

Raw schema must start empty: `bash scripts/ops/drop_schema.sh`, then the commands above.
Columns added/removed/renamed: edit the models, or `bin/demo reset` and run `bin/demo run-all`.

## Gotchas

- **No undo**: dropped tables are gone until re-ingested.
- **Schema name is dynamic**: check `grep '^WXD_SCHEMA=\|^WXD_INGEST_SCHEMA=' .env` first.
- **Locks**: a running query on a table in the schema can make a drop wait; kill it with
  `CALL system.runtime.kill_query(query_id => '...')`.

## features.py (`bin/demo features`) - semantic layer, OpenTelemetry and Manta lineage (enable / disable)

Not part of `bin/demo run-all`. Drives the REST API behind the watsonx.data UI **Configurations** page
(`/lakehouse/api/v3`, header `AuthInstanceId`); every value comes from `.env`. Needs the VPN / cluster route.
Page with screenshots: `docs/operations/watsonx-data-features.md`.

```bash
bin/demo features                                   # status, read-only
bin/demo features enable  --dry-run                 # print what would happen
bin/demo features enable  [--only semantic,otel,lineage]
bin/demo features disable [--only ...] [--yes]      # asks for DISABLE
```

| Feature (UI tile) | `enable` | `disable` |
|---|---|---|
| `semantic` (Semantic layer integration) | `POST /sal_integration {"trial_plan":false,"apikey":<WXD_API_KEY>,"engine_id":<presto>}` after the engine is RUNNING; polls `GET /sal_integration` to `active`. If it ends `failure` (hidden leftover catalog `SAL integration <instance>` from an earlier registration, `cascade_delete` 403), it deletes that catalog (id from the error text) and its category, removes the entry and registers once more | `DELETE /sal_integration` and the registration's category |
| `otel` (OpenTelemetry) | deploys a Prometheus (remote-write receiver) into its own namespace `lakehouse-otel` (`docker/ocp/05-otel-prometheus.yaml`, owner label), `POST /otel/test_connection`, `POST /otel/tools` (prometheus), `POST /otel/diagnostics` metrics. The operator restarts the Presto engine with a collector sidecar (~5-10 min); done when `/otel/collector_status` = `running` and Presto series with a fresh sample are in that Prometheus | disassociates metrics, deletes the tool and the namespace (only with our owner label); the engine restarts again |
| `lineage` (IBM Manta data lineage) | `PATCH /integrations/manta563 {"state":"active"}`; repairs the scanner worker's empty guarded RabbitMQ queue if that is what keeps it crash-looping; `--resend` re-sends dbt / Spark / Kafka lineage and reads the graph back per use case | `PATCH /integrations/manta563 {"state":"inactive"}`; events and graph stay (no API deletes them) |

Traps found while building it:

- `POST /otel/test_connection` takes `tool_type` (not `type`), while `POST /otel/tools` takes `type`. The Prometheus
  endpoint must be the **remote-write** URL (`.../api/v1/write`); the test POSTs to it and a plain base URL answers 400
  "Method not allowed". Metrics may go to prometheus/instana/cortex, traces only to instana, logs nowhere.
- Associating a diagnostic returns 201 at once, but nothing runs until the operator has rewritten
  `ibm-lh-otel-collector-config-cm` and restarted the Presto pod (status goes `not running` -> `updating` -> `running`).
- The UI API times out under load; the script retries (4x) and reads are idempotent.

Originals are stored in `.state/features.json` (mode 0600).

## ru_metrics.py (`bin/demo ru-metric`)

RU / VPC / MAU licence metering per service and in total, from the IBM License Service and the Usage
Metering Service. `bin/demo ru-metric` (text), `ru-metric check` (availability + URLs),
`ru-metric monitor [--open]` (HTML page in `.state/ru-metrics.html`; `--serve` = live page with a Connection form;
`--api/--user/--password-stdin` = another cluster). Licence knowledge (the three LIs, ratios, supporting
programs, which program is bundled / supporting / not counted) lives in `ru_licence_terms.py`; the page template is `ru_metrics_page.html`. Read-only. Details:
`bin/demo help ru-metric`, `docs/reference/commands.md`.
