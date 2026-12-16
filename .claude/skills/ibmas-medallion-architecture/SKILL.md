---
name: ibmas-medallion-architecture
description: "Use when explaining or reasoning about the Bronze/Silver/Gold medallion pattern in this repo (dbt as the primary path, Spark as the optional alternative, cpdctl for raw ingestion, DataStage as a lineage demo), or when you need to know what a WXD_* env var means and what derives it. Triggers on phrases like: 'medallion layer', 'bronze silver gold', 'which schema', 'what does WXD_ mean', 'env var glossary', 'compare the paths', 'schema naming'."
---

# Medallion Architecture Reference

## Overview

One Bronze -> Silver -> Gold pipeline for manufacturing data (SAP production orders and operations,
Babtec complaints, OPC-UA component states), written as Iceberg/PARQUET tables into the `iceberg_data`
catalog on MinIO and queried through Presto.

| Path | Engine | Schemas | Entry point |
|---|---|---|---|
| **cpdctl** (raw ingestion) | watsonx.data Spark ingestion | `dbt_lh_01_raw` (`WXD_INGEST_SCHEMA`) | `bin/demo ingest` -> `scripts/ingest/cpdctl_ingest.py` |
| **dbt** (primary) | Presto | `dbt_lh_{02_bronze,03_silver,04_gold}` | `bin/demo dbt run` |
| **Spark** (optional) | watsonx.data Spark engine | `spark_lh_{01_raw,02_bronze,03_silver,04_gold}` (`WXD_SPARK_SCHEMA`; raw copied from the ingested tables) | `bin/demo spark submit` (dry run unless `--submit`) |
| **DataStage** (lineage demo, optional) | DataStage flow reading dbt's `bronze_babtec_complaints` | writes `silver_complaints_status_summary` | `bin/demo datastage-demo` |

There is no Confluent path and no DataStage medallion in this repo. Raw tables are never loaded with
`dbt seed`: `01-dbt/seeds/raw_*.csv` are upload inputs for `bin/demo upload` / `ingest`.

| Layer | Models | Role |
|---|---|---|
| raw | (cpdctl-created tables `raw_*`) | untouched source columns |
| bronze | `bronze_{production_orders,operations,complaints,component_states}` | type cast + `_ingested_at` |
| silver | `silver_*` (same four entities) | cleaned, enriched |
| gold | `gold_production_quality_kpi` (table), `gold_complaint_analysis`, `gold_machine_availability` (views) | marts; materialization set per model (`WXD_GOLD_MATERIALIZED` is only the folder default) |

Gold sums must match between dbt and Spark exactly; row counts do not prove it (compare with `EXCEPT`).
Schema prefixes differ per path on purpose so the paths coexist in one catalog.

---

## Env var glossary (what derives what)

Source of truth: `.env` (git-ignored), bootstrapped by `bin/demo setup` (`scripts/setup/prepare_env.py`).
A blank system needs only `WXD_OPENSHIFT_API`, `WXD_OC_USER`, `WXD_OC_PASSWORD`; everything else is derived
from the cluster, including both connection JSONs (built by `scripts/setup/build_presto_json.py` from the
zen-data and `/lakehouse/api/v3` APIs; the UI export is only the fallback without `oc`). The complete
reference is `docs/reference/env-vars.md`.

### Presto / dbt core
| Var | Meaning | Derivation |
|---|---|---|
| `WXD_HOST` / `WXD_PORT` | Presto engine route host / 443 | AUTO from `instance_details.json` (`engine_host`/`engine_port`); **drifts** when the engine is re-provisioned - re-run `bin/demo setup` |
| `WXD_INSTANCE_ID` | watsonx.data instance id | AUTO from the zen-data service-instance list (`addon_type: watsonx-data`); sent as `AuthInstanceId` / `LhInstanceId` |
| `WXD_PRESTO_ENGINE_ID` | Current Presto engine id | AUTO from `/lakehouse/api/v3/presto_engines`; no script carries a default; the `wxdengine` CR name differs, trust the API |
| `WXD_USER` | Presto username, `ibmlhapikey_<user>` (dbt default `ibmlhapikey_cpadmin`) | default |
| `WXD_API_KEY` | CPD API key = the Presto password | **SECRET**; kept while it authenticates; minted only by `bin/demo setup --rotate-api-key`, `rotate`, or `token --allow-rotate` / `--refresh-key` (never as a side effect) |
| `WXD_CATALOG` | Iceberg catalog | default `iceberg_data` |
| `WXD_SCHEMA` | Schema prefix for dbt | default `dbt_lh` |
| `WXD_{RAW,BRONZE,SILVER,GOLD}_SCHEMA` | Per-layer override | optional, else `{WXD_SCHEMA}_<layer>` |
| `WXD_GOLD_MATERIALIZED` | Folder default for gold models, `table` or `view` (default `view`); a model's own `materialized` config wins over it | default |
| `WXD_SSL_VERIFY` | `false`, or a CA bundle path | resolved by `scripts/lib/tls.py`; default `certs/watsonxdata-ca.pem`, then the OS store |

### CPD / OpenShift
| Var | Meaning |
|---|---|
| `WXD_CPD_HOST` | Software Hub route hostname (decides which MCP server is active) |
| `WXD_CPD_AUTH_URL` | `/icp4d-api/v1/authorize` - bearer-token endpoint |
| `WXD_CPD_PASSWORD` | cpadmin password; read from the platform secret via `oc` when unset |
| `WXD_OPENSHIFT_API` / `WXD_OPENSHIFT_CONSOLE` | `https://api.<domain>:6443` / console route |
| `WXD_OPENSHIFT_NAMESPACE` | CPD namespace (derived from the CPD host); where the `wxd*`/`wkc*`/`datastage*` CRs live |
| `WXD_OC_USER` / `WXD_OC_PASSWORD` / `WXD_OC_TOKEN` | The `oc` login, used only for the private `.state/kubeconfig` (`scripts/lib/oc_env.py`). The password is the one value setup cannot discover; `WXD_OC_TOKEN` replaces user + password |
| `WXD_OPENSHIFT_CA` | optional CA bundle for the API/OAuth route; else pinned on first contact in `.state/ocp-ca.<host>.pem` |
| `WXD_CPD_PROJECT`, `_CATALOG`, `_CONNECTION`, `_DSD`, `_MDI`, `_MDE`, `_PG_CONNECTION`, `_PG_DSD` | Names of the CPD objects the provisioner creates/adopts; a fresh `.env` derives them from `DEMO_NAME`. Objects carry `[owner:<DEMO_NAME>]` |

### Spark
| Var | Meaning |
|---|---|
| `WXD_SPARK_ENGINE_ID` | The watsonx.data-registered Spark engine id in `/lakehouse/api/v3/spark_engines/<id>`, built into `spark_details.json`. Drifts; never trust a remembered id. Distinct from the `AnalyticsEngine` CR |
| `WXD_SPARK_APPLICATIONS_ENDPOINT` | REST URL job submission POSTs to |
| `WXD_SPARK_BEARER_TOKEN` | **SECRET**, ~12 h; `bin/demo token --export` refreshes it from the API key |
| `WXD_SPARK_DRY_RUN` | default `true`; a `.env` value alone never submits - `bin/demo spark submit --submit` does |
| `WXD_SPARK_{CATALOG,SCHEMA,...}` | Spark's own schema namespace, separate from dbt's |

### Reporting PostgreSQL
| Var | Meaning |
|---|---|
| `WXD_REPORTING_PG_HOST` / `_PORT` / `_DB` / `_USER` / `_PASSWORD` | The reporting PostgreSQL deployed by `bin/demo reporting-db` (namespace `cpd-postgres`) |
| `WXD_REPORTING_PG_SCHEMA` / `_ZONE_SCHEMA` | IKC reporting schema and the zone the demo project/catalog are mapped to |
| `WXD_REPORTING_TENANT_ID` | Reporting tenant, default `999` (CPD's single tenant) |

See `ibmas-dbt-medallion-modeling`, `ibmas-watsonxdata-engine-control` and `ibmas-watsonxdata-rest-api` for
the per-path and per-engine detail.
