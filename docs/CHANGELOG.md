# Changelog

Newest first. This page replaces the status and summary files that used to sit at the
repository root (see "Retired status files" at the bottom); their full text stays in git
history.

The settings used on this page live in `.env`; the complete file is in the [Full .env example](configure.md#full-env-example).

## 2026-12 - Documentation rebuilt on the shared docs standard

- The site now follows the page set shared with the sibling repository: Overview, What you need, Quick start, Configure,
  Check that it works, Stop and clean up and Troubleshooting come first; every other page sits under "Going deeper".
- Configure is generated from `docs/options.yml`, which is checked against `.env.example` in CI. The whole `.env` example
  and a configurator are on that page.
- Troubleshooting is one page in symptom format. It absorbs the old troubleshooting guide, the known issues and the
  troubleshooting parts of the FAQ. Precautions that nobody hit are marked "not observed".
- Old pages were merged or removed and keep their URL through redirects: Which repository? (now "Running both demos"),
  the getting-started pages, the pipeline guide, the lakehouse stack guide, the style guide and the internal story note.
- Wrong statements fixed: table names `bronze_opcua_component_states` and `raw_opcua_component_states`, the Gold
  materialisation (set per model, not one switch), OpenMetadata and Elasticsearch versions, the number of Metabase
  dashboards and charts, the shape of the dbt and Spark bronze models (no type casting), container names.
- Diagrams are drawn by `scripts/lineage.py` from `docs/lineage*.yml` in the family design; mermaid remains only for
  sequence and ER diagrams. SQL and Python shown on pages is included from the real files.
- Public-site clean-up: screenshots that showed a customer name or live engine ids were removed; real engine ids, the
  CPD admin user name, a site label and a legacy password were replaced by placeholders.

## 2026-11 — docker: show URLs and logins

- `bin/demo docker up --show-credentials` now prints service, URL, username and password for every local UI
  (Metabase, OpenMetadata, its Airflow, Marquez, Elasticsearch, Kafka add-on UIs) instead of pointing at `.env`;
  stdout only, so the password stays out of `logs/`.
- New `bin/demo docker up --show-urls` / `docker urls`: every published endpoint with host port, in-network
  name:port and live HTTP status. Read-only, no run lock.

## 2026-11 — IKC governance hardening and verified reload

Since PR #8. Verified live on 2026-11-10: reset, `bin/demo governance` (12/12 stages, 16m22s),
`governance check` 0 differences, `catalog --run --no-deep-keys` (44m10s): 35 assets / 684 columns, every column
with a data class, a business term and a description.

- Classifications in `04_data_classes.csv` are now the full `>>` path (a bare name was silently dropped on
  import); 22 classes carry a classification (Intern 15, Vertraulich 3, Mitbestimmungspflichtig 3, Freitext mit
  Personenbezugsrisiko 1).
- Four new data classes and four re-pointed term bindings: 96 data classes, 100 terms, 4 classifications,
  19 rules, 7 categories. 85 terms are bound to a class; 15 concept / KPI terms are unbound on purpose.
- `bin/demo governance`: publish gate (`IKC_PUBLISH_WAIT_SECONDS`, default 300) after categories,
  classifications and terms, exit 1 before the next stage even with `--keep-going`; data class link check with one
  repair pass; term relationships in ONE bulk request (15 s instead of about 4m45s, all 105 links land).
- `governance check` treats Related Terms / Synonyms as symmetric: a missing own link is a difference, an
  unexplained extra is a low-severity note.
- `build_artifacts.py` no longer overwrites the CSVs unless `--force-overwrite` (PR #9); `governance/design/*.json`
  stays historic and partial (18 of 96 classes, 75 of 100 terms).
- Reference runtimes updated (`docs/reference/durations.md`, `scripts/lib/runlog.py` seeds).
- `03-kafka/catalog_docs.yml` documents the Kafka-only objects for `document_catalog.py`.
- Catalog: Gen AI term assignment on by default (`WXD_CPD_MDE_LLM_TERMS=false` turns it off). After governance
  artifacts are deleted and re-created, `catalog --run --recreate-enrichment` is required (assets keep old ids).
- Docs: `help.sh`, `commands.md`, `env-vars.md`, `.env.example`, `clean-run.md`, `runbook.md`,
  `first-pipeline.md`, `CLAUDE.md`, `AGENTS.md` brought in line.

Not done / not verified: behaviour of Gen AI term assignment without the platform AI service; the deep key
analysis (`--relationships`) was not part of the verified run; data protection rules stay held back
(`06_data_protection_rules.json` absent); `reference_data` has no CSV; Gen AI suggestions stay below the 0.9
assign threshold, so terms come from data classes only; `governance --drop-only` once needed a second pass for
one category (not needed in the last reset); the `/v3/search` index can lag by one artifact.

## 2026-11 — One schema family per use case

- CPD cataloguing per build path: one project, an MDI + MDE for each of dbt, Spark and Kafka (base names
  `WXD_CPD_MDI|MDE`; per path `_DBT` / `_SPARK` / `_KAFKA`, default `<base>-dbt|-spark|-kafka`). Each MDI scopes its own
  three schemas (`*_02_bronze|03_silver|04_gold`); paths without schemas are skipped; `catalog --use-case` limits a
  run; `--publish` handles one path per run. `bin/demo status` and `catalog --status` show all three. Governance
  artifacts are unchanged (only table names moved).
- Spark OpenLineage namespace now defaults to `WXD_SPARK_SCHEMA` (`spark_lh`) instead of `watsonxdata-spark` or the
  dbt value, so Marquez/Manta keep dbt (`dbt_lh`) and Spark apart. `OPENLINEAGE_SPARK_NAMESPACE` still overrides.
  Metabase and OpenMetadata ingestion stay dbt-only (`WXD_SCHEMA`, `^dbt_lh_.*`).

- Kafka add-on moved to a top-level `03-kafka/` folder (was `scripts/kafka/` + `docker/kafka-compose.yml`
  + `docker/kafka/connect-plugins`). `bin/demo kafka` now starts the stack through the `kafka-compose`
  wrapper (the compose file needs the `KAFKA_MDS_*` / `KAFKA_MINIO_*` host variables it sets). Verified
  live: all four `kafka_lh_02_bronze.bronze_*` tables equal the raw tables.

- Eleven schemas, the layer number inside the name: `dbt_lh_` and `spark_lh_` × `01_raw`, `02_bronze`,
  `03_silver`, `04_gold`, plus `kafka_lh_` × `02_bronze`, `03_silver`, `04_gold` (Kafka has no raw layer).
  The prefixes live in `.env` (`WXD_SCHEMA`, `WXD_SPARK_SCHEMA`, `WXD_KAFKA_SCHEMA`); the layer suffixes are derived.
- Table names are identical in all three paths and carry the source system:
  `raw_|bronze_|silver_` + `sap_production_orders | sap_operations | babtec_complaints | opcua_component_states`;
  gold stays `gold_production_quality_kpi`, `gold_complaint_analysis`, `gold_machine_availability`.
- Kafka shift left: the Connect sink writes `bronze_<source>` straight into `kafka_lh_02_bronze`;
  `merge_medallion.py` only `MERGE INTO`s silver and gold (de-duplicating by highest Kafka offset) and never
  writes bronze. `kafka_oss_raw_*` and `shift_left_kafka` are retired.
- Spark has its own raw: `bin/demo ingest --target spark` loads `spark_lh_01_raw` from the same uploaded CSVs;
  `load_medallion.py` only reads it.
- Removed: the `WXD_RAW_SOURCE=raw|kafka` dbt switch and `WXD_KAFKA_MERGE_BRONZE_SCHEMA` (the bronze schema is
  `WXD_KAFKA_SCHEMA`). `merge_state` now lives in the silver schema.
- Old cluster schemas (`lakehouse_demo_*`, `lakehouse_spark_*`, `shift_left_kafka*`) are not touched by the
  code; rebuild with `bin/demo reset` then `bin/demo run-all`.
- CPD metadata import: one MDI whose scope is the three dbt schemas (`dbt_lh_02_bronze`, `_03_silver`,
  `_04_gold`), not the whole `iceberg_data` catalog. An existing MDI whose stored scope differs is now rewritten in
  place (`PATCH /v2/metadata_imports/{id}`, same id, enrichment binding kept) instead of only warned about.

## 2026-11 — CSV → Iceberg parity check, `TagesDatum` shift fixed

- Full Kafka reload (clean tables, topics, subjects, groups; re-produce 75,377 rows) verified live:
  all four `shift_left_kafka.kafka_oss_raw_*` tables equal the CSVs and the cpdctl raw tables.
- Bug found and fixed: `csv_to_seeds.py` dropped the always-empty `Abschlussdatum` column, so cpdctl
  (which maps columns by position) loaded `TagesDatum` into `raw_sap_production_orders.abschlussdatum`.
  The seed now keeps all 23 columns; `cpdctl_ingest.py` refuses to load a seed whose header differs
  from `TABLE_SCHEMAS`. Bronze/silver/gold are unaffected (both columns are excluded); `dbt build` passes.
- `docs/kafka.md`: verified full-reload order and a stalled-sink troubleshooting row (restart the
  Connect worker after recreating the control topic).

## 2026-10 — Optional Kafka add-on

- New [Kafka add-on](kafka.md): Kafka Connect writes typed Avro rows straight into the watsonx.data
  MDS Iceberg REST catalog (`shift_left_kafka.kafka_oss_raw_*`); no fixture catalog, no `register_table`.
- dbt: `WXD_RAW_SOURCE=raw|kafka` switches the bronze source schema (`bronze_sources.yml`);
  default `raw` is unchanged. New optional `.env` keys `WXD_KAFKA_SCHEMA`, `KAFKA_BOOTSTRAP_SERVERS`,
  `SCHEMA_REGISTRY_URL`, `KAFKA_CONNECT_URL`, `WXD_MDS_REST_URI`, `WXD_ICEBERG_WAREHOUSE`.
- Not yet verified live end to end.

## 2026-10 — Hardening rounds 1 and 2

Goal: make `bin/demo` safe to re-run, safe to interrupt, and honest about what it did.
Commands and flags are documented in [CLI commands reference](reference/commands.md); the
usage text lives in `scripts/cli/help.sh`.

**Re-runnable pipeline**

- `run-all` has a stage table and `--plan`, `--from/--until/--only/--skip/--redo`,
  `--resume`, `--with` and `--keep-data`. `bin/demo status` shows the last result per stage
  (`scripts/setup/status_dashboard.py`; `--no-live` skips the cluster probes).
- `upload` and `ingest` keep skip manifests in `.state/` (git-ignored) and do not redo
  unchanged work.
- `reset` has granular `--keep-*` options. `--keep-data` keeps the uploads and the raw
  Iceberg tables. Reset verifies what it deleted.

**Safety**

- A run lock (exit 75 when another run holds it) and signal handling (exit 130/143/129).
  Read-only commands do not take the lock.
- Strict exits: `catalog --strict` (exit 3/4), strict reporting exits. `catalog` adopts a
  foreign object only with `--adopt-foreign` and marks objects it owns.
- `reporting-db --drop`, `datastage-demo --drop/--yes`. `spark submit` is a dry run unless
  `--submit` is given.
- The API key is never minted implicitly: `token` needs `--allow-rotate` to rotate it.
- `docker/docker-compose.yml` binds to loopback only. Metabase takes its first-run password
  from `MB_SETUP_PASSWORD`.

**Environment**

- Shared TLS trust for every Python client (`scripts/lib/tls.py`).
- `oc` runs against a private kubeconfig built from `.env`, so the caller's `oc` context is
  never used or changed (`scripts/lib/oc_env.py`).
- The Presto and Spark connection JSONs are generated from the live API
  (`scripts/setup/build_presto_json.py`); the UI export is only a fallback.
- `setup` checks the input data first (step 0), runs a first-run wizard on a blank
  checkout, and verifies the cpdctl download by checksum.

**Documentation**

- One bootstrap story: [Installation](requirements.md) and
  [First pipeline run](quickstart.md) are canonical; `README.md` is the only root
  entry and links to them (the former `SETUP.md` and `RUNBOOK.md` were folded into these pages). Architecture, operations and lineage pages follow
  the code (lock exit 75, private kubeconfig, generated connection JSONs, `--submit`,
  loopback-only compose, `MB_SETUP_PASSWORD`, `openlineage-dbt` 1.54).

**Cleanup in this round**

- Removed the superseded 7-tool `scripts/codex-mcp/watsonxdata-validator-mcp.py`; the Codex
  setup test now starts `scripts/mcp/watsonxdata-validator-mcp.py`.
- Removed the stale `watsonx_data/instance_details.spark.json` export (another engine and
  instance id; setup never read it) and the unreferenced `medium-draft/download.png`.
- `.gitignore` now also covers `.claude/workflows/`, `.claude/settings.local.json`,
  `*.bak`, `*.orig`, `*.tmp`.

## 2026-09 — Refactoring (September 2)

Archived from `CHANGES.md`, `REFACTORING_SUMMARY.md` and `PROJECT_COMPLETION_SUMMARY.md`:

- Scripts were renamed away from the numbered `00x_` names and later grouped under
  `scripts/{setup,data,ingest,spark,lineage,cleanup}/`. `03a_upload_spark_assets.py` became
  the data uploader (its job is the cpdctl CSV upload, not Spark); the CSV-to-seed conversion
  moved out of `bin/demo setup` into its own script; `01_bootstrap_watsonxdata.py` (dbt
  creates the schemas) and the `04_ingest_with_cpdctl.py` shim were removed.
- Commands got purpose-driven names (`upload`, `ingest --wait`, `dbt`, `governance`,
  `catalog`). The workflow is upload, then ingest, then dbt.
- The MkDocs site was redesigned (Material theme, nav sections, styleguide) and builds
  cleanly; the site is built in CI (`.github/workflows/docs.yml`) and `site/` is not tracked.

## Retired status files

Deleted from the repository root in the 2026-10 cleanup; each had no inbound reference
outside this group and was a one-time status report. Recover with `git show <commit>:<file>`
from any commit before this one.

| File | What it was |
|---|---|
| `CHANGES.md`, `REFACTORING_SUMMARY.md`, `PROJECT_COMPLETION_SUMMARY.md` | September 2 refactoring reports (summarised above) |
| `MKDOCS_BUILD_STATUS.md`, `DOCUMENTATION_ENHANCEMENTS.md` | one-time MkDocs validation and redesign notes |
| `RECOMMENDED_WORKFLOW.md` | an early pipeline walkthrough; superseded by [first pipeline run](quickstart.md) and `run-all` |
