# Verification results

This page records what happened when every tool of the two MCP servers was called against a live Cloud Pak for Data 5.3 cluster on 4 September 2026: what worked, what failed and why. It is for readers who need proof before they rely on a tool, and nothing here is inferred from source code. Cluster names are placeholders. Read the [MCP overview](../mcp/index.md) first.

The settings used on this page live in `.env`; the complete file is in the [Full .env example](../configure.md#full-env-example).

Nothing here is inferred from source or from a tool listing.

!!! note "A dated snapshot"
    The engine ids above and below are the ones that existed on that day. Engines are
    re-provisioned under new ids; the current ones are `WXD_PRESTO_ENGINE_ID` /
    `WXD_SPARK_ENGINE_ID` in `.env` (`bin/demo setup` re-discovers them).

---

## A tool list is not a working server

Both servers negotiate MCP, report a `serverInfo` block, and return a complete
tool list *before* any credential is exercised. The IBM SaaS lakehouse server
lists 32 tools against CPD and then fails every call. The intelligence server
listed all 87 tools while three separate bugs made a third of them return
`success: false`.

The only evidence a server works is a tool call that comes back with data from
the cluster. That is what this page records.

---

## Summary

| | Lakehouse (own) | Intelligence (IBM) |
|---|---|---|
| Tools advertised | 33 | 87 |
| **Verified working against the cluster** | **25** | **26 called; all reachable families work** |
| Blocked by cluster configuration | 1 (`list_ingestion_jobs`) | 23 (Data Products 18, Lineage 5) |
| Not exercised — destructive or heavy | 7 | mutating tools not run |
| **Defects found and fixed** | **5** | **3** (patched at install) |

---

## Lakehouse server — 33 tools

`ibm-watsonx-data-lakehouse-example` · handshake returned
`{"serverInfo": {"name": "lakehouse-watsonxdata-lakehouse", "version": "2.0.0"}}` and
33 tools.

### Verified working

| Tool | Evidence |
|---|---|
| `list_engines` | `presto-01` RUNNING (starter), `spark-01` running; summary `{presto_count: 1, spark_count: 1}` |
| `get_engine_details` | `presto-01` — display name `ibmas-presto`, catalogs `hive_data, iceberg_data, wxd_system_data` |
| `list_catalogs` | `hive_data` (hive-hadoop2), `iceberg_data`, `wxd_system_data` with MDS URIs |
| `list_schemas` | 19 schemas in `iceberg_data`, including all four `dbt_lh_*` layers |
| `list_tables` | `dbt_lh_04_gold` → `gold_complaint_analysis`, `gold_machine_availability`, `gold_production_quality_kpi` |
| `describe_table` | `metricflow_time_spine` → `date_day date` |
| `execute_select` | `SELECT COUNT(*) FROM metricflow_time_spine` → `2922` in 4.2 s |
| `execute_insert` | 2 rows into a scratch table, state `FINISHED`, read back as `[[1,'alpha'],[2,'beta']]` |
| `execute_update` | `SET label='gamma' WHERE id=2` → read back as `[[1,'alpha'],[2,'gamma']]` |
| `create_schema` | created `lakehouse_mcp_verify`, confirmed via `list_schemas` |
| `add_columns` | added `note varchar`, confirmed via `describe_table` |
| `rename_column` | `note` → `note_renamed` |
| `rename_table` | `mcp_probe` → `mcp_probe_renamed`, confirmed via `list_tables` |
| `list_spark_applications` | 93 applications on `spark-01`; most recent `manufacturing-lakehouse-medallion`, Spark 4.0 |
| `get_spark_application_status` | full conf for `f617799a-…`, `s3a://iceberg-bucket/lakehouse_demo/app/load_medallion.py` |
| `stop_spark_application` | `{}` on an already-FINISHED application (no-op, no error) |
| `get_spark_history_server` | `state: stopped`, cores 1, memory 4G |
| `start_spark_history_server` | `state: starting` |
| `stop_spark_history_server` | round-tripped stopped → starting → stopped; left in its original state |
| `list_milvus_services` | services returned with status, gRPC/HTTPS endpoints, index type |
| `get_milvus_service` | full service detail |
| `list_integrations` | `databand944` (databand, active, `ibm-sales-sandbox.databand.ai`) |
| `get_integration` | same record by id |
| `get_ingestion_job` | endpoint reachable — unknown id returns `400 sql: no rows in result set` |
| `validate_lakehouse` | `dbt_lh_01_raw` 4 tables · `bronze` 4 · `silver` 5 · `gold` 3, plus engines, Milvus, integrations |

The write cycle ran in a scratch schema `lakehouse_mcp_verify` that was created and
dropped inside the same run. No project schema was touched.

### Blocked by cluster configuration

| Tool | Result |
|---|---|
| `list_ingestion_jobs` | `400 Spark ingestion error. No application endpoint is passed in.` for `presto-01`, for `spark-01`, and with an explicit `application_endpoint` parameter. Native ingestion is not configured on this cluster — [details](lakehouse-server.md#the-ingestion-gap) |

### Not exercised

Destructive or heavyweight against a shared demo cluster. Their endpoints are
confirmed present — `get_engine_details` lists `pause`, `resume`, `restart` and
`scale` among `presto-01`'s permitted `actions` — but no call was made.

`pause_presto_engine` · `resume_presto_engine` · `restart_presto_engine` ·
`scale_presto_engine` · `submit_spark_application` · `create_ingestion_job` ·
`delete_ingestion_job`

### Defects found and fixed

| # | Defect | Impact | Fix |
|---|---|---|---|
| 1 | `execute_insert` / `execute_update` returned the first `/v1/statement` response without following `nextUri` | **Statements never executed, and reported `"status": "success"`.** An INSERT into a non-existent schema returned success | `_run_statement()` polls to `FINISHED`/`FAILED` and raises otherwise |
| 2 | `create_schema` sent `{catalog_id, schema_name}` | every call 400 | body is `{name, custom_path}`; `custom_path` required and bucket-relative |
| 3 | `rename_table` sent `new_table_name` | every call 400 | body key is `name` |
| 4 | `rename_column` sent `new_column_name` | every call 400 | body key is `name` |
| 5 | `start_spark_history_server` POSTed with no body | `500 No content to map due to end-of-input` | sends `{cores, memory}` |

Plus one diagnostic fix: `_error_message()` preferred the API's generic
`message` ("Bad Request") over its `exception` field, hiding the field-level
validation text that identifies the actual problem.

---

## Intelligence server — 87 tools

`ibm-watsonx-data-intelligence-example` · handshake returned
`{"serverInfo": {"name": "WXDI MCP Server", "version": "1.0.0"}}` and 87 tools.

### Verified working

| Tool | Evidence |
|---|---|
| `list_containers` | `Medallion Manufacturing Data Catalog` (`3a891efc-…`), `Default`, projects `Medallion Manufacturing Lakehouse`, `ibmas-ingest-demo` |
| `find_container` | catalog resolved by name → id + URL |
| `search_connection` | `Medallion Lakehouse - watsonx.data` (`c7fafdbb-…`) |
| `list_connection_paths` | `/iceberg_data`, `/wxd_system_data` |
| `search_asset` | `silver_babtec_complaints` → `f191aa33-…` in the Medallion catalog |
| `dynamic_query_search` | same asset via `artifact_types: ["data_asset"]` |
| `get_asset_details` | usage block, last updated 2026-09-04 by `<cpd-admin-user>` |
| `get_asset_glossary_artifacts` | reached the asset; reported no glossary artifacts bound |
| `search_governance_artifacts` | `Betriebszustand`, `Betriebszustandsbeschreibung` with global ids |
| `list_business_terms_by_search_term` | `Maschinenstatus` with its full German description |
| `list_data_classes_by_search_term` | `MFG Werksnummer` with its codelist description |
| `explain_glossary_artifact` | `Betriebszustand` → artifact id, type, versioned URL |
| `get_glossary_csv_schema` | required columns `Name`, `Artifact Type` + optional set |
| `list_enrichment_categories` | 17 categories incl. `Fertigung`, `Qualität`, `Anlagen und Maschinen` |
| `search_metadata_import` | `Medallion Lakehouse - dbt Medallion Tables` (`b1694c40-…`) |
| `list_metadata_enrichment_asset_jobs` | empty list, no error |
| `list_data_quality_rules` | "No data quality rules found" |
| `get_data_quality_for_asset` | reached the asset; no DQ score computed yet |
| `get_my_workflow_inbox_tasks` | 0 tasks — "No tasks found in your inbox." |
| `get_my_workflows` | 0 workflows |
| `list_draft_artifacts` | 0 drafts (everything is published) |
| `search_data_protection_rules` | 0 rules, `success: true` |
| `get_data_protection_rule_schema` | full rule JSON specification |
| `get_policy_metrics` | 35 daily enforcement buckets, 2026-08-01 → 2026-09-04 |
| `search_user_groups_roles` | 11 roles; `<cpd-admin-user>` |
| `list_data_product_business_domains` | empty list, 200 |

### Blocked — service not installed on this cluster

| Tool | Result |
|---|---|
| `search_data_products`, `list_data_product_contract_templates` and the rest of the 18 data-product tools | `404 CATSV5124E: Catalog does not exist for given GUID or UID 'ibm-default-hub'` |
| `search_lineage_assets`, `convert_asset_to_lineage_id`, `list_lineage_versions` | `404 Resource was not found` — graph-query component unavailable; the Manta scanner-service (OpenLineage ingest) is installed and works — see [Lineage on this cluster](../governance/lineage-options.md) |
| `get_semantic_model`, `generate_reporting_sql_query` | `404 Resource was not found` |

`get_lineage_graph` validates its input before calling out
(`'probe' is not a valid lineage ID. Expected a 64-character hexadecimal string.`),
so it fails earlier than the rest of the family.

### Defects found and fixed

All three are version skew between package 1.4.0 and `mcp` 2.1.1 / `fastmcp`
4.0.2. Full detail: [the three compatibility patches](intelligence-server.md#the-three-compatibility-patches).

| # | Defect | Impact | Fixed by |
|---|---|---|---|
| 1 | `McpError` renamed to `MCPError` **and** re-signatured to `(code, message, data)` | every error path raised `TypeError` instead of reporting the error | shim in `install-intelligence-venv` accepting both call styles |
| 2 | `client_params.clientInfo` / `.protocolVersion` are `.client_info` / `.protocol_version` in `mcp` 2.x | every tool calling `supports_rich_text_format()` returned `success: false` inside a 200 — `list_business_terms_by_search_term`, `list_data_classes_by_search_term`, `get_my_workflow_inbox_tasks` and more | attribute rename patch |
| 3 | `FastMCPValidationError` routed to a handler calling pydantic's `.errors()` | every bad argument surfaced as `'ValidationError' object has no attribute 'errors'` | dedicated branch reporting the real message |

Before patch 2:

```text
list_business_terms_by_search_term  {"success": false,
  "error": "'InitializeRequestParams' object has no attribute 'clientInfo'"}
```

After:

```text
list_business_terms_by_search_term  {"success": true,
  "business_terms": [{"name": "Maschinenstatus", "artifact_id": "1e5799fe-…"}]}
```

The three patches were re-verified from a **clean rebuild** — `rm -rf
.venv-intelligence && scripts/mcp/install-intelligence-venv` — so the installer
is proven, not just the current tree.

---

## Configuration guard

`bin/demo mcp-check` counted only servers with a hardcoded endpoint in their
client config. Once both `-example` servers moved to reading `.env` at launch,
neither had one, and the guard failed with:

```text
no MCP server targets cpd-cpd-instance.apps.cluster.example.com
(the .env cluster) — MCP tools would operate on a different instance
```

A server with no endpoint of its own reads `.env` and therefore targets the
`.env` cluster by construction. `scripts/setup/check_mcp_cluster.py` now counts
those as active; the separate check that their *site label* still matches `.env`
is unchanged, and still catches a `-example` server left behind when `.env` is
repointed elsewhere.

```text
 [OK] active server(s): ibm-watsonx-data-intelligence-example,
                        ibm-watsonx-data-lakehouse-example
                        → cpd-cpd-instance.apps.cluster.example.com
      also configured, not used here: toronto
```

---

## Re-running this

```bash
bin/demo mcp-check                     # config guard
scripts/mcp/install-intelligence-venv  # re-apply patches, verify imports
```

Then handshake each server and call one real tool —
[the verify step in Installation](installation.md#6-verify) has the snippet.
`validate_lakehouse` (no arguments) and `list_containers` (no arguments) are the
cheapest end-to-end proofs for the two servers respectively.

Product documentation: [IBM watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata), [Apache Spark](https://spark.apache.org/docs/latest/), [dbt](https://docs.getdbt.com/), [IBM Manta Data Lineage](https://www.ibm.com/docs/en/manta-data-lineage), [OpenLineage](https://openlineage.io/docs/).
