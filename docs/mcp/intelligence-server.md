# The intelligence MCP server

`ibm-watsonx-data-intelligence-mcp-server` is IBM's own package with 87 tools over [IBM Knowledge Catalog](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog) and [watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata) Intelligence. This page says how it is set up here, what it can do and which patches it needs. It is for readers who want an AI assistant to work with the catalog. Install it with the steps in [Installation and setup](../mcp/installation.md); the results of every tool call are on [Verification results](../mcp/verification.md).

The settings used on this page live in `.env`; the complete file is in the [Full .env example](../configure.md#full-env-example).

```text
server name   ibm-watsonx-data-intelligence-example
serverInfo    WXDI MCP Server 1.0.0   (package version 1.4.0)
protocol      MCP 2024-11-05, stdio JSON-RPC 2.0
runtime       .venv-intelligence, Python 3.12
launcher      scripts/mcp/launch-mcp ibm-watsonx-data-intelligence
log           /tmp/ibm-watsonx-data-intelligence-mcp-server.log
```

Install it with [`scripts/mcp/install-intelligence-venv`](installation.md#2-venv-intelligence-the-ibm-intelligence-server).
Live results per tool family: [Verification](verification.md#intelligence-server-87-tools).

---

## Why a separate venv

Two hard constraints:

- **Python 3.12 exactly.** The installer pins `--python 3.12`.
- **`fastmcp>=3.2` and `mcp>=1.28`**, which conflict with the main `.venv`'s
  dependency set.

So `.venv-intelligence/` is built and patched separately, and `launch-mcp`
`exec`s the binary out of it.

---

## How the launcher wires it up

`scripts/mcp/launch-mcp` sources the project `.env` and maps `WXD_*` keys onto
the `DI_*` variables the package expects. No credential is ever written into a
client config.

| `.env` key | exported as |
|---|---|
| `WXD_CPD_HOST` | `DI_SERVICE_URL` (with `https://` prepended if bare) |
| `WXD_API_KEY` | `DI_APIKEY` |
| `WXD_CPD_USERNAME` | `DI_USERNAME` (default `<cpd-admin-user>`) |
| `WXD_SSL_VERIFY` | `SSL_CONFIG_CA_BUNDLE_PATH`, with `SSL_CONFIG_MODE=custom_ca_bundle` |
| — | `DI_ENV_MODE=CPD`, `DI_CONTEXT=cpd` |

`DI_ENV_MODE=CPD` is what selects the Software code paths over the SaaS ones.
The launcher fails fast with a named error if the CA bundle is missing or
`WXD_API_KEY` is empty, rather than letting the server start and 401 later.

---

## The three compatibility patches

Package 1.4.0 was built against `mcp` 1.x. `uv` resolves `mcp` 2.1.1 and
`fastmcp` 4.0.2, and three things moved. The server still starts and still
lists all 87 tools — the failures only appear on real calls, which is why these
were found by verification rather than by installing.

`install-intelligence-venv` applies all three, each guarded by its own marker so
re-running reports `already patched — skipping`.

### 1. `McpError` — renamed *and* re-signatured

`app/core/middleware.py`

```python
from mcp import McpError                      # ImportError: mcp 2.x calls it MCPError
raise McpError(ErrorData(code=…, message=…))  # TypeError: MCPError(code, message, data)
```

Fixing only the import is not enough — the constructor changed too, and every
raise site then dies with
`MCPError.__init__() missing 1 required positional argument: 'message'`.
The patch installs a shim that accepts both call styles:

```python
from mcp import MCPError as _MCPError

def McpError(*args, **kwargs):
    """Accept the old McpError(ErrorData(...)) call style and the new signature."""
    if len(args) == 1 and not kwargs and hasattr(args[0], "code"):
        data = args[0]
        return _MCPError(data.code, data.message, getattr(data, "data", None))
    return _MCPError(*args, **kwargs)
```

### 2. `client_params.clientInfo` → `.client_info`

`app/shared/utils/client_detection.py`

In `mcp` 2.x, `InitializeRequestParams` fields are snake_case with camelCase
*aliases*: `client_info` (alias `clientInfo`), `protocol_version` (alias
`protocolVersion`). Attribute access on the alias raises.

The blast radius is wide, because `supports_rich_text_format()` is called by
every tool that formats output:

```text
list_business_terms_by_search_term  →  'InitializeRequestParams' object has no attribute 'clientInfo'
list_data_classes_by_search_term    →  'InitializeRequestParams' object has no attribute 'clientInfo'
get_my_workflow_inbox_tasks         →  'InitializeRequestParams' object has no attribute 'clientInfo'
```

Note the shape of the failure: `success: false` inside a **200 response**, not a
transport error. A client that only checks for exceptions sees nothing wrong.

### 3. `FastMCPValidationError` has no `.errors()`

`app/core/middleware.py`

The middleware routes both pydantic's `ValidationError` and fastmcp's — which
are unrelated classes — into a handler that calls `error.errors()`. So *any*
bad tool argument surfaced as:

```text
'ValidationError' object has no attribute 'errors'
```

An agent that mistypes a parameter gets no idea which one. After the patch:

```text
-32602  Parameter validation failed: 1 validation error for call[search_user_groups_roles]
        search_type
          Input should be 'user', 'group' or 'role' [type=literal_error, input_value='roles']
```

That message is what let the remaining verification round correct itself
without reading source.

---

## The 87 tools

| Family | Count | Tools |
|---|---|---|
| **Search & assets** | 9 | `search_asset`, `get_asset_details`, `search_data_source_definition`, `list_containers`, `find_container`, `search_connection`, `update_asset_metadata`, `dynamic_query_search`, `execute_gs_query` |
| **Glossary** | 6 | `explain_glossary_artifact`, `get_asset_glossary_artifacts`, `get_glossary_csv_schema`, `import_glossary_from_csv`, `list_business_terms_by_search_term`, `list_data_classes_by_search_term` |
| **Metadata import** | 8 | `create_metadata_import`, `list_connection_paths`, `execute_metadata_import`, `search_metadata_import`, `edit_metadata_import`, `delete_metadata_import`, `bulk_publish_assets`, `pause_resume_or_cancel_mdi_job_run` |
| **Metadata enrichment** | 12 | `create_or_update_metadata_enrichment_asset`, `execute_metadata_enrichment_asset`, `execute_metadata_enrichment_asset_for_selected_assets`, `execute_data_quality_analysis_for_selected_assets`, `execute_metadata_expansion_for_selected_assets`, `start_metadata_relationship_analysis`, `list_enrichment_categories`, `execute_term_generation`, `execute_advanced_profiling`, `get_metadata_enrichment_job_status`, `create_or_metadata_enrichment_asset_jobs`, `list_metadata_enrichment_asset_jobs` |
| **Data products** | 18 | `create_or_update_url_data_product`, `create_update_data_product_from_asset_in_container`, `add_delivery_methods_to_data_product`, `find_data_product_delivery_methods_based_on_connection`, `attach_business_domain_to_data_product`, `attach_url_contract_to_data_product`, `attach_contract_template_to_data_product`, `create_attach_custom_data_product_contract`, `publish_data_product`, `search_data_products`, `get_data_product_contract`, `get_data_product_details`, `list_data_product_contract_templates`, `list_data_product_business_domains`, `search_data_product_subscriptions`, `get_data_product_subscription_details`, `import_remote_assets_to_data_product_catalog`, `get_data_contract_test_results` |
| **Data protection** | 5 | `create_data_protection_rule`, `search_data_protection_rules`, `get_data_protection_rule_schema`, `get_policy_metrics`, `search_governance_artifacts` |
| **Data quality** | 5 | `get_data_quality_for_asset`, `list_data_quality_rules`, `run_data_quality_rule`, `create_data_quality_rule_from_sql_query`, `set_validates_data_quality_of_relation` |
| **Lineage** | 5 | `convert_asset_to_lineage_id`, `get_lineage_graph`, `search_lineage_assets`, `list_lineage_versions`, `get_lineage_comparison` |
| **Workflow** | 6 | `get_my_workflow_inbox_tasks`, `get_my_workflows`, `list_user_tasks_approval_data_for_artifact`, `perform_workflow_task_action`, `get_artifact_details`, `list_draft_artifacts` |
| **Text-to-SQL** | 5 | `get_semantic_model`, `create_asset_from_sql_query`, `generate_sql_query`, `enable_container_for_text_to_sql`, `check_if_onboarding_job_is_completed` |
| **Projects** | 4 | `create_project`, `add_or_edit_collaborator`, `add_asset_to_project`, `publish_asset_to_catalog` |
| **Reporting** | 2 | `generate_reporting_sql_query`, `execute_reporting_select_query` |
| **Connections** | 1 | `copy_connection` |
| **Users** | 1 | `search_user_groups_roles` |

---

## What is not available on this cluster

Three families return 404 because the backing service is not installed. The
tools are listed and callable; the endpoint behind them is not there.

| Family | Symptom | Why |
|---|---|---|
| **Data products** (18 tools) | `404 CATSV5124E: Catalog does not exist for given GUID or UID 'ibm-default-hub'` | Data Product Hub is not provisioned |
| **Lineage** (5 tools) | `404 Resource was not found` on `search_lineage_assets`, `convert_asset_to_lineage_id`, `list_lineage_versions` | the graph-query endpoints aren't available; the Manta scanner-service (OpenLineage ingest) is installed and works — see [Lineage on this cluster](../governance/lineage-options.md) |
| **Text-to-SQL / reporting** | `404` on `get_semantic_model`, `generate_reporting_sql_query` | the semantic-model service is not enabled |

`get_data_protection_rule_schema` works and returns the full rule JSON
specification even though no rules exist — it is a static schema document, and
a good first call when authoring a protection rule.

---

## Practical notes

- **`import_glossary_from_csv` covers only `category` and `glossary_term`.**
  Classifications and data classes must go through the UI or the REST API —
  see the `ikc-governance` skill and [Business terms and data classes](../governance/artifacts.md).
- **Argument names are not guessable.** `get_asset_details` takes
  `asset` / `catalog` / `project`; `get_asset_glossary_artifacts` and
  `get_data_quality_for_asset` take `asset_id_or_name` / `container_id_or_name` /
  `container_type`; `explain_glossary_artifact` takes only `artifact_name`.
  With patch 3 in place the error message names the field, so read it rather
  than guessing again.
- **`dynamic_query_search` enumerates `artifact_types`.** `asset` is invalid;
  it is `data_asset`, and the error lists all valid values.
- **`get_artifact_details` is workflow-scoped.** It searches drafts, so a
  published term returns "Could not find …". Use `explain_glossary_artifact` or
  `search_governance_artifacts` for published artifacts.
- **Names work in place of IDs** for containers, projects and assets, which is
  what makes these tools usable from a prompt at all.

Product documentation: [IBM Manta Data Lineage](https://www.ibm.com/docs/en/manta-data-lineage), [OpenLineage](https://openlineage.io/docs/).
