# The lakehouse MCP server

`scripts/mcp/watsonxdata-validator-mcp.py` is the MCP server written in this repository: 33 tools over the [watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata) v3 REST API on CPD, with no IBM package behind it. This page lists what the tools do and how they behave. It is for readers who want an AI assistant to manage engines and tables. Set it up with [Installation and setup](../mcp/installation.md); see the [MCP overview](../mcp/index.md) first.

The settings used on this page live in `.env`; the complete file is in the [Full .env example](../configure.md#full-env-example).

```text
server name   ibm-watsonx-data-lakehouse-example
serverInfo    lakehouse-watsonxdata-lakehouse 2.0.0
protocol      MCP 2024-11-05, stdio JSON-RPC 2.0
runtime       any python3 >= 3.9, standard library only (picked by launch-mcp)
base URL      https://{WXD_CPD_HOST}/lakehouse/api/v3
```

Everything below was executed against
`cpd-cpd-instance.apps.cluster.example.com` on 4 September 2026.
Tool-by-tool results: [Verification](verification.md#lakehouse-server-33-tools).

---

## Why it exists

IBM does publish a watsonx.data MCP server — `ibm-watsonxdata-mcp-server`, 32
tools, registered here as `ibm-watsonx-data-lakehouse-toronto`. It is **SaaS
only**. Against CPD it negotiates MCP happily, lists all 32 tools, and then
fails every single call with `Provided API key could not be found`: it
authenticates through IBM Cloud IAM and addresses the instance by `crn:`, and a
CPD deployment has neither.

So this server exists to do on CPD what that one does on SaaS: ZenApiKey or
bearer auth, `AuthInstanceId` header, the `/lakehouse/api/v3` paths that a
Software install actually serves.

---

## Design

Four properties, all deliberate:

**No dependencies.** `base64`, `json`, `os`, `pathlib`, `re`, `ssl`, `sys`,
`time`, `urllib`. Nothing to install, nothing to pin, no venv to keep in sync
with the main one — which matters because the intelligence server's dependency
tree conflicts with `requirements.txt`.

**Reads `.env` directly.** `_load_env()` parses the project `.env` at import,
then `ENV = {**_load_env(), **os.environ}` lets a real environment variable win.
Credentials are never copied into a client config, so they cannot go stale, and
the server cannot be pointed at a cluster other than the one `.env` names.

**One HTTP path.** Every tool goes through `_request()`, so the CA bundle,
the auth header, the `AuthInstanceId` header and HTTP-error unwrapping are
written once. An HTTP error is turned into a structured
`{"error": true, "status_code": …, "error_details": …}` dict and raised by
`_require_ok()` as a `RuntimeError` the MCP layer reports as `isError`.

**Handlers are plain functions.** The `TOOLS` registry maps a name to
`{description, schema, handler}`, and `_handle()` calls the handler with
`**arguments`. A tool is a normal Python function — importable and testable
without speaking MCP:

```python
import importlib.util
spec = importlib.util.spec_from_file_location("v", "scripts/mcp/watsonxdata-validator-mcp.py")
m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)

m.list_schemas("iceberg_data", "presto-01")
m.validate_lakehouse()
```

---

## Authentication

```python
def _authorization() -> str:
    ...
    if api_key := (ENV.get("WXD_CPD_API_KEY") or ENV.get("WXD_API_KEY", "")).strip():
        return f"ZenApiKey {base64(user:api_key)}"
    if token := ENV.get("WXD_SPARK_BEARER_TOKEN", "").strip():
        return f"Bearer {token}"
```

**ZenApiKey first, Bearer only as a fallback.** Both are accepted by
`/lakehouse/api/v3` and every tool on this server was verified over both, but
the bearer token is a JWT that **expires** and the API key does not. Preferring
the token — as this server originally did — means the whole server starts
returning 401 some hours after the last `bin/demo rotate`, while a valid API key
sits unused two lines away in the same `.env`.

Every request also carries `AuthInstanceId: {WXD_INSTANCE_ID}`. Omitting it is
a 401 that looks exactly like a bad credential.

TLS: `WXD_SSL_VERIFY` is a path to the CA bundle, or the literal `false` /
`0` / `no` to disable verification entirely (`_ssl_context()`).

---

## The tools

### Engines — 6

| Tool | Required arguments |
|---|---|
| `list_engines` | — (optional `engine_type`: `presto` \| `spark`) |
| `get_engine_details` | `engine_id`, `engine_type` |
| `pause_presto_engine` | `engine_id` |
| `resume_presto_engine` | `engine_id` |
| `restart_presto_engine` | `engine_id` — **terminates active queries** |
| `scale_presto_engine` | `engine_id`, `coordinator_node_type`, `coordinator_quantity`, `worker_node_type`, `worker_quantity` |

`list_engines` returns a merged Presto + [Spark](https://spark.apache.org/docs/latest/) list with a `summary` block:

```json
{"engines": [{"engine_id": "presto-01", "type": "presto", "status": "RUNNING", "size_config": "starter"},
             {"engine_id": "spark-01",  "type": "spark",  "status": "running"}],
 "summary": {"presto_count": 1, "spark_count": 1, "total_count": 2}}
```

The engine id drifts across restarts. Read it from `list_engines`; do not hardcode it.

### Catalogs, schemas, tables — 4 read + 4 DDL

| Tool | Required arguments |
|---|---|
| `list_catalogs` | — |
| `list_schemas` | `catalog_name`, `engine_id` |
| `list_tables` | `catalog_name`, `schema_name`, `engine_id` |
| `describe_table` | `catalog_name`, `schema_name`, `table_name`, `engine_id` |
| `create_schema` | `catalog_id`, `schema_name`, `engine_id` (optional `custom_path`) |
| `add_columns` | `catalog_name`, `schema_name`, `table_name`, `columns`, `engine_id` |
| `rename_column` | + `column_name`, `new_column_name` |
| `rename_table` | + `new_table_name` |

`columns` is a list of `{"name": …, "type": …, "comment": …}`.

!!! info "There is no `create_table` or `drop_*`"
    The DDL surface is deliberately partial: create a schema, evolve columns,
    rename. Creating and dropping tables belongs to [dbt](https://docs.getdbt.com/) (`bin/demo dbt run`) or
    the ingestion path, which is where the medallion model is defined. Dropping
    a schema is not exposed at all, and `execute_select` rejects anything that
    is not a `SELECT`, so this server cannot delete data.

### SQL — 3

| Tool | Required arguments | Guard |
|---|---|---|
| `execute_select` | `sql`, `catalog_name`, `schema_name`, `engine_id` | must start with `SELECT`; single statement; `LIMIT` injected (default 100, capped 500) |
| `execute_insert` | same | must start with `INSERT`; single statement |
| `execute_update` | same | must start with `UPDATE`; single statement |

### Spark — 7

| Tool | Required arguments |
|---|---|
| `list_spark_applications` | `engine_id` (optional `state`) |
| `get_spark_application_status` | `engine_id`, `application_id` |
| `submit_spark_application` | `engine_id`, `application` (an `s3a://…` `.py` or `.jar`) |
| `stop_spark_application` | `engine_id`, `application_id` |
| `get_spark_history_server` | `engine_id` |
| `start_spark_history_server` | `engine_id` (optional `cores`, `memory`) |
| `stop_spark_history_server` | `engine_id` |

### Ingestion — 4

`create_ingestion_job`, `list_ingestion_jobs`, `get_ingestion_job`,
`delete_ingestion_job`. **The list endpoint does not work on this deployment** —
see [the ingestion gap](#the-ingestion-gap) below.

### Milvus, integrations, health — 5

| Tool | Required arguments |
|---|---|
| `list_milvus_services` | — |
| `get_milvus_service` | `service_id` |
| `list_integrations` | — |
| `get_integration` | `integration_id` |
| `validate_lakehouse` | — (optional `catalog_name`, `schema_prefix`, `schemas`) |

`validate_lakehouse` is the one-call health check: engines, Milvus,
integrations, and whether every `{WXD_SCHEMA}_{raw,bronze,silver,gold}` schema
exists with its table count. Defaults come from `.env` (`WXD_CATALOG`,
`WXD_SCHEMA`), so on this repo it checks `dbt_lh_*` with no arguments.

---

## API contracts that are not obvious

Every one of these was found by a 400 during verification, and each is now
encoded in the server. They are recorded because IBM's published shapes differ.

### Statements must be polled, or they never run

`POST /v1/statement` returns **HTTP 200 with state `QUEUED`** immediately. The
statement only executes while a client keeps following `nextUri`. Returning on
the first response reports success for work that never happened:

```text
execute_insert  → {"status": "success", "query_id": "20260904_095515_01438_6qsf2"}
execute_select  → Schema lakehouse_mcp_verify does not exist
```

Both statements above were issued against a schema that had never been created,
and the insert still claimed success. `_run_statement()` now polls to `FINISHED`
or `FAILED` and raises on either failure or a non-terminal state, and
`execute_insert` / `execute_update` return the real `state`.

### `create_schema` takes `name`, not `schema_name`

```text
POST /catalogs/{catalog}/schemas?engine_id=…

{"catalog_id": …, "schema_name": …}   400  unknown field "catalog_id"
{"schema_name": …}                    400  unknown field "schema_name"
{}                                    400  custom_path in body is required
                                           name in body is required
{"name": …, "custom_path": "s3a://…"} 400  custom_path should match '^[^"\[{():;'$^+?*@}>]+$'
{"name": …, "custom_path": "…"}       201  ✓
```

`custom_path` is **required** and must be bucket-relative — the validation
pattern rejects the `:` in a `s3a://` URI. The tool defaults it to the schema
name and keeps `schema_name` in its own signature.

### Both renames take `name`

`PATCH …/tables/{t}` and `PATCH …/tables/{t}/columns/{c}` both reject
`new_table_name` / `new_column_name` as unknown fields. The body key is `name`
in both cases. An empty body returns the memorable
`"" Name cannot have zero characters.`

### `add_columns` items are `{name, type}`

Not `{column_name, data_type}` — that is rejected as an unknown field.

### A bodyless POST to the history server is a 500

```text
POST /spark_engines/{id}/history_server   (no body)  500  No content to map due to end-of-input
POST /spark_engines/{id}/history_server   {}         200  {"state": "starting"}
```

Every field is optional, but the body is not. The tool sends
`{"cores": "1", "memory": "4G"}`.

### The API's real error is in `exception`, not `message`

A 400 body looks like:

```json
{"errors": [], "message": "Bad Request", "message_code": "400 Bad Request",
 "exception": "validation failure list:\nparsing body body from \"\" failed, because json: unknown field \"schema_name\""}
```

`message` is the generic status reason. `_error_message()` reads `exception`
first, then `errors[0].message`, and only then falls back to `message` — the
difference between "HTTP 400: Bad Request" and being told which field is wrong.

---

## The ingestion gap

`list_ingestion_jobs` fails on this deployment regardless of which engine id is
passed:

```text
GET /ingestion_jobs?engine_id=presto-01   400  Spark ingestion error. No application endpoint is passed in.
GET /ingestion_jobs?engine_id=spark-01    400  Spark ingestion error. No application endpoint is passed in.
```

Adding `application_endpoint` as a query parameter does not change it. The
message comes from the server side: native ingestion needs a Spark engine
registered as *the* ingestion engine, which is a console-side configuration this
cluster does not have. `get_ingestion_job` reaches its endpoint correctly (an
unknown id returns `400 sql: no rows in result set`), so the path and auth are
right; only the list endpoint is gated.

Ingestion in this project runs through `cpdctl` instead —
`bin/demo ingest --wait`, implemented in `scripts/ingest/cpdctl_ingest.py`.

---

## Adding a tool

1. Write a plain function that calls `_request()` and returns a dict. Raise
   `RuntimeError` (or let `_require_ok()` raise) on failure.
2. If it issues SQL, call `_run_statement()` — never `_request()` on
   `/v1/statement` directly, or you will reintroduce the polling bug.
3. Register it in `TOOLS` with a `description` and a JSON-Schema `schema`
   listing `required` accurately; the schema is what an agent sees.
4. Verify it live before documenting it, and add the result to
   [Verification](verification.md).

Product documentation: [cpdctl](https://github.com/IBM/cpdctl).
