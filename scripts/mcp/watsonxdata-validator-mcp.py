#!/usr/bin/env python3
"""
Enhanced MCP server for the IBM watsonx.data CPD (Software) lakehouse.

Covers: engines, catalogs, storage, Milvus, Spark apps + history server,
        ingestion jobs, integrations (Databand), SQL SELECT/INSERT/UPDATE,
        DDL mutations (create_schema, add_columns, rename_*),
        Presto engine lifecycle (pause/resume/restart/scale),
        and the full-stack validate_lakehouse health check.

Auth: ZenApiKey (base64 user:apikey) or Bearer token — both sourced from .env.
Transport: stdio JSON-RPC 2.0 (MCP spec 2024-11-05).

EXEMPT FROM scripts/lib (progress + runlog), deliberately. Two reasons, either
of which is sufficient: this process speaks JSON-RPC on stdout, and CLAUDE.md
pins it as stdlib-only and self-contained so any MCP client can launch it by
absolute path without the repo layout being importable. Adding
`sys.path.insert(...); from lib import progress` would make the server depend on
exactly what it is specified not to depend on. Report through the JSON-RPC
result, never through the shared progress vocabulary.
"""

from __future__ import annotations

import base64
import json
import os
import pathlib
import re
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any


ROOT = pathlib.Path(__file__).resolve().parents[2]
PROTOCOL_VERSION = "2024-11-05"

# ---------------------------------------------------------------------------
# Environment / config helpers
# ---------------------------------------------------------------------------

def _load_env() -> dict[str, str]:
    values: dict[str, str] = {}
    env_path = ROOT / ".env"
    if not env_path.exists():
        return values
    for raw in env_path.read_text(errors="replace").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        value = value.strip()
        # quoted: unwrap, and drop an inline comment after the closing quote
        end = value.find(value[0], 1) if value[:1] in ("'", '"') else -1
        if end > 0:
            value = value[1:end]
        else:
            value = re.split(r"\s+#", value, maxsplit=1)[0].strip()
        key = key.strip()
        if key.startswith("export "):
            key = key[len("export "):].strip()
        values[key] = value
    return values


ENV = {**_load_env(), **os.environ}


def _required(name: str) -> str:
    value = ENV.get(name, "").strip()
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


def _cpd_host() -> str:
    host = _required("WXD_CPD_HOST")
    return host.removeprefix("https://").removeprefix("http://").rstrip("/")


def _base_url() -> str:
    return f"https://{_cpd_host()}/lakehouse/api/v3"


def _ssl_context() -> ssl.SSLContext:
    verify = ENV.get("WXD_SSL_VERIFY", str(ROOT / "certs" / "watsonxdata-ca.pem")).strip()
    if verify.lower() in {"0", "false", "no"}:
        context = ssl.create_default_context()
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        return context
    path = pathlib.Path(verify)
    if not path.is_absolute():
        path = ROOT / path
    return ssl.create_default_context(cafile=str(path) if path.exists() else None)


def _authorization() -> str:
    """Prefer the API key; fall back to the bearer token.

    The API key is durable — created once and valid until it is deliberately
    rotated. WXD_SPARK_BEARER_TOKEN is a JWT with an expiry, so preferring it
    means every tool starts returning 401 some hours after the last
    `bin/demo rotate`, with a correct API key sitting unused in the same .env.
    ZenApiKey is accepted on every /lakehouse/api/v3 endpoint this server
    calls, so there is nothing the bearer path reaches that this one does not.
    """
    user = (
        ENV.get("WXD_CPD_USERNAME")
        or ENV.get("WXD_USER", "ibmlhapikey_cpadmin").removeprefix("ibmlhapikey_")
    )
    if api_key := (ENV.get("WXD_CPD_API_KEY") or ENV.get("WXD_API_KEY", "")).strip():
        encoded = base64.b64encode(f"{user}:{api_key}".encode("utf-8")).decode("ascii")
        return f"ZenApiKey {encoded}"
    if token := ENV.get("WXD_SPARK_BEARER_TOKEN", "").strip():
        return f"Bearer {token}"
    raise RuntimeError("Missing WXD_API_KEY (preferred) or WXD_SPARK_BEARER_TOKEN")


def _headers() -> dict[str, str]:
    return {
        "Accept": "application/json",
        "Content-Type": "application/json",
        "Authorization": _authorization(),
        "AuthInstanceId": _required("WXD_INSTANCE_ID"),
    }


# ---------------------------------------------------------------------------
# HTTP transport
# ---------------------------------------------------------------------------

def _request(
    method: str,
    path: str,
    body: dict[str, Any] | None = None,
    timeout: int = 60,
    params: dict[str, str] | None = None,
) -> dict[str, Any]:
    url = path if path.startswith("http") else f"{_base_url()}{path}"
    if params:
        url = f"{url}?{urllib.parse.urlencode({k: v for k, v in params.items() if v is not None})}"
    data = json.dumps(body).encode("utf-8") if body is not None else None
    request = urllib.request.Request(url, data=data, headers=_headers(), method=method)
    try:
        with urllib.request.urlopen(request, context=_ssl_context(), timeout=timeout) as response:
            text = response.read().decode("utf-8")
            return json.loads(text) if text else {}
    except urllib.error.HTTPError as exc:
        text = exc.read(4000).decode(errors="replace")
        try:
            details = json.loads(text)
        except json.JSONDecodeError:
            details = {"body": text}
        return {"error": True, "status_code": exc.code, "error_details": details}


def _error_message(response: dict[str, Any]) -> str:
    details = response.get("error_details") or {}
    if isinstance(details, dict):
        # `exception` carries the field-level validation text; `message` is the
        # generic status reason ("Bad Request") and hides it — prefer the former.
        errors = details.get("errors") or []
        nested = errors[0].get("message") if errors and isinstance(errors[0], dict) else None
        return (
            details.get("exception")
            or nested
            or details.get("message")
            or details.get("body")
            or str(details)
        )
    return str(details)


def _require_ok(response: dict[str, Any]) -> dict[str, Any]:
    if response.get("error"):
        raise RuntimeError(f"HTTP {response.get('status_code')}: {_error_message(response)}")
    return response


# ---------------------------------------------------------------------------
# Engine tools
# ---------------------------------------------------------------------------

def list_engines(engine_type: str | None = None) -> dict[str, Any]:
    """List Presto and/or Spark engines with status and associated catalog counts."""
    if engine_type not in {None, "presto", "spark"}:
        raise ValueError("engine_type must be 'presto', 'spark', or omitted")
    engines: list[dict[str, Any]] = []
    if engine_type in {None, "presto"}:
        data = _require_ok(_request("GET", "/presto_engines"))
        for e in data.get("presto_engines", []):
            engines.append({
                "engine_id": e.get("id") or e.get("engine_id"),
                "display_name": e.get("display_name") or e.get("engine_display_name"),
                "type": "presto",
                "status": e.get("status"),
                "size_config": e.get("size_config"),
                "coordinator": e.get("coordinator"),
                "worker": e.get("worker"),
                "associated_catalogs": [
                    c.get("catalog_name") for c in (e.get("associated_catalogs") or [])
                    if isinstance(c, dict)
                ],
                "actions": e.get("actions", []),
            })
    if engine_type in {None, "spark"}:
        data = _require_ok(_request("GET", "/spark_engines"))
        for e in data.get("spark_engines", []):
            engines.append({
                "engine_id": e.get("id") or e.get("engine_id"),
                "display_name": e.get("display_name") or e.get("engine_display_name"),
                "type": "spark",
                "status": e.get("status"),
                "associated_catalogs": [
                    c.get("catalog_name") for c in (e.get("associated_catalogs") or [])
                    if isinstance(c, dict)
                ],
                "actions": e.get("actions", []),
            })
    return {
        "engines": engines,
        "summary": {
            "total_count": len(engines),
            "presto_count": sum(1 for e in engines if e["type"] == "presto"),
            "spark_count": sum(1 for e in engines if e["type"] == "spark"),
        },
    }


def get_engine_details(engine_id: str, engine_type: str = "presto") -> dict[str, Any]:
    """Get full details (config, actions, catalogs) for one Presto or Spark engine."""
    if engine_type not in {"presto", "spark"}:
        raise ValueError("engine_type must be 'presto' or 'spark'")
    path = f"/{'presto' if engine_type == 'presto' else 'spark'}_engines/{engine_id}"
    return _require_ok(_request("GET", path))


# ---------------------------------------------------------------------------
# Catalog & storage tools
# ---------------------------------------------------------------------------

def list_catalogs(engine_id: str | None = None) -> dict[str, Any]:
    """List all registered catalogs with type, storage, and associated engines."""
    params = {"engine_id": engine_id} if engine_id else None
    data = _require_ok(_request("GET", "/catalogs", params=params))
    catalogs = []
    for cat in data.get("catalogs", []):
        catalogs.append({
            "catalog_name": cat.get("catalog_name") or cat.get("name"),
            "catalog_type": cat.get("catalog_type") or cat.get("type"),
            "description": cat.get("description"),
            "associated_engines": [
                e.get("engine_id") for e in (cat.get("associated_engines") or [])
                if isinstance(e, dict)
            ],
            "associated_storage": cat.get("associated_storage", []),
            "location_uri": cat.get("location_uri"),
            "mds_connection": cat.get("mds_connection_information"),
            "catalog_sync_metadata": cat.get("catalog_sync_metadata"),
        })
    return {"catalogs": catalogs, "total_count": len(catalogs)}


def list_schemas(catalog_name: str, engine_id: str) -> dict[str, Any]:
    """List schemas in a catalog using a running Presto engine."""
    query = urllib.parse.urlencode({"engine_id": engine_id})
    data = _require_ok(_request("GET", f"/catalogs/{catalog_name}/schemas?{query}"))
    schemas = data.get("schemas", [])
    return {
        "catalog_name": catalog_name,
        "engine_id": engine_id,
        "schemas": schemas,
        "total_count": len(schemas),
    }


def list_tables(catalog_name: str, schema_name: str, engine_id: str) -> dict[str, Any]:
    """List tables in a catalog schema using a running Presto engine."""
    query = urllib.parse.urlencode({"engine_id": engine_id})
    data = _require_ok(
        _request("GET", f"/catalogs/{catalog_name}/schemas/{schema_name}/tables?{query}")
    )
    tables = data.get("tables", [])
    return {
        "catalog_name": catalog_name,
        "schema_name": schema_name,
        "engine_id": engine_id,
        "tables": tables,
        "total_count": len(tables),
    }


def describe_table(
    catalog_name: str, schema_name: str, table_name: str, engine_id: str
) -> dict[str, Any]:
    """Get column definitions, types, and metadata for a table."""
    query = urllib.parse.urlencode({"engine_id": engine_id})
    data = _require_ok(
        _request(
            "GET",
            f"/catalogs/{catalog_name}/schemas/{schema_name}/tables/{table_name}?{query}",
        )
    )
    return {
        "catalog_name": catalog_name,
        "schema_name": schema_name,
        "table_name": table_name,
        "engine_id": engine_id,
        "raw": data.get("table", data),
    }


def create_schema(
    catalog_id: str, schema_name: str, engine_id: str, custom_path: str | None = None
) -> dict[str, Any]:
    """Create a new schema in a catalog (Iceberg DDL)."""
    # API contract: body is {"name", "custom_path"} — "catalog_id"/"schema_name"
    # are rejected as unknown fields, and custom_path is REQUIRED and must be a
    # bucket-relative path (the '^[^"\\[{():;\'$^+?*@}>]+$' pattern rejects "s3a://").
    body: dict[str, Any] = {"name": schema_name, "custom_path": custom_path or schema_name}
    return _require_ok(
        _request("POST", f"/catalogs/{catalog_id}/schemas", body, params={"engine_id": engine_id})
    )


def rename_table(
    catalog_name: str,
    schema_name: str,
    table_name: str,
    new_table_name: str,
    engine_id: str,
) -> dict[str, Any]:
    """Rename a table (metadata-only, no data moved)."""
    body = {"name": new_table_name}  # API rejects "new_table_name"
    return _require_ok(
        _request(
            "PATCH",
            f"/catalogs/{catalog_name}/schemas/{schema_name}/tables/{table_name}",
            body,
            params={"engine_id": engine_id},
        )
    )


def add_columns(
    catalog_name: str,
    schema_name: str,
    table_name: str,
    columns: list[dict[str, Any]],
    engine_id: str,
) -> dict[str, Any]:
    """Add one or more columns to an Iceberg table.

    Each column dict requires 'name' and 'type'; 'comment' is optional.
    """
    body = {"columns": columns}
    data = _require_ok(
        _request(
            "POST",
            f"/catalogs/{catalog_name}/schemas/{schema_name}/tables/{table_name}/columns",
            body,
            params={"engine_id": engine_id},
        )
    )
    cols = data.get("columns", [])
    return {"columns": cols, "total_count": len(cols)}


def rename_column(
    catalog_name: str,
    schema_name: str,
    table_name: str,
    column_name: str,
    new_column_name: str,
    engine_id: str,
) -> dict[str, Any]:
    """Rename a single column in an Iceberg table."""
    body = {"name": new_column_name}  # API rejects "new_column_name"
    return _require_ok(
        _request(
            "PATCH",
            f"/catalogs/{catalog_name}/schemas/{schema_name}/tables/{table_name}/columns/{column_name}",
            body,
            params={"engine_id": engine_id},
        )
    )


# ---------------------------------------------------------------------------
# Query execution tools
# ---------------------------------------------------------------------------

def execute_select(
    sql: str,
    catalog_name: str,
    schema_name: str,
    engine_id: str,
    limit: int = 100,
) -> dict[str, Any]:
    """Execute a read-only SELECT query against a Presto engine (safety-limited)."""
    sql_trimmed = sql.strip()
    if not sql_trimmed.upper().startswith("SELECT"):
        raise ValueError("Only SELECT statements are allowed")
    if ";" in sql_trimmed.rstrip(";"):
        raise ValueError("Multiple statements are not allowed")
    if " LIMIT " not in f" {sql_trimmed.upper()} ":
        sql_trimmed = f"{sql_trimmed.rstrip(';')} LIMIT {max(1, min(limit, 500))}"

    body = {
        "source": "wxd-sql",
        "catalog": catalog_name,
        "schema": schema_name,
        "sqlQuery": sql_trimmed,
        "prepared_statement": "",
        "session": "",
    }
    start = time.time()
    path = f"/v1/statement?{urllib.parse.urlencode({'engine_id': engine_id})}"
    response = _require_ok(_request("POST", path, body, timeout=90))
    data = response.get("data", response)
    columns = data.get("columns", []) or []
    rows = data.get("data", []) or []
    next_uri = data.get("nextUri")

    for _ in range(60):
        state = (data.get("stats") or {}).get("state")
        if state == "FAILED":
            raise RuntimeError((response.get("error") or {}).get("message", "Query failed"))
        if state == "FINISHED" or (not next_uri and (columns or rows)):
            break
        if not next_uri:
            time.sleep(1)
            continue
        poll_body = {
            "source": "wxd-sql",
            "catalog": catalog_name,
            "schema": schema_name,
            "nextUri": next_uri,
        }
        response = _require_ok(_request("POST", path, poll_body, timeout=90))
        data = response.get("data", response)
        columns = columns or data.get("columns", []) or []
        rows = rows or data.get("data", []) or []
        next_uri = data.get("nextUri") or next_uri
        time.sleep(1)

    return {
        "catalog_name": catalog_name,
        "schema_name": schema_name,
        "engine_id": engine_id,
        "query_id": data.get("id"),
        "columns": columns,
        "rows": rows,
        "row_count": len(rows),
        "execution_time_ms": int((time.time() - start) * 1000),
    }


def _run_statement(
    sql: str, catalog_name: str, schema_name: str, engine_id: str, timeout: int = 120
) -> dict[str, Any]:
    """POST a statement and poll nextUri until Presto reaches a terminal state.

    /v1/statement returns HTTP 200 with state QUEUED immediately; the statement
    only actually runs while a client keeps following nextUri. Returning on the
    first response reports success for work that never executed.
    """
    path = f"/v1/statement?{urllib.parse.urlencode({'engine_id': engine_id})}"
    body = {
        "source": "wxd-sql",
        "catalog": catalog_name,
        "schema": schema_name,
        "sqlQuery": sql,
        "prepared_statement": "",
        "session": "",
    }
    data = _require_ok(_request("POST", path, body, timeout=timeout)).get("data", {})
    query_id = data.get("id")
    state = (data.get("stats") or {}).get("state")
    next_uri = data.get("nextUri")

    for _ in range(120):
        if state in {"FINISHED", "FAILED"} or not next_uri:
            break
        poll = {
            "source": "wxd-sql",
            "catalog": catalog_name,
            "schema": schema_name,
            "nextUri": next_uri,
        }
        data = _require_ok(_request("POST", path, poll, timeout=timeout)).get("data", {})
        query_id = query_id or data.get("id")
        state = (data.get("stats") or {}).get("state")
        next_uri = data.get("nextUri")
        time.sleep(0.5)

    if state == "FAILED" or data.get("error"):
        message = (data.get("error") or {}).get("message", "Query failed")
        raise RuntimeError(f"Presto query {query_id} FAILED: {message}")
    if state != "FINISHED":
        raise RuntimeError(f"Presto query {query_id} did not finish (last state: {state})")
    return {"query_id": query_id, "state": state, "stats": data.get("stats") or {}}


def execute_insert(
    sql: str, catalog_name: str, schema_name: str, engine_id: str
) -> dict[str, Any]:
    """Execute an INSERT statement against an Iceberg table via Presto."""
    sql_trimmed = sql.strip()
    if not sql_trimmed.upper().startswith("INSERT"):
        raise ValueError("Only INSERT statements are allowed")
    if ";" in sql_trimmed.rstrip(";"):
        raise ValueError("Multiple statements are not allowed")
    start = time.time()
    result = _run_statement(sql_trimmed, catalog_name, schema_name, engine_id)
    return {
        "status": "success",
        "query_id": result["query_id"],
        "state": result["state"],
        "catalog_name": catalog_name,
        "schema_name": schema_name,
        "execution_time_ms": int((time.time() - start) * 1000),
    }


def execute_update(
    sql: str, catalog_name: str, schema_name: str, engine_id: str
) -> dict[str, Any]:
    """Execute an UPDATE statement against an Iceberg table via Presto."""
    sql_trimmed = sql.strip()
    if not sql_trimmed.upper().startswith("UPDATE"):
        raise ValueError("Only UPDATE statements are allowed")
    if ";" in sql_trimmed.rstrip(";"):
        raise ValueError("Multiple statements are not allowed")
    start = time.time()
    result = _run_statement(sql_trimmed, catalog_name, schema_name, engine_id)
    return {
        "status": "success",
        "query_id": result["query_id"],
        "state": result["state"],
        "catalog_name": catalog_name,
        "schema_name": schema_name,
        "execution_time_ms": int((time.time() - start) * 1000),
    }


# ---------------------------------------------------------------------------
# Presto engine lifecycle
# ---------------------------------------------------------------------------

def pause_presto_engine(engine_id: str) -> dict[str, Any]:
    """Pause a running Presto engine to save resources."""
    return _require_ok(_request("POST", f"/presto_engines/{engine_id}/pause"))


def resume_presto_engine(engine_id: str) -> dict[str, Any]:
    """Resume a paused Presto engine."""
    return _require_ok(_request("POST", f"/presto_engines/{engine_id}/resume"))


def restart_presto_engine(engine_id: str) -> dict[str, Any]:
    """Restart a Presto engine to apply config changes or recover from issues."""
    return _require_ok(_request("POST", f"/presto_engines/{engine_id}/restart"))


def scale_presto_engine(
    engine_id: str,
    coordinator_node_type: str,
    coordinator_quantity: int,
    worker_node_type: str,
    worker_quantity: int,
) -> dict[str, Any]:
    """Scale a Presto engine worker count. Node types must match the engine's current type."""
    body = {
        "coordinator": {"node_type": coordinator_node_type, "quantity": coordinator_quantity},
        "worker": {"node_type": worker_node_type, "quantity": worker_quantity},
    }
    return _require_ok(_request("PATCH", f"/presto_engines/{engine_id}/scale", body))


# ---------------------------------------------------------------------------
# Spark application tools
# ---------------------------------------------------------------------------

def list_spark_applications(
    engine_id: str, state: list[str] | None = None
) -> dict[str, Any]:
    """List Spark applications for a Spark engine, optionally filtered by state."""
    params: dict[str, str] = {}
    if state:
        params["state"] = ",".join(state)
    data = _require_ok(_request("GET", f"/spark_engines/{engine_id}/applications", params=params))
    apps = data.get("applications", [])
    from collections import Counter
    state_counts = dict(Counter(a.get("state", "UNKNOWN") for a in apps))
    return {
        "applications": apps,
        "application_count": len(apps),
        "state_distribution": state_counts,
        "limit": data.get("limit"),
    }


def get_spark_application_status(engine_id: str, application_id: str) -> dict[str, Any]:
    """Get full status and details for a single Spark application, including error info."""
    data = _require_ok(
        _request("GET", f"/spark_engines/{engine_id}/applications/{application_id}")
    )
    # Surface state_details (error messages) prominently
    result = dict(data)
    state_details = data.get("state_details", [])
    if state_details:
        result["errors"] = [
            {
                "type": d.get("type"),
                "code": d.get("code"),
                "message": d.get("message", "")[:500],
            }
            for d in state_details
        ]
    return result


def stop_spark_application(engine_id: str, application_id: str) -> dict[str, Any]:
    """Stop and remove a running Spark application."""
    return _require_ok(
        _request("DELETE", f"/spark_engines/{engine_id}/applications/{application_id}")
    )


def submit_spark_application(
    engine_id: str,
    application: str,
    arguments: list[str] | None = None,
    conf: dict[str, str] | None = None,
    env: dict[str, str] | None = None,
    name: str | None = None,
) -> dict[str, Any]:
    """Submit a Spark application (Python .py or JAR) to a Spark engine.

    application: path to .py file or JAR in object storage (e.g. s3a://bucket/app.py).
    conf: Spark config key=value pairs.
    """
    app_details: dict[str, Any] = {"application": application}
    if arguments:
        app_details["arguments"] = arguments
    if conf:
        app_details["conf"] = conf
    if env:
        app_details["env"] = env
    if name:
        app_details["name"] = name
    body = {"application_details": app_details}
    return _require_ok(_request("POST", f"/spark_engines/{engine_id}/applications", body))


def get_spark_history_server(engine_id: str) -> dict[str, Any]:
    """Get the status and endpoints of the Spark history server for a Spark engine."""
    return _require_ok(_request("GET", f"/spark_engines/{engine_id}/history_server"))


def start_spark_history_server(
    engine_id: str, cores: str = "1", memory: str = "4G"
) -> dict[str, Any]:
    """Start the Spark history server (enables browsing completed application logs)."""
    # A bodyless POST returns HTTP 500 "No content to map due to end-of-input" —
    # the endpoint requires a JSON body even though every field is optional.
    return _require_ok(
        _request("POST", f"/spark_engines/{engine_id}/history_server",
                 {"cores": cores, "memory": memory})
    )


def stop_spark_history_server(engine_id: str) -> dict[str, Any]:
    """Stop the Spark history server."""
    return _require_ok(_request("DELETE", f"/spark_engines/{engine_id}/history_server"))


# ---------------------------------------------------------------------------
# Ingestion jobs
# ---------------------------------------------------------------------------

def create_ingestion_job(
    job_id: str,
    catalog: str,
    schema: str,
    table: str,
    file_paths: str,
    engine_id: str,
    file_type: str = "csv",
    write_mode: str = "append",
    field_delimiter: str = ",",
    header: bool = True,
) -> dict[str, Any]:
    """Create a Spark-based data ingestion job from object storage into a lakehouse table.

    file_paths: s3a://bucket/path/file.csv  (or .parquet / .json)
    write_mode: 'append' or 'overwrite'
    """
    body: dict[str, Any] = {
        "job_id": job_id,
        "target_table": f"{catalog}.{schema}.{table}",
        "source_data_files": file_paths,
        "source_file_type": file_type,
        "target_table_ddl": write_mode,
        "execute_config": {
            "driver_cores": 1,
            "driver_memory": "2G",
            "executor_cores": 1,
            "executor_memory": "2G",
            "num_executors": 1,
        },
    }
    if file_type == "csv":
        body["csv_property"] = {
            "delimiter": field_delimiter,
            "header": str(header).lower(),
            "encoding": "UTF-8",
            "escape_character": "\\",
            "line_delimiter": "\n",
        }
    return _require_ok(
        _request("POST", "/ingestion_jobs", body, params={"engine_id": engine_id})
    )


def list_ingestion_jobs(engine_id: str) -> dict[str, Any]:
    """List recent ingestion jobs for a Spark engine."""
    return _require_ok(_request("GET", "/ingestion_jobs", params={"engine_id": engine_id}))


def get_ingestion_job(job_id: str) -> dict[str, Any]:
    """Get the status and details of a specific ingestion job."""
    return _require_ok(_request("GET", f"/ingestion_jobs/{job_id}"))


def delete_ingestion_job(job_id: str) -> dict[str, Any]:
    """Cancel/delete an ingestion job (only jobs in starting/running/queued state)."""
    return _require_ok(_request("DELETE", f"/ingestion_jobs/{job_id}"))


# ---------------------------------------------------------------------------
# Milvus (vector store)
# ---------------------------------------------------------------------------

def list_milvus_services() -> dict[str, Any]:
    """List all Milvus vector store services with status, endpoints, and config."""
    data = _require_ok(_request("GET", "/milvus_services"))
    services = []
    for svc in data.get("milvus_services", []):
        services.append({
            "service_id": svc.get("id"),
            "display_name": svc.get("display_name"),
            "status": svc.get("status"),
            "status_code": svc.get("status_code"),
            "grpc_host": svc.get("grpc_host"),
            "grpc_port": svc.get("grpc_port"),
            "https_host": svc.get("https_host"),
            "https_port": svc.get("https_port"),
            "proxy_host": svc.get("proxy_host"),
            "proxy_port": svc.get("proxy_port"),
            "tshirt_size": svc.get("tshirt_size"),
            "index_type": svc.get("index_type"),
            "vector_dimension": svc.get("vector_dimension"),
            "storage_name": svc.get("storage_name"),
            "root_path": svc.get("root_path"),
            "actions": svc.get("actions", []),
        })
    return {"milvus_services": services, "total_count": len(services)}


def get_milvus_service(service_id: str) -> dict[str, Any]:
    """Get full details of a specific Milvus service instance."""
    return _require_ok(_request("GET", f"/milvus_services/{service_id}"))


# ---------------------------------------------------------------------------
# Integrations (Databand, OpenTelemetry, IKC, etc.)
# ---------------------------------------------------------------------------

def list_integrations() -> dict[str, Any]:
    """List all active integrations (Databand, OpenTelemetry, IKC, etc.)."""
    data = _require_ok(_request("GET", "/integrations"))
    integrations = []
    for intg in data.get("integrations", []):
        integrations.append({
            "id": intg.get("id"),
            "type": intg.get("type"),
            "state": intg.get("state"),
            "url": intg.get("url"),
            "modified_at": intg.get("modified_at"),
            "modified_by": intg.get("modified_by"),
        })
    return {"integrations": integrations, "total_count": len(integrations)}


def get_integration(integration_id: str) -> dict[str, Any]:
    """Get details of a specific integration (e.g., 'databand944')."""
    return _require_ok(_request("GET", f"/integrations/{integration_id}"))


# ---------------------------------------------------------------------------
# Validate lakehouse (health check)
# ---------------------------------------------------------------------------


def _presto_engine_id(engines: list[dict[str, Any]]) -> str:
    """The Presto engine to validate against — never a hard-coded id (they drift on
    re-provision: presto653 once, something else now).

    1. WXD_PRESTO_ENGINE_ID from .env, when the engine list confirms it (or the list
       is empty, i.e. cannot contradict it);
    2. else the first Presto engine the instance lists;
    3. else engine_id from watsonx_data/instance_details.json (bin/demo setup writes it).
    Raises ValueError naming the fix when none of them gives an id.
    """
    listed = [e.get("engine_id") for e in engines if e.get("type") == "presto" and e.get("engine_id")]
    pinned = ENV.get("WXD_PRESTO_ENGINE_ID", "").strip()
    if pinned and (pinned in listed or not listed):
        return pinned
    if listed:
        return listed[0]
    try:
        data = json.loads((ROOT / "watsonx_data" / "instance_details.json").read_text())
        for item in data.get("properties", {}).get("connection", []):
            if item.get("name") == "engine_id" and item.get("value"):
                return str(item["value"])
    except (OSError, ValueError, AttributeError):
        pass
    raise ValueError("no Presto engine id: WXD_PRESTO_ENGINE_ID is not set in .env, the instance "
                     "lists no Presto engine, and watsonx_data/instance_details.json has none - "
                     "run bin/demo setup")


def validate_lakehouse(
    catalog_name: str | None = None,
    schema_prefix: str | None = None,
    schemas: list[str] | None = None,
) -> dict[str, Any]:
    """Full health check: engines, Milvus, catalogs, integrations, and medallion schemas."""
    catalog = catalog_name or ENV.get("WXD_CATALOG", "iceberg_data")
    prefix = schema_prefix or ENV.get("WXD_SCHEMA", "dbt_lh")

    engines = list_engines()
    presto = next((e for e in engines["engines"] if e["type"] == "presto"), None)
    spark = next((e for e in engines["engines"] if e["type"] == "spark"), None)
    engine_id = _presto_engine_id(engines["engines"])
    presto = next((e for e in engines["engines"]
                   if e["type"] == "presto" and e.get("engine_id") == engine_id), presto)

    available_schemas = list_schemas(catalog, engine_id)
    expected = schemas or [f"{prefix}_{n:02d}_{layer}" for n, layer in enumerate(("raw", "bronze", "silver", "gold"), 1)]
    found = set(available_schemas.get("schemas") or [])
    layer_results = []
    for schema in expected:
        item: dict[str, Any] = {"schema_name": schema, "exists": schema in found}
        if item["exists"]:
            item["tables"] = list_tables(catalog, schema, engine_id).get("tables", [])
            item["table_count"] = len(item["tables"])
        layer_results.append(item)

    # Milvus status
    try:
        milvus = list_milvus_services()
    except Exception as exc:
        milvus = {"error": str(exc)}

    # Integrations
    try:
        integrations = list_integrations()
    except Exception as exc:
        integrations = {"error": str(exc)}

    return {
        "catalog_name": catalog,
        "schema_prefix": prefix,
        "presto": presto,
        "spark": spark,
        "schemas_checked": layer_results,
        "milvus": milvus,
        "integrations": integrations,
    }


# ---------------------------------------------------------------------------
# MCP tool registry
# ---------------------------------------------------------------------------

TOOLS: dict[str, dict[str, Any]] = {
    # ── Engines ──────────────────────────────────────────────────────────────
    "list_engines": {
        "description": "List current Presto and Spark engines and status from this CPD watsonx.data instance.",
        "schema": {
            "type": "object",
            "properties": {
                "engine_type": {"type": "string", "enum": ["presto", "spark"]},
            },
        },
        "handler": list_engines,
    },
    "get_engine_details": {
        "description": "Get full configuration, actions, and catalog associations for one Presto or Spark engine.",
        "schema": {
            "type": "object",
            "required": ["engine_id"],
            "properties": {
                "engine_id": {"type": "string"},
                "engine_type": {"type": "string", "enum": ["presto", "spark"], "default": "presto"},
            },
        },
        "handler": get_engine_details,
    },
    "pause_presto_engine": {
        "description": "Pause a running Presto engine to save resources while preserving configuration.",
        "schema": {"type": "object", "required": ["engine_id"], "properties": {"engine_id": {"type": "string"}}},
        "handler": pause_presto_engine,
    },
    "resume_presto_engine": {
        "description": "Resume a paused Presto engine.",
        "schema": {"type": "object", "required": ["engine_id"], "properties": {"engine_id": {"type": "string"}}},
        "handler": resume_presto_engine,
    },
    "restart_presto_engine": {
        "description": "Restart a Presto engine to apply configuration changes or recover from issues. Active queries will be terminated.",
        "schema": {"type": "object", "required": ["engine_id"], "properties": {"engine_id": {"type": "string"}}},
        "handler": restart_presto_engine,
    },
    "scale_presto_engine": {
        "description": "Scale a Presto engine by adjusting worker node count. node_type must match engine's current type.",
        "schema": {
            "type": "object",
            "required": ["engine_id", "coordinator_node_type", "coordinator_quantity", "worker_node_type", "worker_quantity"],
            "properties": {
                "engine_id": {"type": "string"},
                "coordinator_node_type": {"type": "string", "enum": ["starter", "small", "medium", "large"]},
                "coordinator_quantity": {"type": "integer", "default": 1},
                "worker_node_type": {"type": "string", "enum": ["starter", "small", "medium", "large"]},
                "worker_quantity": {"type": "integer", "minimum": 1, "maximum": 25},
            },
        },
        "handler": scale_presto_engine,
    },
    # ── Catalogs & storage ───────────────────────────────────────────────────
    "list_catalogs": {
        "description": "List all registered catalogs (iceberg_data, hive_data, etc.) with type, storage, and engine associations.",
        "schema": {
            "type": "object",
            "properties": {"engine_id": {"type": "string"}},
        },
        "handler": list_catalogs,
    },
    "list_schemas": {
        "description": "List schemas in a catalog using a running Presto engine.",
        "schema": {
            "type": "object",
            "required": ["catalog_name", "engine_id"],
            "properties": {
                "catalog_name": {"type": "string"},
                "engine_id": {"type": "string"},
            },
        },
        "handler": list_schemas,
    },
    "list_tables": {
        "description": "List tables in a catalog schema using a running Presto engine.",
        "schema": {
            "type": "object",
            "required": ["catalog_name", "schema_name", "engine_id"],
            "properties": {
                "catalog_name": {"type": "string"},
                "schema_name": {"type": "string"},
                "engine_id": {"type": "string"},
            },
        },
        "handler": list_tables,
    },
    "describe_table": {
        "description": "Describe a table definition from watsonx.data.",
        "schema": {
            "type": "object",
            "required": ["catalog_name", "schema_name", "table_name", "engine_id"],
            "properties": {
                "catalog_name": {"type": "string"},
                "schema_name": {"type": "string"},
                "table_name": {"type": "string"},
                "engine_id": {"type": "string"},
            },
        },
        "handler": describe_table,
    },
    "create_schema": {
        "description": "Create a new schema in a watsonx.data catalog (Iceberg DDL).",
        "schema": {
            "type": "object",
            "required": ["catalog_id", "schema_name", "engine_id"],
            "properties": {
                "catalog_id": {"type": "string"},
                "schema_name": {"type": "string"},
                "engine_id": {"type": "string"},
                "custom_path": {"type": "string"},
            },
        },
        "handler": create_schema,
    },
    "rename_table": {
        "description": "Rename a table in a watsonx.data schema (metadata-only, no data moved).",
        "schema": {
            "type": "object",
            "required": ["catalog_name", "schema_name", "table_name", "new_table_name", "engine_id"],
            "properties": {
                "catalog_name": {"type": "string"},
                "schema_name": {"type": "string"},
                "table_name": {"type": "string"},
                "new_table_name": {"type": "string"},
                "engine_id": {"type": "string"},
            },
        },
        "handler": rename_table,
    },
    "add_columns": {
        "description": "Add one or more columns to an Iceberg table. Each column dict needs 'name' and 'type'; 'comment' is optional.",
        "schema": {
            "type": "object",
            "required": ["catalog_name", "schema_name", "table_name", "columns", "engine_id"],
            "properties": {
                "catalog_name": {"type": "string"},
                "schema_name": {"type": "string"},
                "table_name": {"type": "string"},
                "columns": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "required": ["name", "type"],
                        "properties": {
                            "name": {"type": "string"},
                            "type": {"type": "string"},
                            "comment": {"type": "string"},
                        },
                    },
                },
                "engine_id": {"type": "string"},
            },
        },
        "handler": add_columns,
    },
    "rename_column": {
        "description": "Rename a column in an Iceberg table.",
        "schema": {
            "type": "object",
            "required": ["catalog_name", "schema_name", "table_name", "column_name", "new_column_name", "engine_id"],
            "properties": {
                "catalog_name": {"type": "string"},
                "schema_name": {"type": "string"},
                "table_name": {"type": "string"},
                "column_name": {"type": "string"},
                "new_column_name": {"type": "string"},
                "engine_id": {"type": "string"},
            },
        },
        "handler": rename_column,
    },
    # ── SQL queries ──────────────────────────────────────────────────────────
    "execute_select": {
        "description": "Execute a read-only SELECT query with an automatic safety limit.",
        "schema": {
            "type": "object",
            "required": ["sql", "catalog_name", "schema_name", "engine_id"],
            "properties": {
                "sql": {"type": "string"},
                "catalog_name": {"type": "string"},
                "schema_name": {"type": "string"},
                "engine_id": {"type": "string"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 500},
            },
        },
        "handler": execute_select,
    },
    "execute_insert": {
        "description": "Execute an INSERT statement against an Iceberg table via Presto.",
        "schema": {
            "type": "object",
            "required": ["sql", "catalog_name", "schema_name", "engine_id"],
            "properties": {
                "sql": {"type": "string"},
                "catalog_name": {"type": "string"},
                "schema_name": {"type": "string"},
                "engine_id": {"type": "string"},
            },
        },
        "handler": execute_insert,
    },
    "execute_update": {
        "description": "Execute an UPDATE statement against an Iceberg table via Presto.",
        "schema": {
            "type": "object",
            "required": ["sql", "catalog_name", "schema_name", "engine_id"],
            "properties": {
                "sql": {"type": "string"},
                "catalog_name": {"type": "string"},
                "schema_name": {"type": "string"},
                "engine_id": {"type": "string"},
            },
        },
        "handler": execute_update,
    },
    # ── Spark applications ───────────────────────────────────────────────────
    "list_spark_applications": {
        "description": "List Spark applications for a Spark engine, optionally filtered by state (RUNNING, FINISHED, FAILED, etc.).",
        "schema": {
            "type": "object",
            "required": ["engine_id"],
            "properties": {
                "engine_id": {"type": "string"},
                "state": {
                    "type": "array",
                    "items": {"type": "string", "enum": ["RUNNING", "FINISHED", "FAILED", "ACCEPTED", "UNKNOWN"]},
                },
            },
        },
        "handler": list_spark_applications,
    },
    "get_spark_application_status": {
        "description": "Get full status, error details, and logs reference for a single Spark application.",
        "schema": {
            "type": "object",
            "required": ["engine_id", "application_id"],
            "properties": {
                "engine_id": {"type": "string"},
                "application_id": {"type": "string"},
            },
        },
        "handler": get_spark_application_status,
    },
    "submit_spark_application": {
        "description": "Submit a Spark application (.py or JAR from object storage) to a Spark engine.",
        "schema": {
            "type": "object",
            "required": ["engine_id", "application"],
            "properties": {
                "engine_id": {"type": "string"},
                "application": {"type": "string", "description": "s3a://bucket/path/app.py or JAR path"},
                "arguments": {"type": "array", "items": {"type": "string"}},
                "conf": {"type": "object", "additionalProperties": {"type": "string"}},
                "env": {"type": "object", "additionalProperties": {"type": "string"}},
                "name": {"type": "string"},
            },
        },
        "handler": submit_spark_application,
    },
    "stop_spark_application": {
        "description": "Stop and remove a running Spark application.",
        "schema": {
            "type": "object",
            "required": ["engine_id", "application_id"],
            "properties": {
                "engine_id": {"type": "string"},
                "application_id": {"type": "string"},
            },
        },
        "handler": stop_spark_application,
    },
    "get_spark_history_server": {
        "description": "Get the status and endpoints of the Spark history server (for browsing completed application logs).",
        "schema": {
            "type": "object",
            "required": ["engine_id"],
            "properties": {"engine_id": {"type": "string"}},
        },
        "handler": get_spark_history_server,
    },
    "start_spark_history_server": {
        "description": "Start the Spark history server to enable browsing completed Spark application logs.",
        "schema": {
            "type": "object",
            "required": ["engine_id"],
            "properties": {
                "engine_id": {"type": "string"},
                "cores": {"type": "string", "description": "default '1'"},
                "memory": {"type": "string", "description": "default '4G'"},
            },
        },
        "handler": start_spark_history_server,
    },
    "stop_spark_history_server": {
        "description": "Stop the Spark history server.",
        "schema": {
            "type": "object",
            "required": ["engine_id"],
            "properties": {"engine_id": {"type": "string"}},
        },
        "handler": stop_spark_history_server,
    },
    # ── Ingestion ────────────────────────────────────────────────────────────
    "create_ingestion_job": {
        "description": "Create a Spark-based ingestion job to load data from object storage (CSV/Parquet/JSON) into a lakehouse table.",
        "schema": {
            "type": "object",
            "required": ["job_id", "catalog", "schema", "table", "file_paths", "engine_id"],
            "properties": {
                "job_id": {"type": "string"},
                "catalog": {"type": "string"},
                "schema": {"type": "string"},
                "table": {"type": "string"},
                "file_paths": {"type": "string", "description": "e.g. s3a://iceberg-bucket/data/file.csv"},
                "engine_id": {"type": "string"},
                "file_type": {"type": "string", "enum": ["csv", "parquet", "json"], "default": "csv"},
                "write_mode": {"type": "string", "enum": ["append", "overwrite"], "default": "append"},
                "field_delimiter": {"type": "string", "default": ","},
                "header": {"type": "boolean", "default": True},
            },
        },
        "handler": create_ingestion_job,
    },
    "list_ingestion_jobs": {
        "description": "List recent ingestion jobs for a Spark engine.",
        "schema": {
            "type": "object",
            "required": ["engine_id"],
            "properties": {"engine_id": {"type": "string"}},
        },
        "handler": list_ingestion_jobs,
    },
    "get_ingestion_job": {
        "description": "Get status and details of a specific ingestion job.",
        "schema": {
            "type": "object",
            "required": ["job_id"],
            "properties": {"job_id": {"type": "string"}},
        },
        "handler": get_ingestion_job,
    },
    "delete_ingestion_job": {
        "description": "Cancel/delete an ingestion job (only jobs in starting/running/queued state can be deleted).",
        "schema": {
            "type": "object",
            "required": ["job_id"],
            "properties": {"job_id": {"type": "string"}},
        },
        "handler": delete_ingestion_job,
    },
    # ── Milvus ───────────────────────────────────────────────────────────────
    "list_milvus_services": {
        "description": "List Milvus vector store services with status, endpoints (gRPC/HTTPS/proxy), vector dimension, and index type.",
        "schema": {"type": "object", "properties": {}},
        "handler": list_milvus_services,
    },
    "get_milvus_service": {
        "description": "Get full details of a specific Milvus service (e.g. 'milvus408').",
        "schema": {
            "type": "object",
            "required": ["service_id"],
            "properties": {"service_id": {"type": "string"}},
        },
        "handler": get_milvus_service,
    },
    # ── Integrations ─────────────────────────────────────────────────────────
    "list_integrations": {
        "description": "List all active watsonx.data integrations: Databand (data observability), OpenTelemetry, IKC (Knowledge Catalog), etc.",
        "schema": {"type": "object", "properties": {}},
        "handler": list_integrations,
    },
    "get_integration": {
        "description": "Get details of a specific integration by ID (e.g. 'databand944').",
        "schema": {
            "type": "object",
            "required": ["integration_id"],
            "properties": {"integration_id": {"type": "string"}},
        },
        "handler": get_integration,
    },
    # ── Full health check ────────────────────────────────────────────────────
    "validate_lakehouse": {
        "description": "Full health check: Presto/Spark engines, Milvus, catalogs, integrations, and medallion schema existence.",
        "schema": {
            "type": "object",
            "properties": {
                "catalog_name": {"type": "string"},
                "schema_prefix": {"type": "string"},
                "schemas": {"type": "array", "items": {"type": "string"}},
            },
        },
        "handler": validate_lakehouse,
    },
}


# ---------------------------------------------------------------------------
# MCP JSON-RPC 2.0 transport
# ---------------------------------------------------------------------------

def _send(payload: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(payload, separators=(",", ":")) + "\n")
    sys.stdout.flush()


def _tool_result(request_id: Any, result: Any) -> dict[str, Any]:
    text = json.dumps(result, indent=2, sort_keys=True)
    return {
        "jsonrpc": "2.0",
        "id": request_id,
        "result": {"content": [{"type": "text", "text": text}]},
    }


def _tool_error(request_id: Any, exc: Exception) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": request_id,
        "result": {
            "isError": True,
            "content": [{"type": "text", "text": f"{type(exc).__name__}: {exc}"}],
        },
    }


def _handle(message: dict[str, Any]) -> dict[str, Any] | None:
    method = message.get("method")
    request_id = message.get("id")

    if method == "initialize":
        return {
            "jsonrpc": "2.0",
            "id": request_id,
            "result": {
                "protocolVersion": PROTOCOL_VERSION,
                "serverInfo": {"name": "ibmas-watsonxdata-lakehouse", "version": "2.0.0"},
                "capabilities": {"tools": {}},
            },
        }

    if method == "tools/list":
        tools = [
            {"name": name, "description": item["description"], "inputSchema": item["schema"]}
            for name, item in TOOLS.items()
        ]
        return {"jsonrpc": "2.0", "id": request_id, "result": {"tools": tools}}

    if method == "tools/call":
        params = message.get("params") or {}
        name = params.get("name")
        args = params.get("arguments") or {}
        if name not in TOOLS:
            return _tool_error(request_id, ValueError(f"Unknown tool: {name}"))
        try:
            return _tool_result(request_id, TOOLS[name]["handler"](**args))
        except Exception as exc:
            return _tool_error(request_id, exc)

    if method and method.startswith("notifications/"):
        return None

    return {
        "jsonrpc": "2.0",
        "id": request_id,
        "error": {"code": -32601, "message": f"Method not found: {method}"},
    }


def main() -> int:
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            response = _handle(json.loads(line))
        except Exception as exc:
            response = _tool_error(None, exc)
        if response is not None:
            _send(response)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
