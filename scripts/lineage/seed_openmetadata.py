#!/usr/bin/env python3
# -----------------------------------------------------------------------------
#  seed_openmetadata.py — create table+column entities in OpenMetadata
#                                from the dbt catalog.json (no live Presto needed)
#
#  Location  : scripts/lineage/seed_openmetadata.py
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : Manufacturing Lakehouse — dbt + IKC demo
#  Author    : Alexander Seelert
#  Ported from: ibmas-watsonxdata-dbt/scripts/lineage/seed_openmetadata.py
#
#  WHY THIS EXISTS
#  ───────────────
#  OpenMetadata's Presto connector uses pyhive for SHOW COLUMNS, which triggers
#  watsonx.data's AMS token-refresh mechanism and fails with
#  "AMS_CANNOT_GET_TOKEN: 65630" after the first query. As a result Pass 1
#  (metadata-ingestion.yaml) creates table shells with ZERO columns.
#
#  This script reads the dbt catalog.json instead — it already contains every
#  model's database, schema, table name, and all column names + types. It
#  creates/updates all entities via the OpenMetadata REST API so that:
#    1. All 16 tables appear with correct columns in OM
#    2. The profiler can compute stats against real data
#    3. The dbt lineage pass can attach Bronze→Silver→Gold edges to real columns
#
#  USAGE
#    python3 scripts/lineage/seed_openmetadata.py
#    python3 scripts/lineage/seed_openmetadata.py --service lakehouse-watsonxdata-presto
#    python3 scripts/lineage/seed_openmetadata.py --catalog-file target/catalog.json
#
#  ENV VARS
#    OM_BASE           OpenMetadata URL (default http://localhost:8595)
#    WXD_DBT_ARTIFACT_DIR  path to dbt artifacts dir (default: target/)
# -----------------------------------------------------------------------------
from __future__ import annotations

import argparse
import json
import os
import re
import sys
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[2]
OM_BASE = os.getenv("OM_BASE", "http://localhost:8595")

# dbt/Presto type → OpenMetadata dataType
_DECIMAL_RE = re.compile(r"decimal\((\d+),\s*(\d+)\)", re.IGNORECASE)


def _map_column_type(raw: str) -> dict:
    t = raw.strip().lower()
    col: dict = {"dataTypeDisplay": raw}
    m = _DECIMAL_RE.match(t)
    if m:
        col["dataType"] = "DECIMAL"
        col["precision"] = int(m.group(1))
        col["scale"] = int(m.group(2))
        col["dataLength"] = 1          # OM 1.3.4: dataLength required on ALL columns
        return col
    # OM 1.3.4 requires dataLength on EVERY column, including INT/BIGINT/DATE.
    # Values for non-string types are cosmetic (1 is safe); string types use real lengths.
    simple = {
        "varchar":                   ("VARCHAR",    65535),
        "char":                      ("CHAR",       255),
        "string":                    ("STRING",     65535),
        "text":                      ("TEXT",       65535),
        "integer":                   ("INT",        1),
        "int":                       ("INT",        1),
        "bigint":                    ("BIGINT",     1),
        "double":                    ("DOUBLE",     1),
        "float":                     ("FLOAT",      1),
        "real":                      ("FLOAT",      1),
        "boolean":                   ("BOOLEAN",    1),
        "date":                      ("DATE",       1),
        "timestamp":                 ("TIMESTAMP",  1),
        "timestamp with time zone":  ("TIMESTAMPZ", 1),
        "timestamp(3)":              ("TIMESTAMP",  1),
        "timestamp(6)":              ("TIMESTAMP",  1),
    }
    if t in simple:
        dtype, length = simple[t]
        col["dataType"] = dtype
        col["dataLength"] = length
        return col
    # varchar(N) pattern
    m2 = re.match(r"varchar\((\d+)\)", t)
    if m2:
        col["dataType"] = "VARCHAR"
        col["dataLength"] = int(m2.group(1))
        return col
    # Fallback: UNKNOWN
    col["dataType"] = "UNKNOWN"
    col["dataLength"] = 255
    return col


def _get_admin_token() -> str:
    import base64
    password_b64 = base64.b64encode(b"admin").decode()
    resp = requests.post(
        f"{OM_BASE}/api/v1/users/login",
        json={"email": "admin@open-metadata.org", "password": password_b64},
        timeout=30,
    )
    resp.raise_for_status()
    token = resp.json()["accessToken"]
    print("[seed] Admin login OK", file=sys.stderr)
    return token


def _put(session: requests.Session, path: str, payload: dict) -> dict:
    # bounded: a wedged OpenMetadata server must not hang the seed forever
    resp = session.put(f"{OM_BASE}/api/v1/{path}", json=payload, timeout=30)
    if resp.status_code not in (200, 201):
        raise SystemExit(f"PUT /{path} failed ({resp.status_code}): {resp.text[:400]}")
    return resp.json()


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Seed OpenMetadata table+column entities from dbt catalog.json"
    )
    _svc_default = (
        os.environ.get("WXD_SCHEMA", "lakehouse-demo").replace("_", "-")
        + "-watsonxdata-presto"
    )
    parser.add_argument(
        "--service",
        default=_svc_default,
        help="OM DatabaseService name (must match metadata-ingestion.yaml). "
             "Default derives from WXD_SCHEMA env var.",
    )
    parser.add_argument(
        "--catalog-file",
        help="Path to dbt catalog.json (default: target/catalog.json)",
    )
    args = parser.parse_args()

    # Locate catalog.json
    artifact_dir = os.getenv("WXD_DBT_ARTIFACT_DIR", str(ROOT / "target"))
    catalog_path = (
        Path(args.catalog_file).expanduser()
        if args.catalog_file
        else Path(artifact_dir) / "catalog.json"
    )
    if not catalog_path.is_absolute():
        catalog_path = ROOT / catalog_path
    if not catalog_path.exists():
        raise SystemExit(
            f"catalog.json not found at {catalog_path}.\n"
            "Run: bin/demo dbt docs generate"
        )

    print(f"[seed] Loading catalog from {catalog_path}")
    catalog = json.loads(catalog_path.read_text())
    nodes = catalog.get("nodes", {})
    sources = catalog.get("sources", {})
    all_nodes = {**nodes, **sources}

    if not all_nodes:
        raise SystemExit("catalog.json has no nodes/sources — nothing to seed.")

    token = _get_admin_token()
    session = requests.Session()
    session.headers.update(
        {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    )

    service = args.service
    databases = sorted({n["metadata"]["database"] for n in all_nodes.values()})

    created_db: set[str] = set()
    created_schema: set[str] = set()
    table_count = 0
    col_total = 0

    # 1. Create database entities
    for db in databases:
        _put(session, "databases", {"name": db, "service": service})
        created_db.add(db)
        print(f"[seed] [db]     {service}.{db}")

    # 2. Create schema + table entities sorted by schema for clean output
    for key, node in sorted(
        all_nodes.items(), key=lambda kv: (kv[1]["metadata"]["schema"], kv[1]["metadata"]["name"])
    ):
        meta = node["metadata"]
        db = meta["database"]
        schema = meta["schema"]
        table = meta["name"]
        db_fqn = f"{service}.{db}"
        schema_fqn = f"{db_fqn}.{schema}"

        if schema_fqn not in created_schema:
            _put(session, "databaseSchemas", {"name": schema, "database": db_fqn})
            created_schema.add(schema_fqn)
            print(f"[seed] [schema] {schema_fqn}")

        columns = []
        for col in sorted(
            node["columns"].values(), key=lambda c: c.get("index", 0)
        ):
            mapped = _map_column_type(col.get("type", "VARCHAR"))
            mapped["name"] = col["name"]
            if col.get("comment"):
                mapped["description"] = col["comment"]
            columns.append(mapped)

        _put(
            session,
            "tables",
            {"name": table, "databaseSchema": schema_fqn, "columns": columns},
        )
        table_count += 1
        col_total += len(columns)
        print(f"[seed] [table]  {schema_fqn}.{table}  ({len(columns)} cols)")

    print()
    print(
        f"[seed] Done: {len(created_db)} db, {len(created_schema)} schemas, "
        f"{table_count} tables, {col_total} total columns seeded into '{service}'."
    )
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        print("\n[seed] interrupted", file=sys.stderr)
        sys.exit(130)
    except SystemExit:
        raise
    except Exception as exc:
        import traceback
        print(f"[seed] unexpected error: {exc}", file=sys.stderr)
        traceback.print_exc()
        sys.exit(1)
