#!/usr/bin/env python3
# -----------------------------------------------------------------------------
#  emit_datastage_lineage.py — OpenLineage events for the DataStage demo flow
#
#  WHY THIS SCRIPT EXISTS
#  ----------------------
#  IBM's documented DataStage-native lineage path (connection + DSD + metadata
#  import with import_type="lineage") fails on this CPD build with a null-pointer
#  in WKC's lineage service — for ALL connector types, not just DataStage (see
#  docs/governance/lineage-options.md, "Update 2026-09-21").
#
#  The workaround: emit a hand-crafted OpenLineage COMPLETE event for the
#  DataStage job directly to Manta's scanner-service.  The event uses the same
#  presto:// namespace that the Presto DSD already maps, so Manta resolves the
#  input/output dataset names to the REAL catalog Table nodes rather than
#  creating new orphaned "OpenLineage Data Set" nodes.
#
#  The approach was explored earlier and rejected in 2026-09-21 because the
#  events produced "OpenLineage Job/Task" nodes asserted by us, not the actual
#  DataStage flow.  That is CORRECT and EXPECTED — OpenLineage has no DataStage
#  technology template (docs/governance/lineage-options.md:769).  The job node
#  will appear as type "OpenLineage Job" not "DataStage Flow", and that is the
#  only possible representation given the platform's current capabilities.  The
#  alternative — no lineage at all — is worse.
#
#  What this produces in the CPD lineage graph:
#
#    bronze_babtec_complaints (Table)
#        → [DataStage: Silver Complaints Status Summary] (OpenLineage Job)
#        → silver_complaints_status_summary (Table)
#
#  The two Table nodes are real IKC catalog assets with full enrichment/terms.
#  The job node carries the flow name and namespace, stitching into the broader
#  dbt chain:
#
#    raw_babtec_complaints → bronze_babtec_complaints → [DataStage Job]
#                                               → silver_complaints_status_summary
#
#  IMPORTANT: the dbt lineage-options.md finding that "hand-sent events produce
#  OpenLineage Task nodes" referred to events emitted with a TASK-level job
#  name (iceberg_data.schema.flow-name/namespace pattern).  This script uses a
#  top-level JOB name (plain flow name, same namespace) which gives a single Job
#  node with direct input→job→output edges — a cleaner graph.
#
#  Usage
#  -----
#    python3 scripts/datastage/emit_datastage_lineage.py
#    python3 scripts/datastage/emit_datastage_lineage.py --dry-run
#
#  Called automatically by create_complaints_status_summary_flow.py --run
#  (added via _emit_flow_lineage()).
#
#  Environment (all already in .env, no new variables required)
#  -----------
#    OPENLINEAGE_MANTA_URL     CPD host for Manta scanner-service (required)
#    WXD_API_KEY               CPD API key for ZenApiKey auth
#    WXD_CPD_USERNAME          CPD username (default: cpadmin)
#    WXD_SSL_VERIFY            TLS trust via scripts/lib/tls.py (CA bundle / certs/ /
#                              OS store); "false" opts out explicitly. Without any
#                              trust anchor nothing is sent (the key is durable).
#    WXD_HOST                  Presto external hostname (for presto:// namespace; required)
#    WXD_PORT                  Presto external port (default: 443)
#    OPENLINEAGE_NAMESPACE     Namespace label (default: dbt_lh)
# -----------------------------------------------------------------------------
from __future__ import annotations

import argparse
import base64
import json
import os
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

from lib import tls  # noqa: E402

tls.init()   # one trust store; must run before requests/urllib3 are imported

import requests  # noqa: E402
from dotenv import load_dotenv  # noqa: E402

load_dotenv(ROOT / ".env")

def _wxd_schema(suffix: str = "") -> str:
    """Return the schema name from env, optionally with a layer suffix appended."""
    base = os.environ.get("WXD_SCHEMA", "dbt_lh")
    return f"{base}_{suffix}" if suffix else base


# ── Flow definition — matches create_complaints_status_summary_flow.py ────────
# FLOW_NAME derives from the DataStage flow builder so both scripts stay in sync.
# Same DEMO_NAME default as the flow builder — a different default named a job
# that does not exist.
def _demo_flow_name() -> str:
    demo = os.environ.get("DEMO_NAME", "").strip() or "ibmas-lakehouse-demo"
    return f"{demo} - Silver Complaints Status Summary (DataStage flow)"


FLOW_NAME   = _demo_flow_name()
CATALOG     = os.environ.get("WXD_SPARK_CATALOG", "iceberg_data")
SRC_SCHEMA  = _wxd_schema("02_bronze")
TGT_SCHEMA  = _wxd_schema("03_silver")
SRC_TABLE   = "bronze_babtec_complaints"
TGT_TABLE   = "silver_complaints_status_summary"

# Columns emitted by the DataStage flow (source schema for input, target schema
# for output — the transformer adds _transformed_at).
SRC_FIELDS = [
    {"name": "rek_status",          "type": "varchar"},
    {"name": "fauf",                "type": "varchar"},
]
TGT_FIELDS = [
    {"name": "rek_status",          "type": "varchar"},
    {"name": "status_count",        "type": "bigint"},
    {"name": "distinct_fauf_count", "type": "bigint"},
    {"name": "_transformed_at",     "type": "timestamp"},
]

# The SQL the source connector pushes down — carried in the sqlJob facet so the
# Manta UI can show the transformation logic.
PUSHDOWN_SQL = (
    f"SELECT rek_status, CAST(count(*) AS bigint) AS status_count,"
    f" CAST(count(distinct fauf) AS bigint) AS distinct_fauf_count"
    f" FROM {CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"
    f" GROUP BY rek_status"
)


def _env(key: str, default: str = "") -> str:
    return os.environ.get(key, default).strip()


def _presto_namespace() -> str:
    """The presto:// namespace that matches the Presto DSD's registered endpoint.

    Manta's predefined presto:// namespace mapping matches by PREFIX — any
    dataset whose namespace starts with presto:// is resolved via the DSD whose
    registered host:port matches the remainder.  The Presto DSD registers
    WXD_HOST:WXD_PORT (the external route, port 443) as its primary endpoint.
    """
    host = _env("WXD_HOST")   # no built-in host: a stale one resolves to no DSD, silently
    if not host:
        raise RuntimeError("WXD_HOST not set in .env - run bin/demo setup")
    port = _env("WXD_PORT", "443")
    return f"presto://{host}:{port}"


def _zen_token() -> str:
    username = _env("WXD_CPD_USERNAME", "cpadmin")
    api_key  = _env("WXD_API_KEY")
    return base64.b64encode(f"{username}:{api_key}".encode()).decode()


def _schema_facet(fields: list[dict]) -> dict:
    return {
        "_producer": "https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc",
        "_schemaURL": "https://openlineage.io/spec/facets/1-1-1/SchemaDatasetFacet.json",
        "fields": [{"name": f["name"], "type": f["type"]} for f in fields],
    }


def _build_events(run_id: str, event_time: str, namespace: str) -> list[dict]:
    """Build a START + COMPLETE pair for the DataStage flow as a top-level OL Job.

    The job name is the plain flow name.  The namespace is dbt_lh (same as
    the dbt jobs), which groups everything under one namespace in the CPD UI.

    Dataset namespaces use presto:// so the predefined Manta mapping resolves
    them against the Presto DSD — giving Table nodes instead of orphaned
    OpenLineage Data Set nodes.
    """
    presto_ns = _presto_namespace()
    src_dataset = f"{CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}"
    tgt_dataset = f"{CATALOG}.{TGT_SCHEMA}.{TGT_TABLE}"

    base = {
        "producer": "https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc/scripts/datastage/emit_datastage_lineage.py",
        "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent",
        "run": {
            "runId": run_id,
            "facets": {},
        },
        "job": {
            "namespace": namespace,
            "name": FLOW_NAME,
            "facets": {
                "jobType": {
                    "_producer": "https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc",
                    "_schemaURL": "https://openlineage.io/spec/facets/2-0-2/JobTypeJobFacet.json",
                    "processingType": "BATCH",
                    "integration": "DATASTAGE",
                    "jobType": "FLOW",
                },
                "sql": {
                    "_producer": "https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc",
                    "_schemaURL": "https://openlineage.io/spec/facets/1-0-1/SQLJobFacet.json",
                    "query": PUSHDOWN_SQL,
                },
                "documentation": {
                    "_producer": "https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc",
                    "_schemaURL": "https://openlineage.io/spec/facets/1-0-1/DocumentationJobFacet.json",
                    "description": (
                        "DataStage flow: reads bronze_babtec_complaints via SQL pushdown GROUP BY "
                        "rek_status, adds _transformed_at via CTransformerStage, writes "
                        "silver_complaints_status_summary."
                    ),
                },
            },
        },
        "inputs": [{
            "namespace": presto_ns,
            "name": src_dataset,
            "facets": {
                "schema": _schema_facet(SRC_FIELDS),
                "dataSource": {
                    "_producer": "https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc",
                    "_schemaURL": "https://openlineage.io/spec/facets/1-0-2/DatasourceDatasetFacet.json",
                    "name": "watsonx.data Presto",
                    "uri": f"{presto_ns}/{src_dataset}",
                },
            },
        }],
        "outputs": [{
            "namespace": presto_ns,
            "name": tgt_dataset,
            "facets": {
                "schema": _schema_facet(TGT_FIELDS),
                "dataSource": {
                    "_producer": "https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc",
                    "_schemaURL": "https://openlineage.io/spec/facets/1-0-2/DatasourceDatasetFacet.json",
                    "name": "watsonx.data Presto",
                    "uri": f"{presto_ns}/{tgt_dataset}",
                },
                "columnLineage": {
                    "_producer": "https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc",
                    "_schemaURL": "https://openlineage.io/spec/facets/1-1-1/ColumnLineageDatasetFacet.json",
                    "fields": {
                        "rek_status": {
                            "inputFields": [{"namespace": presto_ns, "name": src_dataset, "field": "rek_status"}],
                        },
                        "status_count": {
                            "inputFields": [{"namespace": presto_ns, "name": src_dataset, "field": "rek_status"}],
                            "transformationDescription": "COUNT(*) GROUP BY rek_status",
                            "transformationType": "AGGREGATE",
                        },
                        "distinct_fauf_count": {
                            "inputFields": [{"namespace": presto_ns, "name": src_dataset, "field": "fauf"}],
                            "transformationDescription": "COUNT(DISTINCT fauf) GROUP BY rek_status",
                            "transformationType": "AGGREGATE",
                        },
                        "_transformed_at": {
                            "inputFields": [],
                            "transformationDescription": "DSJobStartTimestamp macro (CTransformerStage)",
                            "transformationType": "IDENTITY",
                        },
                    },
                },
            },
        }],
    }

    start = {**base, "eventType": "START",    "eventTime": event_time}
    complete = {**base, "eventType": "COMPLETE", "eventTime": event_time}
    return [start, complete]


def _post_event(event: dict, manta_url: str, endpoint: str,
                zen_token: str, verify, dry_run: bool) -> bool:
    """POST one event to Manta. Returns True on success."""
    if dry_run:
        print(f"  [dry-run] would POST {event['eventType']} event for job: {event['job']['name']}")
        return True

    url = manta_url.rstrip("/") + endpoint
    headers = {
        "Authorization": f"ZenApiKey {zen_token}",
        "Content-Type": "application/json",
    }
    try:
        r = requests.post(url, headers=headers, json=event, verify=verify, timeout=30)
        if r.status_code == 201:
            print(f"  ✓ {event['eventType']} → HTTP {r.status_code}")
            return True
        print(f"  ✗ {event['eventType']} → HTTP {r.status_code}: {r.text[:200]}")
        return False
    except requests.RequestException as exc:
        print(f"  ✗ {event['eventType']} → {exc}")
        return False


def _record(outcome: str, reason: str, url: str, sent: int = 0, failed: int = 0) -> None:
    """Add the outcome to .state/lineage.json (backend "datastage"), like the dbt emitter."""
    try:
        sys.path.insert(0, str(ROOT / "scripts" / "lineage"))
        from emit_openlineage import record_outcomes, _outcome
        record_outcomes({"datastage": _outcome(outcome, reason, url, sent, failed)})
    except Exception as exc:  # noqa: BLE001 - the state file is a report only
        print(f"  (could not record the lineage outcome: {exc})")


def emit(dry_run: bool = False) -> int:
    """Emit START + COMPLETE events for the DataStage flow.

    Returns 0 on success, 1 on a configuration error, 2 when events were not
    delivered (rejected, or no TLS trust). The outcome is also recorded in
    .state/lineage.json as backend "datastage"."""
    manta_url = _env("OPENLINEAGE_MANTA_URL")
    if not manta_url:
        print("ERROR: OPENLINEAGE_MANTA_URL is not set in .env — cannot emit to Manta")
        return 1

    endpoint  = _env("OPENLINEAGE_MANTA_ENDPOINT", "/gov_lineage/v2/lineage_events/openlineage")
    zen_token = _zen_token()
    namespace = _env("OPENLINEAGE_NAMESPACE", _env("WXD_SCHEMA", "dbt_lh"))
    try:
        presto_ns = _presto_namespace()
    except RuntimeError as exc:
        print(f"ERROR: {exc}")
        _record("error", str(exc), manta_url)
        return 1

    # The events carry the never-expiring API key: verified like every other call
    # (scripts/lib/tls.py); unverified only on an explicit WXD_SSL_VERIFY=false.
    verify = tls.verify(label="datastage-lineage")
    if verify is False and _env("WXD_SSL_VERIFY").lower() not in {"0", "false", "no"}:
        why = ("no CA bundle and no OS trust store — run bin/demo setup "
               "(writes certs/watsonxdata-ca.pem), or set WXD_SSL_VERIFY=false to opt out")
        print(f"  ✗ lineage: datastage=failed — not sending: {why}")
        _record("failed", why, manta_url)
        return 2

    run_id     = str(uuid.uuid4())
    event_time = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

    print(f"\nEmitting DataStage lineage events to Manta:")
    print(f"  URL       : {manta_url}{endpoint}")
    print(f"  Job       : {FLOW_NAME}")
    print(f"  Namespace : {namespace}")
    print(f"  Dataset NS: {presto_ns}")
    print(f"  Input     : {presto_ns}/{CATALOG}.{SRC_SCHEMA}.{SRC_TABLE}")
    print(f"  Output    : {presto_ns}/{CATALOG}.{TGT_SCHEMA}.{TGT_TABLE}")
    print(f"  Run ID    : {run_id}")
    if dry_run:
        print(f"  [DRY RUN — no events will be sent]")

    events = _build_events(run_id, event_time, namespace)
    # Every event is attempted (no short-circuit) so the count below is honest.
    results = [_post_event(e, manta_url, endpoint, zen_token, verify, dry_run) for e in events]
    ok = all(results)
    if dry_run:
        return 0

    sent, failed = results.count(True), results.count(False)
    if ok:
        print(f"\n  lineage: datastage=ok ({sent} events accepted). "
              f"Lineage appears in the CPD UI within seconds.")
        print(f"  View: {manta_url.rstrip('/')}"
              f"/lineage?assetsIds=&startingAssetDirection=upstreamDownstream"
              f"&featureFiltersScopeSettingsCloud=false&numberOfHops=50&context=cpd")
        _record("ok", "", manta_url, sent, failed)
        return 0
    print(f"\n  ✗ lineage: datastage=failed ({failed} of {sent + failed} events rejected) "
          f"— the CPD lineage graph was NOT updated")
    _record("failed", f"{failed} of {sent + failed} events rejected", manta_url, sent, failed)
    return 2


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Emit OpenLineage COMPLETE event for the DataStage demo flow to IBM Manta."
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="Print what would be sent without making any HTTP requests."
    )
    parser.add_argument(
        "--dump", action="store_true",
        help="Print the full event JSON to stdout (implies --dry-run)."
    )
    args = parser.parse_args()

    if args.dump:
        run_id     = str(uuid.uuid4())
        event_time = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        namespace  = _env("OPENLINEAGE_NAMESPACE", _env("WXD_SCHEMA", "dbt_lh"))
        events = _build_events(run_id, event_time, namespace)
        print(json.dumps(events, indent=2))
        return

    sys.exit(emit(dry_run=args.dry_run))


if __name__ == "__main__":
    main()
