#!/usr/bin/env python3
# -----------------------------------------------------------------------------
#  emit_kafka_lineage.py — OpenLineage events for the Kafka producer and the Iceberg sink
#
#  WHY THIS EXISTS
#  ---------------
#  The Kafka track has two steps that no OpenLineage integration covers:
#
#      seed CSV  --[csv_to_kafka.py]-->  topic mfg.raw.<entity>  --[Kafka Connect Iceberg sink]-->
#      iceberg_data.kafka_lh_02_bronze.bronze_<source>
#
#  The Spark MERGE job after it (bronze -> silver -> gold) emits its own, genuine events through
#  openlineage-spark. Without this script the graph starts at kafka bronze and the topics, the
#  producer and the sink are missing.
#
#  WHAT THESE EVENTS ARE — AND ARE NOT
#  -----------------------------------
#  They are ASSERTED by this repo, not captured from the producer or from Kafka Connect (neither has
#  an OpenLineage integration). Every job carries a documentation facet that says so, the job type is
#  labelled, and the events are sent only for what actually happened:
#    * producer : only for an entity whose produce is recorded in .state/kafka.json (rows, time)
#    * sink     : only while Kafka Connect reports that connector RUNNING
#  Nothing is sent for an entity that was not produced or whose connector is not running.
#  This is the second hand-built exception next to scripts/datastage/emit_datastage_lineage.py and
#  follows the same rules: opt-in by command (`bin/demo kafka lineage --emit`), never from run-all,
#  dbt or any other script, and no column lineage, no other flows.
#
#  Graph (per entity)
#  ------------------
#    file://localhost/<seed csv>  ->  [kafka-produce-<entity>]  ->  kafka://kafka:9092/<topic>
#    kafka://kafka:9092/<topic>   ->  [kafka-sink-<entity>]     ->  presto://<host>:<port>/iceberg_data.kafka_lh_02_bronze.bronze_<source>
#
#  The job namespace is the Kafka use case's (kafka_lh), so Marquez and Manta list it apart from
#  dbt_lh and spark_lh. The Iceberg output uses the presto:// namespace Manta already maps through
#  the Presto DSD, so it resolves to the real catalog table when that table is catalogued.
#
#  Targets (each one used only when configured AND it answers, like emit_openlineage.py):
#    Manta           OPENLINEAGE_MANTA_URL        ZenApiKey, verified TLS, scanner-service probe
#    Marquez local   OPENLINEAGE_URL              Docker stack on this workstation
#    Marquez on OCP  OPENLINEAGE_OCP_URL, else the route derived from WXD_CPD_HOST
#                    (marquez-api.<apps domain>) — probed, skipped when it does not answer
#
#  Usage
#  -----
#    bin/demo kafka lineage --emit             # send
#    bin/demo kafka lineage --emit --dry-run   # print what would be sent
#    python scripts/lineage/emit_kafka_lineage.py [--dry-run] [--entity sap_operations ...]
#
#  Exit: 0 sent (or dry run) · 1 configuration / nothing to send · 2 a target rejected the events
# -----------------------------------------------------------------------------
from __future__ import annotations

import argparse
import base64
import importlib.util
import json
import os
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from lib import progress, tls  # noqa: E402

tls.init()   # before requests/urllib3 are imported

import requests  # noqa: E402

try:
    from dotenv import load_dotenv
    load_dotenv(ROOT / ".env")
except ImportError:
    pass

SRC = "kafka-lineage"
PRODUCER_URI = "https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc/scripts/lineage/emit_kafka_lineage.py"
FACET_PRODUCER = "https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc"
RUN_EVENT_SCHEMA = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"
KAFKA_NS = "kafka://kafka:9092"             # the broker's own identity, shared by producer and sink
MANTA_ENDPOINT_DEFAULT = "/gov_lineage/v2/lineage_events/openlineage"
PRODUCE_STATE = ROOT / ".state" / "kafka.json"

# entity | sink connector | seed csv | bronze table      (the same list deploy_connectors.sh uses)
ENTITIES: dict[str, tuple[str, str, str]] = {
    "sap_production_orders": ("mfg-sink-sap-production-orders", "raw_sap_production_orders.csv", "bronze_sap_production_orders"),
    "sap_operations":        ("mfg-sink-sap-operations",        "raw_sap_operations.csv",        "bronze_sap_operations"),
    "babtec_complaints":     ("mfg-sink-babtec-complaints",     "raw_babtec_complaints.csv",     "bronze_babtec_complaints"),
    "component_state":       ("mfg-sink-component-state",       "raw_component_state.csv",       "bronze_opcua_component_states"),
}


def _env(key: str, default: str = "") -> str:
    return os.environ.get(key, default).strip()


def _schemas_module():
    """03-kafka/schemas.py (the folder name starts with a digit, so it is loaded by path)."""
    spec = importlib.util.spec_from_file_location("kafka_schemas", ROOT / "03-kafka" / "schemas.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules['kafka_schemas'] = mod   # py3.14: dataclasses look the module up
    spec.loader.exec_module(mod)
    return mod


def _now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _iso_utc(ts_iso: str) -> str:
    """'2026-11-04T12:51:34+0100' -> '2026-11-04T11:51:34Z'; falls back to now."""
    try:
        return datetime.strptime(ts_iso, "%Y-%m-%dT%H:%M:%S%z").astimezone(timezone.utc) \
            .isoformat().replace("+00:00", "Z")
    except (ValueError, TypeError):
        return _now()


# --------------------------------------------------------------------------------------------
# events
# --------------------------------------------------------------------------------------------

def _facet(schema: str, **body) -> dict:
    return {"_producer": FACET_PRODUCER, "_schemaURL": schema, **body}


def _schema_fields(columns: list[tuple[str, str]]) -> dict:
    return _facet("https://openlineage.io/spec/facets/1-1-1/SchemaDatasetFacet.json",
                  fields=[{"name": n, "type": t} for n, t in columns])


def _job(name: str, namespace: str, processing: str, doc: str) -> dict:
    return {
        "namespace": namespace,
        "name": name,
        "facets": {
            "jobType": _facet("https://openlineage.io/spec/facets/2-0-2/JobTypeJobFacet.json",
                              processingType=processing, integration="KAFKA", jobType="JOB"),
            "documentation": _facet("https://openlineage.io/spec/facets/1-0-1/DocumentationJobFacet.json",
                                    description=doc),
        },
    }


def build_events(entity: str, namespace: str, presto_ns: str, catalog: str, bronze_schema: str,
                 produced: dict | None, connector_state: str | None) -> list[dict]:
    """START+COMPLETE pairs for the producer (when produced) and the sink (when RUNNING)."""
    connector, csv_name, table = ENTITIES[entity]
    schemas = _schemas_module()
    cols = schemas.columns(entity)
    topic = schemas.topic_for(entity)
    seed = {"namespace": "file://localhost", "name": f"01-dbt/seeds/{csv_name}",
            "facets": {"schema": _schema_fields(cols)}}
    topic_ds = {"namespace": KAFKA_NS, "name": topic, "facets": {"schema": _schema_fields(cols)}}
    table_name = f"{catalog}.{bronze_schema}.{table}"
    iceberg = {"namespace": presto_ns, "name": table_name,
               "facets": {"schema": _schema_fields(cols),
                          "dataSource": _facet("https://openlineage.io/spec/facets/1-0-2/DatasourceDatasetFacet.json",
                                               name="watsonx.data Presto", uri=f"{presto_ns}/{table_name}")}}
    # The SAME table as openlineage-spark names it (measured on the OpenShift Marquez): namespace
    # s3://<bucket>, name <schema>/<table>. Listed as a second output of the sink so the merge job's
    # input (which Spark reports under this name) joins the chain topic -> bronze -> silver in Marquez.
    # The presto:// name above stays: Manta resolves it through the Presto DSD to the catalog table.
    s3_twin = {"namespace": f"s3://{_env('WXD_SPARK_ASSET_BUCKET') or 'iceberg-bucket'}",
               "name": f"{bronze_schema}/{table}", "facets": {"schema": _schema_fields(cols)}}

    def pair(job: dict, inputs: list, outputs: list, start: str, end: str) -> list[dict]:
        run = {"runId": str(uuid.uuid4())}
        base = {"run": run, "job": job, "inputs": inputs, "outputs": outputs,
                "producer": PRODUCER_URI, "schemaURL": RUN_EVENT_SCHEMA}
        return [{**base, "eventType": "START", "eventTime": start},
                {**base, "eventType": "COMPLETE", "eventTime": end}]

    events: list[dict] = []
    if produced:
        t = _iso_utc(produced.get("ts_iso", ""))
        out = {**topic_ds, "outputFacets": {"outputStatistics": _facet(
            "https://openlineage.io/spec/facets/1-0-2/OutputStatisticsOutputDatasetFacet.json",
            rowCount=int(produced.get("rows") or 0))}}
        events += pair(
            _job(f"kafka-produce-{entity}", namespace, "BATCH",
                 f"ASSERTED by emit_kafka_lineage.py from .state/kafka.json, not captured: csv_to_kafka.py "
                 f"produced {produced.get('rows')} rows of {csv_name} to {topic} as Avro."),
            [seed], [out], t, t)
    if connector_state == "RUNNING":
        t = _now()
        events += pair(
            _job(f"kafka-sink-{entity}", namespace, "STREAMING",
                 f"ASSERTED by emit_kafka_lineage.py, not captured: Kafka Connect connector {connector} "
                 f"(Iceberg sink) was RUNNING when this was sent; it appends {topic} to {table_name}. "
                 f"Kafka Connect has no OpenLineage integration."),
            [topic_ds], [iceberg, s3_twin], t, t)
    return events


# --------------------------------------------------------------------------------------------
# targets
# --------------------------------------------------------------------------------------------

def _ocp_marquez_url() -> str:
    sys.path.insert(0, str(ROOT / "scripts" / "lineage"))
    from emit_openlineage import derived_ocp_marquez_url
    return derived_ocp_marquez_url()


def _probe(url: str, path: str, verify) -> bool:
    try:
        return requests.get(url.rstrip("/") + path, timeout=5, verify=verify).ok
    except requests.RequestException:
        return False


def resolve_targets(verify) -> list[dict]:
    """[{name, url, post_url, headers, verify}] for every target that is configured and answers."""
    targets: list[dict] = []

    manta = _env("OPENLINEAGE_MANTA_URL")
    if manta:
        sys.path.insert(0, str(ROOT / "scripts" / "lineage"))
        try:
            import emit_openlineage as eo
            mv, why = eo.manta_verify()
            if mv is None:
                progress.detail(SRC, f"Manta skipped: {why}", "SKIP")
            else:
                outcome, reason = eo.manta_preflight(manta, mv, check_dsd=False)
                if outcome == "ok":
                    targets.append({"name": "manta", "url": manta,
                                    "post_url": manta.rstrip("/") + _env("OPENLINEAGE_MANTA_ENDPOINT", MANTA_ENDPOINT_DEFAULT),
                                    "headers": {"Authorization": eo._manta_auth_header()}, "verify": mv})
                else:
                    progress.detail(SRC, f"Manta skipped: {outcome} - {reason}", "SKIP")
        except Exception as exc:  # noqa: BLE001
            progress.detail(SRC, f"Manta skipped: {type(exc).__name__}: {str(exc)[:120]}", "SKIP")

    seen: set[str] = set()
    for label, url in (("marquez-local", _env("OPENLINEAGE_URL")),
                       ("marquez-ocp", _ocp_marquez_url())):
        url = url.rstrip("/")
        if url.endswith("/api/v1/lineage"):
            url = url[: -len("/api/v1/lineage")]
        if not url or url in seen:
            continue
        seen.add(url)
        if _probe(url, "/api/v1/namespaces", verify):
            targets.append({"name": label, "url": url, "post_url": url + "/api/v1/lineage",
                            "headers": {}, "verify": verify})
        else:
            progress.detail(SRC, f"{label} skipped: {url} not reachable", "SKIP")
    return targets


def _post(target: dict, event: dict) -> bool:
    try:
        r = requests.post(target["post_url"], json=event, timeout=30, verify=target["verify"],
                          headers={"Content-Type": "application/json", **target["headers"]})
    except requests.RequestException as exc:
        progress.detail(SRC, f"{target['name']}: {event['eventType']} {event['job']['name']} -> {type(exc).__name__}", "FAIL")
        return False
    if r.status_code in (200, 201, 202, 204):
        return True
    progress.detail(SRC, f"{target['name']}: {event['eventType']} {event['job']['name']} -> "
                         f"HTTP {r.status_code} {r.text[:120]}", "FAIL")
    return False


def _connector_state(name: str) -> str | None:
    """RUNNING / PAUSED / FAILED ... from the Connect REST API, None when it does not answer."""
    base = _env("KAFKA_CONNECT_URL", "http://localhost:38083").rstrip("/")
    try:
        r = requests.get(f"{base}/connectors/{name}/status", timeout=5)
        return (r.json().get("connector") or {}).get("state") if r.ok else None
    except (requests.RequestException, ValueError):
        return None


def _record(outcomes: dict) -> None:
    try:
        sys.path.insert(0, str(ROOT / "scripts" / "lineage"))
        from emit_openlineage import record_outcomes
        record_outcomes(outcomes)
    except Exception as exc:  # noqa: BLE001 - the state file is a report only
        progress.detail(SRC, f"could not record the outcome: {exc}", "WARN")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Assert OpenLineage events for the Kafka producer and Iceberg sink "
                                             "(opt-in; see the header of this file).")
    ap.add_argument("--dry-run", action="store_true", help="print the events, send nothing")
    ap.add_argument("--entity", action="append", choices=sorted(ENTITIES), help="repeatable; default all four")
    args = ap.parse_args(argv)

    namespace = _env("OPENLINEAGE_KAFKA_NAMESPACE") or _env("WXD_KAFKA_MERGE_SCHEMA") or "kafka_lh"
    catalog = _env("WXD_CATALOG", "iceberg_data")
    bronze_schema = _env("WXD_KAFKA_SCHEMA") or f"{namespace}_02_bronze"
    host = _env("WXD_HOST")
    if not host:
        print("ERROR: WXD_HOST not set in .env - run bin/demo setup")
        return 1
    presto_ns = f"presto://{host}:{_env('WXD_PORT', '443')}"

    try:
        produced_all = json.loads(PRODUCE_STATE.read_text()).get("files", {})
    except (OSError, ValueError):
        produced_all = {}

    events: list[dict] = []
    for entity in (args.entity or list(ENTITIES)):
        produced = produced_all.get(entity)
        state = _connector_state(ENTITIES[entity][0])
        if not produced:
            progress.detail(SRC, f"{entity}: not produced yet (no entry in .state/kafka.json) - no producer event", "SKIP")
        if state != "RUNNING":
            progress.detail(SRC, f"{entity}: connector {ENTITIES[entity][0]} is {state or 'unreachable'} - no sink event", "SKIP")
        events += build_events(entity, namespace, presto_ns, catalog, bronze_schema, produced, state)
    if not events:
        print("nothing to send: no entity was produced and no connector is running")
        return 1

    print(f"\nKafka lineage (ASSERTED, opt-in): {len(events)} events · job namespace {namespace} · "
          f"{'DRY RUN' if args.dry_run else 'sending'}")
    for e in events:
        if e["eventType"] == "COMPLETE":
            ins = ", ".join(f"{i['namespace']}/{i['name']}" for i in e["inputs"])
            outs = ", ".join(f"{o['namespace']}/{o['name']}" for o in e["outputs"])
            print(f"  {e['job']['name']:<38} {ins}  ->  {outs}")
    if args.dry_run:
        return 0

    verify = tls.verify(label="kafka-lineage")
    targets = resolve_targets(verify)
    if not targets:
        print("\n  no lineage target answers (Manta / local Marquez / OpenShift Marquez) - nothing sent")
        _record({"kafka": {"outcome": "skipped", "reason": "no target reachable", "url": "",
                           "events_ok": 0, "events_failed": 0}})
        return 1

    worst, summary = 0, []
    for t in targets:
        ok = sum(_post(t, e) for e in events)
        bad = len(events) - ok
        summary.append(f"{t['name']}={'ok' if not bad else 'failed'}({ok}/{len(events)})")
        if bad:
            worst = 2
        _record({f"kafka-{t['name']}": {"outcome": "ok" if not bad else "failed",
                                        "reason": "" if not bad else f"{bad} of {len(events)} events rejected",
                                        "url": t["url"], "events_ok": ok, "events_failed": bad}})
    print(f"\n  lineage: kafka {' '.join(summary)}")
    return worst


if __name__ == "__main__":
    sys.exit(main())
