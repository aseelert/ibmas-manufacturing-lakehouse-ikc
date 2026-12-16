#!/usr/bin/env python3
"""seed_om_all.py - fill OpenMetadata for every build path that exists.

Discovers which medallion schemas really exist in Presto (dbt_lh_*, spark_lh_*,
kafka_lh_* - names from WXD_SCHEMA / WXD_SPARK_SCHEMA / WXD_KAFKA_SCHEMA) and,
only for those, seeds the tables the Presto crawl / dbt pass already created:

  descriptions   table + column text from 01-dbt/models/*/schema.yml (dbt is the
                 source of truth), Kafka-only objects from 03-kafka/catalog_docs.yml
  lineage        raw -> bronze -> silver -> gold per path (edges from the dbt
                 manifest; the same model names exist on every path), and for
                 Kafka the topic -> bronze edge (messaging service + topics)
  profiler       row/null/distinct/min/max/mean computed in Presto and stored as
                 the table + column profile (the container profiler cannot do it
                 on this Presto)
  sample data    50 rows per table
  data quality   not_null / unique / row-count test cases from the dbt tests,
                 executed here, results stored
  domains        one per build path, tables assigned

Idempotent. Optional: --only descriptions,lineage,profile,sample,quality,domains.
OM_BASE defaults to http://localhost:8595.
"""
from __future__ import annotations

import argparse
import base64
import datetime as dt
import decimal
import json
import os
import re
import sys
import time
from pathlib import Path

import requests
import yaml

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(Path(__file__).resolve().parent))   # om_extras, seed_openmetadata
OM_BASE = os.getenv("OM_BASE", "http://localhost:8595")
SERVICE = os.getenv("OM_SERVICE", "lakehouse-watsonxdata-presto")
CATALOG = os.getenv("WXD_CATALOG", "iceberg_data")
LAYERS = ("raw", "bronze", "silver", "gold")
ALL_STEPS = ("tables", "descriptions", "lineage", "profile", "sample", "quality", "domains",
             "columns", "pipelines", "metadata")
NUMERIC = ("tinyint", "smallint", "integer", "bigint", "real", "double", "decimal")


def log(msg: str) -> None:
    print(f"[om-seed] {msg}", flush=True)


# ---------------------------------------------------------------- environment
def load_env() -> None:
    from dotenv import load_dotenv  # noqa: PLC0415
    load_dotenv(ROOT / ".env")


def prefixes() -> dict[str, str]:
    kafka = os.getenv("WXD_KAFKA_SCHEMA", "kafka_lh_02_bronze")
    return {"dbt": os.getenv("WXD_SCHEMA", "dbt_lh"),
            "spark": os.getenv("WXD_SPARK_SCHEMA", "spark_lh"),
            "kafka": re.sub(r"_02_bronze$", "", kafka)}


class Presto:
    def __init__(self) -> None:
        from lib import tls  # noqa: PLC0415
        self.tls = tls

    def run(self, sql: str, tries: int = 3) -> list:
        import prestodb  # noqa: PLC0415
        last = None
        for i in range(tries):
            try:
                c = prestodb.dbapi.connect(
                    host=os.environ["WXD_HOST"], port=int(os.environ.get("WXD_PORT", "443")),
                    user=os.environ["WXD_USER"], catalog=CATALOG, http_scheme="https",
                    http_headers={"LhInstanceId": os.environ.get("WXD_INSTANCE_ID", "")},
                    auth=prestodb.auth.BasicAuthentication(os.environ["WXD_USER"], os.environ["WXD_API_KEY"]),
                    request_timeout=180)
                c._http_session.verify = self.tls.verify(label="seed_om_all")
                cur = c.cursor()
                cur.execute(sql)
                return cur.fetchall()
            except Exception as exc:  # noqa: BLE001 - authenticator flaps: retry
                last = exc
                time.sleep(1 + 2 * i)
        raise last  # type: ignore[misc]


def discover(p: Presto) -> dict[str, dict[str, dict[str, list[str]]]]:
    """{path: {layer: {schema: [tables]}}} - only what exists in Presto right now."""
    pre = prefixes()
    rows = p.run("SELECT table_schema, table_name FROM information_schema.tables "
                 "WHERE table_schema LIKE '%\\_0%' ESCAPE '\\'")
    found: dict = {}
    for schema, table in rows:
        for path, prefix in pre.items():
            m = re.fullmatch(rf"{re.escape(prefix)}_0[1-4]_(raw|bronze|silver|gold)", schema)
            if m:
                found.setdefault(path, {}).setdefault(m.group(1), {}).setdefault(schema, []).append(table)
    return found


# ------------------------------------------------------------------ OpenMetadata
class OM:
    def __init__(self) -> None:
        r = requests.post(f"{OM_BASE}/api/v1/users/login", timeout=30,
                          json={"email": "admin@open-metadata.org",
                                "password": base64.b64encode(b"admin").decode()})
        r.raise_for_status()
        self.s = requests.Session()
        self.s.headers.update({"Authorization": f"Bearer {r.json()['accessToken']}"})

    def call(self, method: str, path: str, ok=(200, 201), params=None, **kw):
        r = self.s.request(method, f"{OM_BASE}/api/v1/{path}", timeout=120, params=params, **kw)
        if r.status_code not in ok:
            raise RuntimeError(f"{method} /{path} -> {r.status_code} {r.text[:240]}")
        return r.json() if r.text else {}

    def table(self, fqn: str, fields: str = "columns") -> dict | None:
        r = self.s.get(f"{OM_BASE}/api/v1/tables/name/{fqn}", params={"fields": fields}, timeout=60)
        return r.json() if r.status_code == 200 else None


def fqn_of(schema: str, table: str) -> str:
    return f"{SERVICE}.{CATALOG}.{schema}.{table}"


# ----------------------------------------------------------------- documentation
def dbt_models() -> dict[str, dict]:
    """model -> {description, columns}: dbt schema.yml files plus 03-kafka/catalog_docs.yml
    (same shape; its columns are added to the dbt model of the same name)."""
    docs: dict[str, dict] = {}
    files = sorted((ROOT / "01-dbt" / "models").rglob("*.yml"))
    extra = ROOT / "03-kafka" / "catalog_docs.yml"
    if extra.exists():
        files.append(extra)
    for f in files:
        data = yaml.safe_load(f.read_text()) or {}
        # raw_* tables are dbt SOURCES (bronze_sources.yml), the rest are models
        items = list(data.get("models") or []) + [t for src in (data.get("sources") or [])
                                                  for t in (src.get("tables") or [])]
        for m in items:
            d = docs.setdefault(m["name"], {"description": "", "columns": {}})
            if m.get("description") and not d["description"]:
                d["description"] = " ".join(str(m["description"]).split())
            for c in (m.get("columns") or []):
                d["columns"].setdefault(c["name"], c)
    return docs


def step_create_tables(om: OM, p: Presto, found: dict) -> None:
    """Create database, schemas and tables (with columns) in OpenMetadata straight from Presto.

    This replaces what the Presto metadata crawl used to do as a side effect of Pass 1: that workflow
    runs a test connection first and a slow engine aborts it before anything exists, while Pass 2 (dbt)
    only decorates tables that are ALREADY there ("Unable to find the table ..."). Idempotent (PUT).
    """
    from seed_openmetadata import _map_column_type  # noqa: PLC0415
    kinds = {(sch, t): ty for sch, t, ty in p.run(
        "SELECT table_schema, table_name, table_type FROM information_schema.tables "
        "WHERE table_schema LIKE '%\\_0%' ESCAPE '\\'")}
    om.call("PUT", "databases", json={"name": CATALOG, "service": SERVICE})
    made = 0
    for path, layers in found.items():
        for ss in layers.values():
            for schema, tabs in ss.items():
                om.call("PUT", "databaseSchemas", json={"name": schema, "database": f"{SERVICE}.{CATALOG}"})
                for name in sorted(tabs):
                    # only what is missing: a PUT of an existing table REPLACES its description (and the
                    # create body has none), which wiped the dbt descriptions on every later invocation
                    have = om.table(fqn_of(schema, name))
                    if have and have.get("columns"):
                        continue
                    cols = []
                    for i, (c, ty) in enumerate(columns_of(p, schema, name)):
                        m = _map_column_type(ty)
                        m["name"], m["ordinalPosition"] = c, i + 1
                        cols.append(m)
                    view = "VIEW" in str(kinds.get((schema, name), "")).upper()
                    om.call("PUT", "tables", json={
                        "name": name, "databaseSchema": f"{SERVICE}.{CATALOG}.{schema}", "columns": cols,
                        "tableType": "View" if view else "Iceberg"})
                    made += 1
    log(f"tables: {made} created from Presto (existing ones are left alone)")


def step_repair_columns(om: OM, p: Presto, tables: list[tuple[str, str, str]]) -> None:
    """Give every OpenMetadata table that has NO columns its columns from Presto.

    The Presto crawl (Pass 1) asks `SHOW COLUMNS` and this engine sometimes answers 503/502; the table is
    then stored as an empty shell (seen on spark_lh_03_silver.silver_sap_production_orders), and every later
    step (profile, column lineage, tags) fails on it.
    """
    from seed_openmetadata import _map_column_type  # noqa: PLC0415
    fixed = 0
    for path, schema, name in tables:
        t = om.table(fqn_of(schema, name))
        if not t or t.get("columns"):
            continue
        cols = []
        for i, (c, ty) in enumerate(columns_of(p, schema, name)):
            m = _map_column_type(ty)
            m["name"] = c
            m["ordinalPosition"] = i + 1
            cols.append(m)
        om.call("PUT", "tables", json={"name": name, "databaseSchema": f"{SERVICE}.{CATALOG}.{schema}",
                                       "columns": cols})
        fixed += 1
        log(f"repaired {path} {schema}.{name}: {len(cols)} columns from Presto")
    if not fixed:
        log("columns: every table has its columns")


def step_descriptions(om: OM, tables: list[tuple[str, str, str]]) -> None:
    docs = dbt_models()
    done = 0
    for path, schema, name in tables:
        d = docs.get(name)
        t = om.table(fqn_of(schema, name))
        if not d or not t:
            continue
        ops = []
        if d["description"] and not t.get("description"):
            ops.append({"op": "add", "path": "/description", "value": d["description"]})
        for i, c in enumerate(t.get("columns", [])):
            cd = (d["columns"].get(c["name"]) or {}).get("description")
            if cd and not c.get("description"):
                ops.append({"op": "add", "path": f"/columns/{i}/description",
                            "value": " ".join(str(cd).split())})
        if ops:
            om.call("PATCH", f"tables/{t['id']}", data=json.dumps(ops),
                    headers={"Content-Type": "application/json-patch+json"})
            done += 1
    log(f"descriptions: {done} tables updated from schema.yml")


# ------------------------------------------------------------------------ lineage
def model_parents() -> dict[str, list[str]]:
    """model name -> parent model names, from the dbt manifest."""
    mf = ROOT / "target" / "manifest.json"
    if not mf.exists():
        return {}
    nodes = json.loads(mf.read_text()).get("nodes", {})
    out: dict[str, list[str]] = {}
    for n in nodes.values():
        if n.get("resource_type") == "model":
            out[n["name"]] = [nodes[p]["name"] for p in n.get("depends_on", {}).get("nodes", [])
                              if p in nodes and nodes[p].get("resource_type") == "model"]
    return out


def _existing_details(om: OM, a: dict, b: dict) -> dict:
    """lineageDetails of the a -> b edge as it is now ({} when there is none)."""
    try:
        j = om.call("GET", f"lineage/table/{b['id']}", params={"upstreamDepth": 1, "downstreamDepth": 0})
    except RuntimeError:
        return {}
    for e in j.get("upstreamEdges", []):
        if e.get("fromEntity") == a["id"] and e.get("toEntity") == b["id"]:
            return e.get("lineageDetails") or {}
    return {}


def edge(om: OM, a: dict, b: dict, why: str, columns: list | None = None,
         pipeline: str | None = None) -> None:
    """PUT one table edge. A PUT REPLACES the edge's details, so what is not passed is carried
    over from the edge as it is now (column lineage and pipeline survive a re-run of the plain
    lineage step). columnsLineage entries must name real columns: a wrong name is accepted and
    silently dropped."""
    old = _existing_details(om, a, b)
    det: dict = {"description": why, "source": "Manual"}
    cols = columns if columns else old.get("columnsLineage")
    if cols:
        det["columnsLineage"] = cols
    pl = {"id": pipeline, "type": "pipeline"} if pipeline else (
        {"id": old["pipeline"]["id"], "type": "pipeline"} if old.get("pipeline") else None)
    if pl:
        det["pipeline"] = pl
    om.call("PUT", "lineage", json={"edge": {
        "fromEntity": {"id": a["id"], "type": "table"}, "toEntity": {"id": b["id"], "type": "table"},
        "lineageDetails": det}})


def step_lineage(om: OM, found: dict) -> None:
    parents = model_parents()
    n = 0
    for path, layers in found.items():
        by_name = {t: (s, t) for ls in layers.values() for s, ts in ls.items() for t in ts}
        for child, (cs, cn) in by_name.items():
            ups = list(parents.get(child, []))
            m = re.fullmatch(r"(bronze|silver)_(.+)", child)
            if m and not ups:
                ups = [("raw_" if m.group(1) == "bronze" else "bronze_") + m.group(2)]
            # an upstream that is absent on this path (Kafka has no raw layer) is just skipped
            ct = om.table(fqn_of(cs, cn))
            for up in ups:
                if up not in by_name or not ct:
                    continue
                ut = om.table(fqn_of(*by_name[up]))
                if ut:
                    edge(om, ut, ct, f"{path} path: {up} -> {child}")
                    n += 1
    log(f"lineage: {n} table edges across {len(found)} path(s)")
    if "kafka" in found:
        kafka_topics(om, found["kafka"])


def kafka_topics(om: OM, layers: dict) -> None:
    """Kafka messaging service + one topic per entity, topic -> bronze edge."""
    try:
        om.call("PUT", "services/messagingServices", json={
            "name": "lakehouse-kafka", "serviceType": "Kafka",
            "description": "Kafka add-on: CSV -> Kafka -> Kafka Connect Iceberg sink -> kafka_lh_02_bronze.",
            "connection": {"config": {"type": "Kafka", "bootstrapServers": "kafka:9092",
                                      "schemaRegistryURL": "http://schema-registry:8081"}}})
    except RuntimeError as exc:
        log(f"kafka: messaging service not created ({str(exc)[:120]})")
        return
    n = 0
    for schema, tables in layers.get("bronze", {}).items():
        for t in tables:
            m = re.fullmatch(r"bronze_(.+)", t)
            if not m:
                continue
            topic = f"mfg.raw.{m.group(1)}"
            try:
                tp = om.call("PUT", "topics", json={"name": topic, "service": "lakehouse-kafka",
                                                    "partitions": 1,
                                                    "description": f"Kafka topic feeding {t} (Iceberg sink)."})
                bt = om.table(fqn_of(schema, t))
                if bt:
                    om.call("PUT", "lineage", json={"edge": {
                        "fromEntity": {"id": tp["id"], "type": "topic"},
                        "toEntity": {"id": bt["id"], "type": "table"},
                        "lineageDetails": {"description": "Kafka Connect Iceberg sink", "source": "Manual"}}})
                    n += 1
            except RuntimeError as exc:
                log(f"kafka: topic {topic}: {str(exc)[:120]}")
    log(f"lineage: {n} Kafka topic -> bronze edges")


# ----------------------------------------------------- profile, sample, quality
def columns_of(p: Presto, schema: str, table: str) -> list[tuple[str, str]]:
    return [(r[0], r[1].lower()) for r in p.run(f'SHOW COLUMNS FROM {CATALOG}."{schema}"."{table}"')]


def now_ms() -> int:
    return int(time.time() * 1000)


def step_profile(om: OM, p: Presto, tables: list[tuple[str, str, str]]) -> None:
    done = 0
    for path, schema, name in tables:
        t = om.table(fqn_of(schema, name))
        if not t:
            continue
        cols = columns_of(p, schema, name)
        sel = ["count(*)"]
        for c, ty in cols:
            q = f'"{c}"'
            sel += [f"count({q})", f"count(DISTINCT {q})"]
            sel += ([f"min({q})", f"max({q})", f"avg(CAST({q} AS double))"]
                    if ty.startswith(NUMERIC) else ["NULL", "NULL", "NULL"])
        row = p.run(f'SELECT {", ".join(sel)} FROM {CATALOG}."{schema}"."{name}"')[0]
        total, ts = int(row[0]), now_ms()
        cps = []
        for i, (c, ty) in enumerate(cols):
            nn, dist, lo, hi, avg = row[1 + i * 5: 6 + i * 5]
            prof = {"name": c, "timestamp": ts, "valuesCount": int(nn), "nullCount": total - int(nn),
                    "nullProportion": (total - int(nn)) / total if total else 0,
                    "distinctCount": int(dist),
                    "distinctProportion": int(dist) / int(nn) if nn else 0}
            if ty.startswith(NUMERIC) and lo is not None:
                prof.update({"min": float(lo), "max": float(hi), "mean": float(avg)})
            cps.append(prof)
        om.call("PUT", f"tables/{t['id']}/tableProfile", json={
            "tableProfile": {"timestamp": ts, "columnCount": len(cols), "rowCount": total},
            "columnProfile": cps})
        done += 1
    log(f"profile: {done} tables profiled")


def jsonable(v):
    if isinstance(v, (dt.date, dt.datetime)):
        return v.isoformat()
    if isinstance(v, decimal.Decimal):
        return float(v)
    return v if isinstance(v, (int, float, str, bool)) or v is None else str(v)


def step_sample(om: OM, p: Presto, tables: list[tuple[str, str, str]]) -> None:
    done = 0
    for path, schema, name in tables:
        t = om.table(fqn_of(schema, name))
        if not t:
            continue
        cols = [c for c, _ in columns_of(p, schema, name)]
        rows = p.run(f'SELECT {", ".join(chr(34) + c + chr(34) for c in cols)} '
                     f'FROM {CATALOG}."{schema}"."{name}" LIMIT 50')
        om.call("PUT", f"tables/{t['id']}/sampleData", json={
            "columns": cols, "rows": [[jsonable(v) for v in r] for r in rows]})
        done += 1
    log(f"sample data: {done} tables")


def dbt_tests() -> dict[str, list[tuple[str, str]]]:
    """model -> [(column, 'not_null'|'unique')] from schema.yml."""
    out: dict[str, list[tuple[str, str]]] = {}
    for f in sorted((ROOT / "01-dbt" / "models").rglob("schema.yml")):
        for m in (yaml.safe_load(f.read_text()) or {}).get("models", []) or []:
            for c in m.get("columns") or []:
                for t in (c.get("tests") or c.get("data_tests") or []):
                    if t in ("not_null", "unique"):
                        out.setdefault(m["name"], []).append((c["name"], t))
    return out


def step_quality(om: OM, p: Presto, tables: list[tuple[str, str, str]]) -> None:
    tests = dbt_tests()
    made = failed = 0
    for path, schema, name in tables:
        fqn = fqn_of(schema, name)
        t = om.table(fqn)
        if not t:
            continue
        try:
            om.call("POST", "dataQuality/testSuites/basic",
                    json={"name": f"{fqn}.testSuite", "basicEntityReference": fqn}, ok=(200, 201, 409))
        except RuntimeError:
            pass
        specs = [("", "tableRowCountToBeBetween", [{"name": "minValue", "value": "1"}], f"{path}_rowcount_{name}")]
        have = {c["name"] for c in t.get("columns", [])}
        for col, kind in tests.get(name, []):
            if col not in have:        # e.g. _ingested_at does not exist on the Kafka path
                continue
            specs.append((col, "columnValuesToBeNotNull" if kind == "not_null" else "columnValuesToBeUnique",
                          [], f"{path}_{kind}_{name}_{col}"))
        for col, definition, params, tname in specs:
            link = f"<#E::table::{fqn}" + (f"::columns::{col}>" if col else ">")
            q = f'"{col}"' if col else "*"
            try:
                om.call("POST", "dataQuality/testCases", ok=(200, 201, 409), json={
                    "name": tname, "entityLink": link, "testDefinition": definition,
                    "parameterValues": params, "description": f"{definition} ({path} path, from dbt tests)"})
                if definition == "tableRowCountToBeBetween":
                    n = int(p.run(f'SELECT count(*) FROM {CATALOG}."{schema}"."{name}"')[0][0])
                    ok, val = n >= 1, [{"name": "rowCount", "value": str(n)}]
                elif definition == "columnValuesToBeNotNull":
                    n = int(p.run(f'SELECT count(*) FROM {CATALOG}."{schema}"."{name}" WHERE {q} IS NULL')[0][0])
                    ok, val = n == 0, [{"name": "nullCount", "value": str(n)}]
                else:
                    n = int(p.run(f'SELECT count(*) - count(DISTINCT {q}) FROM {CATALOG}."{schema}"."{name}"')[0][0])
                    ok, val = n == 0, [{"name": "valuesCount", "value": str(n)}]
                om.call("POST", f"dataQuality/testCases/testCaseResults/{fqn}" + (f".{col}" if col else "")
                        + f".{tname}", json={"timestamp": now_ms(),
                                             "testCaseStatus": "Success" if ok else "Failed",
                                             "result": f"{definition}: {'passed' if ok else 'failed'}",
                                             "testResultValue": val})
                made += 1
            except RuntimeError as exc:
                failed += 1
                if failed <= 3:
                    log(f"quality: {tname}: {str(exc)[:200]}")
    log(f"data quality: {made} test cases with results, {failed} failed to create")


def step_domains(om: OM, found: dict) -> None:
    n = 0
    for path, layers in found.items():
        try:
            dom = om.call("PUT", "domains", json={"name": f"{path}-path", "domainType": "Aggregate",
                                                  "description": f"All tables built by the {path} use case."})
        except RuntimeError as exc:
            log(f"domains: {str(exc)[:160]}")
            return
        for ls in layers.values():
            for schema, ts in ls.items():
                for t in ts:
                    tb = om.table(fqn_of(schema, t))
                    if tb:
                        try:
                            om.call("PATCH", f"tables/{tb['id']}", data=json.dumps([
                                {"op": "add", "path": "/domains",
                                 "value": [{"id": dom["id"], "type": "domain"}]}]),
                                headers={"Content-Type": "application/json-patch+json"})
                            n += 1
                        except RuntimeError:
                            pass
    log(f"domains: {n} tables assigned")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--only", help=f"comma list of {','.join(ALL_STEPS)}")
    args = ap.parse_args()
    steps = [s.strip() for s in args.only.split(",")] if args.only else list(ALL_STEPS)
    load_env()
    p, om = Presto(), OM()
    found = discover(p)
    if not found:
        log("no medallion schema exists in Presto - nothing to seed")
        return 0
    for path, layers in found.items():
        log(f"{path}: " + ", ".join(f"{l}={sum(len(t) for t in layers[l].values())}"
                                    for l in LAYERS if l in layers))
    tables = [(path, schema, t) for path, layers in found.items()
              for ls in layers.values() for schema, ts in ls.items() for t in sorted(ts)]
    step_create_tables(om, p, found)         # always first: every later step needs the tables
    step_repair_columns(om, p, tables)
    if "descriptions" in steps:
        step_descriptions(om, tables)
    if "lineage" in steps:
        step_lineage(om, found)
    if "profile" in steps:
        step_profile(om, p, tables)
    if "sample" in steps:
        step_sample(om, p, tables)
    if "quality" in steps:
        step_quality(om, p, tables)
        import om_extras  # noqa: PLC0415
        om_extras.step_quality_more(om, p, found, sys.modules[__name__])
        om_extras.step_old_results(om, p, sys.modules[__name__])
        om_extras.step_suites(om, sys.modules[__name__])
    if "domains" in steps:
        step_domains(om, found)
    if "columns" in steps:
        import om_extras  # noqa: PLC0415
        om_extras.step_column_lineage(om, p, found, sys.modules[__name__])
    if "pipelines" in steps:
        import om_extras  # noqa: PLC0415
        om_extras.step_pipelines(om, found, sys.modules[__name__])
    if "metadata" in steps:
        import om_extras  # noqa: PLC0415
        om_extras.ensure_custom_properties(om)
        om_extras.step_metadata(om, found, sys.modules[__name__])
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        sys.exit(130)
