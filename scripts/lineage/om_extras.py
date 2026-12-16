"""om_extras.py - the second half of the OpenMetadata seeding (called by seed_om_all.py).

Everything here was tested live on OpenMetadata 2.0.5 (see docs/lineage/openmetadata.md):

  column lineage   columnsLineage on the existing table edges, traced from the compiled dbt SQL
                   with sqlglot against the REAL Presto column lists. A wrong column name is
                   accepted (200) and silently dropped, so names are validated first.
  pipelines        one CustomPipeline service, one pipeline per path (dbt / Spark job / Kafka
                   Connect sink) attached to that path's table edges (lineageDetails.pipeline).
  quality          dbt's accepted_values -> columnValuesToBeInSet, relationships and the two
                   singular tests -> tableCustomSQLQuery, results from Presto; the 101 older
                   dbt-ingest cases get a result by name; a logical test suite per path.
  metadata         classification "Vertraulichkeit" (the 4 IKC levels), medallion tier tags,
                   certification per layer, owner team, data product per path, custom
                   properties, confirmation of the glossary term tags.

Idempotent. All calls are admin calls: the ingestion-bot JWT gets 401 on several of these endpoints.
"""
from __future__ import annotations

import csv
import json
import re
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
JSON_PATCH = {"Content-Type": "application/json-patch+json"}
LEVELS = ("Intern", "Vertraulich", "Mitbestimmungspflichtig", "Freitext mit Personenbezugsrisiko")
LAYER_CERT = {"raw": None, "bronze": "Certification.Bronze", "silver": "Certification.Silver",
              "gold": "Certification.Gold"}
PIPELINES = {"dbt": ("dbt-medallion", "dbt run: bronze -> silver -> gold on Presto/Iceberg"),
             "spark": ("spark-medallion", "Spark job lakehouse-medallion (load + merge)"),
             "kafka": ("kafka-connect-sink", "Kafka Connect Iceberg sink + Spark MERGE to silver/gold")}


def log(msg: str) -> None:
    print(f"[om-extras] {msg}", flush=True)


# ------------------------------------------------------------------ column lineage
def _leaves(node, out: list) -> None:
    if not node.downstream:
        out.append(node)
        return
    for d in node.downstream:
        _leaves(d, out)


def column_pairs(model: str, sql: str, schema: dict, valid_from: dict[str, set[str]],
                 to_cols: set[str]) -> dict[str, dict[str, list[str]]]:
    """{upstream table: {upstream column: [downstream columns]}} for one dbt model."""
    from sqlglot.lineage import lineage  # noqa: PLC0415
    import sqlglot  # noqa: PLC0415
    out: dict[str, dict[str, list[str]]] = {}
    tree = sqlglot.parse_one(sql, dialect="presto")
    sels = [s.alias_or_name for s in tree.selects]
    names = to_cols if sels == ["*"] else {s for s in sels if s in to_cols}
    for col in sorted(names):
        try:
            leaves: list = []
            _leaves(lineage(col, sql, schema=schema, dialect="presto"), leaves)
        except Exception:  # noqa: BLE001 - an expression sqlglot cannot trace is just skipped
            continue
        for lf in leaves:
            t, _, c = lf.name.rpartition(".")
            if t in valid_from and c in valid_from[t]:
                out.setdefault(t, {}).setdefault(c, [])
                if col not in out[t][c]:
                    out[t][c].append(col)
    return out


def step_column_lineage(om, p, found: dict, S) -> None:
    """Add columnsLineage to the table edges of every path (same SQL, other schemas)."""
    compiled = {f.stem: f for f in (ROOT / "target" / "compiled").rglob("models/*/*.sql")}
    if not compiled:
        log("column lineage: no target/compiled (run `bin/demo dbt docs generate`) - skipped")
        return
    n_edges = n_cols = 0
    for path, layers in found.items():
        by_name = {t: (s, t) for ls in layers.values() for s, ts in ls.items() for t in ts}
        cols = {t: [c for c, _ in S.columns_of(p, s, t)] for t, (s, _) in by_name.items()}
        sch = {"iceberg_data": {}}
        for t, (s, _) in by_name.items():
            sch["iceberg_data"].setdefault(s, {})[t] = {c: "varchar" for c in cols[t]}
        for child, (cs, _) in sorted(by_name.items()):
            f = compiled.get(child)
            if not f or not cols.get(child):
                continue
            # the compiled SQL names the dbt schemas; map them to this path's schemas
            sql = f.read_text()
            for layer in LAYER_CERT:
                for d_sch in {s for ls in found.get("dbt", layers).get(layer, {}) for s in [ls]}:
                    mine = next(iter(layers.get(layer, {})), None)
                    if mine and d_sch != mine:
                        sql = sql.replace(d_sch, mine)
            valid = {t: set(c) for t, c in cols.items()}
            pairs = column_pairs(child, sql, sch, valid, set(cols[child]))
            for up, cmap in pairs.items():
                if up not in by_name:
                    continue
                ut, ct = om.table(S.fqn_of(*by_name[up])), om.table(S.fqn_of(cs, child))
                if not ut or not ct:
                    continue
                cl = [{"fromColumns": [f"{ut['fullyQualifiedName']}.{c}"],
                       "toColumn": f"{ct['fullyQualifiedName']}.{d}"}
                      for c, ds in sorted(cmap.items()) for d in ds]
                if not cl:
                    continue
                S.edge(om, ut, ct, f"{path} path: {up} -> {child}", cl)
                n_edges += 1
                n_cols += len(cl)
    log(f"column lineage: {n_cols} column links on {n_edges} table edges")


# ---------------------------------------------------------------------- pipelines
def step_pipelines(om, found: dict, S) -> None:
    om.call("PUT", "services/pipelineServices", json={
        "name": "lakehouse-pipelines", "serviceType": "CustomPipeline",
        "description": "How each build path produces its tables.",
        "connection": {"config": {"type": "CustomPipeline"}}})
    n = 0
    for path, layers in found.items():
        pname, desc = PIPELINES.get(path, (f"{path}-pipeline", path))
        pl = om.call("PUT", "pipelines", json={
            "name": pname, "service": "lakehouse-pipelines", "description": desc,
            "tasks": [{"name": "bronze", "displayName": "raw/landing -> bronze"},
                      {"name": "silver", "displayName": "bronze -> silver"},
                      {"name": "gold", "displayName": "silver -> gold"}]})
        by_name = {t: (s, t) for ls in layers.values() for s, ts in ls.items() for t in ts}
        parents = S.model_parents()
        for child, (cs, _) in by_name.items():
            ups = list(parents.get(child, []))
            m = re.fullmatch(r"(bronze|silver)_(.+)", child)
            if m and not ups:
                ups = [("raw_" if m.group(1) == "bronze" else "bronze_") + m.group(2)]
            for up in ups:
                if up in by_name:
                    ut, ct = om.table(S.fqn_of(*by_name[up])), om.table(S.fqn_of(cs, child))
                    if ut and ct:
                        S.edge(om, ut, ct, f"{path} path: {up} -> {child}", None, pipeline=pl["id"])
                        n += 1
    log(f"pipelines: {len(found)} pipelines attached to {n} table edges")


# ------------------------------------------------------------------------ quality
def _sql_tests() -> dict[str, str]:
    return {f.stem: f.read_text() for f in (ROOT / "01-dbt" / "tests").glob("*.sql")}


def _result(om, fqn: str, ok: bool, text: str, name: str, value, warn_only: bool = False) -> None:
    """POST one result. A dbt test with severity `warn` that finds rows is a known data defect, not a
    pipeline failure: it is reported as Aborted (OpenMetadata has no 'warning' status) with the row count in
    the text, so it does not open an incident the way Failed does."""
    status = "Success" if ok else ("Aborted" if warn_only else "Failed")
    om.call("POST", f"dataQuality/testCases/testCaseResults/{fqn}", json={
        "timestamp": int(time.time() * 1000), "testCaseStatus": status,
        "result": text + (" (dbt severity: warn, known source-data defect)" if warn_only and not ok else ""),
        "testResultValue": [{"name": name, "value": str(value)}]})


def _is_warn(node: dict) -> bool:
    return str((node.get("config") or {}).get("severity", "")).lower() == "warn"


def step_quality_more(om, p, found: dict, S) -> None:
    mf = json.loads((ROOT / "target" / "manifest.json").read_text())
    tests = [n for n in mf["nodes"].values() if n["resource_type"] == "test"]
    singular = _sql_tests()
    made = 0
    for path, layers in found.items():
        by_name = {t: s for ls in layers.values() for s, ts in ls.items() for t in ts}
        sch_of = lambda m: by_name.get(m)  # noqa: E731
        for n in tests:
            tm = n.get("test_metadata") or {}
            kind = tm.get("name", "singular")
            model = (n.get("attached_node") or "").split(".")[-1]
            if kind in ("not_null", "unique"):
                continue                       # covered by step_quality
            if kind == "singular":
                tables = [t for t in re.findall(r"ref\('([^']+)'\)", singular.get(n["name"], "")) if t in by_name]
                if not tables:
                    continue
                model = tables[0]
            schema = sch_of(model)
            if not schema:
                continue
            fqn = S.fqn_of(schema, model)
            if not om.table(fqn):
                continue
            kw = tm.get("kwargs", {})
            col = n.get("column_name")
            tname = f"{path}_{n['name']}"[:200]
            q = lambda s: re.sub(r"\{\{\s*ref\('([^']+)'\)\s*\}\}",           # noqa: E731
                                 lambda m: f'iceberg_data."{by_name.get(m.group(1), schema)}"."{m.group(1)}"', s)
            try:
                if kind == "accepted_values":
                    vals = kw["values"]
                    body = {"name": tname, "entityLink": f"<#E::table::{fqn}::columns::{col}>",
                            "testDefinition": "columnValuesToBeInSet",
                            "parameterValues": [{"name": "allowedValues", "value": v} for v in vals]}
                    lst = ", ".join("'" + v.replace("'", "''") + "'" for v in vals)
                    count_sql = (f'SELECT count(*) FROM iceberg_data."{schema}"."{model}" '
                                 f'WHERE "{col}" IS NOT NULL AND "{col}" NOT IN ({lst})')
                    key, fq = "allowedValueCount", f"{fqn}.{col}.{tname}"
                elif kind == "relationships":
                    to = re.search(r"ref\('([^']+)'\)", kw["to"]).group(1)
                    sqlx = (f'SELECT c."{col}" FROM iceberg_data."{schema}"."{model}" c '
                            f'LEFT JOIN iceberg_data."{by_name[to]}"."{to}" o ON c."{col}" = o."{kw["field"]}" '
                            f'WHERE c."{col}" IS NOT NULL AND o."{kw["field"]}" IS NULL')
                    body = {"name": tname, "entityLink": f"<#E::table::{fqn}>",
                            "testDefinition": "tableCustomSQLQuery",
                            "parameterValues": [{"name": "sqlExpression", "value": sqlx},
                                                {"name": "strategy", "value": "ROWS"},
                                                {"name": "operator", "value": "=="},
                                                {"name": "threshold", "value": "0"}]}
                    count_sql = f"SELECT count(*) FROM ({sqlx})"
                    key, fq = "resultRowCount", f"{fqn}.{tname}"
                else:                           # singular dbt test: its SQL returns the failing rows
                    sqlx = q(re.sub(r"(?s)\{\{\s*config\(.*?\)\s*\}\}", "", singular[n["name"]])).strip().rstrip(";")
                    body = {"name": tname, "entityLink": f"<#E::table::{fqn}>",
                            "testDefinition": "tableCustomSQLQuery",
                            "parameterValues": [{"name": "sqlExpression", "value": sqlx},
                                                {"name": "strategy", "value": "ROWS"},
                                                {"name": "operator", "value": "=="},
                                                {"name": "threshold", "value": "0"}]}
                    count_sql = f"SELECT count(*) FROM ({sqlx})"
                    key, fq = "resultRowCount", f"{fqn}.{tname}"
                om.call("POST", "dataQuality/testCases", ok=(200, 201, 409), json=body)
                bad = int(p.run(count_sql)[0][0])
                _result(om, fq, bad == 0, f"{kind}: {'passed' if bad == 0 else str(bad) + ' offending rows'}", key, bad,
                        warn_only=_is_warn(n))
                made += 1
            except Exception as exc:  # noqa: BLE001
                log(f"quality: {tname}: {str(exc)[:160]}")
    log(f"data quality (accepted_values / relationships / singular): {made} test cases with results")


def step_old_results(om, p, S) -> None:
    """The dbt-ingest test cases (names = dbt test node names) get a result computed in Presto."""
    mf = json.loads((ROOT / "target" / "manifest.json").read_text())
    by_node = {n["name"]: n for n in mf["nodes"].values() if n["resource_type"] == "test"}
    done = 0
    r = om.s.get(f"{S.OM_BASE}/api/v1/dataQuality/testCases", params={"limit": 1000, "fields": "testCaseResult"}, timeout=120).json()
    for t in r.get("data", []):
        # no result yet, or a Failed one (recomputed: an earlier run may have ignored a `where`)
        if (t.get("testCaseResult") or {}).get("testCaseStatus") == "Success":
            continue
        node = by_node.get(t["name"])
        if not node:
            continue
        link = t["entityLink"]                                           # <#E::table::FQN[::columns::col]>
        m = re.match(r"<#E::table::([^:>]+(?:\.[^:>]+)*)(?:::columns::(\w+))?>", link)
        if not m:
            continue
        fqn, col = m.group(1), m.group(2)
        schema, table = fqn.split(".")[-2], fqn.split(".")[-1]
        kind = (node.get("test_metadata") or {}).get("name", "singular")
        kw = (node.get("test_metadata") or {}).get("kwargs", {})
        base = f'iceberg_data."{schema}"."{table}"'
        # dbt's config(where=...) limits the test to a subset of rows; honour it
        where = ((node.get("config") or {}).get("where") or "").strip()
        wand = f" AND ({where})" if where else ""
        try:
            if kind == "not_null":
                sql = f'SELECT count(*) FROM {base} WHERE "{col}" IS NULL{wand}'
            elif kind == "unique":
                sql = f'SELECT count(*) - count(DISTINCT "{col}") FROM {base}' + (f" WHERE {where}" if where else "")
            elif kind == "accepted_values":
                lst = ", ".join("'" + v.replace("'", "''") + "'" for v in kw["values"])
                sql = f'SELECT count(*) FROM {base} WHERE "{col}" IS NOT NULL AND "{col}" NOT IN ({lst})'
            elif kind == "relationships":
                to = re.search(r"ref\('([^']+)'\)", kw["to"]).group(1)
                tsch = schema.rsplit("_", 2)[0] + "_03_silver"
                sql = (f'SELECT count(*) FROM {base} c LEFT JOIN iceberg_data."{tsch}"."{to}" o '
                       f'ON c."{col}" = o."{kw["field"]}" WHERE c."{col}" IS NOT NULL AND o."{kw["field"]}" IS NULL')
            elif kind == "singular" and (ROOT / "01-dbt" / "tests" / f"{node['name']}.sql").exists():
                # the test SQL returns the failing rows; run it against the table's own schema
                raw = (ROOT / "01-dbt" / "tests" / f"{node['name']}.sql").read_text()
                raw = re.sub(r"(?s)\{\{\s*config\(.*?\)\s*\}\}", "", raw)
                raw = re.sub(r"\{\{\s*ref\('([^']+)'\)\s*\}\}",
                             lambda m: f'iceberg_data."{schema}"."{m.group(1)}"', raw).strip().rstrip(";")
                sql = f"SELECT count(*) FROM ({raw})"
            else:
                continue
            bad = int(p.run(sql)[0][0])
            _result(om, t["fullyQualifiedName"], bad == 0, f"{kind}: {'passed' if bad == 0 else str(bad) + ' offending rows'}",
                    "offendingRows", bad, warn_only=_is_warn(node))
            done += 1
        except Exception as exc:  # noqa: BLE001
            log(f"quality (dbt-ingest case): {t['name'][:60]}: {str(exc)[:120]}")
    log(f"data quality: {done} dbt-ingest test cases got a result")


def step_suites(om, S) -> None:
    """One logical test suite per path with all of that path's cases."""
    cases = om.s.get(f"{S.OM_BASE}/api/v1/dataQuality/testCases", params={"limit": 2000}, timeout=120).json()["data"]
    for path in ("dbt", "spark", "kafka"):
        ids = [c["id"] for c in cases if f".{path}_lh_" in c["fullyQualifiedName"] or f".{path}_lh" in c["fullyQualifiedName"]]
        if not ids:
            continue
        name = f"{path}-lakehouse-quality"
        suite = om.call("POST", "dataQuality/testSuites", ok=(200, 201, 409),
                        json={"name": name, "description": f"All data quality tests of the {path} build path."})
        if not suite.get("id"):
            suite = om.call("GET", f"dataQuality/testSuites/name/{name}")
        om.call("PUT", "dataQuality/testCases/logicalTestCases", json={"testSuiteId": suite["id"], "testCaseIds": ids})
        log(f"quality suite {name}: {len(ids)} test cases")


# ----------------------------------------------------------------------- metadata
def step_metadata(om, found: dict, S) -> None:
    tags_ok = 0
    om.call("POST", "classifications", ok=(200, 201, 409), json={
        "name": "Vertraulichkeit", "mutuallyExclusive": True,
        "description": "Confidentiality levels from IBM Knowledge Catalog (governance/ikc/03_classifications.csv)."})
    for lvl in LEVELS:
        om.call("POST", "tags", ok=(200, 201, 409), json={
            "classification": "Vertraulichkeit", "name": lvl, "displayName": lvl,
            "description": f"IKC classification '{lvl}'."})
    om.call("POST", "classifications", ok=(200, 201, 409), json={
        "name": "Medallion", "mutuallyExclusive": True, "description": "Medallion layer of a table."})
    for lay in ("Raw", "Bronze", "Silver", "Gold"):
        om.call("POST", "tags", ok=(200, 201, 409), json={"classification": "Medallion", "name": lay,
                                                           "description": f"{lay} layer."})
    om.call("POST", "teams", ok=(200, 201, 409), json={
        "name": "lakehouse-data-team", "displayName": "Lakehouse data team", "teamType": "Group",
        "description": "Owns the medallion tables of all build paths."})
    team = om.call("GET", "teams/name/lakehouse-data-team")
    # data class -> term -> confidentiality level (IKC CSVs are the source of truth)
    cls_level: dict[str, str] = {}
    with open(ROOT / "governance" / "ikc" / "04_data_classes.csv", newline="", encoding="utf-8") as fh:
        cur = None
        for r in csv.DictReader(fh):
            if (r.get("Name") or "").strip():
                cur = r["Name"].strip()
            lv = (r.get("Classifications") or "").split(">>")[-1].strip()
            if cur and lv in LEVELS:
                cls_level[cur] = lv
    term_level: dict[str, str] = {}
    with open(ROOT / "governance" / "ikc" / "04_data_classes.csv", newline="", encoding="utf-8") as fh:
        cur = None
        for r in csv.DictReader(fh):
            if (r.get("Name") or "").strip():
                cur = r["Name"].strip()
            term = (r.get("Related Terms") or "").split(">>")[-1].strip()
            if cur in cls_level and term:
                term_level[term] = cls_level[cur]
    products = {}
    for path in found:
        dp = om.call("POST", "dataProducts", ok=(200, 201, 409), json={
            "name": f"{path}-medallion", "displayName": f"{path} medallion tables",
            "description": f"Raw/bronze/silver/gold tables built by the {path} use case.",
            "domains": [f"{path}-path"]})
        products[path] = dp.get("id") or om.call("GET", f"dataProducts/name/{path}-medallion")["id"]
    n_tab = n_lvl = n_confirm = 0
    for path, layers in found.items():
        for layer, ss in layers.items():
            for schema, tabs in ss.items():
                for t in tabs:
                    tb = om.table(S.fqn_of(schema, t), "columns,tags,owners,certification,extension,dataProducts")
                    if not tb:
                        continue
                    ops = []
                    have = {x["tagFQN"] for x in tb.get("tags", [])}
                    lay_tag = f"Medallion.{layer.capitalize()}"
                    if lay_tag not in have:
                        ops.append({"op": "add", "path": "/tags/-", "value": {
                            "tagFQN": lay_tag, "source": "Classification", "labelType": "Manual", "state": "Confirmed"}})
                    if not tb.get("owners"):
                        ops.append({"op": "add", "path": "/owners", "value": [{"id": team["id"], "type": "team"}]})
                    cert = LAYER_CERT.get(layer)
                    if cert and not (tb.get("certification") or {}).get("tagLabel"):
                        ops.append({"op": "add", "path": "/certification", "value": {"tagLabel": {
                            "tagFQN": cert, "source": "Classification", "labelType": "Manual", "state": "Confirmed"}}})
                    ops.append({"op": "add", "path": "/extension", "value": {
                        "build_path": path, "layer": layer,
                        "source_system": "Kafka" if path == "kafka" and layer == "bronze" else "medallion"}})
                    if not tb.get("dataProducts"):
                        ops.append({"op": "add", "path": "/dataProducts/0",
                                    "value": {"id": products[path], "type": "dataProduct"}})
                    redo = []                      # glossary tags to confirm: remove, then add back (below)
                    for i, c in enumerate(tb.get("columns", [])):
                        ctags = {x["tagFQN"] for x in c.get("tags", [])}
                        for j, g in enumerate(c.get("tags", [])):
                            if g.get("source") != "Glossary":
                                continue
                            if g.get("state") == "Suggested":
                                # a replace of labelType/state is accepted (200) and ignored, and so is
                                # remove+add in ONE patch: it takes two patches (tested)
                                redo.append((i, g["tagFQN"]))
                                n_confirm += 1
                            # the confidentiality level follows the term, whether or not it was just confirmed
                            lv = term_level.get(g["tagFQN"].split(".", 1)[-1])
                            if lv and not any(x.startswith("Vertraulichkeit.") for x in ctags):
                                ops.append({"op": "add", "path": f"/columns/{i}/tags/-", "value": {
                                    "tagFQN": f"Vertraulichkeit.{lv}", "source": "Classification",
                                    "labelType": "Manual", "state": "Confirmed"}})
                                ctags.add(f"Vertraulichkeit.{lv}")
                                n_lvl += 1
                    try:
                        om.call("PATCH", f"tables/{tb['id']}", data=json.dumps(ops), headers=JSON_PATCH)
                        if redo:
                            cur = om.table(S.fqn_of(schema, t), "columns,tags")
                            rm = []
                            for i, c in enumerate(cur["columns"]):
                                for j, g in enumerate(c.get("tags", [])):
                                    if g.get("source") == "Glossary" and g.get("state") == "Suggested":
                                        rm.append((i, j))
                            # highest index first so the remaining indexes stay valid
                            om.call("PATCH", f"tables/{tb['id']}", headers=JSON_PATCH, data=json.dumps(
                                [{"op": "remove", "path": f"/columns/{i}/tags/{j}"} for i, j in sorted(rm, reverse=True)]))
                            om.call("PATCH", f"tables/{tb['id']}", headers=JSON_PATCH, data=json.dumps(
                                [{"op": "add", "path": f"/columns/{i}/tags/-", "value": {
                                    "tagFQN": fq, "source": "Glossary", "labelType": "Manual", "state": "Confirmed"}}
                                 for i, fq in redo]))
                        n_tab += 1
                    except RuntimeError as exc:
                        log(f"metadata: {tb['name']}: {str(exc)[:200]}")
    log(f"metadata: {n_tab} tables (medallion tag, owner team, certification, custom properties, "
        f"data product); {n_confirm} term tags confirmed, {n_lvl} confidentiality tags on columns")


def ensure_custom_properties(om) -> None:
    tt = om.call("GET", "metadata/types/name/table", params={"fields": "customProperties"})
    have = {c["name"] for c in tt.get("customProperties", [])}
    st = om.call("GET", "metadata/types/name/string")
    for name, desc in (("build_path", "dbt, spark or kafka"), ("layer", "raw, bronze, silver or gold"),
                       ("source_system", "Producing system")):
        if name not in have:
            om.call("PUT", f"metadata/types/{tt['id']}", json={
                "name": name, "description": desc, "propertyType": {"id": st["id"], "type": "type"}})
    log("custom properties build_path / layer / source_system ready")
