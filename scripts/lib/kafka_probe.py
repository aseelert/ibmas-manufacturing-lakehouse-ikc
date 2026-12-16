"""Read-only probes of the OPTIONAL Kafka add-on, shared by `bin/demo kafka status`,
`bin/demo status` (section kafka) and `bin/demo preflight` (section kafka).

Nothing here writes anything and nothing here fails because the stack is simply not
running: every probe answers "not running / not reachable" as data. Stdlib only (the
landing row counts use prestodb when it is importable, i.e. inside .venv).

  configured(env)      the add-on is in use: a KAFKA_* key in .env, or .state/kafka.json
  containers()         compose project containers by label (docker or podman), no compose parse
  connect_status(url)  GET /connectors?expand=status  -> connector + task states
  registry_status(url) GET /subjects
  topic_offsets()      end offsets per topic via `kafka-run-class kafka.tools.GetOffsetShell`
                       inside the broker container [unverified on this stack: best effort]
  landing_counts(env)  SELECT count(*) on iceberg_data.<WXD_KAFKA_SCHEMA>.bronze_* (Presto; the sink
                       writes bronze directly, the Kafka path has no raw layer)
  summarize(env)       all of the above as one dict
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from lib import health  # noqa: E402

COMPOSE_FILE = ROOT / "03-kafka" / "kafka-compose.yml"
STATE_FILE = ROOT / ".state" / "kafka.json"   # written by csv_to_kafka.py (produce manifest)
MARKER_FILE = ROOT / ".state" / "kafka-addon"  # touched by `bin/demo kafka up`: the add-on was started here
KEYS = ("KAFKA_BOOTSTRAP_SERVERS", "SCHEMA_REGISTRY_URL", "KAFKA_CONNECT_URL", "WXD_KAFKA_SCHEMA")
ENTITIES = ["sap_production_orders", "sap_operations", "babtec_complaints", "component_state"]
# Kafka entity -> bronze table the sink writes; the same bronze_<source> names as the dbt and Spark bronze layers
LANDING = {"sap_production_orders": "bronze_sap_production_orders", "sap_operations": "bronze_sap_operations",
           "babtec_complaints": "bronze_babtec_complaints", "component_state": "bronze_opcua_component_states"}
TOPICS = [f"mfg.raw.{e}" for e in ENTITIES]
DEFAULTS = {"KAFKA_BOOTSTRAP_SERVERS": "localhost:39092",
            "SCHEMA_REGISTRY_URL": "http://localhost:38081",
            "KAFKA_CONNECT_URL": "http://localhost:38083"}
_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def project_name() -> str:
    """The compose file's top-level `name:` (volumes and containers carry it)."""
    try:
        m = re.search(r"^name:\s*(\S+)", COMPOSE_FILE.read_text(encoding="utf-8"), re.M)
        if m:
            return m.group(1).strip("'\"")
    except OSError:
        pass
    return "ibmas-lakehouse-demo-kafka-addon"


def configured(env: "dict[str, str]") -> bool:
    return (any((env.get(k) or "").strip() for k in KEYS)
            or STATE_FILE.is_file() or MARKER_FILE.is_file())


def setting(env: "dict[str, str]", key: str) -> str:
    return (env.get(key) or "").strip() or DEFAULTS.get(key, "")


def kafka_schema(env: "dict[str, str]") -> str:
    return (env.get("WXD_KAFKA_SCHEMA") or "").strip() or "kafka_lh_02_bronze"


def _run(cmd: "list[str]", timeout: float) -> "tuple[int, str]":
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        return p.returncode, (p.stdout or "") + (p.stderr or "")
    except subprocess.TimeoutExpired:
        return 124, "timed out"
    except OSError as exc:
        return 127, str(exc)


def containers(timeout: float = 10.0) -> dict:
    """{'runtime': label, 'problem': str, 'services': {service: (state, status, id)}}"""
    rt = health.probe_runtime()
    out: dict = {"runtime": rt.label if rt.ok else "", "problem": "" if rt.ok else rt.problem, "services": {}}
    if not rt.ok:
        return out
    rc, text = _run([rt.bin, "ps", "-a", "--filter", f"label=com.docker.compose.project={project_name()}",
                     "--format", "json"], timeout)
    if rc != 0:
        out["problem"] = f"{rt.bin} ps failed: {text.strip()[:80]}"
        return out
    rows: list = []
    text = text.strip()
    if text.startswith("["):
        try:
            rows = json.loads(text)
        except ValueError:
            rows = []
    else:
        for ln in text.splitlines():
            try:
                rows.append(json.loads(ln))
            except ValueError:
                continue
    for o in rows:
        labels = o.get("Labels") or {}
        if isinstance(labels, str):
            labels = dict(kv.split("=", 1) for kv in labels.split(",") if "=" in kv)
        svc = labels.get("com.docker.compose.service") or (o.get("Names") if isinstance(o.get("Names"), str) else "")
        state = str(o.get("State", "")).lower()
        out["services"][svc] = (state, str(o.get("Status", "")), str(o.get("ID", o.get("Id", ""))))
    out["bin"] = rt.bin
    return out


def _get_json(url: str, timeout: float = 5.0) -> "tuple[object, str]":
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers={"Accept": "application/json"}),
                                    timeout=timeout) as r:
            return json.loads(r.read().decode("utf-8", "replace") or "null"), ""
    except urllib.error.HTTPError as e:
        return None, f"HTTP {e.code}"
    except (urllib.error.URLError, OSError, TimeoutError, ValueError) as e:
        return None, str(getattr(e, "reason", e))[:80]


def connect_status(url: str) -> dict:
    data, err = _get_json(url.rstrip("/") + "/connectors?expand=status")
    if data is None or not isinstance(data, dict):
        return {"up": False, "error": err or "unexpected answer", "connectors": []}
    cons = []
    for name, v in sorted(data.items()):
        st = (v or {}).get("status", {}) if isinstance(v, dict) else {}
        cons.append({"name": name, "state": (st.get("connector") or {}).get("state", "?"),
                     "tasks": [t.get("state", "?") for t in st.get("tasks", [])]})
    return {"up": True, "error": "", "connectors": cons}


def registry_status(url: str) -> dict:
    data, err = _get_json(url.rstrip("/") + "/subjects")
    if not isinstance(data, list):
        return {"up": False, "error": err or "unexpected answer", "subjects": 0}
    return {"up": True, "error": "", "subjects": len(data)}


def topic_offsets(cont: dict) -> "dict[str, int | None]":
    """Messages per topic = sum of end offsets (topics are never compacted here)."""
    kafka = cont.get("services", {}).get("kafka")
    res: "dict[str, int | None]" = {t: None for t in TOPICS}
    if not kafka or kafka[0] != "running" or not cont.get("bin"):
        return res
    for t in TOPICS:
        rc, text = _run([cont["bin"], "exec", kafka[2], "kafka-run-class", "kafka.tools.GetOffsetShell",
                         "--bootstrap-server", "localhost:9092", "--topic", t, "--time", "-1"], 15)
        if rc != 0:
            continue
        total, seen = 0, False
        for ln in text.splitlines():
            parts = ln.strip().split(":")
            if len(parts) == 3 and parts[2].isdigit():
                total += int(parts[2])
                seen = True
        res[t] = total if seen else None
    return res


def landing_counts(env: "dict[str, str]", verify: "bool | str") -> dict:
    """Row counts of the Kafka-written bronze tables. {'schema', 'exists': bool|None, 'tables': {t: n}, 'error'}"""
    schema, cat = kafka_schema(env), (env.get("WXD_CATALOG") or "").strip() or "iceberg_data"
    out: dict = {"schema": f"{cat}.{schema}", "exists": None, "tables": {}, "error": ""}
    if not _IDENT.match(schema) or not _IDENT.match(cat):
        out["error"] = "unusual schema name"
        return out
    if not env.get("WXD_HOST") or not env.get("WXD_API_KEY"):
        out["error"] = "WXD_HOST / WXD_API_KEY not set"
        return out
    try:
        import prestodb  # noqa: PLC0415
    except ImportError:
        out["error"] = "prestodb not importable (run through bin/demo)"
        return out
    user = env.get("WXD_USER") or "ibmlhapikey_cpadmin"

    def q(sql: str) -> list:
        last: "Exception | None" = None
        for i in range(2):
            try:
                conn = prestodb.dbapi.connect(
                    host=env["WXD_HOST"], port=int(env.get("WXD_PORT") or 443), user=user, catalog=cat,
                    http_scheme="https", http_headers={"LhInstanceId": env.get("WXD_INSTANCE_ID", "")},
                    auth=prestodb.auth.BasicAuthentication(user, env["WXD_API_KEY"]), request_timeout=8)
                conn._http_session.verify = verify
                cur = conn.cursor()
                cur.execute(sql)
                return cur.fetchall()
            except Exception as exc:  # noqa: BLE001
                last = exc
                if i == 0:
                    time.sleep(0.6)
        raise last  # type: ignore[misc]

    try:
        if schema.lower() not in {str(r[0]).lower() for r in q(f"SHOW SCHEMAS FROM {cat}")}:
            out["exists"] = False
            return out
        out["exists"] = True
        have = {str(r[0]) for r in q(f'SHOW TABLES FROM {cat}."{schema}"')}
        for e in ENTITIES:
            t = LANDING[e]
            if t in have:
                out["tables"][t] = int(q(f'SELECT count(*) FROM {cat}."{schema}"."{t}"')[0][0])
    except Exception as exc:  # noqa: BLE001
        out["error"] = f"{type(exc).__name__}: {str(exc)[:70]}".replace("\n", " ")
    return out


def summarize(env: "dict[str, str]", *, live: bool = True, verify: "bool | str" = True,
              landing: bool = True, force: bool = False) -> dict:
    """force=True probes even when the add-on is not configured (`bin/demo kafka status` asked for it);
    otherwise an unconfigured add-on costs nothing - no docker call, no network."""
    s: dict = {"configured": configured(env) or force, "live": live,
               "connect_url": setting(env, "KAFKA_CONNECT_URL"),
               "registry_url": setting(env, "SCHEMA_REGISTRY_URL"),
               "bootstrap": setting(env, "KAFKA_BOOTSTRAP_SERVERS"),
               "schema": kafka_schema(env), "project": project_name()}
    if not live or not s["configured"]:
        return s
    s["containers"] = containers()
    svc = s["containers"]["services"]
    s["running"] = sorted(k for k, v in svc.items() if v[0] == "running")
    s["connect"] = connect_status(s["connect_url"])
    s["registry"] = registry_status(s["registry_url"])
    s["topics"] = topic_offsets(s["containers"]) if s["running"] else {t: None for t in TOPICS}
    if landing:
        s["landing"] = landing_counts(env, verify)
    return s


def describe(s: dict) -> "list[tuple[str, str, str]]":
    """[(kind, name, detail)] with kind in ok|info|skip|warn - never 'fail': the add-on is optional."""
    if not s["configured"]:
        return [("skip", "kafka add-on", "not in use (optional) - bin/demo help kafka")]
    if not s.get("live", True):
        return [("skip", "kafka add-on", "configured; live probes skipped (--no-live)")]
    out: "list[tuple[str, str, str]]" = []
    c = s["containers"]
    if c["problem"]:
        out.append(("skip", "kafka stack", f"not running - {c['problem']}"))
    elif not s["running"]:
        out.append(("skip", "kafka stack", "not running (bin/demo kafka up)"))
    else:
        out.append(("ok", "kafka stack", f"{len(s['running'])} container(s) up: " + ", ".join(s["running"])))
    con = s["connect"]
    if con["up"]:
        cons = con["connectors"]
        bad = [x for x in cons if x["state"] != "RUNNING" or any(t != "RUNNING" for t in x["tasks"])]
        if not cons:
            out.append(("info", "connectors", "Connect is up, no connector deployed (bin/demo kafka deploy)"))
        elif bad:
            out.append(("warn", "connectors", f"{len(cons) - len(bad)}/{len(cons)} RUNNING; not running: "
                        + ", ".join(f"{x['name']}={x['state']}" + (f" (tasks {'/'.join(x['tasks'])})" if x["tasks"] else " (no task)")
                                                    for x in bad)))
        else:
            out.append(("ok", "connectors", f"{len(cons)}/{len(cons)} RUNNING"))
    else:
        out.append(("skip", "connectors", f"Connect not reachable at {s['connect_url']}"))
    reg = s["registry"]
    if reg["up"]:
        out.append(("ok", "schema registry", f"{reg['subjects']} subject(s) at {s['registry_url']}"))
    topics = {t: n for t, n in s.get("topics", {}).items() if n is not None}
    if topics:
        out.append(("info", "topic messages", ", ".join(f"{t.rsplit('.', 1)[1]}={n:,}" for t, n in topics.items())))
    land = s.get("landing")
    if land:
        if land["error"]:
            out.append(("skip", "bronze rows", f"{land['schema']}: not read ({land['error']})"))
        elif land["exists"] is False:
            out.append(("skip", "bronze rows", f"{land['schema']} does not exist yet"))
        elif land["tables"]:
            out.append(("info", "bronze rows", ", ".join(f"{t[7:]}={n:,}" for t, n in land["tables"].items())))
        else:
            out.append(("info", "bronze rows", f"{land['schema']} exists, no bronze_* table yet"))
    return out


def main(argv: "list[str] | None" = None) -> int:
    """`bin/demo kafka status`: always exits 0 - an absent stack is a normal state."""
    import argparse
    ap = argparse.ArgumentParser(description="Kafka add-on status (read-only; exit 0 even when the stack is down).")
    ap.add_argument("--json", action="store_true", help="machine-readable result on stdout")
    ap.add_argument("--no-landing", action="store_true", help="skip the Presto row counts")
    ap.add_argument("--no-live", action="store_true", help="local files only: no container, network or cluster call")
    args = ap.parse_args(argv)
    env: "dict[str, str]" = dict(os.environ)
    f = ROOT / ".env"
    if f.is_file():
        try:
            from dotenv import dotenv_values  # noqa: PLC0415
            file_env = {k: v for k, v in dotenv_values(f).items() if v is not None}
        except ImportError:
            sys.path.insert(0, str(ROOT / "scripts" / "setup"))
            import preflight  # noqa: PLC0415
            file_env = preflight.load_env(f)
        for k, v in file_env.items():
            env.setdefault(k, v)
    verify: "bool | str" = True
    if not args.no_landing and not args.no_live:
        from lib import tls  # noqa: PLC0415
        os.environ.update({k: v for k, v in env.items() if k.startswith("WXD_SSL")})
        verify = tls.verify(label="kafka-status")
    s = summarize(env, live=not args.no_live, verify=verify, landing=not args.no_landing, force=True)
    rows = describe(s)
    if args.json:
        print(json.dumps({**s, "lines": [{"kind": k, "name": n, "detail": d} for k, n, d in rows]},
                         indent=2, ensure_ascii=False, default=str))
        return 0
    icon = {"ok": "OK  ", "info": ".   ", "skip": "-   ", "warn": "!   "}
    print("", file=sys.stderr)
    print(f"  Kafka add-on (optional) - project {s['project']}, bronze schema {s['schema']}", file=sys.stderr)
    print("  " + "-" * 74, file=sys.stderr)
    for k, n, d in rows:
        print(f"  {icon[k]} {n:<18} {d}", file=sys.stderr)
    print("", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
