#!/usr/bin/env python3
"""Switch the semantic layer, OpenTelemetry and IBM Manta Data lineage of watsonx.data on and off - programmatically.

Run it through `bin/demo features`. Not part of `bin/demo run-all`. It drives the REST API the watsonx.data UI
uses for its **Configurations** page (`/lakehouse/api/v3`, header `AuthInstanceId`). Host, instance id, engine,
API key and the cluster login all come from `.env`; nothing is typed by hand.

    bin/demo features status  [--only semantic,otel,lineage] [--json]
    bin/demo features enable  [--only ...] [--dry-run] [--resend]
    bin/demo features disable [--only ...] [--dry-run] [--yes]

(`build` / `revert` are older names for `enable` / `disable`.)

  semantic  tile "Semantic layer integration": the page asks for a Zen API key and a Presto engine; enable =
            `POST /sal_integration {"trial_plan":false,"apikey":<WXD_API_KEY>,"engine_id":<presto>}`, disable ("Remove
            registration") = `DELETE /sal_integration`. A registration after a removal fails once with a 403 on
            `cascade_delete` because the service reuses its old catalog `SAL integration <instance>` (hidden from
            the catalog list, named by id in the failure); enable deletes exactly that catalog and registers again.
            Registration only: no enrichment and no glossary.
  otel      tile "OpenTelemetry". There is no Instana/Cortex/Prometheus in this cluster, so enable deploys one
            small Prometheus (remote-write receiver) in its OWN namespace `lakehouse-otel`
            (docker/ocp/05-otel-prometheus.yaml, owner label), registers it as a tool (`POST /otel/tools`, type
            prometheus, after `POST /otel/test_connection`) and associates the metrics diagnostic
            (`POST /otel/diagnostics`). The operator then restarts the Presto engine with a collector sidecar
            (a few minutes). Enable only succeeds when `/otel/collector_status` = running AND Presto series
            have arrived in that Prometheus (queried inside its pod) AND a test query shows up in them.
            Disable: diagnostic off, tool deleted, our namespace removed (only with our owner label).
  lineage   tile "IBM Manta Data lineage": button "Disable" = `PATCH /integrations/manta563 {"state":"inactive"}`,
            enable = `{"state":"active"}`; enable also checks the scanner worker and repairs its broker queue
            (worker crash-looping on `scan_work_item_guarded_queue`). `--resend` sends each use case's lineage
            again (dbt `emit_openlineage.py --backend manta`; Spark and Kafka `spark relay`) and reads the graph
            back per use case. Events and the graph stay when it is disabled (no API deletes them;
            `bin/demo reset` clears them).
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from lib import oc_env, tls  # noqa: E402

tls.init()

import requests  # noqa: E402

STATE = ROOT / ".state" / "features.json"
FEATURES = ("semantic", "otel", "lineage")
NS_DEFAULT = "cpd-instance"
RMQ = "rabbitmq-ha-0"
RMQ_CONTAINER = "wdp-rabbitmq"
GUARDED_QUEUE = "scan_work_item_guarded_queue"
USE_CASE_NS = {"dbt": "dbt_lh", "spark": "spark_lh", "kafka": "kafka_lh"}
OTEL_NS = "lakehouse-otel"
OTEL_MANIFEST = ROOT / "docker" / "ocp" / "05-otel-prometheus.yaml"
OTEL_PROBE_METRIC = "watsonx_data_presto_query_manager_completed_queries_five_minute_count"
OTEL_ENDPOINT = f"http://prometheus.{OTEL_NS}.svc.cluster.local:9090/api/v1/write"
OWNER_LABEL = "app.kubernetes.io/part-of"
CATALOG = "iceberg_data"


# ------------------------------------------------------------------------------------------- helpers
def say(msg: str, mark: str = "") -> None:
    print(f"  {('[' + mark + '] ') if mark else ''}{msg}", flush=True)


def env(key: str, default: str = "") -> str:
    return os.environ.get(key, default).strip()


def load_env() -> None:
    try:
        from dotenv import load_dotenv
        load_dotenv(ROOT / ".env")
    except ImportError:
        pass


def ns() -> str:
    return env("WXD_OPENSHIFT_NAMESPACE", NS_DEFAULT)


def owner() -> str:
    return env("DEMO_NAME", "ibmas-lakehouse-demo")


def oc(*args: str, check: bool = True, timeout: int = 120, namespace: str | None = None) -> str:
    p = subprocess.run(["oc", "-n", namespace or ns(), *args], capture_output=True, text=True, timeout=timeout)
    if check and p.returncode != 0:
        raise RuntimeError(f"oc {' '.join(args[:4])} failed: {(p.stderr or p.stdout).strip()[:300]}")
    return p.stdout


def load_state() -> dict:
    try:
        return json.loads(STATE.read_text())
    except (OSError, ValueError):
        return {}


def save_state(st: dict) -> None:
    STATE.parent.mkdir(parents=True, exist_ok=True)
    STATE.write_text(json.dumps(st, indent=1) + "\n")
    STATE.chmod(0o600)


_TOKEN: dict = {}


def token() -> tuple[str, dict]:
    host = env("WXD_CPD_HOST")
    if not _TOKEN or time.time() - _TOKEN["at"] > 900:
        r = requests.post(f"https://{host}/icp4d-api/v1/authorize", timeout=30, verify=tls.verify(),
                          json={"username": env("WXD_CPD_USERNAME", "cpadmin"), "api_key": env("WXD_API_KEY")})
        r.raise_for_status()
        _TOKEN.update(at=time.time(), hdrs={"Authorization": "Bearer " + r.json()["token"],
                                            "Content-Type": "application/json"})
    return host, dict(_TOKEN["hdrs"])


def wxd(method: str, path: str, body=None, ok: tuple[int, ...] = (200, 201, 204)) -> tuple[int, object]:
    """watsonx.data UI API: /lakehouse/api/v3 with the instance header. Returns (status, json-or-text)."""
    host, hdrs = token()
    hdrs["AuthInstanceId"] = env("WXD_INSTANCE_ID")
    r = None
    for attempt in range(4):  # the UI API times out while the engine is busy; reads and PUT/POST here are idempotent
        try:
            r = requests.request(method, f"https://{host}/lakehouse/api/v3{path}", headers=hdrs, json=body,
                                 timeout=180, verify=tls.verify())
            if r.status_code not in (502, 503, 504):
                break
        except (requests.ReadTimeout, requests.ConnectionError):
            if attempt == 3:
                raise
        time.sleep(10 * (attempt + 1))
    try:
        data = r.json() if r.text.strip() else {}
    except ValueError:
        data = r.text
    return r.status_code, data


def err(data) -> str:
    if isinstance(data, dict):
        return str(data.get("exception") or data.get("message") or data)[:300]
    return str(data)[:300]


def engine_id() -> str:
    return env("WXD_PRESTO_ENGINE_ID", "presto15")


# --------------------------------------------------------------------------------------------- engine
def wait_engine_running(minutes: int = 15) -> bool:
    """The page refuses a registration while the engine restarts ("Engine not running"); the OpenTelemetry
    switch restarts it in both directions, so wait for RUNNING instead of registering into a failure."""
    end, last = time.time() + minutes * 60, ""
    while True:
        s, d = wxd("GET", "/presto_engines")
        engines = d.get("presto_engines", []) if s == 200 and isinstance(d, dict) else []
        cur = next((e for e in engines if (e.get("engine_id") or e.get("id")) == engine_id()), {})
        status = str(cur.get("status", "unknown")).upper()
        if status == "RUNNING":
            return True
        if status != last:
            say(f"waiting for Presto engine {engine_id()}: {status}")
            last = status
        if time.time() > end:
            return False
        time.sleep(15)


# ------------------------------------------------------------------------------------------ semantic
def sal_get() -> dict:
    s, d = wxd("GET", "/sal_integration")
    return d if s == 200 and isinstance(d, dict) else {"status": f"HTTP {s}"}


def semantic_status() -> dict:
    sal = sal_get()
    return {k: sal.get(k) for k in ("status", "engine_id", "category_id", "errors")}


def sal_catalog_name() -> str:
    return f"SAL integration {env('WXD_INSTANCE_ID')}"


def sal_cleanup(sal: dict) -> None:
    """Remove what a removed or failed registration leaves behind. Without this the NEXT registration ends in
    `failure` (SAL0050E/SAL0002E: POST /v3/governance_artifact_types/cascade_delete/<category> -> 403): the
    service reuses its old catalog `SAL integration <instance>`, which is hidden from `GET /v2/catalogs` but
    reachable by id, and the failed entry names that id. Only the catalog with exactly that name is deleted."""
    import re
    host, hdrs = token()
    ids = set(re.findall(r"catalog ([0-9a-f-]{36})", json.dumps(sal.get("errors") or [])))
    for cid in sorted(ids):
        g = requests.get(f"https://{host}/v2/catalogs/{cid}", headers=hdrs, timeout=60, verify=tls.verify())
        name = (g.json().get("entity") or {}).get("name") if g.status_code == 200 else None
        if name != sal_catalog_name():
            say(f"catalog {cid[:8]} is not '{sal_catalog_name()}' ({name}) - left alone", "SKIP")
            continue
        d = requests.delete(f"https://{host}/v2/catalogs/{cid}", headers=hdrs, timeout=120, verify=tls.verify())
        say(f"deleted leftover catalog {cid[:8]}: HTTP {d.status_code}", "OK" if d.status_code < 300 else "WARN")
    if sal.get("category_id"):
        d = requests.delete(f"https://{host}/v3/categories/{sal['category_id']}", headers=hdrs, timeout=60,
                            verify=tls.verify())
        if d.status_code < 300:
            say(f"deleted leftover category {sal['category_id'][:8]}", "OK")


def sal_register() -> str:
    s, d = wxd("POST", "/sal_integration", {"trial_plan": False, "apikey": env("WXD_API_KEY"),
                                            "engine_id": engine_id()})
    say(f"register semantic layer: HTTP {s} {err(d) if s >= 300 else ''}", "OK" if s < 300 else "FAIL")
    if s >= 300:
        return "failure"
    for _ in range(24):
        time.sleep(10)
        status = sal_get().get("status")
        if status in ("active", "failure"):
            return status
    return "timeout"


def semantic_build(st: dict, dry: bool) -> bool:
    """What the page does with a Zen API key and a Presto engine: `POST /sal_integration`
    {"trial_plan": false, "apikey": <key>, "engine_id": <presto>}. Registration only - no enrichment, no glossary."""
    sal = sal_get()
    if sal.get("status") == "active":
        say(f"semantic layer integration active on engine {sal.get('engine_id')}", "OK")
        return True
    if dry:
        say("would register /sal_integration (Presto engine), clearing leftovers of an earlier one first", "DRY")
        return True
    if sal.get("status") == "failure":
        sal_cleanup(sal)
        wxd("DELETE", "/sal_integration")
        time.sleep(4)
    if not wait_engine_running():
        say(f"Presto engine {engine_id()} is not RUNNING - not registering", "FAIL")
        return False
    status = sal_register()
    if status == "failure":  # the usual cause: the catalog of the previous registration; its id is in the error
        failed = sal_get()
        say(f"registration failed: {err((failed.get('errors') or [{}])[-1].get('message', ''))[:140]}", "WARN")
        sal_cleanup(failed)
        wxd("DELETE", "/sal_integration")
        time.sleep(4)
        status = sal_register()
    if status == "active":
        say("semantic layer integration active", "OK")
        return True
    say(f"registration ended in {status}: {err((sal_get().get('errors') or [{}])[-1].get('message', ''))[:200]}", "FAIL")
    return False


def semantic_revert(st: dict, dry: bool) -> bool:
    """The page's "Remove registration": `DELETE /sal_integration` (204)."""
    cur = sal_get().get("status")
    if cur in ("missing", None) or str(cur).startswith("HTTP"):
        say(f"semantic layer integration not registered ({cur}) - nothing to remove", "SKIP")
        return True
    if dry:
        say("would DELETE /sal_integration", "DRY")
        return True
    category = sal_get().get("category_id")
    s, d = wxd("DELETE", "/sal_integration")
    say(f"remove semantic layer registration: HTTP {s} {err(d) if s >= 300 else ''}", "OK" if s < 300 else "FAIL")
    if s < 300 and category:  # its category stays behind otherwise
        host, hdrs = token()
        c = requests.delete(f"https://{host}/v3/categories/{category}", headers=hdrs, timeout=60, verify=tls.verify())
        say(f"removed its category {category[:8]}: HTTP {c.status_code}", "OK" if c.status_code < 300 else "WARN")
    return s < 300


# --------------------------------------------------------------------------------------------- otel
def otel_state() -> dict:
    _, tools = wxd("GET", "/otel/tools")
    _, diag = wxd("GET", "/otel/diagnostics")
    _, coll = wxd("GET", "/otel/collector_status")
    return {"tools": (tools or {}).get("tools") if isinstance(tools, dict) else tools,
            "diagnostics": diag, "collector": coll}


def prom_exec(query: str) -> str:
    return oc("exec", "deploy/prometheus", "--", "wget", "-qO-",
              "http://localhost:9090/api/v1/query?query=" + requests.utils.quote(query),
              check=False, namespace=OTEL_NS)


def otel_route_host() -> str:
    return oc("get", "route", "prometheus", "-o", "jsonpath={.spec.host}", check=False, namespace=OTEL_NS).strip()


def otel_proof() -> tuple[int, float | None]:
    """(Presto series in our Prometheus, age in seconds of the newest sample). Asked inside the Prometheus pod."""
    try:
        r = json.loads(prom_exec('count({job=~"presto.*"})'))
        series = int(float((r["data"]["result"] or [{"value": [0, "0"]}])[0]["value"][1]))
        age = None
        if series:
            # a bare {job=~...} selector over all series times out here; a named metric answers at once
            a = json.loads(prom_exec(f"time() - max(timestamp({OTEL_PROBE_METRIC}))"))
            age = float(a["data"]["result"][0]["value"][1])
        return series, age
    except (ValueError, KeyError, IndexError, TypeError):
        return 0, None


def otel_status() -> dict:
    out = otel_state()
    host = otel_route_host()
    if host:
        out["prometheus_url"] = f"https://{host}"
    out["prometheus_namespace"] = oc("get", "ns", OTEL_NS, "--no-headers", check=False, namespace="default").strip() \
        or "absent"
    if out["prometheus_namespace"] != "absent":
        try:
            r = json.loads(prom_exec('count({job=~"presto.*"})'))
            out["presto_series_in_prometheus"] = (r["data"]["result"] or [{"value": [0, "0"]}])[0]["value"][1]
        except (ValueError, KeyError, IndexError):
            out["presto_series_in_prometheus"] = "unreadable"
        series, age = otel_proof()
        out["newest_sample_age_seconds"] = None if age is None else round(age)
    return out


def otel_build(st: dict, dry: bool) -> bool:
    cur = otel_state()
    ot = st.setdefault("otel", {"tools_before": cur["tools"], "diagnostics_before": cur["diagnostics"],
                                "namespace_created": False})
    diag = cur["diagnostics"] if isinstance(cur["diagnostics"], dict) else {}
    ours = next((t for t in (cur["tools"] or []) if t.get("endpoint") == OTEL_ENDPOINT), None)
    if (diag.get("metrics") or {}).get("associated") and ours and diag["metrics"].get("tool_id") == ours["id"] \
            and (cur["collector"] or {}).get("status") == "running":
        series, age = otel_proof()
        if series and age is not None and age < 180:
            say(f"already on: collector running, {series} Presto series, newest sample {age:.0f}s old", "OK")
            return True
        say("associated and running, but no fresh Presto samples - re-checking below", "WARN")
    if dry:
        say(f"would apply {OTEL_MANIFEST.name}, test + add tool {OTEL_ENDPOINT}, associate metrics", "DRY")
        return True
    existing = oc("get", "ns", OTEL_NS, "--no-headers", check=False, namespace="default").strip()
    if existing and owner() not in oc("get", "ns", OTEL_NS, "-o", f"jsonpath={{.metadata.labels.{OWNER_LABEL.replace('.', chr(92) + '.')}}}",
                                       check=False, namespace="default"):
        say(f"namespace {OTEL_NS} exists and is not ours - not touching it", "FAIL")
        return False
    if not existing:
        ot["namespace_created"] = True
    for attempt in range(24):  # a namespace deleted just before (disable) can still be Terminating for a minute
        p = subprocess.run(["oc", "apply", "-f", str(OTEL_MANIFEST)], capture_output=True, text=True)
        if p.returncode == 0:
            break
        if attempt == 0:
            say("namespace still terminating or apply refused - retrying: " + (p.stderr.strip().splitlines() or [""])[-1][:160])
        time.sleep(10)
    else:
        say("could not apply the Prometheus manifest: " + p.stderr.strip()[:300], "FAIL")
        return False
    subprocess.run(["oc", "label", "ns", OTEL_NS, f"{OWNER_LABEL}={owner()}", "--overwrite"], check=True,
                   capture_output=True, text=True)
    oc("rollout", "status", "deploy/prometheus", "--timeout=240s", namespace=OTEL_NS, timeout=300)
    say(f"Prometheus UI: https://{otel_route_host()}", "OK")
    say(f"Prometheus metrics sink running in namespace {OTEL_NS}", "OK")
    save_state(st)
    for _ in range(12):  # the Service can lag the rollout by a few seconds ("Connection refused")
        s, d = wxd("POST", "/otel/test_connection", {"tool_type": "prometheus", "prometheus_connection": {
            "endpoint": OTEL_ENDPOINT, "authorization_key": "none", "tls": False}})
        if s == 200 and isinstance(d, dict) and d.get("status"):
            break
        time.sleep(10)
    say(f"test connection: {d.get('message') if isinstance(d, dict) and s == 200 else err(d)}",
        "OK" if s == 200 and isinstance(d, dict) and d.get("status") else "FAIL")
    if s != 200 or not d.get("status"):
        return False
    tool_id = ours["id"] if ours else None
    if not tool_id:
        s, d = wxd("POST", "/otel/tools", {"type": "prometheus", "prometheus_connection": {
            "endpoint": OTEL_ENDPOINT, "authorization_key": "none", "tls": False}})
        if s >= 300:
            say(f"add tool failed: HTTP {s} {err(d)}", "FAIL")
            return False
        tool_id = d["id"]
        ot["tool_id"] = tool_id
        save_state(st)
    say(f"tool {tool_id} registered", "OK")
    s, d = wxd("POST", "/otel/diagnostics", {"metrics": {"associated": True, "enabled": True, "tool_id": tool_id}})
    if s >= 300:
        s, d = wxd("PATCH", "/otel/diagnostics", {"metrics": {"associated": True, "enabled": True,
                                                              "tool_id": tool_id}})
    say(f"associate metrics diagnostic: HTTP {s} {err(d) if s >= 300 else ''}", "OK" if s < 300 else "FAIL")
    if s >= 300:
        return False
    say("the operator now restarts the Presto engine with a collector sidecar (several minutes)")
    end, status, last = time.time() + 1200, "", ""
    while time.time() < end:
        time.sleep(30)
        _, c = wxd("GET", "/otel/collector_status")
        status = (c or {}).get("status", "") if isinstance(c, dict) else ""
        if status != last:
            say(f"collector status: {status} - {(c or {}).get('status_message', '')}")
            last = status
        if status == "running":
            break
    if status != "running":
        say("collector did not reach 'running' in time", "FAIL")
        return False
    series, age = 0, None
    # The operator reconciles twice: "running" can be followed by a second engine restart minutes later. Count it as
    # done only when collector running + engine RUNNING + fresh samples hold for 3 checks in a row, 60 s apart.
    stable, end = 0, time.time() + 1200
    while time.time() < end and stable < 3:
        _, c = wxd("GET", "/otel/collector_status")
        collector = (c or {}).get("status", "") if isinstance(c, dict) else ""
        es, ed = wxd("GET", "/presto_engines")
        engine = next((str(e.get("status")) for e in (ed.get("presto_engines", []) if es == 200 and isinstance(ed, dict) else [])
                       if (e.get("engine_id") or e.get("id") or engine_id()) == engine_id()), "")
        series, age = otel_proof()
        ok_now = collector == "running" and engine.upper() == "RUNNING" and bool(series) and age is not None and age < 180
        stable = stable + 1 if ok_now else 0
        if not ok_now:
            say(f"not settled yet: collector={collector or '?'} engine={engine or '?'} series={series}")
        if stable < 3:
            time.sleep(60)
    fresh = stable >= 3
    say(f"collector running; {series} Presto series in {OTEL_NS}/prometheus, newest sample "
        f"{'%ds' % age if age is not None else 'n/a'} old", "OK" if fresh else "FAIL")
    return fresh


def otel_revert(st: dict, dry: bool) -> bool:
    ot = st.get("otel")
    _, cur = wxd("GET", "/otel/tools")
    ours = next((t for t in (cur.get("tools") or []) if t.get("endpoint") == OTEL_ENDPOINT), None) \
        if isinstance(cur, dict) else None
    if not ot and not ours:
        say("nothing recorded to revert", "SKIP")
        return True
    if dry:
        say("would disassociate metrics, delete the tool and delete namespace " + OTEL_NS, "DRY")
        return True
    ok = True
    if ours:
        s, d = wxd("PATCH", "/otel/diagnostics", {"metrics": {"associated": False, "enabled": False,
                                                              "tool_id": ours["id"]}})
        say(f"disassociate metrics: HTTP {s} {err(d) if s >= 300 else ''}", "OK" if s < 300 else "WARN")
        time.sleep(5)
        s, d = wxd("DELETE", f"/otel/tools/{ours['id']}")
        say(f"delete tool {ours['id']}: HTTP {s} {err(d) if s >= 300 else ''}", "OK" if s < 300 else "FAIL")
        ok &= s < 300
    lab = oc("get", "ns", OTEL_NS, "-o", f"jsonpath={{.metadata.labels.{OWNER_LABEL.replace('.', chr(92) + '.')}}}",
             check=False, namespace="default")
    if lab and owner() in lab:
        subprocess.run(["oc", "delete", "ns", OTEL_NS, "--wait=false"], capture_output=True, text=True)
        say(f"namespace {OTEL_NS} deleted", "OK")
    if ok:
        st.pop("otel", None)
        say("the operator restarts the Presto engine again to drop the collector sidecar")
    return ok


# ------------------------------------------------------------------------------------------ lineage
def rmq(*args: str) -> str:
    return oc("exec", RMQ, "-c", RMQ_CONTAINER, "--", *args, check=False)


def worker_state() -> dict:
    line = [p for p in oc("get", "pods", "--no-headers").splitlines() if "lineage-scanner-worker" in p]
    if not line:
        return {"present": False}
    f = line[0].split()
    return {"present": True, "name": f[0], "ready": f[1], "status": f[2], "restarts": f[3]}


def queue_replicas() -> tuple[int, int]:
    """(online replicas, members) of the guarded scan queue."""
    import re
    for row in rmq("rabbitmqctl", "list_queues", "-q", "name", "members", "online").splitlines():
        if row.startswith(GUARDED_QUEUE):
            _, members, online = (row.split("\t") + ["", "", ""])[:3]
            return len(set(re.findall(r"ha-\d", online))), len(set(re.findall(r"ha-\d", members)))
    return 0, 0


def lineage_repair_queue(dry: bool) -> bool:
    """A worker that crash-loops while the guarded queue has fewer online replicas than members cannot
    read it (`basic.get` times out on a quorum queue that lost its quorum). An EMPTY queue is deleted so
    the worker re-declares it with all replicas; a queue with messages is left alone and reported."""
    w = worker_state()
    online, members = queue_replicas()
    healthy = w.get("ready") == "1/1" and online >= max(members, 1)
    say(f"scanner worker {w.get('ready')} restarts={w.get('restarts')}; "
        f"{GUARDED_QUEUE}: {online}/{members} replicas online")
    if healthy:
        return True
    rows = [r for r in rmq("rabbitmqctl", "list_queues", "-q", "name", "messages").splitlines()
            if r.startswith(GUARDED_QUEUE)]
    msgs = int(rows[0].split("\t")[1]) if rows and "\t" in rows[0] else -1
    if msgs != 0:
        say(f"queue holds {msgs} messages (or is missing) - not deleting it; fix the broker by hand", "FAIL")
        return False
    if dry:
        say(f"would delete the empty queue {GUARDED_QUEUE} and restart lineage-scanner-worker", "DRY")
        return True
    STATE.parent.mkdir(parents=True, exist_ok=True)
    (STATE.parent / "rabbit-guarded-queue.before.txt").write_text(
        rmq("rabbitmqctl", "list_queues", "-q", "name", "type", "messages", "members", "online", "arguments"))
    say(rmq("rabbitmqctl", "delete_queue", GUARDED_QUEUE).strip().splitlines()[-1])
    oc("rollout", "restart", "deploy/lineage-scanner-worker")
    end = time.time() + 600
    while time.time() < end:
        time.sleep(15)
        w, (online, members) = worker_state(), queue_replicas()
        if w.get("ready") == "1/1" and w.get("restarts") == "0" and members and online >= members:
            say(f"worker {w['ready']}, queue {online}/{members} replicas online", "OK")
            return True
    say("worker did not become ready with a healthy queue", "FAIL")
    return False


def demo(*args: str, timeout: int = 900) -> tuple[int, str]:
    p = subprocess.run([str(ROOT / "bin" / "demo"), *args], capture_output=True, text=True,
                       timeout=timeout, cwd=ROOT)
    return p.returncode, (p.stdout + p.stderr)


def graph_counts(host: str, hdrs: dict) -> dict:
    out = {}
    for uc, nsname in USE_CASE_NS.items():
        r = requests.post(f"https://{host}/gov_lineage/v2/search_lineage_assets", headers=hdrs, timeout=90,
                          json={"query": nsname, "limit": 100})
        out[uc] = r.json().get("total_count", 0) if r.status_code == 200 else f"HTTP {r.status_code}"
    return out


def project_links(host: str, hdrs: dict) -> tuple[int, int]:
    """(project assets, of those with a node in the Manta lineage graph). A graph node carries the same
    table; the catalog entity is linked to it when the Manta identity_key matches the catalog's."""
    pid_name = env("WXD_CPD_PROJECT")
    pr = requests.get(f"https://{host}/v2/projects", headers=hdrs, params={"name": pid_name}, timeout=60)
    items = (pr.json().get("resources") or []) if pr.status_code == 200 else []
    if not items:
        return 0, 0
    pid = items[0]["metadata"]["guid"]
    res = requests.post(f"https://{host}/v2/asset_types/data_asset/search?project_id={pid}", headers=hdrs,
                        json={"query": "*:*", "limit": 200}, timeout=60).json().get("results", [])
    linked = 0
    for a in res:
        ent = requests.get(f"https://{host}/gov_lineage/v2/entities", headers=hdrs, timeout=60,
                           params={"container_id": pid, "asset_id": a["metadata"]["asset_id"],
                                   "validate_lineage_entity": "false"})
        eid = ((ent.json().get("entities") or [{}])[0].get("id")) if ent.status_code == 200 else None
        if not eid:
            continue
        q = requests.post(f"https://{host}/gov_lineage/v2/query_lineage", headers=hdrs, timeout=60,
                          json={"initial_asset_ids": [eid], "visible_asset_ids": [eid], "direction": "BOTH",
                                "depth": 1})
        linked += q.status_code == 200
    return len(res), linked


def lineage_status() -> dict:
    host, hdrs = token()
    online, members = queue_replicas()
    assets, linked = project_links(host, hdrs)
    return {"integration": manta_integration(), "worker": worker_state(), "guarded_queue_replicas": f"{online}/{members}",
            "graph_assets_per_use_case": graph_counts(host, hdrs),
            "project_assets": assets, "project_assets_resolving_in_graph": linked}


def manta_integration() -> dict:
    s, d = wxd("GET", "/integrations")
    items = d.get("integrations", d) if isinstance(d, dict) else d
    for i in (items if isinstance(items, list) else []):
        if str(i.get("type", "")).lower().startswith("manta") or "manta" in str(i.get("id", "")).lower():
            return i
    return {}


def lineage_build(st: dict, dry: bool) -> bool:
    st.setdefault("lineage", {"original": "events are append-only; the Manta integration is left as found"})
    mi = manta_integration()
    say(f"Manta integration: id={mi.get('id')} state={mi.get('state') or mi.get('status')} "
        f"mode={mi.get('connection_mode')}", "OK" if (mi.get("state") or mi.get("status")) == "active" else "WARN")
    if mi and (mi.get("state") or mi.get("status")) not in ("active", None) and not dry:
        s, d = wxd("PATCH", f"/integrations/{mi['id']}", {"state": "active"})
        say(f"activate Manta integration: HTTP {s} {err(d) if s >= 300 else ''}", "OK" if s < 300 else "FAIL")
    if not lineage_repair_queue(dry):
        return False
    if not RESEND:
        say("integration and scanner healthy; events not re-sent (pass --resend to send dbt/Spark/Kafka lineage again)", "OK")
        return True
    if dry:
        say("would re-send dbt (emit_openlineage.py --backend manta) and relay spark + kafka", "DRY")
        return True
    since = time.strftime("%Y-%m-%dT00:00:00Z", time.gmtime())
    dbt_dir = ROOT / "01-dbt"
    if (dbt_dir / "target" / "run_results.json").is_file():
        p = subprocess.run([str(ROOT / ".venv" / "bin" / "python"), str(ROOT / "scripts/lineage/emit_openlineage.py"),
                            "--project-dir", str(dbt_dir), "--backend", "manta"],
                           capture_output=True, text=True, cwd=ROOT, env=os.environ.copy())
        say((p.stderr or p.stdout).strip().splitlines()[-1] if (p.stderr or p.stdout).strip() else "dbt emitted",
            "OK" if p.returncode == 0 else "WARN")
    else:
        say("no 01-dbt/target/run_results.json - run `bin/demo dbt run` first, dbt lineage not re-sent", "WARN")
    relay = ROOT / ".state" / "lineage-relay.json"
    if relay.exists():
        relay.replace(relay.with_suffix(".json.before-features"))
    relay.write_text('{"sent": {}}\n')
    for uc in ("spark", "kafka"):
        rc, out = demo("spark", "relay", "--use-case", uc, "--since", since)
        line = [x for x in out.splitlines() if x.startswith("relay:")]
        say(f"{uc}: {line[-1] if line else out.strip().splitlines()[-1]}", "OK" if rc == 0 else "WARN")
    host, hdrs = token()
    end, counts = time.time() + 420, {}
    while time.time() < end:
        counts = graph_counts(host, hdrs)
        if all(isinstance(v, int) and v > 0 for v in counts.values()):
            break
        time.sleep(30)
    ok = all(isinstance(v, int) and v > 0 for v in counts.values())
    say(f"lineage graph nodes per use case: {counts}", "OK" if ok else "FAIL")
    assets, linked = project_links(host, hdrs)
    say(f"project assets: {assets}; resolving to a lineage-graph node: {linked}", "OK" if linked else "WARN")
    return ok


def lineage_revert(st: dict, dry: bool) -> bool:
    """The UI's "Disable" on the Manta page: PATCH /integrations/<id> {"state":"inactive"}. Events and the graph stay."""
    mi = manta_integration()
    if not mi:
        say("no Manta integration found", "SKIP")
        return True
    if (mi.get("state") or mi.get("status")) == "inactive":
        say("Manta integration already inactive", "SKIP")
        return True
    if dry:
        say(f"would PATCH /integrations/{mi['id']} state=inactive", "DRY")
        return True
    s, d = wxd("PATCH", f"/integrations/{mi['id']}", {"state": "inactive"})
    say(f"disable Manta integration {mi['id']}: HTTP {s} {err(d) if s >= 300 else ''}", "OK" if s < 300 else "FAIL")
    st.pop("lineage", None)
    return s < 300


# --------------------------------------------------------------------------------------------- main
RESEND = False

STEPS = {
    "semantic": (semantic_status, semantic_build, semantic_revert),
    "otel": (otel_status, otel_build, otel_revert),
    "lineage": (lineage_status, lineage_build, lineage_revert),
}
LABEL = {"semantic": "Semantic layer integration", "otel": "OpenTelemetry", "lineage": "IBM Manta Data lineage"}
WARN_OFF = {
    "semantic": "removes the registration (the page's 'Remove registration'); enable registers it again",
    "otel": "turns the metrics diagnostic off, deletes our Prometheus tool and its namespace; the operator restarts the Presto engine",
    "lineage": "sets the Manta integration inactive (events and the graph stay)",
}


def is_on(f: str) -> str:
    """'on' / 'off' / 'pending' for the summary line. Read-only."""
    if f == "semantic":
        return "on" if sal_get().get("status") == "active" else "off"
    if f == "lineage":
        mi = manta_integration()
        return "on" if (mi.get("state") or mi.get("status")) == "active" else "off"
    cur = otel_state()
    diag = cur["diagnostics"] if isinstance(cur["diagnostics"], dict) else {}
    if not (diag.get("metrics") or {}).get("associated"):
        return "off"
    if (cur["collector"] or {}).get("status") != "running":
        return "pending"
    for attempt in range(3):  # one read can land on a failed `oc exec` or between two scrapes
        series, age = otel_proof()
        if series and age is not None and age < 180:
            return "on"
        time.sleep(5)
    return "pending"


def confirm(chosen: list[str]) -> bool:
    print("\nThis switches OFF:")
    for f in chosen:
        print(f"  - {LABEL[f]}: {WARN_OFF[f]}")
    if not sys.stdin.isatty():
        print("not a terminal: pass --yes to confirm", file=sys.stderr)
        return False
    return input("type DISABLE to go on: ").strip() == "DISABLE"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("action", nargs="?", default="status", choices=("status", "enable", "disable", "build", "revert"))
    ap.add_argument("--only", help="comma list of: " + ", ".join(FEATURES))
    ap.add_argument("--resend", action="store_true", help="lineage: also send dbt/Spark/Kafka events again")
    ap.add_argument("--dry-run", action="store_true", help="print what would happen, change nothing")
    ap.add_argument("--yes", action="store_true", help="disable: do not ask")
    ap.add_argument("--json", action="store_true", help="status: the full detail as JSON")
    a = ap.parse_args()
    action = {"build": "enable", "revert": "disable"}.get(a.action, a.action)
    global RESEND
    RESEND = a.resend
    load_env()
    chosen = [f.strip() for f in a.only.split(",")] if a.only else list(FEATURES)
    bad = [f for f in chosen if f not in FEATURES]
    if bad:
        print(f"unknown feature(s): {', '.join(bad)}", file=sys.stderr)
        return 2
    why = oc_env.use()
    if why:
        print(f"no oc access with the .env login: {why}", file=sys.stderr)
        return 1
    if action == "disable" and not a.dry_run and not a.yes and not confirm(chosen):
        print("aborted - nothing changed", file=sys.stderr)
        return 1
    st = load_state()
    rc = 0
    order = chosen if action != "disable" else list(reversed(chosen))
    if action == "status":
        print("\nwatsonx.data Configurations (instance " + env("WXD_INSTANCE_ID") + ")")
        for f in chosen:
            try:
                print(f"  {LABEL[f]:<28} {is_on(f).upper()}")
            except Exception as exc:  # noqa: BLE001
                print(f"  {LABEL[f]:<28} UNKNOWN ({type(exc).__name__}: {exc})")
                rc |= 1
    for f in order:
        if action == "status" and not a.json:
            continue
        print(f"\n== {f}: {action}")
        status, build, revert = STEPS[f]
        try:
            if action == "status":
                print(json.dumps(status(), indent=2, default=str))
            else:
                ok = (build if action == "enable" else revert)(st, a.dry_run)
                rc |= 0 if ok else 1
                if not a.dry_run:
                    save_state(st)
                    print(f"   now: {is_on(f).upper()}")
        except Exception as exc:  # noqa: BLE001 - report and continue with the next feature
            say(f"{type(exc).__name__}: {exc}", "FAIL")
            rc |= 1
    return rc


if __name__ == "__main__":
    sys.exit(main())
