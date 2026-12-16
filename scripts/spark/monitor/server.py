#!/usr/bin/env python3
# -----------------------------------------------------------------------------
#  server.py — read-only web monitor for the watsonx.data Spark engines
#
#  Location  : scripts/spark/monitor/server.py   (UI: index.html next to it)
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : Medallion Lakehouse — dbt + IKC demo
# -----------------------------------------------------------------------------
"""Local web UI that shows what the watsonx.data Spark engines are doing.

Run it with ``bin/demo spark monitor`` (default http://127.0.0.1:8791).

Read-only data sources, all reached with credentials from ``.env``:

1. **Engine REST API** (``/lakehouse/api/v3/spark_engines[/<id>[/applications]]``):
   every engine of the instance, the application list, state, timestamps, return
   code, ``state_details`` of a failed run and ``application_details`` (the script
   that was submitted and its Spark conf - secrets redacted).
2. **Spark UI proxy** (``.../applications/<id>/ui/api/v1/...``): the stock Apache
   Spark REST API (``/jobs``, ``/stages``, ``/allexecutors``, ``/sql``) of an
   application that is **running**. A finished application answers 404 there
   because the history server is stopped.
3. **Object storage** (MinIO, ``WXD_OBJECT_STORE_*``): the *script itself* that an
   application executed (``application_details.application`` is an ``s3a://`` URL)
   and the Spark log file the ingestion framework writes for it - the only log
   that survives once the application has finished and its pods are gone.
4. **OpenShift** (optional, private ``.state/kubeconfig``, never logs in): the
   master/worker pods of running applications and a log tail.

Nothing here writes to the cluster: every upstream call is a GET (``oc get`` /
``oc logs`` for pods, ``GetObject`` for storage). Stopping or submitting an
application, or starting the history server, is deliberately not offered.

Engines come from ``WXD_SPARK_ENGINE_IDS`` (written by ``bin/demo setup``), merged
with a live ``GET /spark_engines`` so a new engine shows up without re-running
setup; ``?engine=<id>`` on every route picks one (default ``WXD_SPARK_ENGINE_ID``).

ENV (read from .env): WXD_CPD_HOST, WXD_INSTANCE_ID, WXD_SPARK_ENGINE_ID,
WXD_SPARK_ENGINE_IDS, WXD_API_KEY / WXD_CPD_API_KEY / WXD_ZEN_API_KEY /
WXD_SPARK_BEARER_TOKEN, WXD_CPD_USERNAME (default cpadmin), WXD_OPENSHIFT_NAMESPACE,
WXD_OBJECT_STORE_ENDPOINT / _ACCESS_KEY / _SECRET_KEY / _REGION, WXD_SSL_VERIFY,
WXD_SPARK_MONITOR_PORT.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import re
import statistics
import subprocess
import sys
import threading
import time
import webbrowser
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

from lib import tls  # noqa: E402

tls.init()  # before requests/urllib3/boto3 are imported

import requests  # noqa: E402

try:
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover
    load_dotenv = None

TERMINAL = {"FINISHED", "FAILED", "STOPPED", "KILLED", "CANCELLED"}
SECRET_KEY = re.compile(r"(api[_-]?key|password|secret|token|credential|access[._-]?key)", re.I)
TIME_FMT = "%A %d %B %Y %H:%M:%S.%f%z"  # Wednesday 04 November 2026 11:55:25.686+0000
ENGINE_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")
APP_ID = r"([0-9a-f-]{36})"
EPOCH_SUFFIX = re.compile(r"-\d{6,}(?=\.py$|$)")
# Only these Spark REST sub-paths are proxied (read-only, no task-level payloads by accident).
SPARK_PATH = re.compile(
    r"^(jobs(/\d+)?|stages|stages/\d+(/\d+(/taskSummary)?)?|allexecutors|executors|sql|sql/\d+|"
    r"environment|storage/rdd|version)$"
)
MAX_SCRIPT_BYTES = 600_000
LOG_TAIL_BYTES = 200_000
INGEST_LOG_PREFIX = "tmp_watsonx_data_ingestion_spark/logs/"


# --------------------------------------------------------------------------- config


class Config:
    def __init__(self) -> None:
        self.host = _req("WXD_CPD_HOST")
        self.instance = _req("WXD_INSTANCE_ID")
        self.default_engine = _req("WXD_SPARK_ENGINE_ID")
        ids = [i.strip() for i in os.getenv("WXD_SPARK_ENGINE_IDS", "").split(",") if i.strip()]
        self.env_engines = list(dict.fromkeys([self.default_engine, *ids]))
        self.namespace = os.getenv("WXD_OPENSHIFT_NAMESPACE", "cpd-instance")
        self.user = os.getenv("WXD_CPD_USERNAME") or "cpadmin"
        self.verify = tls.verify(label="spark-monitor")

    @property
    def api(self) -> str:
        return f"https://{self.host}/lakehouse/api/v3"

    def engine_url(self, engine: str) -> str:
        return f"{self.api}/spark_engines/{engine}"

    def ui_url(self, engine: str, app_id: str) -> str:
        return f"{self.api}/{self.instance}/spark_engines/{engine}/applications/{app_id}/ui"

    def history_ui_url(self, engine: str) -> str:
        return f"{self.api}/{self.instance}/spark_engines/{engine}/history_server/ui"


def _req(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise SystemExit(f"{name} not set in .env - run bin/demo setup")
    return value


def _auth_header(cfg: Config) -> str:
    """Durable ZenApiKey first; the stored bearer token expires (see check_status.py)."""
    if zen := os.getenv("WXD_ZEN_API_KEY"):
        return f"ZenApiKey {zen}"
    key = os.getenv("WXD_CPD_API_KEY") or os.getenv("WXD_API_KEY")
    if key:
        return "ZenApiKey " + base64.b64encode(f"{cfg.user}:{key}".encode()).decode()
    if token := os.getenv("WXD_SPARK_BEARER_TOKEN"):
        return f"Bearer {token}"
    raise SystemExit("No credentials: set WXD_API_KEY (or WXD_SPARK_BEARER_TOKEN) in .env")


# --------------------------------------------------------------------------- redaction

_SECRET_VALUES: list[str] = []


def collect_secrets(cfg: Config) -> None:
    """Remember every literal secret in play so any outgoing text can be scrubbed of it."""
    names = ("WXD_API_KEY", "WXD_CPD_API_KEY", "WXD_ZEN_API_KEY", "WXD_SPARK_BEARER_TOKEN",
             "WXD_CPD_PASSWORD", "WXD_OBJECT_STORE_ACCESS_KEY", "WXD_OBJECT_STORE_SECRET_KEY",
             "WXD_OC_PASSWORD", "WXD_OC_TOKEN")
    vals = {os.getenv(n, "").strip() for n in names}
    key = os.getenv("WXD_CPD_API_KEY") or os.getenv("WXD_API_KEY")
    if key:
        vals.add(base64.b64encode(f"{cfg.user}:{key}".encode()).decode())
    _SECRET_VALUES[:] = sorted((v for v in vals if len(v) >= 6), key=len, reverse=True)


def scrub(text: str) -> str:
    for v in _SECRET_VALUES:
        if v in text:
            text = text.replace(v, "<redacted>")
    return text


def redact(obj):
    """Blank every value whose key looks like a credential (conf comes back with the API key in it)."""
    if isinstance(obj, dict):
        return {k: ("<redacted>" if SECRET_KEY.search(str(k)) else redact(v)) for k, v in obj.items()}
    if isinstance(obj, list):
        return [redact(v) for v in obj]
    return obj


def redact_text(text: str) -> str:
    text = re.sub(r"(?i)((?:api[_-]?key|password|token|secret(?:[_-]?key)?|access[_-]?key)\"?\s*[=:]\s*\"?)"
                  r"[^\s\",]+", r"\1<redacted>", text)
    return scrub(text)


# --------------------------------------------------------------------------- object storage


class ScriptStore:
    """Read-only access to the MinIO bucket that holds the submitted scripts and their logs."""

    def __init__(self) -> None:
        self._client = None
        self._lock = threading.Lock()
        self._err: str | None = None

    def client(self):
        with self._lock:
            if self._client or self._err:
                if self._err:
                    raise RuntimeError(self._err)
                return self._client
            endpoint = os.getenv("WXD_OBJECT_STORE_ENDPOINT", "").strip()
            access, secret = os.getenv("WXD_OBJECT_STORE_ACCESS_KEY"), os.getenv("WXD_OBJECT_STORE_SECRET_KEY")
            if not (endpoint and access and secret):
                self._err = "WXD_OBJECT_STORE_ENDPOINT / _ACCESS_KEY / _SECRET_KEY are not set in .env"
                raise RuntimeError(self._err)
            try:
                import boto3
                import botocore.config
            except ImportError:
                self._err = "boto3 is not installed (python -m pip install -r requirements.txt)"
                raise RuntimeError(self._err) from None
            p = urlparse(endpoint if "//" in endpoint else "https://" + endpoint)
            if p.scheme == "http" and (p.hostname or "") not in {"127.0.0.1", "localhost"} and ".svc" not in (p.hostname or ""):
                p = p._replace(scheme="https")  # the MinIO route is HTTPS-only
            self._client = boto3.client(
                "s3", endpoint_url=p.geturl().rstrip("/"), aws_access_key_id=access,
                aws_secret_access_key=secret, region_name=os.getenv("WXD_OBJECT_STORE_REGION", "us-east-1"),
                verify=tls.verify(label="spark-monitor-s3"),
                config=botocore.config.Config(connect_timeout=8, read_timeout=30, retries={"max_attempts": 2}))
            return self._client

    def read(self, bucket: str, key: str, limit: int, tail: bool = False) -> dict:
        s3 = self.client()
        head = s3.head_object(Bucket=bucket, Key=key)
        size = int(head["ContentLength"])
        kw: dict = {"Bucket": bucket, "Key": key}
        truncated = size > limit
        if truncated:
            kw["Range"] = f"bytes=-{limit}" if tail else f"bytes=0-{limit - 1}"
        body = s3.get_object(**kw)["Body"].read()
        return {"text": body.decode("utf-8", "replace"), "size": size, "truncated": truncated,
                "modified": head["LastModified"].isoformat() if head.get("LastModified") else None}


def split_s3(url: str) -> tuple[str, str] | None:
    m = re.fullmatch(r"s3[an]?://([^/]+)/(.+)", url or "")
    return (m.group(1), m.group(2)) if m else None


# --------------------------------------------------------------------------- upstream


class Upstream:
    """Everything the monitor reads for ONE Spark engine."""

    def __init__(self, cfg: Config, engine: str, store: ScriptStore) -> None:
        self.cfg, self.id, self.store = cfg, engine, store
        self.base = cfg.engine_url(engine)
        self.headers = {"Authorization": _auth_header(cfg), "LhInstanceId": cfg.instance}
        self._lock = threading.Lock()
        self._list_cache: tuple[float, list[dict]] | None = None
        self._detail_cache: dict[str, dict] = {}  # terminal apps never change
        self._rows_cache: tuple[float, dict] | None = None
        self._pods_cache: tuple[float, dict] | None = None
        self._script_cache: dict[str, dict] = {}
        self._log_cache: dict[str, dict] = {}

    # -- plain GET --------------------------------------------------------------
    def get(self, url: str, timeout: int = 30) -> requests.Response:
        return requests.get(url, headers=self.headers, verify=self.cfg.verify, timeout=timeout)

    def get_json(self, url: str, timeout: int = 30):
        r = self.get(url, timeout)
        r.raise_for_status()
        return r.json()

    # -- engine -----------------------------------------------------------------
    def engine(self) -> dict:
        eng = redact(self.get_json(self.base))
        cfgd = eng.get("configuration", {}) or {}
        cfgd.pop("default_config", None)  # ~40 internal s3a/hive keys, not useful here
        eng["history_server"] = self.history()
        eng["history_ui"] = self.cfg.history_ui_url(self.id)
        return eng

    def history(self) -> dict:
        try:
            return self.get_json(self.base + "/history_server")
        except Exception as exc:  # noqa: BLE001
            return {"state": f"unknown ({exc.__class__.__name__})"}

    def history_state(self) -> str:
        return self.history().get("state", "unknown")

    # -- applications -----------------------------------------------------------
    def _raw_list(self) -> list[dict]:
        with self._lock:
            if self._list_cache and time.time() - self._list_cache[0] < 3:
                return self._list_cache[1]
        apps = self.get_json(self.base + "/applications").get("applications", [])
        with self._lock:
            self._list_cache = (time.time(), apps)
        return apps

    def detail(self, app_id: str) -> dict:
        with self._lock:
            hit = self._detail_cache.get(app_id)
        if hit:
            return hit
        d = self.get_json(f"{self.base}/applications/{app_id}")
        if d.get("state") in TERMINAL:
            with self._lock:
                self._detail_cache[app_id] = d
        return d

    def applications(self) -> dict:
        with self._lock:
            if self._rows_cache and time.time() - self._rows_cache[0] < 3:
                return self._rows_cache[1]
        raw = self._raw_list()
        with ThreadPoolExecutor(max_workers=8) as pool:
            details = list(pool.map(lambda a: self._safe_detail(a["id"]), raw))
        rows = [self.normalize(a, d) for a, d in zip(raw, details)]
        rows.sort(key=lambda r: r["created_ts"] or 0, reverse=True)
        counts: dict[str, int] = {}
        for r in rows:
            counts[r["state"]] = counts.get(r["state"], 0) + 1
        out = {"engine": self.id, "applications": rows, "counts": counts, "total": len(rows),
               "fetched_at": datetime.now(timezone.utc).isoformat()}
        with self._lock:
            self._rows_cache = (time.time(), out)
        return out

    def _safe_detail(self, app_id: str) -> dict:
        try:
            return self.detail(app_id)
        except Exception:  # noqa: BLE001 - one broken record must not blank the list
            return {}

    def normalize(self, listed: dict, det: dict) -> dict:
        merged = {**listed, **{k: v for k, v in det.items() if k != "application_details"}}
        ad = det.get("application_details") or {}
        conf = ad.get("conf") or {}
        state = merged.get("state", "UNKNOWN")
        created = parse_time(merged.get("creation_time"))
        started = parse_time(merged.get("start_time"))
        ended = parse_time(merged.get("finish_time") or merged.get("failed_time"))
        now = time.time()
        end_for_dur = ended or (now if state not in TERMINAL else None)
        app_path = ad.get("application", "")
        name = merged.get("spark_application_name") or conf.get("spark.app.name") or merged["id"]
        key, label, kind = group_of(name, app_path)
        return {
            "id": merged["id"],
            "engine": self.id,
            "spark_application_id": merged.get("spark_application_id"),
            "name": name,
            "state": state,
            "spark_version": merged.get("spark_version"),
            "deploy_mode": merged.get("deploy_mode"),
            "created_ts": created, "started_ts": started, "ended_ts": ended,
            "queue_s": round(started - created, 1) if created and started else None,
            "duration_s": round(end_for_dur - started, 1) if started and end_for_dur else None,
            "return_code": merged.get("return_code"),
            "state_details": merged.get("state_details"),
            "script": app_path,
            "script_name": app_path.rsplit("/", 1)[-1] if app_path else "",
            "group_key": key, "group_label": label, "kind": kind,
            "purpose": describe(merged.get("spark_application_name", ""), app_path, conf),
            "ui_url": self.cfg.ui_url(self.id, merged["id"]),
            "conf": redact(conf),
            "arguments": ad.get("arguments"),
        }

    def one(self, app_id: str) -> dict:
        listed = next((a for a in self._raw_list() if a["id"] == app_id), {"id": app_id})
        return self.normalize(listed, self.detail(app_id))

    # -- groups (same script / application name over time) ---------------------
    def groups(self, by: str = "script") -> dict:
        rows = self.applications()["applications"]
        groups: dict[str, dict] = {}
        for r in sorted(rows, key=lambda r: r["created_ts"] or 0):
            key = r["group_key"] if by == "script" else strip_epoch(r["name"])
            label = r["group_label"] if by == "script" else strip_epoch(r["name"])
            g = groups.setdefault(key, {"key": key, "label": label, "kind": r["kind"], "script": r["script"],
                                        "runs": []})
            g["runs"].append({"id": r["id"], "name": r["name"], "state": r["state"],
                              "submitted": r["created_ts"], "duration_s": r["duration_s"],
                              "queue_s": r["queue_s"], "return_code": r["return_code"]})
        out = [group_stats(g) for g in groups.values()]
        out.sort(key=lambda g: g["last_submitted"] or 0, reverse=True)
        return {"engine": self.id, "by": by, "groups": out, "total": len(out)}

    # -- script + "how it runs" -------------------------------------------------
    def script(self, app_id: str) -> dict:
        norm = self.one(app_id)
        with self._lock:
            hit = self._script_cache.get(app_id)
        if hit:
            return hit
        path = norm["script"]
        out: dict = {"engine": self.id, "id": app_id, "path": path, "name": norm["script_name"],
                     "execution": execution(norm, self.engine_light()), "available": False}
        text, source = None, None
        loc = split_s3(path)
        if loc:
            try:
                got = self.store.read(loc[0], loc[1], MAX_SCRIPT_BYTES)
                text, source = got["text"], f"s3://{loc[0]}/{loc[1]}"
                out.update(size=got["size"], truncated=got["truncated"], modified=got["modified"])
            except Exception as exc:  # noqa: BLE001
                out["reason"] = f"object storage: {_short(exc)}"
        if text is None:
            local = ROOT / "02-spark" / "spark" / (norm["script_name"] or "-")
            if norm["script_name"] and local.is_file():
                text, source = local.read_text(encoding="utf-8", errors="replace"), f"{local.relative_to(ROOT)} (repo copy)"
                out.update(size=len(text), truncated=False)
            elif "reason" not in out:
                out["reason"] = "script path is not an s3a:// URL and no repo copy exists"
        if text is not None:
            params, shown = parse_ingest(text)
            out.update(available=True, source=source, language="python" if path.endswith(".py") else "text",
                       text=redact_text(shown), lines=shown.count("\n") + 1)
            out.pop("reason", None)
            if params:
                out["ingest"] = ingest_summary(params)
                out["ingest"]["params"] = redact(params)
        if out["available"] and norm["state"] in TERMINAL:
            with self._lock:
                self._script_cache[app_id] = out
        return out

    def engine_light(self) -> dict:
        try:
            e = self.get_json(self.base)
            return {"id": e.get("id"), "display_name": e.get("display_name"), "type": e.get("type"),
                    "configuration": {k: v for k, v in (e.get("configuration") or {}).items()
                                      if k in ("mode", "spark_version", "default_version", "scale_config")}}
        except Exception:  # noqa: BLE001
            return {}

    # -- logs -------------------------------------------------------------------
    def logs(self, app_id: str) -> dict:
        norm = self.one(app_id)
        with self._lock:
            hit = self._log_cache.get(app_id)
        if hit:
            return hit
        sources: list[dict] = []
        notes: list[str] = []
        loc = split_s3(norm["script"])
        bucket = loc[0] if loc else os.getenv("WXD_SPARK_ASSET_BUCKET", "iceberg-bucket")
        key = f"{INGEST_LOG_PREFIX}{norm['name']}.log"
        try:
            got = self.store.read(bucket, key, LOG_TAIL_BYTES, tail=True)
            sources.append({"kind": "storage", "label": "Spark log file", "where": f"s3://{bucket}/{key}",
                            "text": redact_text(got["text"]), "size": got["size"], "truncated": got["truncated"],
                            "modified": got["modified"]})
        except Exception as exc:  # noqa: BLE001
            code = getattr(getattr(exc, "response", None), "get", lambda *_: {})("Error", {}).get("Code")
            notes.append("no log file at s3://%s/%s (%s)" % (bucket, key, code or _short(exc))
                         if code in ("404", "NoSuchKey", "NotFound") else f"log file not readable: {_short(exc)}")
        if norm["state"] not in TERMINAL:
            pods = [p for p in self.pods().get("pods", []) if p.get("app_id") == app_id][:3]
            for p in pods:
                try:
                    sources.append({"kind": "pod", "label": f"{p['role']} pod", "where": p["name"],
                                    "text": oc_logs(self.cfg, p["name"], 400), "truncated": False})
                except Exception as exc:  # noqa: BLE001
                    notes.append(f"pod {p['name']}: {_short(exc)}")
            if not pods:
                notes.append("no pod found for this running application (oc unavailable?)")
        elif not sources:
            notes.append("the application's pods are gone and the engine keeps no log for it "
                         "(start the history server to browse Spark event logs)")
        out = {"engine": self.id, "id": app_id, "sources": sources, "notes": notes}
        if sources and norm["state"] in TERMINAL:
            with self._lock:
                self._log_cache[app_id] = out
        return out

    # -- Spark UI proxy ---------------------------------------------------------
    def spark_base(self, engine_app_id: str, spark_app_id: str) -> str:
        return f"{self.cfg.ui_url(self.id, engine_app_id)}/api/v1/applications/{spark_app_id}"

    def spark_get(self, engine_app_id: str, spark_app_id: str, path: str, query: str = ""):
        if not SPARK_PATH.match(path):
            raise PermissionError(f"path not allowed: {path}")
        url = f"{self.spark_base(engine_app_id, spark_app_id)}/{path}" + (f"?{query}" if query else "")
        r = self.get(url, timeout=40)
        if r.status_code == 404:
            return None
        r.raise_for_status()
        return r.json()

    def live(self, engine_app_id: str) -> dict:
        det = self.detail(engine_app_id)
        spark_id = det.get("spark_application_id")
        if det.get("state") != "RUNNING":
            return {"live": False, "reason": f"state is {det.get('state')} - the Spark UI exists only while "
                    f"the application runs (history server is {self.history_state()})"}
        paths = {"jobs": "jobs", "stages": "stages", "executors": "allexecutors",
                 "sql": "sql?details=false&length=60"}
        out: dict = {"live": True}
        with ThreadPoolExecutor(max_workers=4) as pool:
            futs = {k: pool.submit(self._spark_try, engine_app_id, spark_id, *p.partition("?")[::2])
                    for k, p in paths.items()}
            for k, f in futs.items():
                out[k] = f.result()
        if out["jobs"] is None and out["stages"] is None:
            return {"live": False, "reason": "Spark UI proxy answered 404 (driver not up yet?)"}
        return summarize_live(out)

    def _spark_try(self, engine_app_id, spark_id, path, query):
        try:
            return self.spark_get(engine_app_id, spark_id, path, query)
        except Exception:  # noqa: BLE001
            return None

    # -- OpenShift --------------------------------------------------------------
    def pods(self) -> dict:
        with self._lock:
            if self._pods_cache and time.time() - self._pods_cache[0] < 5:
                return self._pods_cache[1]
        out = oc_pods(self.cfg, self.id)
        with self._lock:
            self._pods_cache = (time.time(), out)
        return out


class Hub:
    """All Spark engines of the instance: configured ids merged with a live listing."""

    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.store = ScriptStore()
        self._ups: dict[str, Upstream] = {}
        self._lock = threading.Lock()
        self._listing: tuple[float, list[dict]] | None = None
        self._summary: tuple[float, dict] | None = None

    def listing(self) -> list[dict]:
        with self._lock:
            if self._listing and time.time() - self._listing[0] < 60:
                return self._listing[1]
        engines: list[dict] = []
        try:
            r = requests.get(self.cfg.api + "/spark_engines", verify=self.cfg.verify, timeout=20,
                             headers={"Authorization": _auth_header(self.cfg), "LhInstanceId": self.cfg.instance,
                                      "AuthInstanceId": self.cfg.instance})
            r.raise_for_status()
            engines = r.json().get("spark_engines", [])
        except Exception:  # noqa: BLE001 - fall back to the ids from .env
            engines = []
        known = {e.get("id") for e in engines}
        for eid in self.cfg.env_engines:
            if eid not in known:
                engines.append({"id": eid, "display_name": eid, "status": "unknown"})
        engines = [e for e in engines if e.get("id") and ENGINE_ID.fullmatch(e["id"])]
        engines.sort(key=lambda e: (e["id"] != self.cfg.default_engine, e["id"]))
        with self._lock:
            self._listing = (time.time(), engines)
        return engines

    def ids(self) -> list[str]:
        return [e["id"] for e in self.listing()]

    def get(self, engine: str | None) -> Upstream:
        engine = engine or self.cfg.default_engine
        if engine not in self.ids():
            raise KeyError(f"unknown Spark engine '{engine}' (known: {', '.join(self.ids())})")
        with self._lock:
            if engine not in self._ups:
                self._ups[engine] = Upstream(self.cfg, engine, self.store)
            return self._ups[engine]

    def summary(self) -> dict:
        """Per-engine card data: record fields plus application counts."""
        with self._lock:
            if self._summary and time.time() - self._summary[0] < 5:
                return self._summary[1]
        listing = self.listing()

        def one(e: dict) -> dict:
            row = {"id": e["id"], "display_name": e.get("display_name") or e["id"],
                   "status": e.get("status"), "default": e["id"] == self.cfg.default_engine,
                   "counts": {}, "total": 0}
            try:
                up = self.get(e["id"])
                apps = up.applications()
                row.update(counts=apps["counts"], total=apps["total"])
                rec = up.get_json(up.base)
                row["status"] = rec.get("status", row["status"])
                row["created_on"] = rec.get("created_on")
                conf = rec.get("configuration") or {}
                row["spark_version"] = conf.get("default_version") or conf.get("spark_version")
                row["history_server"] = up.history_state()
            except Exception as exc:  # noqa: BLE001
                row["error"] = _short(exc)
            return row

        with ThreadPoolExecutor(max_workers=4) as pool:
            rows = list(pool.map(one, listing))
        out = {"default": self.cfg.default_engine, "engines": rows}
        with self._lock:
            self._summary = (time.time(), out)
        return out


# --------------------------------------------------------------------------- helpers


def _short(exc: Exception) -> str:
    return scrub(f"{exc.__class__.__name__}: {exc}")[:240]


def parse_time(s: str | None) -> float | None:
    if not s:
        return None
    try:
        return datetime.strptime(s, TIME_FMT).timestamp()
    except ValueError:
        return None


def strip_epoch(name: str) -> str:
    return EPOCH_SUFFIX.sub("", name or "")


def group_of(name: str, app_path: str) -> tuple[str, str, str]:
    """(group key, label, kind): runs of one script - epoch-suffixed one-off copies fold together."""
    script = app_path.rsplit("/", 1)[-1] if app_path else ""
    if "tmp_watsonx_data_ingestion_spark" in app_path or (name or "").startswith(("ingest-", "spark_ingest-")):
        label = strip_epoch(name or script.removesuffix(".py"))
        return f"ingest:{label}", label, "ingest"
    if script:
        key = app_path.split("://", 1)[-1]
        key = EPOCH_SUFFIX.sub("", key)
        kind = "medallion" if "medallion" in script or "confluent" in script else "app"
        return key, script, kind
    return f"name:{strip_epoch(name)}", strip_epoch(name), "app"


def group_stats(g: dict) -> dict:
    runs = g["runs"]
    done = [r["duration_s"] for r in runs if r["state"] == "FINISHED" and r["duration_s"] is not None]
    failed = sum(1 for r in runs if r["state"] in ("FAILED", "KILLED", "STOPPED", "CANCELLED"))
    running = sum(1 for r in runs if r["state"] not in TERMINAL)
    finished = sum(1 for r in runs if r["state"] == "FINISHED")
    stats: dict = {}
    if done:
        s = sorted(done)
        stats = {"min": s[0], "max": s[-1], "avg": round(statistics.fmean(s), 1),
                 "median": round(statistics.median(s), 1),
                 "p95": round(s[min(len(s) - 1, int(round(0.95 * (len(s) - 1))))], 1)}
    trend = None
    if len(done) >= 3:  # last run against the median of the runs before it
        base = statistics.median(done[:-1])
        trend = round((done[-1] - base) / base * 100, 1) if base else None
    terminal = finished + failed
    return {**g, "count": len(runs), "finished": finished, "failed": failed, "running": running,
            "success_rate": round(finished / terminal * 100, 1) if terminal else None,
            "duration": stats, "trend_pct": trend,
            "first_submitted": runs[0]["submitted"], "last_submitted": runs[-1]["submitted"],
            "last_state": runs[-1]["state"]}


def _env_from_conf(conf: dict, name: str) -> str | None:
    for k, v in conf.items():
        if k.endswith("." + name) or k == name:
            return v
    return None


def describe(name: str, app_path: str, conf: dict) -> str:
    """One sentence on what the application does, from its script name, name and conf.

    The engine keeps no description, so this is inferred - the script path and the
    WXD_* variables the submitter put into the conf are the evidence.
    """
    script = app_path.rsplit("/", 1)[-1]
    schema = _env_from_conf(conf, "WXD_SPARK_SCHEMA")
    if script == "merge_medallion.py":
        bronze = _env_from_conf(conf, "WXD_KAFKA_SCHEMA") or "kafka_lh_02_bronze"
        silver = _env_from_conf(conf, "WXD_KAFKA_MERGE_SILVER_SCHEMA") or "kafka_lh_03_silver"
        gold = _env_from_conf(conf, "WXD_KAFKA_MERGE_GOLD_SCHEMA") or "kafka_lh_04_gold"
        return (f"Kafka add-on, incremental: reads only the new rows of {bronze}, de-duplicates them, "
                f"MERGE INTO {silver}, then recomputes and MERGEs {gold}. Bronze is never rewritten.")
    if script == "load_medallion.py":
        return (f"Spark medallion build: reads {schema or 'spark_lh'}_01_raw and rebuilds bronze, silver and "
                "gold as Iceberg tables (createOrReplace) - the Spark twin of the dbt models.")
    if "tmp_watsonx_data_ingestion_spark" in app_path or name.startswith("ingest-"):
        m = re.match(r"(?:spark_)?ingest-(?:spark-)?([a-z0-9_]+?)-\d+", name or script.removesuffix(".py"))
        table = m.group(1) if m else "a raw table"
        return (f"Raw ingestion (cpdctl / native ingestion): loads the CSV for '{table}' from object "
                "storage into its Iceberg raw table.")
    if "confluent" in (name or "").lower():
        return "Early demo job: builds the gold layer from Confluent/Kafka-fed tables."
    if "medallion" in (name or "").lower():
        return "Medallion demo job: builds bronze, silver and gold Iceberg tables."
    return f"Runs {script or 'an application'} (no purpose registered for this name)."


def parse_ingest(text: str) -> tuple[dict | None, str]:
    """The IBM ingestion framework ends its script with ``ingest("<double-encoded JSON>")``.

    Returns (params or None, script text with that blob replaced by a placeholder).
    """
    lines = text.rstrip().splitlines()
    if not lines:
        return None, text
    m = re.fullmatch(r'\s*ingest\((".*")\)\s*', lines[-1], re.S)
    if not m:
        return None, text
    try:
        params = json.loads(m.group(1))
        if isinstance(params, str):
            params = json.loads(params)
    except ValueError:
        return None, text
    if not isinstance(params, dict):
        return None, text
    placeholder = f'ingest("<{len(m.group(1))} characters of job parameters - parsed in the summary, secrets removed>")'
    return params, "\n".join([*lines[:-1], placeholder]) + "\n"


def ingest_summary(p: dict) -> dict:
    src, tgt = p.get("source") or {}, p.get("target") or {}
    eng = p.get("engine") or {}
    ex = eng.get("execute_config") or {}
    schema = src.get("schema")
    fields = schema.get("fields") if isinstance(schema, dict) else schema if isinstance(schema, list) else []
    cols = [{"name": f.get("name"), "type": f.get("type")} for f in fields or [] if isinstance(f, dict)]
    table = ".".join(str(tgt[k]) for k in ("catalog", "schema", "table") if tgt.get(k))
    files = src.get("file_paths") or []
    files = [files] if isinstance(files, str) else [str(f) for f in files]
    return {
        "job": p.get("job"),
        "source": {"files": files, "type": src.get("file_type"),
                   "header": src.get("header"), "delimiter": src.get("field_delimiter")},
        "target": {"table": table, "write_mode": tgt.get("write_mode"), "schema_mode": tgt.get("schema_mode"),
                   "new_table": tgt.get("new_table"), "location": tgt.get("location")},
        "executor": {k: ex.get(k) for k in ("driver_memory", "driver_cores", "executor_memory", "executor_cores",
                                            "num_executors") if k in ex},
        "log_path": eng.get("log_path"),
        "columns": cols,
        "sentence": (f"{(src.get('file_type') or 'file').upper()} {', '.join(files)}"
                     f" -> {table or 'a table'}" + (f" ({tgt['write_mode']})" if tgt.get("write_mode") else "")),
    }


_SIZING = ("spark.driver.memory", "spark.driver.cores", "spark.executor.memory", "spark.executor.cores",
           "spark.executor.instances", "ae.spark.executor.count", "spark.dynamicAllocation.enabled",
           "spark.driver.maxResultSize", "spark.sql.shuffle.partitions", "spark.sql.adaptive.enabled")


def execution(norm: dict, engine: dict) -> dict:
    """How Spark runs this application: where, with what resources, which catalogs and hooks."""
    conf = norm["conf"] or {}
    catalogs: dict[str, dict] = {}
    for k, v in conf.items():
        m = re.fullmatch(r"spark\.sql\.catalog\.([^.]+)(?:\.(.+))?", k)
        if m:
            catalogs.setdefault(m.group(1), {})[m.group(2) or "class"] = v
    env = {re.sub(r"^spark\.kubernetes\.(driver|executor)Env\.", r"\1:", k): v
           for k, v in conf.items() if re.match(r"spark\.kubernetes\.(driver|executor)Env\.", k)}
    c = (engine or {}).get("configuration") or {}
    t = norm
    wait, run = t["queue_s"], t["duration_s"]
    return {
        "deploy_mode": norm.get("deploy_mode"), "spark_version": norm.get("spark_version"),
        "engine_mode": c.get("mode"), "return_code": norm.get("return_code"),
        "timeline": [
            {"step": "Submitted", "ts": t["created_ts"]},
            {"step": "Started", "ts": t["started_ts"], "after_s": wait},
            {"step": "Ended" if t["state"] in TERMINAL else "Running", "ts": t["ended_ts"], "after_s": run},
        ],
        "sizing": {k: conf[k] for k in _SIZING if k in conf},
        "packages": [p for p in (conf.get("spark.jars.packages") or "").split(",") if p],
        "jars": [p for p in (conf.get("spark.jars") or "").split(",") if p],
        "extensions": [p for p in (conf.get("spark.sql.extensions") or "").split(",") if p],
        "listeners": [p for p in (conf.get("spark.extraListeners") or "").split(",") if p],
        "catalogs": catalogs, "env": env, "conf_keys": len(conf),
        "arguments": norm.get("arguments"),
        "state_details": norm.get("state_details"),
    }


def summarize_live(raw: dict) -> dict:
    jobs = raw.get("jobs") or []
    stages = raw.get("stages") or []
    execs = raw.get("executors") or []
    sql = raw.get("sql") or []

    def count(items, key="status"):
        c: dict[str, int] = {}
        for i in items:
            c[i.get(key, "?")] = c.get(i.get(key, "?"), 0) + 1
        return c

    job_keys = ("jobId", "name", "description", "status", "submissionTime", "completionTime", "numTasks",
                "numActiveTasks", "numCompletedTasks", "numFailedTasks", "numKilledTasks", "stageIds")
    stage_keys = ("stageId", "attemptId", "name", "status", "numTasks", "numActiveTasks", "numCompleteTasks",
                  "numFailedTasks", "submissionTime", "completionTime", "inputBytes", "outputBytes",
                  "shuffleReadBytes", "shuffleWriteBytes", "executorRunTime", "failureReason")
    exec_keys = ("id", "hostPort", "isActive", "totalCores", "activeTasks", "failedTasks", "completedTasks",
                 "totalDuration", "totalGCTime", "memoryUsed", "maxMemory", "totalInputBytes",
                 "totalShuffleRead", "totalShuffleWrite", "addTime")
    sql_keys = ("id", "status", "description", "submissionTime", "duration", "runningJobIds",
                "successJobIds", "failedJobIds")

    def pick(items, keys, limit):
        return [{k: i.get(k) for k in keys} for i in items[:limit]]

    jobs_sorted = sorted(jobs, key=lambda j: j.get("jobId", 0), reverse=True)
    stages_sorted = sorted(stages, key=lambda s: (s.get("stageId", 0), s.get("attemptId", 0)), reverse=True)
    sql_sorted = sorted(sql, key=lambda q: q.get("id", 0), reverse=True)
    return {
        "live": True,
        "summary": {
            "jobs": count(jobs), "stages": count(stages), "sql": count(sql),
            "executors_active": sum(1 for e in execs if e.get("isActive")),
            "cores": sum(e.get("totalCores", 0) for e in execs if e.get("isActive")),
            "active_tasks": sum(e.get("activeTasks", 0) for e in execs),
            "failed_tasks": sum(e.get("failedTasks", 0) for e in execs),
            "completed_tasks": sum(e.get("completedTasks", 0) for e in execs),
        },
        "jobs": pick(jobs_sorted, job_keys, 200),
        "stages": pick(stages_sorted, stage_keys, 300),
        "executors": pick(execs, exec_keys, 100),
        "sql": pick(sql_sorted, sql_keys, 60),
    }


def oc_pods(cfg: Config, engine: str) -> dict:
    """Spark pods of one engine via ``oc`` on the private kubeconfig - never logs in."""
    try:
        from lib import oc_env
        kubeconfig = oc_env.use_existing()
    except Exception as exc:  # noqa: BLE001
        return {"available": False, "reason": f"oc_env unavailable: {exc}", "pods": []}
    if not Path(kubeconfig).is_file():
        return {"available": False, "reason": "no .state/kubeconfig (run bin/demo setup)", "pods": []}
    cmd = ["oc", "get", "pods", "-n", cfg.namespace, "-l", f"icpdsupport/sparkEngineId={engine}",
           "-o", "json", "--request-timeout=10s"]
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=20)
    except (OSError, subprocess.TimeoutExpired) as exc:
        return {"available": False, "reason": f"oc failed: {exc}", "pods": []}
    if p.returncode != 0:
        return {"available": False, "reason": (p.stderr or "oc failed").strip()[:300], "pods": []}
    pods = []
    for it in json.loads(p.stdout).get("items", []):
        meta, st, spec = it["metadata"], it.get("status", {}), it.get("spec", {})
        lab = meta.get("labels", {})
        res = (spec.get("containers") or [{}])[0].get("resources", {}).get("requests", {})
        pods.append({
            "name": meta["name"],
            "role": "driver/master" if meta["name"].startswith("spark-master") else
                    "worker" if meta["name"].startswith("spark-worker") else "other",
            "app_id": lab.get("job_id") or lab.get("icpdsupport/jobRunId"),
            "phase": st.get("phase"),
            "node": spec.get("nodeName"),
            "started": st.get("startTime"),
            "restarts": sum(c.get("restartCount", 0) for c in st.get("containerStatuses", [])),
            "cpu": res.get("cpu"), "memory": res.get("memory"),
        })
    return {"available": True, "engine": engine, "pods": pods}


def oc_logs(cfg: Config, pod: str, tail: int) -> str:
    from lib import oc_env
    oc_env.use_existing()
    p = subprocess.run(["oc", "logs", "-n", cfg.namespace, pod, f"--tail={tail}", "--request-timeout=10s"],
                       capture_output=True, text=True, timeout=25)
    text = p.stdout if p.returncode == 0 else (p.stderr or "oc logs failed")
    return redact_text(text)


# --------------------------------------------------------------------------- http


class Handler(BaseHTTPRequestHandler):
    hub: Hub  # set in main()
    server_version = "SparkMonitor/2.0"

    def log_message(self, fmt, *args):  # quiet; errors are returned as JSON
        if os.getenv("SPARK_MONITOR_DEBUG"):
            super().log_message(fmt, *args)

    def _send(self, code: int, body: bytes, ctype: str = "application/json") -> None:
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(body)

    def _json(self, obj, code: int = 200) -> None:
        self._send(code, scrub(json.dumps(obj)).encode())

    def do_GET(self) -> None:  # noqa: N802
        url = urlparse(self.path)
        path, q = url.path, parse_qs(url.query)
        try:
            if path in ("/", "/index.html"):
                return self._send(200, (HERE / "index.html").read_bytes(), "text/html; charset=utf-8")
            if path == "/api/engines":
                return self._json(self.hub.summary())
            up = self.hub.get((q.get("engine") or [None])[0])
            if path == "/api/engine":
                return self._json(up.engine())
            if path == "/api/applications":
                return self._json(up.applications())
            if path == "/api/groups":
                by = (q.get("by") or ["script"])[0]
                return self._json(up.groups("name" if by == "name" else "script"))
            if path == "/api/pods":
                return self._json(up.pods())
            m = re.fullmatch(rf"/api/applications/{APP_ID}", path)
            if m:
                return self._json(up.one(m.group(1)))
            m = re.fullmatch(rf"/api/applications/{APP_ID}/(live|script|logs)", path)
            if m:
                return self._json(getattr(up, m.group(2))(m.group(1)))
            m = re.fullmatch(rf"/api/applications/{APP_ID}/spark/(.+)", path)
            if m:
                det = up.detail(m.group(1))
                data = up.spark_get(m.group(1), det["spark_application_id"], m.group(2),
                                    url.query.split("engine=")[0].strip("&") if re.fullmatch(r"[A-Za-z0-9=&_.,-]*", url.query) else "")
                if data is None:
                    return self._json({"error": "Spark UI not available for this application"}, 404)
                return self._json(redact(data))
            m = re.fullmatch(r"/api/pods/([a-z0-9.-]+)/logs", path)
            if m:
                if not any(p["name"] == m.group(1) for p in up.pods().get("pods", [])):
                    return self._json({"error": "not a Spark pod of this engine"}, 404)
                tail = min(int((q.get("tail") or ["200"])[0]), 2000)
                return self._send(200, scrub(oc_logs(up.cfg, m.group(1), tail)).encode(), "text/plain; charset=utf-8")
            self._json({"error": "not found"}, 404)
        except KeyError as exc:
            self._json({"error": str(exc.args[0])}, 404)
        except PermissionError as exc:
            self._json({"error": str(exc)}, 403)
        except requests.HTTPError as exc:
            code = exc.response.status_code if exc.response is not None else 502
            self._json({"error": f"upstream HTTP {code}", "detail": (exc.response.text[:300] if exc.response is not None else "")}, 502)
        except Exception as exc:  # noqa: BLE001
            self._json({"error": tls.explain(exc) if isinstance(exc, requests.RequestException) else _short(exc)}, 502)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Read-only web monitor for the watsonx.data Spark engines.")
    ap.add_argument("--host", default="127.0.0.1", help="bind address (default 127.0.0.1 - keep it local)")
    ap.add_argument("--port", type=int, default=int(os.getenv("WXD_SPARK_MONITOR_PORT", "8791")))
    ap.add_argument("--no-open", action="store_true", help="do not open a browser")
    ap.add_argument("--check", action="store_true", help="fetch every engine + applications once, print a summary, exit")
    args = ap.parse_args(argv)

    if load_dotenv is not None:
        load_dotenv(ROOT / ".env")
    cfg = Config()
    collect_secrets(cfg)
    Handler.hub = Hub(cfg)

    if args.check:
        for e in Handler.hub.summary()["engines"]:
            tag = " (default)" if e["default"] else ""
            print(f"engine {e['id']}{tag} ({e['display_name']}) status={e.get('status')} "
                  f"history_server={e.get('history_server')} applications={e['total']} {e['counts']}"
                  + (f"  ERROR {e['error']}" if e.get("error") else ""))
        up = Handler.hub.get(None)
        for r in up.applications()["applications"][:5]:
            print(f"  {r['state']:9} {r['name']}  [{r['script_name']}]  {r['duration_s']}s")
        g = up.groups()
        print(f"groups (by script): {g['total']}")
        return 0

    if args.host not in ("127.0.0.1", "localhost", "::1"):
        print("WARNING: bound beyond localhost - the page has no login of its own.", file=sys.stderr)
    srv = ThreadingHTTPServer((args.host, args.port), Handler)
    url = f"http://{args.host}:{args.port}/"
    print(f"Spark monitor on {cfg.host} (engines: {', '.join(cfg.env_engines)}, default {cfg.default_engine})"
          f"\n  -> {url}   (Ctrl-C to stop)", file=sys.stderr)
    if not args.no_open:
        threading.Timer(0.5, lambda: webbrowser.open(url)).start()
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        print("stopped", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
