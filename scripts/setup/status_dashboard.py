#!/usr/bin/env python3
"""status_dashboard.py — `bin/demo status`: what the chain REQUIRES vs what EXISTS.

Read-only and repeatable. Every probe is a file test, an HTTP GET, a process
`info` call, a SELECT or a local token decode — nothing is created, rotated,
emitted or deleted. Sections run in parallel with short per-call timeouts, so a
live run finishes in a few seconds (hard stop: --timeout, default 15s).

Sections (--section NAME[,NAME])
  runtime      container runtime (installed, daemon answering, compose) and the local
               Marquez / Metabase / OpenMetadata containers with their published URLs
  credentials  .env, WXD_API_KEY (WORKING / REJECTED / UNREACHABLE), bearer token expiry
  endpoints    CPD host, Presto route + engine, MinIO, Marquez, Manta, reporting PostgreSQL
  local        input data, seeds, upload/ingest state, dbt project, CA bundle, JSON, .venv, cpdctl
  ikc          governance CSVs + abbreviation file; the glossary on the cluster; catalog,
               project, connection, DSD, MDI, MDE by name
  cluster      Iceberg schemas, tables vs dbt models, raw row counts vs the local CSVs
  state        last recorded result per stage (logs/run-history.jsonl) — not a live check

The GAP SUMMARY lists what is missing or stale in run-all stage order, each with the
command that fixes it. Exit 0 = no required gap, 1 = a required gap (--strict: any gap).

--no-live    local files only: no process, network or cluster call
--json       machine output on stdout (no secrets), no dashboard
--require-runtime   the run-all gate: exit 1 with a clear message unless a container
             runtime is installed, its daemon answers and compose exists

Credentials are never printed: the API key and tokens only travel in request headers.
TLS goes through scripts/lib/tls.py (CA bundle, else the OS store).
"""
from __future__ import annotations

import argparse
import base64
import csv
import hashlib
import json
import os
import re
import shutil
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field
from datetime import datetime
from pathlib import Path
from urllib.parse import quote, urlparse

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "scripts" / "setup"))

from lib import health, kafka_probe, tls  # noqa: E402

tls.init()   # BEFORE anything imports requests / urllib3 (prestodb does, lazily)

import preflight  # noqa: E402  — .env parser, report glyphs/colours, state section, JSON/venv checks

STAGE_ORDER = ["setup", "docker", "upload", "ingest", "dbt", "spark", "kafka", "governance", "catalog", "reporting"]
AUTH_PATH = "/v2/catalogs?limit=1"   # cheapest authenticated GET: 401 without a valid key, ~100ms
PLACEHOLDER = preflight.is_unset
HTTP_TIMEOUT = 5.0

# the governance set, in IMPORT order (CLAUDE.md: classifications precede business terms)
IKC_FILES = [("01_categories.csv", "category", "categories"),
             ("03_classifications.csv", "classification", "classifications"),
             ("02_business_terms.csv", "glossary_term", "business terms"),
             ("04_data_classes.csv", "data_class", "data classes"),
             ("06_rules.csv", "rule", "rules")]
ABBREVIATIONS = "governance/enrichment/abbreviation0.csv"

# compose service -> (label, container port, path probed on the published port)
URL_SERVICES = {
    "marquez-api": ("Marquez API", 5020, "/api/v1/namespaces"),
    "marquez-web": ("Marquez UI", 3000, "/"),
    "metabase": ("Metabase", 3000, "/api/health"),
    "openmetadata-server": ("OpenMetadata", 8585, "/"),
    "om-ingestion": ("OpenMetadata Airflow", 8080, "/api/v2/monitor/health"),
}
DEFAULT_PORT = {"marquez-api": 5020, "marquez-web": 3002, "metabase": 3003,
                "openmetadata-server": 8595, "om-ingestion": 8097}
ONE_SHOT = preflight.ONE_SHOT


# ── model ────────────────────────────────────────────────────────────────────
@dataclass
class Item:
    """One line of the dashboard. status: ok | warn | fail | skip | info | note.
    warn/fail with a `cmd` feed the gap summary; fail = required, warn = optional."""
    status: str
    name: str
    detail: str = ""
    fix: str = ""        # shown under the line (may explain more than the command)
    stage: str = ""      # run-all stage that fixes it (orders the gap summary)
    cmd: str = ""        # the exact command

    def __post_init__(self) -> None:
        if self.cmd and not self.fix:
            self.fix = self.cmd


@dataclass
class Section:
    key: str
    title: str
    items: list[Item] = field(default_factory=list)
    seconds: float = 0.0


def gap(status: str, name: str, detail: str, stage: str, cmd: str, fix: str = "") -> Item:
    return Item(status, name, detail, fix=fix or cmd, stage=stage, cmd=cmd)


def n(x: int) -> str:
    return f"{x:,}"


def norm(name: str) -> str:
    """Compare artifact names the way IKC does: case- and whitespace-insensitive."""
    return " ".join((name or "").split()).casefold()


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def csv_rows(path: Path) -> int:
    """Data rows (header excluded), parsed with csv so quoted newlines count once."""
    with path.open(newline="", encoding="utf-8-sig") as fh:
        reader = csv.reader(fh)
        next(reader, None)
        return sum(1 for _ in reader)


def csv_names(path: Path) -> list[str]:
    """Distinct artifact names a governance CSV declares (continuation rows have none)."""
    out: list[str] = []
    with path.open(newline="", encoding="utf-8-sig") as fh:
        for row in csv.DictReader(fh):
            nm = (row.get("Name") or "").strip()
            if nm and nm not in out:
                out.append(nm)
    return out


def load_json(path: Path) -> "dict | None":
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else None
    except (OSError, ValueError):
        return None


def ago(ts: "float | None") -> str:
    return preflight._ago(ts) if isinstance(ts, (int, float)) else "age unknown"


# ── context shared by the sections ──────────────────────────────────────────
class Ctx:
    def __init__(self, root: Path, env: dict[str, str], *, live: bool = True,
                 password_login: bool = False) -> None:
        self.root, self.env, self.live, self.password_login = root, env, live, password_login
        self._auth: "dict | None" = None
        self._lock = threading.Lock()
        self._verify: "bool | str | None" = None

    # names are .env first, then the shared default (same as the provisioners)
    def name(self, var: str, default: str) -> str:
        return self.env.get(var, "").strip() or default

    @property
    def host(self) -> str:
        return self.env.get("WXD_CPD_HOST", "").strip()

    @property
    def user(self) -> str:
        return self.env.get("WXD_CPD_USERNAME", "").strip() or "cpadmin"

    @property
    def schema(self) -> str:
        return self.env.get("WXD_SCHEMA", "").strip() or "dbt_lh"

    def verify(self, var: str = "WXD_SSL_VERIFY") -> "bool | str":
        if var != "WXD_SSL_VERIFY":
            return tls.verify(var, label="status")
        with self._lock:
            if self._verify is None:
                self._verify = tls.verify(label="status")
            return self._verify

    def zen(self) -> dict[str, str]:
        raw = f"{self.user}:{self.env.get('WXD_API_KEY', '')}".encode()
        return {"Authorization": "ZenApiKey " + base64.b64encode(raw).decode(),
                "Accept": "application/json"}

    def get(self, path: str, *, timeout: float = 8.0, max_body: int = 400_000,
            headers: "dict[str, str] | None" = None) -> health.Probe:
        return health.http_probe(f"https://{self.host}{path}", timeout=timeout,
                                 headers={**self.zen(), **(headers or {})},
                                 verify=self.verify(), max_body=max_body)

    def post(self, path: str, body: dict, *, timeout: float = 8.0,
             max_body: int = 4_000_000) -> health.Probe:
        return health.http_probe(f"https://{self.host}{path}", timeout=timeout, method="POST",
                                 headers={**self.zen(), "Content-Type": "application/json"},
                                 data=json.dumps(body).encode(), verify=self.verify(),
                                 max_body=max_body)

    def auth(self) -> dict:
        """WXD_API_KEY against the CPD host, probed once and shared by every section.
        state: UNSET | WORKING | REJECTED | UNREACHABLE. (Never GET /usermgmt/v1/user/apiKey:
        on CPD 5.3 that MINTS a new key and kills the old one.)"""
        with self._lock:
            if self._auth is not None:
                return self._auth
        if PLACEHOLDER(self.host) or PLACEHOLDER(self.env.get("WXD_API_KEY", "")):
            res = {"state": "UNSET", "status": 0, "ms": 0, "error": ""}
        else:
            p = self.get(AUTH_PATH)
            state = ("WORKING" if p.status == 200 else
                     "REJECTED" if p.status in (401, 403) else "UNREACHABLE")
            res = {"state": state, "status": p.status, "ms": p.ms, "error": p.error}
        with self._lock:
            self._auth = res
        return res

    def need_auth(self, what: str) -> "Item | None":
        """None when the API key works; else the skip item explaining why `what` was not checked."""
        a = self.auth()
        if a["state"] == "WORKING":
            return None
        return Item("skip", what, f"not checked — API key {a['state'].lower()}"
                    if a["state"] != "UNSET" else "not checked — WXD_CPD_HOST / WXD_API_KEY unset")


def need_live(c: Ctx, what: str) -> "Item | None":
    return None if c.live else Item("skip", what, "skipped (--no-live)")


# ── 1. runtime ──────────────────────────────────────────────────────────────
def _compose_state(binary: str) -> tuple[list[str], dict[str, dict]]:
    """(all services incl. profiles, {service: ps row}) via the compose CLI, bounded."""
    base = [binary, "compose", "-f", str(preflight.COMPOSE_FILE)]
    with ThreadPoolExecutor(2) as pool:
        f1 = pool.submit(preflight._run, [*base, "--profile", "*", "config", "--services"], 12)
        f2 = pool.submit(preflight._run, [*base, "ps", "-a", "--format", "json"], 12)
        services = [s for s in f1.result().stdout.split() if s]
        rows: dict[str, dict] = {}
        for ln in f2.result().stdout.splitlines():
            try:
                objs = json.loads(ln)
            except json.JSONDecodeError:
                continue
            for o in objs if isinstance(objs, list) else [objs]:
                rows[o.get("Service", "")] = o
    return services, rows


def _published_port(row: dict, container_port: int, default: int) -> int:
    for pub in row.get("Publishers") or []:
        if pub.get("TargetPort") == container_port and pub.get("PublishedPort"):
            return int(pub["PublishedPort"])
    return default


def sec_runtime(c: Ctx) -> list[Item]:
    if (s := need_live(c, "container runtime")):
        return [s]
    p = health.probe_runtime()
    start = "then: bin/demo docker up"
    if not p.ok:
        return [gap("warn", "container runtime", p.problem, "docker", f"{p.fix}; {start}",
                    fix=f"{p.fix}  {start}"),
                Item("skip", "local services", "not checked — no container runtime "
                     "(Marquez :5020, Metabase :3003, OpenMetadata :8595)")]
    out = [Item("ok", "container runtime", f"{p.label} · daemon answers in {n(p.ms)}ms · "
                f"compose {'✓' if p.compose else 'MISSING'}")]
    if not p.compose:
        out.append(gap("warn", "compose plugin", p.problem, "docker", p.fix))
        return out
    services, rows = _compose_state(p.bin)
    if not services:
        return out + [gap("warn", "compose file", f"could not read {preflight.COMPOSE_FILE.relative_to(ROOT)}",
                          "docker", "git checkout -- docker/docker-compose.yml")]
    if not rows:
        return out + [gap("warn", "local services", f"0 of {len(services)} containers exist "
                          "(Marquez, Metabase, OpenMetadata)", "docker", "bin/demo docker up")]
    probes: dict[str, health.Probe] = {}
    ports: dict[str, int] = {}
    with ThreadPoolExecutor(len(URL_SERVICES)) as pool:
        futs = {}
        for svc, (_label, cport, path) in URL_SERVICES.items():
            row = rows.get(svc) or {}
            ports[svc] = _published_port(row, cport, DEFAULT_PORT[svc])
            if row.get("State") == "running":
                futs[svc] = pool.submit(health.http_probe, f"http://localhost:{ports[svc]}{path}",
                                        timeout=HTTP_TIMEOUT)
        probes = {s: f.result() for s, f in futs.items()}
    for svc, (label, _cport, _path) in URL_SERVICES.items():
        row = rows.get(svc) or {}
        state, hlth = row.get("State", "missing"), row.get("Health", "")
        url = f"http://localhost:{ports[svc]}"
        if state != "running":
            out.append(gap("warn", label, f"{state} · would be {url}", "docker", "bin/demo docker up"))
            continue
        pr = probes[svc]
        shown = f"{url} → " + (f"HTTP {pr.status} · {pr.ms}ms" if pr.status > 0 else "no answer")
        if 200 <= pr.status < 400 and hlth in ("", "healthy"):
            out.append(Item("ok", label, f"running{f' ({hlth})' if hlth else ''} · {shown}"))
        else:
            out.append(gap("warn", label, f"running{f' ({hlth})' if hlth else ''} but {shown}", "docker",
                           "bin/demo docker up" if hlth == "starting" or pr.status <= 0
                           else "bin/demo docker restart",
                           fix="still starting? wait, then re-run status — else bin/demo docker logs"))
    others = [s for s in services if s not in URL_SERVICES]
    good = [s for s in others if (rows.get(s) or {}).get("State") == "running"
            or (s in ONE_SHOT and (rows.get(s) or {}).get("State") == "exited"
                and (rows.get(s) or {}).get("ExitCode", 1) == 0)]
    bad = [s for s in others if s not in good]
    if bad:
        out.append(gap("warn", "supporting services", f"{len(good)}/{len(others)} up · down: "
                       f"{', '.join(bad)}", "docker", "bin/demo docker up"))
    else:
        out.append(Item("ok", "supporting services", f"{len(good)}/{len(others)} up "
                        "(databases, search, one-shot provisioners)"))
    return out


# ── 2. credentials ──────────────────────────────────────────────────────────
def sec_credentials(c: Ctx) -> list[Item]:
    out: list[Item] = []
    env_file = c.root / ".env"
    if not env_file.is_file():
        out.append(gap("fail", ".env", "missing", "setup", "bin/demo setup",
                       fix="bin/demo setup in a terminal (its wizard asks for the OpenShift API, user, "
                           "password) — or cp .env.example .env && chmod 600 .env, set WXD_OPENSHIFT_API, "
                           "WXD_OC_USER, WXD_OC_PASSWORD, then bin/demo setup"))
    else:
        out.append(Item("ok", ".env", f"{len(c.env)} keys"))
    keys = ["WXD_CPD_HOST", "WXD_HOST", "WXD_INSTANCE_ID", "WXD_API_KEY", "WXD_PRESTO_ENGINE_ID"]
    bad = [k for k in keys if PLACEHOLDER(c.env.get(k, ""))]
    if env_file.is_file():
        out.append(Item("ok", "required keys", f"{len(keys)} set (values not shown)") if not bad else
                   gap("fail", "required keys", "empty or placeholder: " + ", ".join(bad), "setup",
                       "bin/demo setup", fix="bin/demo setup derives them from the cluster"))
    # API key
    if PLACEHOLDER(c.env.get("WXD_API_KEY", "")):
        out.append(gap("fail", "WXD_API_KEY", "UNSET", "setup", "bin/demo setup"))
    elif not c.live:
        out.append(Item("skip", "WXD_API_KEY", "set — not verified (--no-live)"))
    else:
        a = c.auth()
        if a["state"] == "WORKING":
            out.append(Item("ok", "WXD_API_KEY", f"WORKING · {c.user} · HTTP 200 · {n(a['ms'])}ms"))
        elif a["state"] == "REJECTED":
            out.append(gap("fail", "WXD_API_KEY", f"REJECTED · HTTP {a['status']} (rotated or expired)",
                           "setup", "bin/demo rotate",
                           fix="bin/demo rotate (new key, pushed to Metabase/OpenMetadata) — "
                               "bin/demo setup only re-derives .env; the old key is dead everywhere"))
        else:
            out.append(gap("fail", "WXD_API_KEY", f"UNREACHABLE · {a['error'][:80] or 'no answer'}",
                           "setup", "check VPN/network and WXD_CPD_HOST in .env",
                           fix="cannot judge the key: check VPN/network, WXD_CPD_HOST in .env, then re-run status"))
    # bearer token
    tok = c.env.get("WXD_SPARK_BEARER_TOKEN", "")
    if PLACEHOLDER(tok):
        out.append(Item("skip", "WXD_SPARK_BEARER_TOKEN", "unset — only the Spark path needs it (bin/demo token)"))
    else:
        left = health.token_seconds_left(tok)
        accepted = ""
        if c.live and left is not None and left > 0 and not PLACEHOLDER(c.host):
            p = health.http_probe(f"https://{c.host}{AUTH_PATH}", timeout=8.0, verify=c.verify(),
                                  headers={"Authorization": f"Bearer {tok}"})
            accepted = " · accepted by CPD" if p.status == 200 else \
                f" · REJECTED by CPD (HTTP {p.status})" if p.status in (401, 403) else ""
        if left is None:
            out.append(Item("info", "WXD_SPARK_BEARER_TOKEN", "set — no exp claim, cannot judge age"))
        elif left <= 0:
            # the token is derived from the API key on demand (submit_job.py): with a working key an expired
            # token is only information, not a setup gap
            if c.live and c.auth()["state"] == "WORKING":
                out.append(Item("info", "WXD_SPARK_BEARER_TOKEN",
                                f"expired {health.fmt_span(left)} ago - re-derived from WXD_API_KEY when needed (bin/demo token)"))
            else:
                out.append(gap("warn", "WXD_SPARK_BEARER_TOKEN", f"EXPIRED {health.fmt_span(left)} ago",
                               "setup", "bin/demo token", fix="bin/demo token (refreshes it from the API key)"))
        elif left < 1800 or "REJECTED" in accepted:
            if c.live and c.auth()["state"] == "WORKING" and "REJECTED" not in accepted:
                out.append(Item("info", "WXD_SPARK_BEARER_TOKEN", f"expires in {health.fmt_span(left)}{accepted} - re-derived from WXD_API_KEY"))
            else:
                out.append(gap("warn", "WXD_SPARK_BEARER_TOKEN", f"expires in {health.fmt_span(left)}{accepted}",
                               "setup", "bin/demo token"))
        else:
            until = datetime.fromtimestamp(time.time() + left).strftime("%H:%M")
            out.append(Item("ok", "WXD_SPARK_BEARER_TOKEN",
                            f"valid · {health.fmt_span(left)} left (until {until}){accepted}"))
    # CPD password
    pw = c.env.get("WXD_CPD_PASSWORD", "")
    if PLACEHOLDER(pw):
        out.append(Item("skip", "WXD_CPD_PASSWORD", "unset — the catalog stage needs it; bin/demo setup reads it from the platform secret"))
    elif c.live and c.password_login:
        url = c.env.get("WXD_CPD_AUTH_URL") or f"https://{c.host}/icp4d-api/v1/authorize"
        p = health.http_probe(url, method="POST", timeout=8.0, verify=c.verify(),
                              headers={"Content-Type": "application/json"},
                              data=json.dumps({"username": c.user, "password": pw}).encode())
        if p.status == 200 and '"token"' in p.body:
            out.append(Item("ok", "CPD password login", f"{c.user} logs in · {n(p.ms)}ms"))
        else:
            out.append(gap("warn", "CPD password login", f"HTTP {p.status or 'no answer'}", "setup",
                           "bin/demo setup", fix="password changed? edit WXD_CPD_PASSWORD in .env"))
    else:
        out.append(Item("info", "WXD_CPD_PASSWORD", "set — login not tried (add --check-password)"))
    return out


# ── 3. endpoints ────────────────────────────────────────────────────────────
def _oc_probe(c: Ctx) -> Item:
    name = "reporting PostgreSQL (oc)"
    if not shutil.which("oc"):
        return Item("skip", name, "skipped — `oc` not installed (optional stage `reporting`)")
    # the private .env login only — never the machine's current context (~/.kube/config)
    kc = preflight.oc_env_kubeconfig()
    if not kc.is_file():
        return Item("skip", name, "skipped — no .env oc login yet (.state/kubeconfig; bin/demo setup makes it)")
    oc = ["oc", f"--kubeconfig={kc}"]
    r = preflight._run([*oc, "whoami", "--show-server"], 5)
    server = (r.stdout.strip().splitlines() or [""])[-1] if r.returncode == 0 else ""
    if not server:
        return Item("skip", name, "skipped — oc has no current context")
    api = c.env.get("WXD_OPENSHIFT_API", "")
    want = (urlparse(api).hostname if api and not PLACEHOLDER(api) else "") or \
        re.sub(r"^[^.]+\.apps\.", "api.", c.host)
    got = urlparse(server).hostname or server
    if got != want:
        return Item("skip", name, f"skipped — oc points at {got}, not the CPD cluster ({want})")
    if preflight._run([*oc, "whoami"], 8).returncode != 0:
        return Item("skip", name, "skipped — the .env oc login expired (bin/demo setup --only-env renews it); "
                    "optional stage `reporting`")
    r = preflight._run([*oc, "-n", "cpd-postgres", "get", "deploy", "reporting-postgres",
                        "-o", "jsonpath={.status.readyReplicas}"], 10)
    if r.returncode == 0 and r.stdout.strip() not in ("", "0"):
        return Item("ok", name, f"namespace cpd-postgres · {r.stdout.strip()} replica ready")
    if r.returncode == 0:
        return Item("warn", name, "deployed but no replica ready", fix="oc -n cpd-postgres get pods")
    return Item("skip", name, "not deployed (optional) — bin/demo run-all --only reporting")


def sec_endpoints(c: Ctx) -> list[Item]:
    if (s := need_live(c, "endpoints")):
        return [s]
    env = c.env

    def cpd() -> Item:
        if PLACEHOLDER(c.host):
            return gap("fail", "CPD host", "WXD_CPD_HOST unset", "setup", "bin/demo setup")
        p = health.http_probe(f"https://{c.host}/", timeout=HTTP_TIMEOUT, verify=c.verify())
        if p.status > 0:
            return Item("ok", "CPD host", f"https://{c.host} → HTTP {p.status} · {n(p.ms)}ms")
        why = ("TLS trust failed — the CA bundle is stale" if p.status == -1 else "unreachable (VPN? cluster down?)")
        return gap("fail", "CPD host", f"{why}: {p.error[:70]}", "setup",
                   "bin/demo setup" if p.status == -1 else "check VPN/network and WXD_CPD_HOST",
                   fix="bin/demo setup re-fetches certs/watsonxdata-ca.pem" if p.status == -1
                   else "check VPN/network and WXD_CPD_HOST in .env")

    def presto() -> list[Item]:
        host, port = env.get("WXD_HOST", ""), env.get("WXD_PORT", "") or "443"
        if PLACEHOLDER(host):
            return [gap("fail", "Presto engine route", "WXD_HOST unset", "setup", "bin/demo setup")]
        p = health.http_probe(f"https://{host}:{port}/v1/info", timeout=HTTP_TIMEOUT, verify=c.verify())
        if 0 < p.status < 500:
            res = [Item("ok", "Presto engine route", f"{host} → HTTP {p.status} · {n(p.ms)}ms")]
        else:
            res = [gap("fail", "Presto engine route", f"{host} → " + (f"HTTP {p.status}" if p.status > 0
                       else p.error[:70] or "no answer") + " (engine paused / restarting / route gone)",
                       "setup", "bin/demo env", fix="engine host/id drift on restart: bin/demo env, "
                       "or check the engine in watsonx.data")]
        if (s := c.need_auth("Presto engine registered")):
            return res + [s]
        eng = env.get("WXD_PRESTO_ENGINE_ID", "")
        q = c.get("/lakehouse/api/v3/presto_engines", headers={"AuthInstanceId": env.get("WXD_INSTANCE_ID", "")})
        seen = q.status == 200 and (not eng or eng in q.body)
        res.append(Item("ok", "Presto engine registered", f"{eng or '?'} listed by watsonx.data") if seen else
                   gap("fail", "Presto engine registered", f"{eng or '?'}: " + (f"HTTP {q.status}" if q.status != 200
                       else "engine id not in the engine list"), "setup", "bin/demo env",
                       fix="engine id drifts on restart: bin/demo env"))
        return res

    def minio() -> Item:
        ep = env.get("WXD_OBJECT_STORE_ENDPOINT", "").rstrip("/")
        if PLACEHOLDER(ep):
            return gap("fail", "MinIO (object storage)", "WXD_OBJECT_STORE_ENDPOINT unset", "upload", "bin/demo setup")
        u = urlparse(ep)
        local = (u.hostname or "") in ("127.0.0.1", "localhost", "::1")
        p = health.http_probe(f"{ep}/minio/health/live", timeout=HTTP_TIMEOUT,
                              verify=c.verify())
        shown = f"{ep} → " + (f"HTTP {p.status} · {n(p.ms)}ms" if p.status > 0 else p.error[:60] or "no answer")
        if u.scheme != "https" and not local:
            return gap("warn", "MinIO (object storage)", f"scheme is http — {shown}", "upload", "bin/demo setup --overwrite",
                       fix="the route is HTTPS-only (http 302-redirects and loops botocore): set "
                           "WXD_OBJECT_STORE_ENDPOINT=https://… in .env, or bin/demo setup --overwrite")
        if p.status == 200:
            return Item("ok", "MinIO (object storage)", shown + ("  (local port-forward)" if local else "")
                        + ("  · TLS verify OFF (WXD_SSL_VERIFY=false)" if c.verify() is False else ""))
        return gap("fail", "MinIO (object storage)", shown, "upload", "bin/demo setup",
                   fix="route down or endpoint stale: bin/demo setup re-derives it")

    def marquez() -> Item:
        url = env.get("OPENLINEAGE_URL", "").rstrip("/")
        if not url:
            return Item("skip", "Marquez", "OPENLINEAGE_URL not set — dbt emits no Marquez lineage")
        where = "local" if preflight.is_local(url) else "remote"
        p = health.http_probe(f"{url}/api/v1/namespaces", timeout=HTTP_TIMEOUT, verify=c.verify())
        shown = f"{url} → " + (f"HTTP {p.status} · {n(p.ms)}ms" if p.status > 0 else "no answer")
        if p.status == 200:
            return Item("ok", f"Marquez ({where})", shown)
        return gap("warn", f"Marquez ({where})", shown + " — dbt would skip emission", "docker",
                   "bin/demo docker up" if where == "local" else "check the Marquez route / VPN",
                   fix="bin/demo docker up" if where == "local" else
                   "check the route / VPN, or point OPENLINEAGE_URL at the local stack")

    def manta() -> Item:
        url = env.get("OPENLINEAGE_MANTA_URL", "").rstrip("/")
        if not url:
            return Item("skip", "Manta lineage", "OPENLINEAGE_MANTA_URL not set — no Manta emission")
        p = health.http_probe(f"{url}/gov_lineage/v2/scanner-service/api/docs/static/index.html",
                              timeout=HTTP_TIMEOUT, verify=c.verify())
        shown = f"{url} → " + (f"HTTP {p.status} · {n(p.ms)}ms" if p.status > 0 else "no answer")
        if p.status != 200:
            return gap("warn", "Manta lineage", shown, "dbt", "unset OPENLINEAGE_MANTA_URL in .env",
                       fix="gov_lineage not installed/ready: fix the service or unset OPENLINEAGE_MANTA_URL")
        # The page above answers without a credential; the emitter sends with the ZenApiKey.
        # The same read-only call it makes first (never /usermgmt/v1/user/apiKey — that mints).
        a = health.http_probe(f"{url}/v2/catalogs?limit=1", timeout=HTTP_TIMEOUT,
                              headers=c.zen(), verify=c.verify())
        if a.status in (401, 403):
            return gap("warn", "Manta lineage", f"{shown} · credential rejected (HTTP {a.status})",
                       "dbt", "bin/demo rotate",
                       fix="WXD_API_KEY no longer authenticates — every event would be rejected")
        return Item("ok", "Manta lineage", shown + " (scanner-service"
                    + (", credential accepted)" if 200 <= a.status < 300 else
                       f", credential not classified: {'HTTP ' + str(a.status) if a.status > 0 else 'no answer'})"))

    order = ["cpd", "presto", "minio", "marquez", "manta", "oc"]
    fns = {"cpd": cpd, "presto": presto, "minio": minio, "marquez": marquez, "manta": manta,
           "oc": lambda: _oc_probe(c)}
    c.verify()   # resolve the trust store once, before the threads race to print its warning
    with ThreadPoolExecutor(len(order)) as pool:
        futs = {k: pool.submit(fns[k]) for k in order}
        out: list[Item] = []
        for k in order:
            r = futs[k].result()
            out.extend(r if isinstance(r, list) else [r])
    return out


# ── 4. local files ──────────────────────────────────────────────────────────
def expected_raw_tables(root: Path) -> list[str]:
    """Raw table names the dbt source declares (bronze_sources.yml) — the one list
    that upload, ingest and the seeds must all agree with."""
    f = root / "01-dbt/models/bronze/bronze_sources.yml"
    try:
        return re.findall(r"^\s*-\s*name:\s*(raw_\w+)", f.read_text(encoding="utf-8"), re.M)
    except OSError:
        return []


# The raw table raw_opcua_component_states is loaded from the seed CSV raw_component_state.csv
# (the file name predates the source-system naming; only the table was renamed).
SEED_FILE = {"raw_opcua_component_states": "raw_component_state"}


def seed_stem(table: str) -> str:
    return SEED_FILE.get(table, table)


def model_names(root: Path) -> dict[str, list[str]]:
    base = root / "01-dbt/models"
    return {layer: sorted(p.stem for p in (base / layer).glob("*.sql")) for layer in ("bronze", "silver", "gold")}


def sec_local(c: Ctx) -> list[Item]:
    root, env = c.root, c.env
    out: list[Item] = []
    tables = expected_raw_tables(root)
    seeds = {t: root / "01-dbt/seeds" / f"{seed_stem(t)}.csv" for t in tables}
    have_seeds = [t for t, p in seeds.items() if p.is_file()]
    # input data
    csvs = list((root / "data/input/csv").glob("*.csv"))
    xl = list((root / "data/input/excel").glob("*.xls*"))
    if csvs or xl:
        out.append(Item("ok", "input data", f"{len(csvs)} CSV · {len(xl)} Excel in data/input/"))
    elif len(have_seeds) == len(tables) and tables:
        out.append(Item("info", "input data", "none in data/input/ — seeds are already in place"))
    else:
        out.append(gap("fail", "input data", "no CSV/Excel in data/input/", "setup",
                       "bin/demo run-all --only setup", fix="drop CSVs into data/input/csv/ (Excel into "
                       "data/input/excel/), then bin/demo run-all --only setup"))
    # seeds
    if not tables:
        out.append(gap("fail", "dbt raw source", "no raw_* tables in bronze_sources.yml", "dbt",
                       "git checkout -- 01-dbt/models/bronze/bronze_sources.yml"))
    elif len(have_seeds) == len(tables):
        size = sum(seeds[t].stat().st_size for t in tables)
        out.append(Item("ok", "seeds (raw_*.csv)", f"{len(tables)}/{len(tables)} in 01-dbt/seeds · {size / 1e6:.1f} MB"))
    else:
        miss = [t for t in tables if t not in have_seeds]
        out.append(gap("fail", "seeds (raw_*.csv)", f"{len(have_seeds)}/{len(tables)} — missing: "
                       + ", ".join(miss), "setup", "bin/demo run-all --only setup",
                       fix="setup converts data/input/* into 01-dbt/seeds/raw_*.csv"))
    # upload manifest vs local
    up = load_json(root / ".state/upload.json")
    reset = load_json(root / ".state/reset.json")
    if up is None:
        out.append(gap("warn", "upload manifest", "no .state/upload.json — nothing recorded as uploaded",
                       "upload", "bin/demo run-all --only upload"))
    else:
        files, prefix = up.get("files") or {}, up.get("prefix", "")
        stale, absent = [], []
        for t in have_seeds:
            rec = files.get(f"{prefix}/raw/{seed_stem(t)}.csv")
            if not rec:
                absent.append(t)
            elif rec.get("size") != seeds[t].stat().st_size or rec.get("sha256") != sha256(seeds[t]):
                stale.append(t)
        ep_host = urlparse(env.get("WXD_OBJECT_STORE_ENDPOINT", "")).hostname or ""
        problems = []
        if absent:
            problems.append("not uploaded: " + ", ".join(absent))
        if stale:
            problems.append("changed since upload: " + ", ".join(stale))
        if up.get("endpoint_host") and ep_host and up["endpoint_host"] != ep_host:
            problems.append("recorded for another endpoint than .env")
        if reset and isinstance(reset.get("ts"), (int, float)) and reset["ts"] > (up.get("ts") or 0) \
                and "upload" not in (reset.get("kept") or []):
            problems.append("older than the last reset")
        if problems:
            out.append(gap("warn", "upload manifest", "; ".join(problems), "upload",
                           "bin/demo run-all --only upload",
                           fix="bin/demo run-all --only upload  (bin/demo upload --check shows the diff vs MinIO)"))
        else:
            out.append(Item("ok", "upload manifest", f"{len(have_seeds)}/{len(tables)} files match local "
                            f"· {up.get('last_result', '?')} {ago(up.get('ts'))}"))
    # ingest state
    ing = load_json(root / ".state/ingest.json")
    if ing is None:
        out.append(gap("warn", "ingest state", "no .state/ingest.json — nothing recorded as loaded",
                       "ingest", "bin/demo run-all --only ingest"))
    else:
        recs = ing.get("tables") or {}
        miss = [t for t in tables if t not in recs]
        stale = [t for t in tables if t in recs and t in have_seeds
                 and recs[t].get("csv_sha256") != sha256(seeds[t])]
        if miss or stale:
            out.append(gap("warn", "ingest state", "; ".join(
                ([f"not loaded: {', '.join(miss)}"] if miss else [])
                + ([f"CSV changed since load: {', '.join(stale)}"] if stale else [])),
                "ingest", "bin/demo run-all --only ingest"))
        else:
            rows = sum(int(recs[t].get("rows") or 0) for t in tables)
            out.append(Item("ok", "ingest state", f"{len(tables)}/{len(tables)} tables recorded · {n(rows)} rows "
                            f"· {ing.get('last_result', '?')} {ago(ing.get('ts'))}"))
    # dbt project
    need = ["01-dbt/dbt_project.yml", "01-dbt/profiles/profiles.yml", "01-dbt/macros/generate_schema_name.sql",
            "01-dbt/models/bronze/bronze_sources.yml", "scripts/setup/dbt_env.sh"]
    miss = [f for f in need if not (root / f).exists()]
    models = model_names(root)
    if miss or not all(models.values()):
        out.append(gap("fail", "dbt project", ("missing: " + ", ".join(miss)) if miss else
                       "a layer has no models: " + ", ".join(k for k, v in models.items() if not v),
                       "dbt", "git checkout -- 01-dbt"))
    else:
        out.append(Item("ok", "dbt project", f"profiles · macros · models: " + " · ".join(
            f"{len(v)} {k}" for k, v in models.items())))
    # CA bundle
    ca = tls.ca_file() or ""
    ca_path = Path(ca) if ca else root / "certs/watsonxdata-ca.pem"
    if ca_path.is_file():
        ncerts = ca_path.read_text(errors="replace").count("BEGIN CERTIFICATE")
        valid, detail = preflight._cert_expiry(ca_path)
        out.append(Item("ok", "CA bundle", f"{ca_path.name} · {ncerts} cert(s) · {detail}") if valid else
                   gap("warn", "CA bundle", f"{ca_path.name}: {detail}", "setup", "bin/demo setup",
                       fix="bin/demo setup re-fetches the cluster CA"))
    else:
        out.append(gap("warn", "CA bundle", "certs/watsonxdata-ca.pem missing (TLS falls back to the OS store)",
                       "setup", "bin/demo setup"))
    # watsonx_data/*.json
    d = preflight.read_presto_json(root / "watsonx_data/instance_details.json")
    if d is None:
        out.append(gap("warn", "connection JSON", "watsonx_data/instance_details.json missing or invalid",
                       "setup", "bin/demo setup", fix="bin/demo setup builds it from the cluster (oc), "
                       "or export it from the watsonx.data UI"))
    else:
        diffs = [f"{jk} != {ek}" for jk, ek in (("instance_id", "WXD_INSTANCE_ID"), ("engine_host", "WXD_HOST"))
                 if d.get(jk) and env.get(ek) and d[jk] != env[ek]]
        out.append(gap("warn", "connection JSON", "disagrees with .env: " + ", ".join(diffs), "setup",
                       "bin/demo setup --overwrite", fix="bin/demo setup --overwrite applies the live values") if diffs
                   else Item("ok", "connection JSON", "instance_details.json matches .env"
                             + (" · spark json present" if (root / "watsonx_data/spark_details.json").is_file()
                                else " · spark json absent (optional)")))
    # venv + packages + cpdctl
    py = root / ".venv/bin/python3"
    if not py.is_file():
        out.append(gap("fail", ".venv", "missing", "setup", "bin/demo setup"))
    else:
        probs = preflight._venv_packages() if root == ROOT else []
        out.append(Item("ok", ".venv", "requirements satisfied") if not probs else
                   gap("fail", ".venv", "; ".join(f"{a}: {b}" for a, b in probs[:3]), "setup", "bin/demo setup"))
    cpd = shutil.which("cpdctl") or (str(root / "bin/cpdctl") if (root / "bin/cpdctl").exists() else "")
    out.append(Item("ok", "cpdctl", cpd) if cpd else
               gap("warn", "cpdctl", "not on PATH and not in bin/", "setup", "bin/demo setup",
                   fix="bin/demo setup downloads it (needed by the ingest stage)"))
    return out


# ── 5. IKC ──────────────────────────────────────────────────────────────────
def _published_names(c: Ctx, artifact_type: str) -> "set[str] | None":
    """Names of PUBLISHED artifacts: the DB-backed list API unioned with the search index
    (either alone can be empty — the index lags, and GET /v3/categories is 403)."""
    names: set[str] = set()
    got = False
    direct = {"glossary_term": "glossary_terms", "data_class": "data_classes",
              "classification": "classifications"}.get(artifact_type)
    if direct:
        offset = 0
        for _ in range(12):
            p = c.get(f"/v3/{direct}?limit=200&offset={offset}", timeout=10, max_body=8_000_000)
            if p.status != 200:
                break
            got = True
            try:
                items = json.loads(p.body).get("resources") or []
            except ValueError:
                break
            if not items:
                break
            for i in items:
                m = i.get("metadata") or {}
                if str(m.get("state", "PUBLISHED")).upper() == "PUBLISHED" and m.get("name"):
                    names.add(norm(m["name"]))
            offset += len(items)
            total = json.loads(p.body).get("count")      # the list's total size
            if isinstance(total, int) and offset >= total:
                break
    s = c.post("/v3/search", {"query": {"bool": {"must": [{"match": {"metadata.artifact_type": artifact_type}}]}},
                              "size": 1000}, timeout=10)
    if s.status == 200:
        got = True
        try:
            for r in json.loads(s.body).get("rows") or []:
                nm = (r.get("metadata") or {}).get("name") or (r.get("entity") or {}).get("name") or ""
                if nm:
                    names.add(norm(nm))
        except ValueError:
            pass
    return names if got else None


def _cpd_objects(c: Ctx) -> list[Item]:
    """Catalog / project / connection / DSD / MDI / MDE, looked up by their WXD_CPD_* names."""
    names = {
        "catalog": c.name("WXD_CPD_CATALOG", "ibmas-dlh-medallion-catalog"),
        "project": c.name("WXD_CPD_PROJECT", "ibmas-dlh-medallion-project"),
        "connection": c.name("WXD_CPD_CONNECTION", "ibmas-watsonx-data-presto-con"),
        "dsd": c.name("WXD_CPD_DSD", "ibmas-watsonx-data-presto-dsd"),
        "mdi": c.name("WXD_CPD_MDI", "ibmas-dlh-medallion-mdi"),
        "mde": c.name("WXD_CPD_MDE", "ibmas-dlh-medallion-mde"),
    }
    # Spark and Kafka get their own import and enrichment (provision_cpd_catalog.py
    # build_use_cases): <name>-dbt / -spark / -kafka unless WXD_CPD_MDI_<PATH> says otherwise.
    paths = [
        (k, c.name(f"WXD_CPD_MDI_{k.upper()}", f"{names['mdi']}-{k}"),
         c.name(f"WXD_CPD_MDE_{k.upper()}", f"{names['mde']}-{k}")) for k in ("dbt", "spark", "kafka")]

    def js(p: health.Probe) -> dict:
        try:
            return json.loads(p.body) if p.status == 200 else {}
        except ValueError:
            return {}

    def item(label: str, nm: str, found: "str | None", extra: str = "") -> Item:
        if found:
            return Item("ok", label, f"{nm} · {found[:8]}{extra}")
        return gap("fail", label, f"{nm} — not found", "catalog", "bin/demo run-all --only catalog",
                   fix="bin/demo run-all --only catalog  (adopts by name, so a re-run only fills the gaps)")

    with ThreadPoolExecutor(3) as pool:
        f_cat = pool.submit(c.get, "/v2/catalogs?limit=100")
        f_prj = pool.submit(c.get, f"/v2/projects?limit=100&name={quote(names['project'])}")
        cats = js(f_cat.result()).get("catalogs") or []
        platform = next((x["metadata"]["guid"] for x in cats
                         if (x.get("entity") or {}).get("name") == "Platform assets catalog"), "")
        f_conn = pool.submit(c.get, f"/v2/connections?catalog_id={platform}&limit=200") if platform else None
        f_dsd = pool.submit(c.post, f"/v2/asset_types/ibm_data_source/search?catalog_id={platform}",
                            {"query": f'asset.name:"{names["dsd"]}"'}) if platform else None
        proj = next((p["metadata"]["guid"] for p in js(f_prj.result()).get("resources") or []
                     if (p.get("entity") or {}).get("name") == names["project"]), None)
        f_mdi = {k: pool.submit(c.post, f"/v2/asset_types/metadata_import/search?project_id={proj}",
                                {"query": f'asset.name:"{mdi_n}"'}) for k, mdi_n, _ in paths} if proj else None
        f_mde = pool.submit(c.get, f"/metadata_enrichment/v3/metadata_enrichment_assets?project_id={proj}") if proj else None
        cat = next((x["metadata"]["guid"] for x in cats if (x.get("entity") or {}).get("name") == names["catalog"]), None)
        conn = dsd = None
        mdi: dict[str, "str | None"] = {}
        mde: dict[str, "str | None"] = {}
        if f_conn:
            conn = next((r["metadata"]["asset_id"] for r in js(f_conn.result()).get("resources") or []
                         if (r.get("entity") or {}).get("name") == names["connection"]), None)
            dsd = next((r["metadata"]["asset_id"] for r in js(f_dsd.result()).get("results") or []
                        if (r.get("metadata") or {}).get("name") == names["dsd"]), None)
        if f_mdi:
            mdes = js(f_mde.result()).get("metadata_enrichment_assets") or []
            for k, mdi_n, mde_n in paths:
                mdi[k] = next((r["metadata"]["asset_id"] for r in js(f_mdi[k].result()).get("results") or []
                               if (r.get("metadata") or {}).get("name") == mdi_n), None)
                for a in mdes:
                    if a.get("name") == mde_n or (a.get("entity") or {}).get("name") == mde_n:
                        mde[k] = a.get("asset_id") or a.get("id") or (a.get("metadata") or {}).get("asset_id")
    out = [item("catalog", names["catalog"], cat, " (governed destination)"),
           item("project", names["project"], proj),
           item("connection (platform)", names["connection"], conn) if platform else
           Item("skip", "connection (platform)", "Platform assets catalog not readable"),
           item("data source definition", names["dsd"], dsd) if platform else
           Item("skip", "data source definition", "Platform assets catalog not readable")]
    if proj:
        # dbt is required; Spark and Kafka are optional build paths, so a missing one is
        # information, not a gap (`bin/demo catalog --use-case <path> --run` creates it).
        for k, mdi_n, mde_n in paths:
            for lbl, nm, found in ((f"metadata import (MDI) [{k}]", mdi_n, mdi.get(k)),
                                   (f"metadata enrichment (MDE) [{k}]", mde_n, mde.get(k))):
                if k == "dbt" or found:
                    out.append(item(lbl, nm, found))
                else:
                    out.append(Item("skip", lbl, f"{nm} — not created (optional {k} path)"))
    else:
        out += [Item("skip", "metadata import (MDI)", "not checked — project missing"),
                Item("skip", "metadata enrichment (MDE)", "not checked — project missing")]
    return out


def sec_ikc(c: Ctx) -> list[Item]:
    out: list[Item] = []
    gdir = c.root / "governance/ikc"
    wanted: dict[str, list[str]] = {}
    for fname, atype, label in IKC_FILES:
        f = gdir / fname
        if not f.is_file():
            out.append(gap("fail", f"file {fname}", "missing", "governance", f"git checkout -- governance/ikc/{fname}"))
            continue
        wanted[atype] = csv_names(f)
        out.append(Item("ok", f"file {fname}", f"{len(wanted[atype])} {label}"))
    ab = c.root / ABBREVIATIONS
    if ab.is_file():
        out.append(Item("ok", "abbreviation file", f"{ABBREVIATIONS} · {n(len(ab.read_text(encoding='utf-8').splitlines()))} entries"))
    else:
        out.append(gap("warn", "abbreviation file", f"{ABBREVIATIONS} missing (name generation has no dictionary)",
                       "catalog", f"git checkout -- {ABBREVIATIONS}"))
    if (s := need_live(c, "glossary on the cluster")) or (s := c.need_auth("glossary on the cluster")):
        return out + [s]
    labels = {a: lbl for _f, a, lbl in IKC_FILES}
    with ThreadPoolExecutor(5) as pool:
        futs = {a: pool.submit(_published_names, c, a) for a in wanted}
        f_cpd = pool.submit(_cpd_objects, c)
        for atype, names in wanted.items():
            have = futs[atype].result()
            if have is None:
                out.append(Item("skip", f"cluster {labels[atype]}", "list endpoint not readable — cannot confirm"))
                continue
            miss = [x for x in names if norm(x) not in have]
            done = len(names) - len(miss)
            if not miss:
                out.append(Item("ok", f"cluster {labels[atype]}", f"{done}/{len(names)} published "
                                f"(instance-wide: {n(len(have))})"))
            else:
                out.append(gap("fail", f"cluster {labels[atype]}", f"{done}/{len(names)} published — missing: "
                               + ", ".join(miss[:3]) + (f" (+{len(miss) - 3})" if len(miss) > 3 else ""),
                               "governance", "bin/demo run-all --only governance",
                               fix="bin/demo run-all --only governance  (import order 01 → 03 → 02 → 04 → 06, then publish)"))
        out.extend(f_cpd.result())
    return out


# ── 6. cluster data ─────────────────────────────────────────────────────────
def _presto_query(c: Ctx, sql: str, catalog: str, tries: int = 2) -> list:
    """One read-only statement. Retries once: this cluster's authenticator flaps with a
    random 500 while the engine is RUNNING (retry, don't debug)."""
    import prestodb  # noqa: PLC0415 — only importable inside .venv
    env = c.env
    user = env.get("WXD_USER") or "ibmlhapikey_cpadmin"
    last: "Exception | None" = None
    for i in range(tries):
        try:
            conn = prestodb.dbapi.connect(
                host=env["WXD_HOST"], port=int(env.get("WXD_PORT") or 443), user=user, catalog=catalog,
                http_scheme="https", http_headers={"LhInstanceId": env.get("WXD_INSTANCE_ID", "")},
                auth=prestodb.auth.BasicAuthentication(user, env["WXD_API_KEY"]), request_timeout=8)
            conn._http_session.verify = c.verify()
            cur = conn.cursor()
            cur.execute(sql)
            return cur.fetchall()
        except Exception as exc:  # noqa: BLE001 — classified by the caller
            last = exc
            if i + 1 < tries and "does not exist" not in str(exc).lower():
                time.sleep(0.6)
    raise last  # type: ignore[misc]


def sec_cluster(c: Ctx) -> list[Item]:
    if (s := need_live(c, "Iceberg data")) or (s := c.need_auth("Iceberg data")):
        return [s]
    try:
        import prestodb  # noqa: F401, PLC0415
    except ImportError:
        return [Item("skip", "Iceberg data", "prestodb not importable — run through bin/demo (uses .venv)")]
    if PLACEHOLDER(c.env.get("WXD_HOST", "")):
        return [gap("fail", "Presto", "WXD_HOST unset", "setup", "bin/demo setup")]
    cat = c.env.get("WXD_CATALOG") or "iceberg_data"
    pre = c.schema
    layers = {"raw": c.env.get("WXD_RAW_SCHEMA") or c.env.get("WXD_INGEST_SCHEMA") or f"{pre}_01_raw",
              "bronze": f"{pre}_02_bronze", "silver": f"{pre}_03_silver", "gold": f"{pre}_04_gold"}
    stage_of = {"raw": "ingest", "bronze": "dbt", "silver": "dbt", "gold": "dbt"}
    try:
        t0 = time.monotonic()
        schemas = {r[0] for r in _presto_query(c, f"SHOW SCHEMAS FROM {cat}", cat)}
    except Exception as exc:  # noqa: BLE001
        msg = str(exc).replace("\n", " ")[:110]
        return [gap("fail", "Presto query", f"SHOW SCHEMAS failed: {msg}", "setup", "bin/demo env",
                    fix="engine paused/restarting, key rejected or engine id drifted: bin/demo preflight --only cpd, "
                        "then bin/demo env")]
    out = [Item("ok", "Presto query", f"{cat}: {len(schemas)} schemas visible · {n(int((time.monotonic() - t0) * 1000))}ms")]
    expected = {"raw": expected_raw_tables(c.root), **model_names(c.root)}

    def tables(layer: str) -> "list[str] | None":
        if layers[layer] not in schemas:
            return None
        return [r[0] for r in _presto_query(c, f"SHOW TABLES FROM {cat}.{layers[layer]}", cat)]

    def count(table: str) -> int:
        return int(_presto_query(c, f"SELECT count(*) FROM {cat}.{layers['raw']}.{table}", cat)[0][0])

    raw_tables = [t for t in expected["raw"]]
    local_rows: dict[str, "int | None"] = {}
    with ThreadPoolExecutor(8) as pool:
        f_tabs = {la: pool.submit(tables, la) for la in layers}
        f_cnt = {t: pool.submit(count, t) for t in raw_tables} if layers["raw"] in schemas else {}
        f_loc = {t: pool.submit(csv_rows, c.root / "01-dbt/seeds" / f"{seed_stem(t)}.csv") for t in raw_tables
                 if (c.root / "01-dbt/seeds" / f"{seed_stem(t)}.csv").is_file()}
        for la, schema in layers.items():
            try:
                have = f_tabs[la].result()
            except Exception as exc:  # noqa: BLE001
                out.append(Item("warn", schema, f"could not list tables: {str(exc)[:80]}"))
                continue
            if have is None:
                out.append(gap("fail", schema, "schema does not exist", stage_of[la],
                               f"bin/demo run-all --only {stage_of[la]}"))
                continue
            miss = [t for t in expected[la] if t not in have]
            extra = [t for t in have if t not in expected[la]]
            tail = f" · +{len(extra)} not in the repo" if extra else ""
            if not expected[la]:
                out.append(Item("info", schema, f"{len(have)} table(s)"))
            elif miss:
                out.append(gap("fail", schema, f"{len(expected[la]) - len(miss)}/{len(expected[la])} tables — missing: "
                               + ", ".join(miss), stage_of[la], f"bin/demo run-all --only {stage_of[la]}"))
            else:
                out.append(Item("ok", schema, f"{len(expected[la])}/{len(expected[la])} tables{tail}"))
        for t, fut in f_loc.items():
            try:
                local_rows[t] = fut.result()
            except (OSError, ValueError):
                local_rows[t] = None
        for t, fut in f_cnt.items():
            if t not in (f_tabs["raw"].result() or []):
                continue                       # already reported as missing above
            try:
                rows = fut.result()
            except Exception as exc:  # noqa: BLE001
                out.append(Item("warn", f"rows {t}", f"count failed: {str(exc)[:80]}"))
                continue
            loc = local_rows.get(t)
            if loc is None:
                out.append(Item("info", f"rows {t}", f"{n(rows)} (no local CSV to compare)"))
            elif rows == loc:
                out.append(Item("ok", f"rows {t}", f"{n(rows)} · local CSV {n(loc)} ✓"))
            else:
                out.append(gap("fail", f"rows {t}", f"{n(rows)} in Iceberg ≠ {n(loc)} in the local CSV", "ingest",
                               "bin/demo run-all --only ingest",
                               fix="bin/demo run-all --only ingest --ingest-args --force  (reload from the local CSV)"))
    return out


# ── 7. last recorded runs ───────────────────────────────────────────────────
class CaptureReport(preflight.Report):
    """preflight's Report, but collecting lines instead of printing them — so the
    `state` section is the very same code `preflight --only state` runs."""

    def __init__(self) -> None:
        super().__init__()
        self.items: list[Item] = []

    def section(self, title: str) -> None:  # noqa: D102
        pass

    def line(self, kind: str, name: str, detail: str = "") -> None:  # noqa: D102
        self.items.append(Item(kind, name, detail))

    def note(self, text: str) -> None:  # noqa: D102
        self.items.append(Item("note", text))


def sec_state(c: Ctx) -> list[Item]:
    r = CaptureReport()
    preflight.check_state(r)
    out: list[Item] = []
    for it in r.items:
        if it.status == "fail" and it.name in STAGE_ORDER:
            it = gap("warn", it.name, it.detail, it.name, f"bin/demo run-all --only {it.name}",
                     fix=f"last run failed — bin/demo run-all --resume (or --only {it.name})")
        elif it.status == "warn" and it.name == "lineage → spark-relay":
            it = gap("warn", it.name, it.detail, "spark", "bin/demo spark relay",
                     fix="bin/demo spark relay  (copies the last Spark run's captured events to Manta; "
                         "after bin/demo catalog --dsd-only if the DSD is missing)")
        elif it.status == "warn" and it.name.startswith("lineage → "):
            # .state/lineage.json: the last emission did not arrive (dbt itself exited 0)
            it = gap("warn", it.name, it.detail, "dbt", "bin/demo dbt run",
                     fix="fix the cause named above (a rejected key: bin/demo rotate), then "
                         "bin/demo dbt run — or re-emit only: scripts/lineage/emit_openlineage.py")
        elif it.status == "fail" and not it.fix:
            # "last command" — the gap summary would otherwise print an empty "→"
            it.fix = "read logs/latest.log, fix the cause, then re-run that command"
        out.append(it)
    return out


# ── 8b. Spark path (optional) ───────────────────────────────────────────────
def sec_spark(c: Ctx) -> list[Item]:
    """The Spark use case (run-all spark): spark_lh_* schemas present and non-empty, the last
    application (.state/spark-last.json) and the lineage relay outcome. Silent while the path was
    never used (no schema, no record); a gap only when something was started and is not right."""
    out: list[Item] = []
    last: dict = {}
    try:
        last = json.loads((c.root / ".state/spark-last.json").read_text())
    except (OSError, ValueError):
        pass
    if last:
        st = str(last.get("final_state") or "").upper()
        app = last.get("application_id") or "-"
        age = f"{health.fmt_span(int(time.time()) - int(last['ts']))} ago" if isinstance(last.get("ts"), (int, float)) else "?"
        label = f"{last.get('mode') or 'medallion'} · {app} · {age}"
        if st == "FINISHED":
            out.append(Item("ok", "last Spark application", f"FINISHED · {label}"))
        elif st:
            out.append(gap("warn", "last Spark application", f"{st} · {label}", "spark", "bin/demo run-all spark --only spark",
                           fix="read the application log (bin/demo spark status <id>), fix, then bin/demo run-all spark --only spark"))
        elif app != "-":
            out.append(Item("info", "last Spark application", f"no final state recorded (running, or polling stopped) · {label}"))
        else:
            out.append(Item("info", "last Spark application", f"dry run or no id came back · {label}"))
    rel = preflight.lineage_state().get("spark-relay")
    if rel:
        o = rel.get("outcome", "?")
        txt = f"{o} · {rel.get('events_ok', 0) or 0} event(s)" + (f" · {rel['reason']}"[:120] if rel.get("reason") and o != "ok" else "")
        if o == "ok":
            out.append(Item("ok", "Spark lineage relay", txt))
        elif o == "skipped":
            out.append(Item("info", "Spark lineage relay", txt))
        else:
            out.append(gap("warn", "Spark lineage relay", txt, "spark", "bin/demo spark relay"))
    if (s := need_live(c, "Spark schemas")) or (s := c.need_auth("Spark schemas")):
        return out + [s]
    try:
        import prestodb  # noqa: F401, PLC0415
    except ImportError:
        return out + [Item("skip", "Spark schemas", "prestodb not importable - run through bin/demo (uses .venv)")]
    if PLACEHOLDER(c.env.get("WXD_HOST", "")):
        return out
    cat = c.env.get("WXD_CATALOG") or "iceberg_data"
    pre = c.env.get("WXD_SPARK_SCHEMA", "").strip() or "spark_lh"
    layers = [f"{pre}_01_raw", f"{pre}_02_bronze", f"{pre}_03_silver", f"{pre}_04_gold"]
    try:
        schemas = {r[0] for r in _presto_query(c, f"SHOW SCHEMAS FROM {cat}", cat)}
    except Exception as exc:  # noqa: BLE001
        return out + [Item("warn", "Spark schemas", f"SHOW SCHEMAS failed: {str(exc).replace(chr(10), ' ')[:90]}")]
    if not any(s in schemas for s in layers):
        out.append(Item("skip", "Spark schemas", f"{pre}_* not on the lakehouse - the Spark path was never run "
                        "(bin/demo run-all spark)"))
        return out
    for sch in layers:
        if sch not in schemas:
            out.append(gap("warn", sch, "schema does not exist", "spark", "bin/demo run-all spark"))
            continue
        try:
            tabs = [r[0] for r in _presto_query(c, f"SHOW TABLES FROM {cat}.{sch}", cat)]
            empty = []
            if sch.endswith(("_03_silver", "_04_gold", "_01_raw")):
                for t in tabs:
                    try:
                        if int(_presto_query(c, f"SELECT count(*) FROM {cat}.{sch}.{t}", cat)[0][0]) == 0:
                            empty.append(t)
                    except Exception as exc:  # noqa: BLE001
                        if "view" not in str(exc).lower():
                            empty.append(f"{t}?")
        except Exception as exc:  # noqa: BLE001
            out.append(Item("warn", sch, f"could not read: {str(exc)[:80]}"))
            continue
        if not tabs:
            out.append(gap("warn", sch, "no tables", "spark", "bin/demo run-all spark"))
        elif empty:
            out.append(gap("warn", sch, f"{len(tabs)} table(s), EMPTY: {', '.join(empty)}", "spark", "bin/demo run-all spark"))
        else:
            out.append(Item("ok", sch, f"{len(tabs)} table(s)" + ("" if sch.endswith("_02_bronze") else ", all non-empty")))
    return out


# ── 8. Kafka add-on (optional) ──────────────────────────────────────────────
def sec_kafka(c: Ctx) -> list[Item]:
    """Never a required gap, and silent when the add-on is not in use: a stack that is simply
    not running is a normal state. Only a connector that is up but not RUNNING is a (optional) gap."""
    s = kafka_probe.summarize(c.env, live=c.live, verify=c.verify() if c.live and kafka_probe.configured(c.env) else True)
    out: list[Item] = []
    for kind, name, detail in kafka_probe.describe(s):
        if kind == "warn":
            out.append(gap("warn", name, detail, "", "bin/demo kafka status",
                           fix="bin/demo kafka status ; logs: compose -f 03-kafka/kafka-compose.yml logs kafka-connect"))
        else:
            out.append(Item(kind, name, detail))
    return out


SECTIONS = {
    "runtime": ("1. Runtime — container runtime and local services", sec_runtime),
    "credentials": ("2. Credentials — .env, API key, bearer token", sec_credentials),
    "endpoints": ("3. Endpoints — reachability and latency", sec_endpoints),
    "local": ("4. Local files — data, seeds, upload/ingest state, dbt, certs, venv", sec_local),
    "ikc": ("5. IKC — governance files, glossary on the cluster, CPD catalog chain", sec_ikc),
    "cluster": ("6. Cluster data — Iceberg schemas, tables, raw row counts", sec_cluster),
    "state": ("7. Last runs — recorded results per stage (not a live check)", sec_state),
    "spark": ("8a. Spark path - spark_lh_* schemas, last application, lineage relay (bin/demo run-all spark)", sec_spark),
    "kafka": ("8. Kafka add-on — optional, not part of run-all (bin/demo help kafka)", sec_kafka),
}


# ── run, summarise, render ──────────────────────────────────────────────────
def run_sections(ctx: Ctx, keys: list[str], timeout: float, on_done=None) -> list[Section]:
    """Every section in its own daemon thread; results are collected in display order.
    A section still running at the deadline is reported, not waited for."""
    results: dict[str, Section] = {}

    def work(k: str) -> None:
        t0 = time.monotonic()
        try:
            items = SECTIONS[k][1](ctx)
        except Exception as exc:  # noqa: BLE001 — a probe bug must not take the dashboard down
            items = [Item("warn", k, f"check crashed: {type(exc).__name__}: {str(exc)[:100]}")]
        results[k] = Section(k, SECTIONS[k][0], items, round(time.monotonic() - t0, 1))

    threads = {k: threading.Thread(target=work, args=(k,), daemon=True) for k in keys}
    deadline = time.monotonic() + timeout
    for t in threads.values():
        t.start()
    done: list[Section] = []
    for k in keys:
        threads[k].join(max(0.05, deadline - time.monotonic()))
        if k not in results:
            results[k] = Section(k, SECTIONS[k][0], [Item(
                "warn", k, f"timed out after {timeout:g}s — slow probe; re-run with --section {k} or a larger --timeout")],
                round(timeout, 1))
        done.append(results[k])
        if on_done:
            on_done(results[k])
    return done


def summarize(sections: list[Section], strict: bool = False, live: bool = True) -> dict:
    """Gap list in run-all stage order + verdict + exit code."""
    gaps = [it for s in sections for it in s.items if it.status in ("fail", "warn")]
    gaps.sort(key=lambda it: STAGE_ORDER.index(it.stage) if it.stage in STAGE_ORDER else len(STAGE_ORDER))
    rows: list[dict] = []
    for it in gaps:         # one row per (stage, command): names are joined, the worst severity wins
        key = (it.stage, it.cmd)
        row = next((r for r in rows if (r["stage"], r["cmd"]) == key and key[1]), None)
        if row:
            row["names"].append(it.name)
            row["details"].append(it.detail)
            if it.status == "fail":
                row["severity"] = "required"
        else:
            rows.append({"stage": it.stage, "cmd": it.cmd, "names": [it.name], "details": [it.detail],
                         "severity": "required" if it.status == "fail" else "optional", "fix": it.fix})
    req = sum(1 for it in gaps if it.status == "fail")
    opt = len(gaps) - req
    if req:
        verdict, code = f"NOT COMPLETE — {req} required gap(s)" + (f", {opt} optional" if opt else ""), 1
    elif opt:
        verdict = f"OK WITH GAPS — {opt} optional gap(s)" + (" (--strict: counted)" if strict else "")
        code = 1 if strict else 0
    elif not live:
        verdict, code = "LOCAL FILES OK — live checks were skipped (--no-live); run bin/demo status for the cluster", 0
    else:
        verdict, code = "ALL GOOD — everything required exists", 0
    return {"verdict": verdict, "exit_code": code, "required": req, "optional": opt, "gaps": rows}


def _line(kind: str, name: str, detail: str = "") -> str:
    return f"  {preflight._c(kind, preflight._ICON[kind])} {name:<28} {detail}"


def render_section(sec: Section, out=sys.stderr) -> None:
    rule = "-" if preflight._ASCII else "─"
    print(f"\n  {sec.title}   {preflight._c('skip', f'{sec.seconds:.1f}s')}", file=out)
    print("  " + rule * 74, file=out)
    for it in sec.items:
        if it.status == "note":
            print(f"      {it.name}", file=out)
            continue
        print(_line(it.status, it.name, it.detail), file=out)
        if it.fix and it.status in ("fail", "warn"):
            print(f"      {preflight._c('info', '→')} {it.fix}", file=out)


def render_summary(summ: dict, out=sys.stderr) -> None:
    rule = "-" if preflight._ASCII else "─"
    print("\n  GAP SUMMARY — what is missing or stale, in run-all stage order", file=out)
    print("  " + rule * 74, file=out)
    if not summ["gaps"]:
        print(_line("ok", "no gaps", "every checked requirement exists"), file=out)
    for i, g in enumerate(summ["gaps"], 1):
        kind = "fail" if g["severity"] == "required" else "warn"
        what = "; ".join(f"{nm}" + (f" ({d})" if d and len(g["names"]) == 1 else "")
                         for nm, d in zip(g["names"], g["details"]))
        print(f"  {preflight._c(kind, preflight._ICON[kind])} {i:>2}. [{g['stage'] or 'other':<10}] {what}", file=out)
        print(f"        {preflight._c('info', '→')} {g['cmd'] or g['fix']}", file=out)
    kind = "fail" if summ["required"] else "warn" if summ["optional"] else "ok"
    print(f"\n  {preflight._c(kind, summ['verdict'])}   (exit {summ['exit_code']})", file=out)


def gate_runtime() -> int:
    """run-all's first check: a container runtime must be installed, answering, with compose."""
    p = health.probe_runtime()
    if p.ok and p.compose:
        print(f"  [demo] ✓  container runtime: {p.label}, daemon answers in {n(p.ms)}ms, compose present",
              file=sys.stderr)
        return 0
    print(f"  [demo] ✗  container runtime not usable: {p.problem}", file=sys.stderr)
    print(f"       fix: {p.fix}", file=sys.stderr)
    return 1


def main(argv: "list[str] | None" = None) -> int:
    ap = argparse.ArgumentParser(description="Live dashboard: what the chain requires vs what exists (read-only).")
    ap.add_argument("--section", metavar="NAME[,NAME]", default="",
                    help="only these sections: " + " | ".join(SECTIONS))
    ap.add_argument("--no-live", action="store_true", help="local files only: no process, network or cluster call")
    ap.add_argument("--json", action="store_true", help="machine-readable result on stdout, no dashboard")
    ap.add_argument("--strict", action="store_true", help="optional gaps (warnings) also make the exit code 1")
    ap.add_argument("--timeout", type=float, default=15.0, metavar="SECS",
                    help="hard stop for the whole run (default 15)")
    ap.add_argument("--check-password", action="store_true",
                    help="also try the CPD password login (POST authorize; creates a session token only)")
    ap.add_argument("--require-runtime", action="store_true",
                    help="run-all gate: exit 1 unless a container runtime is installed, answering, with compose")
    args = ap.parse_args(argv)

    if args.require_runtime:
        return gate_runtime()
    keys = [k.strip() for k in args.section.split(",") if k.strip()] or list(SECTIONS)
    bad = [k for k in keys if k not in SECTIONS]
    if bad:
        print(f"  unknown section(s): {', '.join(bad)} — valid: {', '.join(SECTIONS)}", file=sys.stderr)
        return 2
    keys = [k for k in SECTIONS if k in keys]

    env = preflight.load_env(ROOT / ".env")
    os.environ.update({k: v for k, v in env.items() if k not in os.environ})   # tls.py reads os.environ
    ctx = Ctx(ROOT, env, live=not args.no_live, password_login=args.check_password)

    lock = preflight.run_lock()
    running = lock if lock and lock["alive"] else None
    if not args.json:
        mode = "local files only (--no-live)" if args.no_live else "live"
        print(f"\n  bin/demo status — {datetime.now():%Y-%m-%d %H:%M:%S} · {mode}", file=sys.stderr)
        print(f"  {env.get('DEMO_NAME', 'lakehouse')} · schema {ctx.schema} · CPD {ctx.host or '(unset)'}", file=sys.stderr)
        if running:
            # first, above every section: what is live now outranks what was recorded
            print(f"  {preflight._c('info', 'RUNNING:')} bin/demo {running.get('cmd', '?')} — pid "
                  f"{running['pid']}" + (f", stage {running['stage']}" if running.get("stage") else "")
                  + (f", since {running['started']}" if running.get("started") else "")
                  + (f"\n           follow it: tail -f {running['log']}" if running.get("log") else "")
                  + "\n           (stage results below predate it; checks may see a half-built state)",
                  file=sys.stderr)
    t0 = time.monotonic()
    sections = run_sections(ctx, keys, args.timeout, None if args.json else render_section)
    summ = summarize(sections, args.strict, not args.no_live)
    elapsed = round(time.monotonic() - t0, 1)
    if args.json:
        print(json.dumps({"generated": datetime.now().astimezone().isoformat(timespec="seconds"),
                          "live": not args.no_live, "elapsed_s": elapsed,
                          "running": ({k: running.get(k) for k in ("cmd", "pid", "started", "stage", "log")}
                                      if running else None),
                          **summ,
                          "sections": [{"key": s.key, "title": s.title, "seconds": s.seconds,
                                        "items": [asdict(i) for i in s.items]} for s in sections]},
                         indent=2, ensure_ascii=False))
    else:
        render_summary(summ)
        print(f"  {preflight._c('skip', f'{elapsed:g}s · read-only · re-run any time · single section: --section NAME')}\n",
              file=sys.stderr)
    return summ["exit_code"]


if __name__ == "__main__":
    sys.exit(main())
