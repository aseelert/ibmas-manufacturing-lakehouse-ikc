#!/usr/bin/env python3
"""Build watsonx_data/instance_details.json from the cluster — no UI export needed.

The file is what the watsonx.data UI hands out under "Connection details > Export
JSON" for the Presto engine. Every value in it is discoverable:

  instance_id       GET  /zen-data/v3/service_instances      (addon_type watsonx-data)
                    fallback: `oc get wxd -A` -> status.lhServiceInstanceId
  engine_id/host    GET  /lakehouse/api/v3/presto_engines    (AuthInstanceId: <instance_id>)
                    id, display_name, external_host_name (the apps route, port 443)
  host              WXD_CPD_HOST
  ssl_certificate   the certificate chain the engine route and the CPD route actually
                    serve (openssl s_client -showcerts), de-duplicated

Usage:
  python scripts/setup/build_presto_json.py            # write watsonx_data/instance_details.json
  python scripts/setup/build_presto_json.py --check    # compare with the existing file, write nothing
  python scripts/setup/build_presto_json.py --stdout   # print, write nothing
  python scripts/setup/build_presto_json.py --engine-id presto83 --out other.json
  python scripts/setup/build_presto_json.py --spark    # watsonx_data/spark_details.json (Spark engine)
  python scripts/setup/build_presto_json.py --all      # both files

Several Presto or Spark engines: the one already named in the file (then WXD_*_ENGINE_ID in .env)
stays selected while it exists and runs; --engine-id overrides strictly; with no pin and several
running, the lowest id is used with a warning. All engines are listed on every run.

Spark: GET /lakehouse/api/v3/spark_engines (id, display_name, status) gives spark_engine_id; the rest
is the same instance id, CPD host and served certificate chain as the Presto file.

Auth: WXD_API_KEY (ZenApiKey) or WXD_SPARK_BEARER_TOKEN, from .env; on a first run with neither,
a bearer token from WXD_CPD_USERNAME + WXD_CPD_PASSWORD (POST /icp4d-api/v1/authorize - read-only,
no API key is minted). TLS: the cluster CA bundle (scripts/lib/tls.py); before one exists, the
ingress CA read from the cluster with the .env oc login. Exit 0 ok / 1 failed / 3 --check found a
difference. With --all a failure of one file does not stop the other.
"""
from __future__ import annotations

import argparse
import atexit
import base64
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from urllib.parse import urlparse

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # -> scripts/
from lib import oc_env, tls  # noqa: E402

tls.init()
# oc_env.use() (the .env oc login into .state/kubeconfig) runs in main(), after argparse:
# importing this module — tests, `--help`, bin/demo's flag check — must not log in.

import requests  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_OUT = ROOT / "watsonx_data" / "instance_details.json"
DEFAULT_SPARK_OUT = ROOT / "watsonx_data" / "spark_details.json"
PEM_RE = re.compile(r"-----BEGIN CERTIFICATE-----.*?-----END CERTIFICATE-----", re.S)


def _load_env() -> None:
    try:
        from dotenv import load_dotenv
        load_dotenv(ROOT / ".env")
    except ImportError:
        pass


_PLACEHOLDER = re.compile(r"^(replace-with-|<.*>|your-|todo|changeme|placeholder|example)", re.I)
_AUTH: dict = {}


def _auth(host: str = "", verify=True) -> dict:
    """API key > bearer token > (first run) a bearer from the CPD password. Cached per process."""
    if _AUTH:
        return _AUTH
    key, user = os.getenv("WXD_API_KEY", "").strip(), os.getenv("WXD_CPD_USERNAME", "").strip() or "cpadmin"
    tok, pw = os.getenv("WXD_SPARK_BEARER_TOKEN", "").strip(), os.getenv("WXD_CPD_PASSWORD", "").strip()
    if key and not _PLACEHOLDER.match(key):
        _AUTH["Authorization"] = "ZenApiKey " + base64.b64encode(f"{user}:{key}".encode()).decode()
    elif tok and not _PLACEHOLDER.match(tok):
        _AUTH["Authorization"] = f"Bearer {tok}"
    elif pw and not _PLACEHOLDER.match(pw) and host:
        # Read-only: /authorize only returns a short-lived token. The API key is left to
        # prepare_env (GET /usermgmt/v1/user/apiKey MINTS a key and kills the old one).
        try:
            r = requests.post(f"https://{host}/icp4d-api/v1/authorize",
                              json={"username": user, "password": pw}, verify=verify, timeout=30)
        except requests.RequestException as exc:
            raise SystemExit(f"CPD login on {host} failed: {tls.explain(exc)}")
        token = r.json().get("token") if r.status_code == 200 else None
        if not token:
            raise SystemExit(f"CPD password login for {user} on {host} failed (HTTP {r.status_code}) "
                             f"- check WXD_CPD_USERNAME / WXD_CPD_PASSWORD")
        print(f"  [build-json] no API key yet - using a bearer token from the {user} password login",
              file=sys.stderr)
        _AUTH["Authorization"] = f"Bearer {token}"
    else:
        raise SystemExit("no WXD_API_KEY, WXD_SPARK_BEARER_TOKEN or WXD_CPD_PASSWORD in .env — run: bin/demo setup")
    return _AUTH


def _verify(host: str):
    """`verify` for requests: the cluster CA bundle when there is one (or the explicit opt-out);
    before the first setup wrote it, the ingress CA read from the cluster over the verified .env
    oc login - not whatever certificate the route happens to present."""
    if os.getenv("WXD_SSL_VERIFY", "").strip().lower() in {"0", "false", "no"} or tls.ca_file():
        return tls.verify(label="build-json")
    pems = oc_ingress_chain(host)
    if pems:
        fh = tempfile.NamedTemporaryFile("w", suffix=".pem", delete=False)
        with fh:
            fh.write("\n".join(p.strip() for p in pems) + "\n")
        atexit.register(lambda path=fh.name: os.path.exists(path) and os.unlink(path))
        print("  [build-json] no cluster CA bundle yet - verifying with the ingress CA read via oc",
              file=sys.stderr)
        return fh.name
    return tls.verify(label="build-json")


class ApiDown(Exception):
    """The cluster API did not give a usable answer (network, 5xx, 401/403)."""


def _get(url: str, headers: dict, verify, what: str, tries: int = 3):
    """GET with a few retries on connection errors and 5xx; ApiDown on 401/403 or exhaustion."""
    last = ""
    for n in range(tries):
        try:
            r = requests.get(url, headers=headers, verify=verify, timeout=30)
        except requests.RequestException as exc:
            last = tls.explain(exc)
        else:
            if r.status_code in (401, 403):
                raise ApiDown(f"{what}: HTTP {r.status_code} - the API key/token was rejected "
                              f"(rotated or expired? run: bin/demo setup)")
            if r.status_code < 500:
                return r
            last = f"HTTP {r.status_code}"
        if n < tries - 1:
            import time
            time.sleep(2 * (n + 1))
    raise ApiDown(f"{what}: {last} after {tries} tries")


def _oc_ready(host: str) -> str:
    """'' when `oc` is usable AND points at the cluster of WXD_CPD_HOST, else the reason it is not."""
    if not shutil.which("oc"):
        return "oc is not installed"
    try:
        srv = subprocess.run(["oc", "--request-timeout=10s", "whoami", "--show-server"], capture_output=True, text=True, timeout=20).stdout.strip()
        domain = host.split(".apps.", 1)[-1]
        if not srv or domain not in srv:
            return f"oc points at {srv or 'no cluster'}, not {domain}"
        if subprocess.run(["oc", "--request-timeout=10s", "whoami"], capture_output=True, text=True, timeout=20).returncode != 0:
            return "oc is not logged in"
    except (subprocess.TimeoutExpired, OSError) as exc:
        return f"oc did not answer ({type(exc).__name__})"
    return ""


def _oc_json(*args: str) -> dict:
    try:
        p = subprocess.run(["oc", "--request-timeout=30s", *args, "-o", "json"], capture_output=True, text=True, timeout=45)
        return json.loads(p.stdout) if p.returncode == 0 and p.stdout.strip() else {}
    except (subprocess.TimeoutExpired, OSError, ValueError):
        return {}


def _wxd_iid(w: dict) -> str:
    """Instance id of a `wxd` CR: spec.lhServiceInstanceId (status.* on some builds)."""
    for part in ("spec", "status"):
        v = (w.get(part) or {}).get("lhServiceInstanceId")
        if v:
            return str(v)
    ann = (w.get("metadata") or {}).get("annotations") or {}
    return str(ann.get("icpdsupport/serviceInstanceId") or "")


def list_instances(host: str, headers: dict, verify) -> list[dict]:
    """Every watsonx.data instance: API first (addon_type watsonx-data), else the `wxd` CRs.

    The zen list also carries `spark`, `volumes`, `datastage` ... instances - those are NOT
    watsonx.data and are ignored (the 'spark' one is an internal profiling runtime, the
    lakehouse Spark engines come from /lakehouse/api/v3/spark_engines)."""
    try:
        r = _get(f"https://{host}/zen-data/v3/service_instances?fetch_all_instances=true",
                 headers, verify, "service_instances")
        if r.ok:
            found = [{"id": str(i["id"]), "name": i.get("display_name") or "", "ns": i.get("namespace") or "",
                      "via": "zen-data"}
                     for i in r.json().get("service_instances", [])
                     if str(i.get("addon_type", "")) == "watsonx-data"]
            if found:
                return found
    except ApiDown as exc:
        print(f"  [build-json] WARN {exc} - falling back to oc", file=sys.stderr)
    why = _oc_ready(host)
    if why:
        raise SystemExit(f"cannot list watsonx.data instances: API unavailable and {why}")
    return [{"id": _wxd_iid(w), "name": w["metadata"]["name"],
             "ns": w["metadata"]["namespace"], "via": "oc wxd"}
            for w in _oc_json("get", "wxd", "-A").get("items", []) if _wxd_iid(w)]


def select_instance(instances: list[dict], explicit: str, soft_pins: list[tuple[str, str]]) -> dict:
    """ONE instance, the same way every run: --instance-id (strict) > the instance the existing
    file names > WXD_INSTANCE_ID > the one in WXD_OPENSHIFT_NAMESPACE > the only one >
    lowest id with a warning. A pin that no longer exists is reported (the instance CHANGED)."""
    instances = sorted(instances, key=lambda i: i["id"])
    if not instances:
        raise SystemExit("no watsonx.data instance found")
    print("  [build-json] instances: " + ", ".join(f"{i['id']} ('{i['name']}', ns {i['ns']})" for i in instances),
          file=sys.stderr)

    def find(want):
        return next((i for i in instances if want and want in (i["id"], i["name"])), None)

    if explicit:
        i = find(explicit)
        if not i:
            raise SystemExit(f"no instance '{explicit}' (have: {', '.join(x['id'] for x in instances)})")
        return i
    for why, want in soft_pins:
        i = find(want)
        if i:
            return i
        if want:
            print(f"  [build-json] WARN the {why} instance {want} no longer exists - the INSTANCE changed", file=sys.stderr)
    ns = os.getenv("WXD_OPENSHIFT_NAMESPACE", "").strip()
    in_ns = [i for i in instances if ns and i["ns"] == ns]
    if len(in_ns) == 1 or (len(instances) == 1):
        return (in_ns or instances)[0]
    pool = in_ns or instances
    print(f"  [build-json] WARN {len(pool)} instances and none pinned - using {pool[0]['id']}. "
          f"Pin with --instance-id or WXD_INSTANCE_ID in .env", file=sys.stderr)
    return pool[0]


_IIDS: dict = {}
_NAMESPACES: dict = {}      # instance id -> OpenShift namespace (from the instance listing)


def instance_id(host: str, headers: dict, verify, explicit: str = "") -> str:
    """Resolved once per process (--all builds two files from the same instance)."""
    if (host, explicit) not in _IIDS:
        chosen = select_instance(
            list_instances(host, headers, verify), explicit,
            [("existing JSON", _current(DEFAULT_OUT, "instance_id")),
             (".env", os.getenv("WXD_INSTANCE_ID", "").strip())])
        _IIDS[(host, explicit)] = chosen["id"]
        if chosen.get("ns"):
            _NAMESPACES[chosen["id"]] = chosen["ns"]
    return _IIDS[(host, explicit)]


def oc_presto_engines(host: str, iid: str) -> list[dict]:
    """Presto engines straight from the wxdengine CRs, shaped like the API list - the fallback
    when the lakehouse API is unreachable. CRs are narrowed to the instance by label/annotation."""
    why = _oc_ready(host)
    if why:
        raise SystemExit(f"Presto engines unavailable: API down and {why}")
    out = []
    for c in _oc_json("get", "wxdengine", "-A").get("items", []):
        m, sp = c.get("metadata", {}), c.get("spec") or {}
        sid = {str(v) for k, v in {**(m.get("annotations") or {}), **(m.get("labels") or {})}.items()
               if k.endswith("serviceInstanceId")}
        if sid and iid not in sid:
            continue
        if not sp.get("engineName"):
            continue
        done = str((c.get("status") or {}).get("engineStatus", "")).lower() in ("completed", "running")
        out.append({"id": sp["engineName"], "display_name": sp.get("engineDisplayName") or sp["engineName"],
                    "host_name": sp.get("engineUri"), "external_host_name": sp.get("externalEngineUri"),
                    "status": "RUNNING" if done else "UNKNOWN"})
    return out


def select_engine(kind: str, engines: list[dict], explicit: str, soft_pins: list[tuple[str, str]],
                  running) -> dict:
    """Pick ONE engine out of possibly several, the same way on every run.

    1. --engine-id (id or display name): strict, an unknown value is an error.
    2. soft pins, in order: the engine the existing JSON file names, then WXD_*_ENGINE_ID from
       .env. A pin that still exists and is running wins, so a re-run never flips to another
       engine; one that vanished or stopped is reported and skipped.
    3. exactly one running engine: that one.
    4. several running engines and no pin: the lowest id, loudly (never silently the API order).
    The full list is always printed so the choice is visible."""
    def key(e): return e.get("id") or ""
    engines = sorted(engines, key=key)
    if not engines:
        raise SystemExit(f"no {kind} engine on this instance")
    listing = ", ".join(f"{e.get('id')} ('{e.get('display_name')}', {e.get('status')})" for e in engines)
    print(f"  [build-json] {kind} engines: {listing}", file=sys.stderr)

    def find(want: str):
        return next((e for e in engines if want and want in (e.get("id"), e.get("display_name"))), None)

    if explicit:
        e = find(explicit)
        if not e:
            raise SystemExit(f"no {kind} engine '{explicit}' (have: {', '.join(key(x) for x in engines)})")
        return e
    for why, want in soft_pins:
        e = find(want)
        if e and running(e):
            return e
        if want:
            print(f"  [build-json] pinned {kind} engine '{want}' ({why}) is "
                  f"{'not running' if e else 'gone'} - choosing another", file=sys.stderr)
    up = [e for e in engines if running(e)] or engines
    if len(up) > 1:
        print(f"  [build-json] WARN {len(up)} {kind} engines running and none pinned - using {up[0]['id']}. "
              f"Pin one with --engine-id or WXD_{kind.upper()}_ENGINE_ID in .env", file=sys.stderr)
    return up[0]


def _current_cert(path: Path) -> str:
    """The ssl_certificate text of an existing JSON file, or ''."""
    return _current(path, "ssl_certificate")


def _current(path: Path, *names: str) -> str:
    """The engine id the existing JSON file names (for stickiness), or ''."""
    try:
        props = {p["name"]: p["value"] for p in json.loads(path.read_text())["properties"]["connection"]}
    except (OSError, ValueError, KeyError):
        return ""
    return next((props[n] for n in names if props.get(n)), "")


def presto_engine(host: str, iid: str, headers: dict, verify, want: str) -> dict:
    try:
        r = _get(f"https://{host}/lakehouse/api/v3/presto_engines", {**headers, "AuthInstanceId": iid},
                 verify, "presto_engines")
        if not r.ok:
            raise ApiDown(f"presto_engines: HTTP {r.status_code}")
        engines = r.json().get("presto_engines", [])
    except ApiDown as exc:
        print(f"  [build-json] WARN {exc} - reading the wxdengine CRs with oc instead", file=sys.stderr)
        engines = oc_presto_engines(host, iid)
    return select_engine("Presto", engines, want,
                         [("existing JSON", _current(DEFAULT_OUT, "engine_id")),
                          (".env", os.getenv("WXD_PRESTO_ENGINE_ID", "").strip())],
                         lambda e: str(e.get("status", "")).upper() == "RUNNING")


def served_chain(host: str, port: int = 443) -> list[str]:
    """The PEM certificates a TLS endpoint presents, in order ([] on no answer / timeout).
    One fetcher for the repo: scripts/lib/oc_env.py (it also pins the OpenShift API CA)."""
    return oc_env.served_chain(host, port)


def oc_ingress_chain(host: str) -> list[str]:
    """The ingress CA (and default router certificate) straight from the cluster - the fallback
    when no TLS handshake could be made (openssl missing, port blocked)."""
    if _oc_ready(host):
        return []
    pems: list[str] = []
    for ns, name, key in (("openshift-ingress", "router-certs-default", "tls.crt"),
                          ("openshift-ingress-operator", "router-ca", "tls.crt")):
        sec = _oc_json("get", "secret", "-n", ns, name)
        raw = ((sec.get("data") or {}).get(key) or "")
        if raw:
            try:
                for p in PEM_RE.findall(base64.b64decode(raw).decode()):
                    if p not in pems:
                        pems.append(p)
            except Exception:
                pass
    return pems


def _chain_hosts(*hosts: str) -> list[str]:
    """Hosts whose served chains make up the bundle: engine route, CPD, and the MinIO route
    (same ingress CA today, but a re-issued route certificate must not break the upload)."""
    out = [h for h in hosts if h]
    minio = urlparse(os.getenv("WXD_OBJECT_STORE_ENDPOINT", "")).hostname
    if minio and minio not in ("127.0.0.1", "localhost") and minio not in out:
        out.append(minio)
    return out


def verify_bundle(chain_pems: list[str], hosts: list[str]) -> list[str]:
    """Problems found when each host's certificate is verified against exactly this bundle."""
    if not shutil.which("openssl") or not chain_pems:
        return []
    import tempfile
    problems = []
    with tempfile.NamedTemporaryFile("w", suffix=".pem", delete=False) as fh:
        fh.write("\n".join(p.strip() for p in chain_pems) + "\n")
        bundle = fh.name
    try:
        for h in hosts:
            try:
                p = subprocess.run(["openssl", "s_client", "-connect", f"{h}:443", "-servername", h,
                                    "-CAfile", bundle, "-verify_return_error"],
                                   input="", capture_output=True, text=True, timeout=30)
            except (subprocess.TimeoutExpired, OSError):
                problems.append(f"{h}: no TLS answer within 30 s")
                continue
            m = re.search(r"Verify return code: (\d+) \(([^)]*)\)", p.stdout + p.stderr)
            if not m or m.group(1) != "0":
                problems.append(f"{h}: {m.group(2) if m else 'no TLS answer'}")
    finally:
        os.unlink(bundle)
    return problems


def oc_crosscheck(iid: str, engine: dict, host: str) -> list[str]:
    """Compare the API answers with the OpenShift custom resources. Advisory only, never raises.

    The API is the source of truth and nothing is ever written from `oc`: engine names are
    not stable (the wxdengine CR is named `lakehouse-<engineName>`, `spec.engineName` and
    `engineDisplayName` can both change, and an engine can be re-created under the same
    instance). So the CRs are first narrowed to this instance and namespace
    (`icpdsupport/serviceInstanceId`), then the API engine is matched on ANY of: engineName
    == id, engineDisplayName == display_name, externalEngineUri host == external host.
    No match is reported as a note, not an error: Spark and external engines have no CR.
    Skipped when `oc` is absent, logged out, or points at another cluster than WXD_CPD_HOST."""
    if not shutil.which("oc"):
        return ["oc not installed - API answers not cross-checked"]

    def oc_json(*args: str) -> dict:
        p = subprocess.run(["oc", "--request-timeout=30s", *args, "-o", "json"], capture_output=True, text=True, timeout=45)
        return json.loads(p.stdout) if p.returncode == 0 and p.stdout.strip() else {}

    try:
        srv = subprocess.run(["oc", "--request-timeout=10s", "whoami", "--show-server"], capture_output=True, text=True, timeout=20).stdout.strip()
        domain = host.split(".apps.", 1)[-1]
        if not srv or domain not in srv:
            return [f"oc points at {srv or 'no cluster'}, not {domain} - API answers not cross-checked"]
        if subprocess.run(["oc", "--request-timeout=10s", "whoami"], capture_output=True, text=True, timeout=20).returncode != 0:
            return ["oc is not logged in - API answers not cross-checked"]
        ns = (re.search(r"\.([\w-]+)\.svc", engine.get("host_name") or "") or [None, None])[1]
        scope = ["-n", ns] if ns else ["-A"]
        notes = []

        ids = {_wxd_iid(w) for w in oc_json("get", "wxd", *scope).get("items", []) if _wxd_iid(w)}
        if ids and iid not in ids:
            notes.append(f"MISMATCH instance id: API {iid}, oc wxd {', '.join(sorted(ids))}")

        def mine(cr: dict) -> bool:     # CRs of this instance (label/annotation), when they say
            m = cr.get("metadata", {})
            sid = {str(v) for k, v in {**(m.get("annotations") or {}), **(m.get("labels") or {})}.items()
                   if k.endswith("serviceInstanceId")}
            return not sid or iid in sid

        crs = [c for c in oc_json("get", "wxdengine", *scope).get("items", []) if mine(c)]
        ext_host = urlparse(engine.get("external_host_name") or "").hostname
        hit = [c for c in crs if (c.get("spec") or {}).get("engineName") == engine["id"]
               or (c.get("spec") or {}).get("engineDisplayName") == engine.get("display_name")
               or urlparse((c.get("spec") or {}).get("externalEngineUri") or "").hostname == ext_host]
        if hit:
            sp = hit[0].get("spec") or {}
            notes.append(f"oc agrees: instance {iid}{'' if iid in ids else ' (oc has no wxd CR id to compare)'}, engine {engine['id']} = wxdengine "
                         f"{hit[0]['metadata']['name']} (engineName {sp.get('engineName')}, "
                         f"display '{sp.get('engineDisplayName')}')")
        elif crs:
            notes.append(f"note: API engine {engine['id']} ('{engine.get('display_name')}') matches no wxdengine CR "
                         f"(CRs here: {', '.join((c.get('spec') or {}).get('engineName', '?') for c in crs)}) - "
                         f"renamed or re-created; the API answer is used")
        else:
            notes.append(f"note: no wxdengine CR for this instance; the API answer is used (instance {iid})")
        return notes
    except (subprocess.TimeoutExpired, OSError, ValueError) as exc:
        return [f"oc cross-check failed: {exc}"]


def build(engine_id: str = "", instance: str = "") -> dict:
    _load_env()
    host = os.getenv("WXD_CPD_HOST", "").strip()
    if not host:
        raise SystemExit("WXD_CPD_HOST is not set in .env")
    verify = _verify(host)
    headers = _auth(host, verify)
    iid = instance_id(host, headers, verify, instance)
    eng = presto_engine(host, iid, headers, verify, engine_id)
    ext = urlparse(eng.get("external_host_name") or "").hostname
    if not ext:
        raise SystemExit("the engine has no external_host_name (no route) — cannot build the connection JSON")
    chain: list[str] = []
    # The engine's own certificate (what the UI lists first) lives in a secret; it is only
    # readable with an oc login, and the served chain below is enough without it.
    ns = re.search(r"\.([\w-]+)\.svc", eng.get("host_name") or "")
    if ns and shutil.which("oc"):
        try:
            sec = subprocess.run(["oc", "-n", ns.group(1), "get", "secret", "ibm-lh-tls-secret",
                                  "-o", r"jsonpath={.data.tls\.crt}"], capture_output=True, text=True, timeout=60)
            if sec.returncode == 0 and sec.stdout.strip():
                chain += PEM_RE.findall(base64.b64decode(sec.stdout).decode())[:1]
        except Exception:      # timeout / no oc / bad secret: the served chain below is enough
            pass
    for h in _chain_hosts(ext, host):
        for pem in served_chain(h):
            if pem not in chain:
                chain.append(pem)
    if not chain:
        chain = oc_ingress_chain(host)
        if chain:
            print("  [build-json] WARN no TLS handshake possible - certificate chain taken from the "
                  "ingress secrets with oc", file=sys.stderr)
    if not chain:
        old_pem = _current_cert(DEFAULT_OUT)
        if not old_pem:
            raise SystemExit("could not obtain any certificate (no handshake, no oc) and the existing file has none")
        print("  [build-json] WARN could not refresh the certificate chain - keeping the one in the file", file=sys.stderr)
        chain = PEM_RE.findall(old_pem)
    for note in oc_crosscheck(iid, eng, host):
        print(f"  [build-json] {note}", file=sys.stderr)
    for problem in verify_bundle(chain, _chain_hosts(ext, host)):
        print(f"  [build-json] WARN certificate chain does not verify: {problem}", file=sys.stderr)
    props = [
        ("instance_id", iid), ("engine_host", ext), ("engine_id", eng["id"]), ("engine_port", "443"),
        ("host", host), ("deployment_type", "software_ent"),
        ("ssl_certificate", "\n".join(c.strip() for c in chain) + "\n" if chain else ""),
        ("port", "443"), ("ssl", "true"), ("engine_type", "presto"),
    ] + ([("namespace", _NAMESPACES[iid])] if _NAMESPACES.get(iid) else [])
    return {"connection_name": eng.get("display_name") or eng["id"],
            "properties": {"connection": [{"name": k, "value": v} for k, v in props]}}


def spark_engine(host: str, iid: str, headers: dict, verify, want: str) -> dict:
    """Spark engines have no custom resource, so there is no oc fallback: when the API is
    down the engine already named in spark_details.json is kept, or the run stops."""
    try:
        r = _get(f"https://{host}/lakehouse/api/v3/spark_engines", {**headers, "AuthInstanceId": iid},
                 verify, "spark_engines")
        if not r.ok:
            raise ApiDown(f"spark_engines: HTTP {r.status_code}")
        engines = r.json().get("spark_engines", [])
    except ApiDown as exc:
        cur = _current(DEFAULT_SPARK_OUT, "spark_engine_id", "engine_id")
        if not cur:
            raise SystemExit(f"{exc}; Spark engines exist only in the API (no oc resource) and no "
                             f"spark_details.json to fall back on")
        print(f"  [build-json] WARN {exc} - keeping the engine from spark_details.json ({cur})", file=sys.stderr)
        engines = [{"id": cur, "display_name": cur, "status": "running"}]
    chosen = select_engine("Spark", engines, want,
                           [("existing JSON", _current(DEFAULT_SPARK_OUT, "spark_engine_id", "engine_id")),
                            (".env", os.getenv("WXD_SPARK_ENGINE_ID", "").strip())],
                           lambda e: str(e.get("status", "")).lower() == "running")
    # Every engine of the instance, the chosen one first - the Spark monitor watches them all
    # (the single chosen engine stays what submit/ingest use).
    others = sorted(e["id"] for e in engines if e.get("id") and e["id"] != chosen["id"])
    return {**chosen, "_all_ids": [chosen["id"], *others]}


def build_spark(engine_id: str = "", instance: str = "") -> dict:
    _load_env()
    host = os.getenv("WXD_CPD_HOST", "").strip()
    if not host:
        raise SystemExit("WXD_CPD_HOST is not set in .env")
    verify = _verify(host)
    headers = _auth(host, verify)
    iid = instance_id(host, headers, verify, instance)
    eng = spark_engine(host, iid, headers, verify, engine_id)
    chain = served_chain(host) or oc_ingress_chain(host)
    if not chain:
        chain = PEM_RE.findall(_current_cert(DEFAULT_SPARK_OUT) or _current_cert(DEFAULT_OUT))
    if not chain:
        raise SystemExit("could not obtain any certificate for spark_details.json")
    props = [
        ("instance_id", iid), ("connection_scope", "spark_engine"), ("spark_engine_id", eng["id"]),
        ("spark_engine_ids", ",".join(eng.get("_all_ids") or [eng["id"]])),
        ("host", host), ("deployment_type", "software_ent"),
        ("ssl_certificate", "\n".join(c.strip() for c in chain) + "\n" if chain else ""),
        ("ssl", "true"), ("engine_type", "spark"),
    ] + ([("namespace", _NAMESPACES[iid])] if _NAMESPACES.get(iid) else [])
    return {"connection_name": eng.get("display_name") or eng["id"],
            "properties": {"connection": [{"name": k, "value": v} for k, v in props]}}


def _flat(d: dict) -> dict:
    out = {p["name"]: p["value"] for p in d.get("properties", {}).get("connection", [])}
    out["ssl_certificate"] = sorted(PEM_RE.findall(out.get("ssl_certificate", "")))   # order/whitespace-insensitive
    return out


def _emit(new: dict, out: Path, check: bool, stdout: bool) -> int:
    """Write (or compare, or print) one generated JSON. 0 ok, 3 --check difference."""
    if stdout:
        print(json.dumps(new, indent=2))
        return 0
    if check or out.exists():
        try:
            old = json.loads(out.read_text())
        except (OSError, ValueError):
            old = None
        if old is not None:
            a, b = _flat(old), _flat(new)
            diff = [k for k in sorted(set(a) | set(b)) if a.get(k) != b.get(k)]
            if not diff:
                print(f"  [build-json] {out.name} matches the live cluster")
                return 0
            print(f"  [build-json] {out.name} differs from the live cluster in: {', '.join(diff)}")
            for k in diff:
                if k in ("instance_id", "engine_id", "engine_host", "spark_engine_id"):
                    print(f"  [build-json]   {k}: {a.get(k)} -> {b.get(k)}")
            if "instance_id" in diff:
                print("  [build-json]   the watsonx.data INSTANCE changed: catalog, metadata import and "
                      "ingest state belong to the old one - expect `bin/demo reset` / a full run-all")
            elif {"engine_id", "spark_engine_id"} & set(diff):
                print("  [build-json]   only the engine changed (same instance): .env engine values are refreshed")
            if check:
                return 3
        elif check:
            print(f"  [build-json] {out} is missing or unreadable")
            return 3
    flat = _flat(new)
    missing = [k for k in ("instance_id", "host", "ssl_certificate") if not flat.get(k)]
    missing += [k for k in (("engine_id", "engine_host") if "engine_id" in flat else ("spark_engine_id",))
                if not flat.get(k)]
    if missing:   # never replace a good file with a partial one
        print(f"  [build-json] refusing to write {out.name}: empty {', '.join(missing)}", file=sys.stderr)
        return 1
    out.parent.mkdir(parents=True, exist_ok=True)
    if out.exists():
        out.replace(out.with_suffix(".json.bak"))
    tmp = out.with_name(out.name + ".tmp")
    tmp.write_text(json.dumps(new, indent=2) + "\n")
    os.chmod(tmp, 0o600)
    tmp.replace(out)
    print(f"  [build-json] wrote {out.relative_to(ROOT) if out.is_relative_to(ROOT) else out}")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", type=Path, default=None, help="output file (default: the standard path of the kind)")
    ap.add_argument("--engine-id", default="", help="engine id or display name (default: first running engine)")
    ap.add_argument("--instance-id", default="", help="watsonx.data instance id or name (default: pinned, then the only/lowest one)")
    ap.add_argument("--spark", action="store_true", help="build spark_details.json instead of the Presto file")
    ap.add_argument("--all", action="store_true", help="build both the Presto and the Spark file")
    ap.add_argument("--check", action="store_true", help="compare with the existing file, write nothing (exit 3 on a difference)")
    ap.add_argument("--stdout", action="store_true", help="print the JSON, write nothing")
    args = ap.parse_args()
    why = oc_env.use()   # oc runs with the .env credentials, never the ambient context
    if why:
        print(f"  [build-json] oc: {why} - the oc cross-checks are skipped", file=sys.stderr)

    jobs = []
    if args.all:
        jobs = [(build, DEFAULT_OUT), (build_spark, DEFAULT_SPARK_OUT)]
        if args.out or args.engine_id:
            ap.error("--all takes no --out/--engine-id (they would apply to both files)")
    elif args.spark:
        jobs = [(build_spark, args.out or DEFAULT_SPARK_OUT)]
    else:
        jobs = [(build, args.out or DEFAULT_OUT)]
    rc = 0
    for fn, out in jobs:
        # Each file on its own: a Presto failure must not leave the Spark file un-synced.
        try:
            rc = max(rc, _emit(fn(args.engine_id, args.instance_id), out, args.check, args.stdout))
        except (ApiDown, subprocess.TimeoutExpired, requests.RequestException) as exc:
            print(f"  [build-json] {out.name} not built: {exc}", file=sys.stderr)
            rc = max(rc, 1)
        except SystemExit as exc:
            if len(jobs) == 1:
                raise
            print(f"  [build-json] {out.name} not built: {exc}", file=sys.stderr)
            rc = max(rc, 1)
    return rc


if __name__ == "__main__":
    sys.exit(main())
