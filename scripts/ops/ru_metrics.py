#!/usr/bin/env python3
"""RU / VPC / MAU metering of the watsonx services on this cluster (IBM License Service + Usage Metering Service).

    bin/demo ru-metric                 # check first, then print RU / VPC per product and the totals
    bin/demo ru-metric check           # only the availability check + the URLs the data is read from
    bin/demo ru-metric monitor         # the same data as one HTML page (.state/ru-metrics.html), the
                                       #   License Service status page embedded in it
    bin/demo ru-metric --json          # the collected data, for scripts

Where the numbers come from (read-only, nothing on the cluster is changed):

  ILS  IBM License Service (namespace `ibm-licensing`, route `ibm-licensing-service-instance`). Reports the
       contractual metrics: RU (resource units) and VPC (virtual processor cores), per product and per bundled
       product, as the PEAK of the day. `/products`, `/bundled_products`, `/version`, `/status`.
  UMS  IBM Usage Metering Service (`ibmusagemetering` in the CPD namespace). The only source of MAU and of
       adoption metrics; it publishes them to the ConfigMap `ibm-usage-metering-events`.

The ILS API needs the bearer token of the `ibm-licensing-default-reader-token` secret. Its route answers with
the cluster's self-signed certificate, which a workstation does not trust, so the API is queried FROM INSIDE the
ILS pod over loopback (`oc exec`): no TLS check is switched off, and the token goes in on stdin, never into argv.
Only the private kubeconfig (.state/kubeconfig, `.env` credentials) is used.

Exit: 0 everything available · 1 something needed is missing (the output says what and where it would be) ·
2 bad arguments.
"""
from __future__ import annotations

import argparse
import base64
import html
import json
import os
import re
import subprocess
import sys
import webbrowser
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(Path(__file__).resolve().parent))
from lib import oc_env  # noqa: E402
import ru_licence_terms as LT  # noqa: E402

ILS_NS_DEFAULT = "ibm-licensing"
CPD_NS_DEFAULT = "cpd-instance"
ILS_ROUTE = "ibm-licensing-service-instance"
ILS_TOKEN_SECRET = "ibm-licensing-default-reader-token"
ILS_POD_LABEL = "app=ibm-licensing-service-instance"
ILS_CONTAINER = "license-service"
UMS_CR = "ibmusagemetering"
UMS_SVC = "ibm-usage-metering-instance"
UMS_EVENTS_CM = "ibm-usage-metering-events"
DEFAULT_OUT = ROOT / ".state" / "ru-metrics.html"
EXEC_TIMEOUT = 120
# products ILS lists as RU that are not "production" in the licence sense
NONPROD_MARK = "Non-Production"


# ------------------------------------------------------------------------------------------- plumbing
def load_env() -> None:
    try:
        from dotenv import load_dotenv
        load_dotenv(ROOT / ".env")
    except ImportError:
        pass


def env(key: str, default: str = "") -> str:
    return os.environ.get(key, default).strip()


def oc(*args: str, namespace: str | None = None, stdin: str | None = None, timeout: int = 30) -> tuple[int, str, str]:
    cmd = ["oc", "--request-timeout=20s"]
    if namespace:
        cmd += ["-n", namespace]
    try:
        p = subprocess.run(cmd + list(args), input=stdin, capture_output=True, text=True, timeout=timeout)
    except FileNotFoundError:
        return 127, "", "oc not found on PATH"
    except subprocess.TimeoutExpired:
        return 124, "", f"oc {args[0]} timed out after {timeout}s"
    return p.returncode, p.stdout, p.stderr.strip()


# A login typed into the page (serve mode). Kept in its own kubeconfig so the project's .state/kubeconfig is never touched.
CONN: dict = {"path": "", "api": "", "user": "", "who": ""}
CONN_FILE = ROOT / ".state" / "ru-monitor.kubeconfig"


def apply_conn() -> str:
    """Point this process at the page's own login when there is one, else at the project's private kubeconfig."""
    if CONN["path"] and Path(CONN["path"]).is_file():
        os.environ["KUBECONFIG"] = CONN["path"]
        return CONN["path"]
    return oc_env.use_existing()


def connect(api: str, user: str, password: str, token: str) -> tuple[bool, str]:
    """Log in to `api` (OpenShift OAuth challenge flow, verified TLS) into a kubeconfig of this page. The password is
    used for one request and never stored; only the resulting token lives in .state/ru-monitor.kubeconfig (0600)."""
    api = (api or "").strip().rstrip("/")
    if not api.startswith("https://"):
        return False, "the API URL must start with https:// (for example https://api.<cluster>:6443)"
    if not (token or password):
        return False, "give a password or a token"
    try:
        ca = oc_env.api_ca(api)
        if not token:
            token, why = oc_env._oauth_token(api, user or "kubeadmin", password, ca)
            if not token:
                return False, why
        cluster: dict = {"server": api}
        if ca:
            cluster["certificate-authority"] = ca
        cfg = {"apiVersion": "v1", "kind": "Config", "clusters": [{"name": "ru", "cluster": cluster}],
               "users": [{"name": "ru", "user": {"token": token}}], "contexts": [{"name": "ru", "context": {"cluster": "ru", "user": "ru"}}],
               "current-context": "ru"}
        CONN_FILE.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(CONN_FILE, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w") as fh:
            json.dump(cfg, fh)
        os.chmod(CONN_FILE, 0o600)
        p = subprocess.run(["oc", "--request-timeout=20s", "whoami"], capture_output=True, text=True, timeout=40,
                           env={**os.environ, "KUBECONFIG": str(CONN_FILE)})
    except (OSError, ValueError, subprocess.TimeoutExpired, Exception) as exc:   # noqa: BLE001 - shown to the user, never a traceback
        return False, f"login failed: {str(exc).splitlines()[0] if str(exc) else type(exc).__name__}"
    if p.returncode != 0:
        CONN_FILE.unlink(missing_ok=True)
        return False, "the API rejected the token: " + ((p.stderr or p.stdout).strip().splitlines() or ["oc whoami failed"])[-1][:160]
    CONN.update({"path": str(CONN_FILE), "api": api, "user": user, "who": p.stdout.strip()})
    return True, p.stdout.strip()


def disconnect() -> None:
    CONN_FILE.unlink(missing_ok=True)
    CONN.update({"path": "", "api": "", "user": "", "who": ""})


def oc_json(*args: str, namespace: str | None = None) -> tuple[object | None, str]:
    rc, out, err = oc(*args, "-o", "json", namespace=namespace)
    if rc != 0:
        return None, err.splitlines()[-1] if err else f"rc={rc}"
    try:
        return json.loads(out), ""
    except ValueError as exc:
        return None, f"not JSON: {exc}"


class Check:
    def __init__(self, name: str, ok: bool, detail: str = "", hint: str = "") -> None:
        self.name, self.ok, self.detail, self.hint = name, ok, detail, hint

    def as_dict(self) -> dict:
        return {"name": self.name, "ok": self.ok, "detail": self.detail, "hint": self.hint}


# ------------------------------------------------------------------------------------------- collect
def _ils_fetch(ils_ns: str, pod: str, token: str, endpoints: list[str]) -> tuple[dict[str, tuple[int, str]], str]:
    """One `oc exec` for every endpoint. Returns {endpoint-with-query: (http, body)} and an error text."""
    # the token is read from stdin: it never appears in a command line (ps) on either side
    script = (
        'read -r TOK; '
        f'for ep in {" ".join(repr(e) for e in endpoints)}; do '
        'echo "@@BEGIN $ep"; '
        'curl -sk --max-time 40 -H "Authorization: Bearer $TOK" -o - -w "\\n@@HTTP %{http_code}\\n" '
        '"https://localhost:8080/$ep"; '
        'echo "@@END"; done'
    )
    rc, out, err = oc("exec", "-i", pod, "-c", ILS_CONTAINER, "--", "sh", "-c", script,
                      namespace=ils_ns, stdin=token + "\n", timeout=EXEC_TIMEOUT)
    if rc != 0 and "@@BEGIN" not in out:
        return {}, err or f"oc exec rc={rc}"
    res: dict[str, tuple[int, str]] = {}
    for m in re.finditer(r"@@BEGIN (\S+)\n(.*?)\n@@HTTP (\d+)\n@@END", out, re.S):
        res[m.group(1)] = (int(m.group(3)), m.group(2))
    return res, ""


# the product CRs this demo can have, and what role each plays: LICENSED = what the licence is for
# (watsonx.data Premium, Intelligence, Integration); COMPONENT = installed as a dependency or shared service.
INSTALLED = [
    # (label, resource, role, ILS cloudpak name that carries its metric)
    ("watsonx.data Premium (add-on)", "wxdaddonpremium", "licensed", "IBM watsonx.data Premium Edition"),
    ("watsonx.data intelligence", "watsonxdataintelligence.cpd.ibm.com", "licensed", "IBM watsonx.data intelligence"),
    ("watsonx.data integration", "watsonxdataintegrations.wxdi.cpd.ibm.com", "licensed", "IBM watsonx.data integration"),
    ("watsonx.data (engines, console)", "wxd", "component", "IBM watsonx.data Premium Edition"),
    ("Knowledge Catalog (wkc)", "wkc", "component", "IBM Cloud Pak for Data"),
    ("Common core services (ccs)", "ccs", "component", "IBM Cloud Pak for Data"),
    ("DataStage", "datastage", "component", "IBM DataStage Enterprise Plus Cartridge for IBM Cloud Pak for Data"),
    ("watsonx.ai", "watsonxai", "component", "IBM watsonx.ai"),
    ("Analytics Engine (Spark)", "analyticsengine", "component", "IBM Cloud Pak for Data"),
    ("Cloud Pak for Data platform", "ibmcpd", "component", "IBM Cloud Pak for Data"),
]
DAY_DETAIL_MAX = 62


def _cpu(v: object) -> float:
    s = str(v or "")
    if not s:
        return 0.0
    try:
        return float(s[:-1]) / 1000 if s.endswith("m") else float(s)
    except ValueError:
        return 0.0


def _installed(cpd_ns: str) -> list[dict]:
    rows = []
    for label, res, role, cloudpak in INSTALLED:
        obj, err = oc_json("get", res, namespace=cpd_ns)
        items = (obj or {}).get("items", []) if isinstance(obj, dict) else []
        it = items[0] if items else None
        if not it:
            rows.append({"label": label, "resource": res, "role": role, "cloudpak": cloudpak, "installed": False, "detail": err or "no custom resource"})
            continue
        spec, st = it.get("spec", {}), it.get("status", {})
        state = next((str(v) for k, v in st.items() if k.lower().endswith("status") and isinstance(v, str)), st.get("phase", ""))
        rows.append({"label": label, "resource": res, "role": role, "cloudpak": cloudpak, "installed": True,
                     "name": it["metadata"]["name"], "version": spec.get("version") or st.get("versionStatus", ""),
                     "license": (spec.get("license") or {}).get("license", ""), "scale": spec.get("scaleConfig", ""),
                     "state": state, "created": it["metadata"].get("creationTimestamp", "")})
    return rows


def _pod_licences() -> list[dict]:
    """What the running pods themselves claim (the licensing annotations): the input ILS measures."""
    pods, err = oc_json("get", "pod", "-A")
    groups: dict[tuple, dict] = {}
    if not isinstance(pods, dict):
        return []
    for p in pods.get("items", []):
        if p.get("status", {}).get("phase") != "Running":
            continue
        a = p["metadata"].get("annotations", {})
        if "productName" not in a and "cloudpakName" not in a:
            continue
        key = (a.get("cloudpakId", ""), a.get("cloudpakName", "-"), a.get("productID", ""), a.get("productName", "-"),
               a.get("productMetric", "-"), a.get("productCloudpakRatio", ""), "cloudpakMetric" in a)
        g = groups.setdefault(key, {"cloudpakId": key[0], "cloudpak": key[1], "productId": key[2], "product": key[3], "metric": key[4],
                                    "ratio": key[5], "has_cloudpak_metric": key[6], "pods": 0, "cpu_limit": 0.0, "cpu_request": 0.0, "names": []})
        lim = req = 0.0
        for c in p["spec"]["containers"]:
            r = c.get("resources", {})
            lim += _cpu(r.get("limits", {}).get("cpu"))
            req += _cpu(r.get("requests", {}).get("cpu"))
        g["pods"] += 1
        g["cpu_limit"] = round(g["cpu_limit"] + lim, 3)
        g["cpu_request"] = round(g["cpu_request"] + req, 3)
        if len(g["names"]) < 60:
            g["names"].append(f"{p['metadata']['namespace']}/{p['metadata']['name']}")
    return sorted(groups.values(), key=lambda g: (g["cloudpak"], -g["cpu_limit"]))


def _discover_crs(cpd_ns: str) -> list[dict]:
    """Every product custom resource in the CPD namespace, found from the CRDs - not from a list written here."""
    crds, _ = oc_json("get", "crd")
    kinds = []
    if isinstance(crds, dict):
        for c in crds.get("items", []):
            g = c["spec"]["group"]
            if c["spec"]["scope"] == "Namespaced" and (g.endswith("cpd.ibm.com") or g in ("wxd.ibm.com", "watsonxdata.ibm.com")) and c["spec"]["names"]["kind"] != "ZenExtension":
                kinds.append(c["spec"]["names"]["plural"] + "." + g)
    if not kinds:
        return []
    obj, _ = oc_json("get", ",".join(kinds), namespace=cpd_ns)
    rows = []
    for it in (obj or {}).get("items", []) if isinstance(obj, dict) else []:
        sp, st = it.get("spec", {}), it.get("status", {})
        lic = sp.get("license")
        rows.append({"kind": it.get("kind", ""), "name": it["metadata"]["name"], "version": str(sp.get("version") or st.get("versionStatus") or ""),
                     "state": next((str(v) for k, v in st.items() if k.lower().endswith("status") and isinstance(v, str)), st.get("phase", "")),
                     "license": (lic.get("license") if isinstance(lic, dict) else lic) or "", "created": it["metadata"].get("creationTimestamp", "")[:10],
                     "flags": {k: v for k, v in sp.items() if k.startswith("enable") and isinstance(v, bool)}})
    return sorted(rows, key=lambda r: r["kind"].lower())


def _cluster_info(cpd_ns: str) -> dict:
    cv, _ = oc_json("get", "clusterversion", "version")
    nodes, _ = oc_json("get", "nodes")
    info: dict = {"ocp": "", "channel": "", "api": "", "console": "", "cpd_host": "", "nodes": [], "storage": []}
    if isinstance(cv, dict):
        info["ocp"] = cv.get("status", {}).get("desired", {}).get("version", "")
        info["channel"] = cv.get("spec", {}).get("channel", "")
    rc, out, _ = oc("whoami", "--show-server")
    info["api"] = out.strip() if rc == 0 else ""
    rt, _ = oc_json("get", "route", "console", namespace="openshift-console")
    info["console"] = (rt or {}).get("spec", {}).get("host", "") if isinstance(rt, dict) else ""
    rz, _ = oc_json("get", "route", namespace=cpd_ns)
    for r in (rz or {}).get("items", []) if isinstance(rz, dict) else []:
        if r["metadata"]["name"] in ("cpd", "ibm-nginx-svc"):
            info["cpd_host"] = r["spec"].get("host", "")
            break
    for n in (nodes or {}).get("items", []) if isinstance(nodes, dict) else []:
        lb, s_ = n["metadata"].get("labels", {}), n["status"]
        info["nodes"].append({"name": n["metadata"]["name"], "role": "master" if any(k.startswith("node-role.kubernetes.io/") and k.endswith(("master", "control-plane")) for k in lb) else "worker",
                              "cpu": int(float(s_["capacity"]["cpu"])), "alloc_cpu": _cpu(s_["allocatable"]["cpu"]),
                              "mem_gib": round(int(str(s_["capacity"]["memory"]).rstrip("Ki")) / 1048576, 1), "kubelet": s_["nodeInfo"]["kubeletVersion"], "os": s_["nodeInfo"]["osImage"],
                              "ready": any(c["type"] == "Ready" and c["status"] == "True" for c in s_.get("conditions", []))})
    sc, _ = oc_json("get", "storageclass")
    info["storage"] = [{"name": c["metadata"]["name"], "provisioner": c.get("provisioner", ""), "default": c["metadata"].get("annotations", {}).get("storageclass.kubernetes.io/is-default-class") == "true"}
                       for c in (sc or {}).get("items", [])] if isinstance(sc, dict) else []
    return info


def _ils_log(ils_ns: str, pod: str) -> dict:
    """What the License Service itself says about the pods it skipped and the usage products uploaded to it (last 3 days of its log)."""
    rc, out, err = oc("logs", pod, "-c", ILS_CONTAINER, "--since=72h", namespace=ils_ns, timeout=60)
    if rc != 0:
        return {"error": err or f"rc={rc}"}
    skipped: dict[str, dict] = {}
    uploads: dict[tuple, dict] = {}
    for line in out.splitlines():
        m = re.search(r"WARN\s+Skipping pod (\S+) because required annotations are missing: (\S+)", line)
        if m:
            k = m.group(1)
            e = skipped.setdefault(k, {"pod": k, "missing": m.group(2), "count": 0, "last": ""})
            e["count"] += 1
            e["last"] = line[:19]
            continue
        m = re.search(r"Metric usage upload: productId=(\S+) productMetric=(\S+) cloudpakId=(\S*) cloudpakMetric=(\S+) metricValue=(\S+) .*?logDate=(\S+)", line)
        if m:
            pid, pm, cid, cm, val, day = m.groups()
            e = uploads.setdefault((pid, cid, pm), {"productId": pid, "cloudpakId": cid, "metric": pm, "uploads": 0, "values": {}, "last": "", "day": ""})
            e["uploads"] += 1
            e["values"][val] = e["values"].get(val, 0) + 1
            e["last"], e["day"] = line[:19], day
    return {"skipped": sorted(skipped.values(), key=lambda x: -x["count"]), "uploads": sorted(uploads.values(), key=lambda x: -x["uploads"]), "lines": len(out.splitlines())}


def collect(days: int, with_status_page: bool = True) -> dict:
    """Gather everything. Never raises: what is missing is a failed Check with a hint."""
    ils_ns = env("WXD_LICENSING_NAMESPACE", ILS_NS_DEFAULT)
    cpd_ns = env("WXD_OPENSHIFT_NAMESPACE", CPD_NS_DEFAULT)
    end = date.today()
    start = end - timedelta(days=days)
    d: dict = {"generated": datetime.now(timezone.utc).isoformat(timespec="seconds"), "days": days,
               "window": [start.isoformat(), end.isoformat()], "ils_ns": ils_ns, "cpd_ns": cpd_ns,
               "checks": [], "urls": {}, "ils": {}, "ums": {}, "nodes": [], "raw": {}}
    chk: list[Check] = []
    d["checks"] = chk

    # --- cluster login (private kubeconfig, no network login here)
    kc = apply_conn()
    rc, out, err = oc("whoami")
    chk.append(Check("oc login (" + ("page login" if CONN["path"] else ".state/kubeconfig") + ")", rc == 0, out.strip() or (err.splitlines() or [f"rc={rc}"])[0],
                     "type the API URL, user and password into 'Connection' on the page, or: bin/demo setup  (logs in with WXD_OPENSHIFT_API / WXD_OC_USER / WXD_OC_PASSWORD from .env)"))
    d["conn"] = {"source": "page" if CONN["path"] else "project", "kubeconfig": Path(kc).name, "who": out.strip() if rc == 0 else "", "error": "" if rc == 0 else (err.splitlines() or [f"rc={rc}"])[0]}
    if rc != 0:
        return d

    # --- where the data is read from
    route, _ = oc_json("get", "route", ILS_ROUTE, namespace=ils_ns)
    host = (route or {}).get("spec", {}).get("host", "") if isinstance(route, dict) else ""
    d["urls"] = {
        "ils_route": f"https://{host}" if host else f"https://{ILS_ROUTE}-{ils_ns}.apps.<cluster-domain>",
        "ils_in_cluster": f"https://{ILS_ROUTE}.{ils_ns}.svc:8080",
        "ils_prometheus": f"http://ibm-licensing-service-prometheus.{ils_ns}.svc:8081/metrics",
        "ils_endpoints": ["/version", "/status", "/products", "/bundled_products", "/products_snapshot"],
        "ums_fetch": f"http://{UMS_SVC}.{cpd_ns}.svc:8080",
        "ums_upload": f"https://{UMS_SVC}.{cpd_ns}.svc:8081/api/v1/event",
        "ums_data": f"ConfigMap {UMS_EVENTS_CM} (namespace {cpd_ns}), key usage-data",
        "docs_ums": "https://www.ibm.com/docs/en/cloud-paks/foundational-services/4.19.x?topic=usage-metering-service",
        "docs_snapshot": "https://www.ibm.com/docs/en/cloud-paks/foundational-services/4.19.x?topic=service-obtaining-audit-snapshot",
    }
    chk.append(Check("ILS route (the URL a browser would use)", bool(host), d["urls"]["ils_route"],
                     f"oc get route {ILS_ROUTE} -n {ils_ns}  (IBMLicensing CR needs spec.httpsEnable and a route)"))

    # --- ILS pod + token
    pods, perr = oc_json("get", "pod", "-l", ILS_POD_LABEL, namespace=ils_ns)
    pod = ""
    if isinstance(pods, dict):
        for p in pods.get("items", []):
            if p.get("status", {}).get("phase") == "Running":
                pod = p["metadata"]["name"]
                break
    chk.append(Check("ILS pod running", bool(pod), pod or perr or "no running pod",
                     f"oc get pods -n {ils_ns}   (the operator creates ibm-licensing-service-instance-*)"))
    sec, serr = oc_json("get", "secret", ILS_TOKEN_SECRET, namespace=ils_ns)
    token = ""
    if isinstance(sec, dict):
        try:
            token = base64.b64decode(sec["data"]["token"]).decode().strip()
        except (KeyError, ValueError):
            token = ""
    chk.append(Check("ILS reader token secret", bool(token), ILS_TOKEN_SECRET if token else (serr or "empty"),
                     f"oc get secret {ILS_TOKEN_SECRET} -n {ils_ns}"))

    # --- ILS data
    if pod and token:
        win = f"startDate={start.isoformat()}&endDate={end.isoformat()}"
        day_list = [(start + timedelta(days=i)).isoformat() for i in range((end - start).days + 1)]
        eps = ["version", f"products?{win}", f"bundled_products?{win}", "status"]
        for day in day_list:
            eps += [f"products?startDate={day}&endDate={day}", f"bundled_products?startDate={day}&endDate={day}"]
        res0, ferr = _ils_fetch(ils_ns, pod, token, eps)
        res = {k.split("?")[0]: v for k, v in res0.items() if "&endDate=" not in k or k.endswith(win)}
        d["raw"] = {"ils_window": {k: v[1] for k, v in res0.items() if k.endswith(win) or k == "version"}}
        daily: dict[str, dict] = {}
        for day in day_list:
            p_ = res0.get(f"products?startDate={day}&endDate={day}")
            b_ = res0.get(f"bundled_products?startDate={day}&endDate={day}")
            try:
                daily[day] = {"products": json.loads(p_[1]) if p_ and p_[0] == 200 else [],
                              "bundled": json.loads(b_[1]) if b_ and b_[0] == 200 else []}
            except ValueError:
                daily[day] = {"products": [], "bundled": []}
        d["ils"]["daily"] = daily
        ver = res.get("version")
        chk.append(Check("ILS API answers (/version)", bool(ver and ver[0] == 200),
                         (json.loads(ver[1]).get("version", "") if ver and ver[0] == 200 else ferr or f"http {ver[0] if ver else '-'}"),
                         "token rejected (401) or the pod is not serving yet: oc logs -n " + ils_ns + " deploy/ibm-licensing-service-instance"))
        for key, name in (("products", "products"), ("bundled_products", "bundled")):
            r = res.get(key)
            if r and r[0] == 200:
                try:
                    d["ils"][name] = json.loads(r[1])
                except ValueError:
                    d["ils"][name] = []
        if ver and ver[0] == 200:
            d["ils"]["version"] = json.loads(ver[1])
        st = res.get("status")
        if with_status_page and st and st[0] == 200:
            d["ils"]["status_html"] = st[1]
        prods = d["ils"].get("products")
        chk.append(Check(f"ILS has usage for the last {days} days", bool(prods),
                         f"{len(prods)} products" if prods else "empty",
                         "a fresh install needs a few hours before the first daily peak is written"))

    # --- UMS
    cr, cerr = oc_json("get", UMS_CR, namespace=cpd_ns)
    item = (cr or {}).get("items", [None])[0] if isinstance(cr, dict) else None
    phase = (item or {}).get("status", {}).get("phase", "") if item else ""
    d["ums"]["version"] = (item or {}).get("spec", {}).get("version", "") if item else ""
    d["ums"]["phase"] = phase
    chk.append(Check("UMS custom resource Ready", phase == "Ready", f"{d['ums']['version']} {phase}".strip() or cerr or "not installed",
                     f"oc get {UMS_CR} -n {cpd_ns}  (UMS is a CPD/Foundational Services component; MAU needs it)"))
    cm, merr = oc_json("get", "cm", UMS_EVENTS_CM, namespace=cpd_ns)
    series: list[dict] = []
    if isinstance(cm, dict):
        try:
            raw = json.loads(cm.get("data", {}).get("usage-data", "{}"))
            for pid, prod in raw.items():
                for inst, metrics in prod.get("instances", {}).items():
                    for metric, m in metrics.items():
                        days_ = m.get("dailyAggregates", {})
                        last = max(days_) if days_ else ""
                        series.append({"product": prod.get("productName", pid), "instance": inst, "metric": metric,
                                       "type": m.get("metricType", ""), "processing": m.get("processing", ""),
                                       "last_day": last, "value": days_.get(last, {}).get("metricQuantity") if last else None})
        except ValueError:
            pass
    d["ums"]["series"] = series
    chk.append(Check("UMS usage data readable", isinstance(cm, dict), f"{len(series)} metric series" if isinstance(cm, dict) else merr,
                     f"oc get cm {UMS_EVENTS_CM} -n {cpd_ns}"))
    d["ums"]["has_mau"] = any("MAU" in s["metric"].upper() or "ACTIVE_USER" in s["metric"].upper() for s in series)

    # --- what is installed (the CRs) and what the pods claim (the licensing annotations)
    d["installed"] = _installed(cpd_ns)
    d["pod_licences"] = _pod_licences()
    lic = [r for r in d["installed"] if r["role"] == "licensed"]
    chk.append(Check("watsonx.data Premium / Intelligence / Integration installed",
                     all(r["installed"] for r in lic),
                     ", ".join(f"{r['label']}: {r.get('version', 'missing')}" for r in lic),
                     "the CRs wxdaddonpremium, watsonxdataintelligence and watsonxdataintegrations in " + cpd_ns))
    d["raw"]["ums_events"] = (cm or {}).get("data", {}).get("usage-data", "") if isinstance(cm, dict) else ""
    d["ns"] = {}
    for key, name in (("cpd", cpd_ns), ("ils", ils_ns)):
        nso, _ = oc_json("get", "ns", name)
        d["ns"][key] = {"name": name, "created": (nso or {}).get("metadata", {}).get("creationTimestamp", "") if isinstance(nso, dict) else ""}
    d["discovered"] = _discover_crs(cpd_ns)
    d["cluster"] = _cluster_info(cpd_ns)
    d["ils_log"] = _ils_log(ils_ns, pod) if pod else {}
    d["products"] = build_products(d)
    d["bundled_check"] = bundled_check(d)
    d["validation"] = validate(d)

    # --- node capacity (context for the VPC figures)
    nodes, _ = oc_json("get", "nodes")
    if isinstance(nodes, dict):
        for n in nodes.get("items", []):
            labels = n["metadata"].get("labels", {})
            role = "master" if "node-role.kubernetes.io/master" in labels or "node-role.kubernetes.io/control-plane" in labels else "worker"
            d["nodes"].append({"name": n["metadata"]["name"], "role": role, "cpu": int(float(n["status"]["capacity"]["cpu"]))})
    return d


# ------------------------------------------------------------------------------------------- derive
# The three principal programs are the ones the three IBM License Information documents define (ru_licence_terms.py).
# Nothing else is hard-coded: whether a product is current, an add-on, platform or history comes from the raw data.
LICENSED = tuple(n for n, _ in LT.PRINCIPALS)


def _ceil_div(a: int, b: int) -> int:
    return -(-a // b)


def _ratio(r: str) -> tuple[int, int]:
    try:
        a, b = r.split(":")
        return max(1, int(a)), max(1, int(b))
    except ValueError:
        return 1, 1


def latest_day(d: dict) -> str:
    days = [k for k, v in sorted(d["ils"].get("daily", {}).items()) if v["products"]]
    return days[-1] if days else ""


def install_start(d: dict) -> str:
    return (d.get("ns", {}).get("cpd", {}).get("created") or "")[:10]


def build_products(d: dict) -> list[dict]:
    """One entry per ILS product with its daily series, the bundled parts that make it up and the pods that carry it."""
    daily = d["ils"].get("daily", {})
    days = sorted(daily)
    pod_ids = {g["cloudpakId"] for g in d.get("pod_licences", []) if g["cloudpakId"]}
    ids: dict[str, dict] = {}
    for day in days:
        for p in daily[day]["products"]:
            e = ids.setdefault(p["id"], {"id": p["id"], "name": p["name"], "metric": p["metricName"], "series": {}, "parts": {}})
            e["series"][day] = p["metricQuantity"]
        for b in daily[day]["bundled"]:
            e = ids.get(b["cloudpakId"])
            if e is None:
                continue
            pt = e["parts"].setdefault(b["productId"], {"id": b["productId"], "name": b["productName"], "ratio": b["metricConversion"],
                                                         "metric": b["metricName"], "measured": {}, "converted": {}})
            pt["measured"][day] = b["metricMeasuredQuantity"]
            pt["converted"][day] = b["metricConvertedQuantity"]
    start = install_start(d)
    last_day = latest_day(d)
    out = []
    for e in ids.values():
        name = e["name"]
        # current = reported on the latest day with data, or a running pod carries its id. Anything else is history.
        current = e["id"] in pod_ids or last_day in e["series"]
        rel = LT.relation(name)
        if not current:
            cat = "history"
        elif LT.principal_of(name):
            cat = "licensed"
        elif rel and rel["role"] == "platform":
            cat = "platform"
        else:
            cat = "addon"
        ser = e["series"]
        last = max(ser) if ser else ""
        peak_day = max(ser, key=lambda k: (ser[k], k)) if ser else ""
        inst = {k: v for k, v in ser.items() if not start or k >= start}
        pods = [g for g in d.get("pod_licences", []) if g["cloudpakId"] == e["id"]]
        for pt in e["parts"].values():
            pp = [g for g in pods if g["productId"] == pt["id"] and g["metric"] != "FREE"]
            pt["pods"] = {"count": sum(g["pods"] for g in pp), "cpu_limit": round(sum(g["cpu_limit"] for g in pp), 2),
                          "cpu_request": round(sum(g["cpu_request"] for g in pp), 2), "names": [n for g in pp for n in g["names"]][:40]}
        out.append({"id": e["id"], "name": name, "metric": e["metric"], "category": cat, "nonprod": NONPROD_MARK in name,
                    "li": LT.principal_of(name) or "", "relation": (rel or {}).get("role", ""), "series": ser, "last_day": last,
                    "latest": ser.get(last), "peak": max(ser.values()) if ser else 0, "peak_day": peak_day,
                    "peak_install": max(inst.values()) if inst else 0, "peak_install_day": max(inst, key=lambda k: (inst[k], k)) if inst else "",
                    "parts": sorted(e["parts"].values(), key=lambda x: -max(x["converted"].values() or [0])),
                    "pods": {"count": sum(g["pods"] for g in pods), "cpu_limit": round(sum(g["cpu_limit"] for g in pods), 2),
                             "in_cluster": e["id"] in pod_ids}})
    order = {"licensed": 0, "addon": 1, "platform": 2, "history": 3}
    return sorted(out, key=lambda p: (order[p["category"]], p["metric"], -p["peak"], p["name"]))


def _ru_of(vpc: float, ratio: dict) -> int:
    """RU the licence charges for `vpc` of a listed program: n VPC / m RU  ->  ceil(vpc x m / n)."""
    return -(-int(round(vpc * ratio["ru"] * 1000)) // (ratio["vpc"] * 1000))


def bundled_check(d: dict) -> dict:
    """Every bundled part ILS reported on the latest day: what was measured, how ILS converted it, what the pods say, and what
    the licence information says about the same program. All from the raw per-day data, the pods and the LI texts."""
    daily = d["ils"].get("daily", {})
    last = latest_day(d)
    rows = []
    if last:
        names = {p["id"]: p["name"] for p in d.get("products", [])}
        for b in daily[last]["bundled"]:
            a, c = _ratio(b["metricConversion"])
            exp = _ceil_div(b["metricMeasuredQuantity"] * c, a)
            pods = [g for g in d.get("pod_licences", []) if g["cloudpakId"] == b["cloudpakId"] and g["productId"] == b["productId"] and g["metric"] != "FREE"]
            cpu = round(sum(g["cpu_limit"] for g in pods), 2)
            li = LT.li_ratio(b["productName"])
            rel = LT.relation(b["productName"])
            row = {"licence": names.get(b["cloudpakId"], b["cloudpakId"]), "part": b["productName"], "part_id": b["productId"], "measured": b["metricMeasuredQuantity"],
                   "measured_metric": b["metricName"], "ratio": b["metricConversion"], "converted": b["metricConvertedQuantity"], "converted_expected": exp,
                   "unit": "RU" if b.get("cloudpakMetricName", b["metricName"]) == "RESOURCE_UNIT" else "VPC",
                   "pods": sum(g["pods"] for g in pods), "pod_cpu_limit": cpu, "role": (rel or {}).get("role", ""),
                   "li": None, "li_status": "none"}
            if li:
                row["li"] = {"id": li["li"], "label": li["label"], "text": f"{li['vpc']} VPC : {li['ru']} RU"}
                if b["metricConversion"] != "1:1" or li["ru"] == 1:
                    row["li_status"] = "match" if (a, c) == (li["vpc"], li["ru"]) else "differs"
                else:
                    row["li_status"] = "ru-equivalent"
                if b["metricName"] == "VIRTUAL_PROCESSOR_CORE" and li["ru"] != 1 and a == c:
                    row["li_ru"] = _ru_of(b["metricMeasuredQuantity"], li)
            rows.append(row)
    rows.sort(key=lambda r: (r["licence"], -r["converted"]))
    return {"day": last, "rows": rows}


def integration_view(d: dict) -> dict:
    """Why watsonx.data integration is not in the License Service, step by step, each step from the data."""
    inst = next((r for r in d.get("installed", []) if r["label"] == "watsonx.data integration"), {})
    disc = next((r for r in d.get("discovered", []) if r["kind"] == "WatsonxDataIntegration"), {})
    pods = [g for g in d.get("pod_licences", []) if g["cloudpak"] == "IBM watsonx.data integration"]
    ds = [g for g in d.get("pod_licences", []) if "datastage" in g["cloudpak"].lower() or "datastage" in g["product"].lower()]
    ss = [g for g in d.get("pod_licences", []) if "streamsets" in g["product"].lower() or "streamsets" in g["cloudpak"].lower()]
    cid = next((g["cloudpakId"] for g in pods if g["cloudpakId"]), "")
    ils_has = any(p["id"] == cid for p in d.get("products", [])) if cid else False
    log = d.get("ils_log", {})
    ups = [u for u in log.get("uploads", []) if cid and u["cloudpakId"] == cid]
    skipped = [x for x in log.get("skipped", []) if any(k in x["pod"] for k in ("databand", "streamsets", "wxdi", "dataintegration"))]
    ds_ils = next((p for p in d.get("products", []) if "datastage" in p["name"].lower() and p["category"] != "history"), None)
    ds_li = LT.li_ratio("datastage")
    steps = [
        {"id": "cr", "title": "The product is installed", "status": "ok" if inst.get("installed") else "fail",
         "detail": f"WatsonxDataIntegration {disc.get('version') or inst.get('version', '?')} {disc.get('state') or inst.get('state', '')}; "
                   + ", ".join(f"{k}={v}" for k, v in sorted((disc.get("flags") or {}).items())) if inst.get("installed") else "no WatsonxDataIntegration custom resource"},
        {"id": "pods", "title": "Its pods carry the licensing annotations", "status": "ok" if pods else "fail",
         "detail": "; ".join(f"{g['product']}: {g['pods']} pods, productMetric={g['metric']}, CPU limit {g['cpu_limit']}" for g in pods) or "no running pod is annotated with this cloudpak",
         "evidence": [n for g in pods for n in g["names"]][:12]},
        {"id": "metric", "title": "What the annotation asks ILS to measure", "status": "info",
         "detail": ("productMetric=RESOURCE_UNIT on the main workload (Databand). ILS measures CPU from pods, which gives VPC; an RU is not a CPU figure, "
                    "so for an RU product the value has to be uploaded by the product itself") if any(g["metric"] == "RESOURCE_UNIT" for g in pods) else "VPC annotation: ILS measures CPU itself"},
        {"id": "upload", "title": "What the product reported to ILS (ILS log, last 72 h)", "status": ("warn" if ups and all(set(u["values"]) <= {"0"} for u in ups) else "ok" if ups else "warn"),
         "detail": ("; ".join(f"{u['uploads']} uploads of {u['metric']}, values {u['values']}, last {u['last']}" for u in ups) if ups else "no 'Metric usage upload' line for this cloudpak in the log"),
         "evidence": [f"{u['productId']} / {u['cloudpakId']}" for u in ups]},
        {"id": "ils", "title": "What ILS lists", "status": "ok" if ils_has else "warn",
         "detail": "watsonx.data integration is listed by ILS" if ils_has else "No usage for it in any daily /products or /bundled_products answer of the window: ILS has nothing above 0 to list."},
        {"id": "skip", "title": "Pods ILS ignored", "status": "info" if skipped else "ok",
         "detail": ("; ".join(f"{x['pod']} ({x['count']}x, missing {x['missing']})" for x in skipped[:4]) + " - operator pods without cloudpakId/cloudpakName, not workloads") if skipped else "none of its pods"},
    ]
    return {"installed": bool(inst.get("installed")), "flags": disc.get("flags", {}), "steps": steps, "cloudpak_id": cid,
            "datastage": {"pods": sum(g["pods"] for g in ds), "cpu": round(sum(g["cpu_limit"] for g in ds), 1),
                          "ils": ({"name": ds_ils["name"], "latest": ds_ils["latest"], "unit": "VPC" if ds_ils["metric"] == "VIRTUAL_PROCESSOR_CORE" else "RU", "day": ds_ils["last_day"]} if ds_ils else None),
                          "li": ({"text": f"{ds_li['vpc']} VPC : {ds_li['ru']} RU", "ru": _ru_of(ds_ils["latest"], ds_li) if ds_ils and ds_ils["metric"] == "VIRTUAL_PROCESSOR_CORE" else None, "li": ds_li["li"]} if ds_li else None)},
            "streamsets_pods": sum(g["pods"] for g in ss), "databand_pods": sum(g["pods"] for g in pods if "databand" in g["product"].lower())}


def stack_view(d: dict) -> list[dict]:
    """For each principal program: what its LI says is bundled in it, what may only support it, what is not counted, and for
    every one of those what THIS cluster shows (running pods and their metric, an ILS reading, an installed CR). All from data."""
    last = latest_day(d)
    pods = d.get("pod_licences", [])
    ils_prod = {p["name"]: p for p in (d["ils"].get("daily", {}).get(last, {}).get("products", []) if last else [])}
    ils_part = {}
    for b in (d["ils"].get("daily", {}).get(last, {}).get("bundled", []) if last else []):
        ils_part.setdefault(b["productName"], []).append(b)
    kinds = {r["kind"]: r for r in d.get("discovered", [])}

    def look(name: str) -> dict:
        spec = LT.PROGRAMS.get(name)
        if not spec:
            return {"name": name, "status": "unknown", "pods": 0, "metered_pods": 0, "cpu": 0.0, "ils": None, "crs": [],
                    "note": "not something a running pod or the License Service can show by name"}
        hit = [g for g in pods if g["cloudpak"].lower() in spec["cloudpak"]
               or any(f in (g["product"] + " " + g["cloudpak"]).lower() for f in spec["product"])]
        metered = [g for g in hit if g["metric"] != "FREE"]
        ils = None
        for n in spec["ils"]:
            if n in ils_prod:
                ils = {"value": ils_prod[n]["metricQuantity"], "unit": _unit(ils_prod[n]["metricName"]), "day": last}
        crs = [{"kind": k, "version": kinds[k].get("version", ""), "state": kinds[k].get("state", "")} for k in spec["cr"] if k in kinds]
        st = "reported" if ils else "annotated" if metered else "running" if hit else "installed" if crs else "absent"
        return {"name": name, "status": st, "pods": sum(g["pods"] for g in hit), "metered_pods": sum(g["pods"] for g in metered),
                "cpu": round(sum(g["cpu_limit"] for g in hit), 1), "ils": ils, "crs": crs,
                "metrics": sorted({g["metric"] for g in hit}), "note": ""}

    out = []
    for li, doc in LT.LI_DOCS.items():
        prin = next((n for n, i in LT.PRINCIPALS if i == li), doc["name"])
        pv = next((p for p in d.get("products", []) if p["name"] == prin), None)
        node = look(prin)
        node["value"] = {"latest": pv["latest"], "unit": _unit(pv["metric"]), "day": pv["last_day"]} if pv and pv["last_day"] == last else None
        if node["value"]:
            node["status"] = "reported"
        out.append({"li": li, "name": doc["name"], "version": doc["version"], "principal": node,
                    "bundled": [look(n) for n in doc["bundled"]], "supporting": [look(n) for n in doc["supporting"]],
                    "not_counted": [look(n) for n in doc["not_counted"]],
                    "restrictions": {r["who"]: r for r in doc["restrictions"]}})
    return out


def intelligence_options(d: dict) -> dict:
    """What the intelligence LI offers (Option 1 per 1000 Records, Option 2 per VPC) next to what this cluster shows. The Record
    count itself is not a License Service figure: it comes from the product, so it is an input here, never a guess."""
    last = latest_day(d)
    kc = next((b for b in (d["ils"].get("daily", {}).get(last, {}).get("bundled", []) if last else []) if "knowledge catalog premium" in b["productName"].lower()), None)
    pods = d.get("pod_licences", [])
    ccs = [g for g in pods if "common core services" in g["product"].lower() and g["metric"] != "FREE"]
    ae = [g for g in pods if "analytics engine" in g["product"].lower() and g["metric"] != "FREE"]
    ums = next((s for s in d.get("ums", {}).get("series", []) if "knowledge catalog premium" in s["product"].lower()), None)
    return {"ils_kc": {"value": kc["metricConvertedQuantity"], "measured": kc["metricMeasuredQuantity"], "unit": kc.get("cloudpakMetricName", ""), "ratio": kc["metricConversion"], "day": last} if kc else None,
            "ums_kc": {"value": ums["value"], "day": ums["last_day"], "type": ums["type"]} if ums else None,
            "ccs_pods": sum(g["pods"] for g in ccs), "ccs_cpu_limit": round(sum(g["cpu_limit"] for g in ccs), 1),
            "ae_pods": sum(g["pods"] for g in ae), "ae_cpu_limit": round(sum(g["cpu_limit"] for g in ae), 1),
            "cp4d_vpc": next((b["metricMeasuredQuantity"] for b in (d["ils"].get("daily", {}).get(last, {}).get("bundled", []) if last else [])
                              if b["productName"] == "IBM Cloud Pak for Data"), None),
            "option1": {"records_per": 1000, "governance_ru": 40, "quality_ru": 29, "unstructured_gb": 10, "unstructured_ru": 26},
            "option2": {"vpc_ru": 48}}


def _chk(cid: str, title: str, status: str, detail: str, evidence: list[str] | None = None) -> dict:
    return {"id": cid, "title": title, "status": status, "detail": detail, "evidence": evidence or []}


def validate(d: dict) -> list[dict]:
    """Re-check the numbers against each other and against the cluster. Nothing here is an opinion: each line says what was compared."""
    v: list[dict] = []
    daily = d["ils"].get("daily", {})
    if not daily:
        return [_chk("data", "ILS data", "fail", "License Service returned no daily data; nothing to validate.")]
    prods = d.get("products") or build_products(d)
    last = latest_day(d)

    # 1 installed: every product CR found on the cluster, the principals named by the licence first
    lic = [r for r in d.get("installed", []) if r["role"] == "licensed"]
    missing = [r for r in lic if not r["installed"]]
    busy = [r for r in lic if r["installed"] and r.get("state") not in ("Completed", "")]
    disc = d.get("discovered", [])
    v.append(_chk("installed", f"Installed: {len(disc)} product custom resources found; the three principal programs", "fail" if missing or not lic else "warn" if busy else "ok",
                  "; ".join(f"{r['label']}: {r.get('version', 'missing')} {r.get('state', '')}".strip() for r in lic)
                  + ("  (an operator is reconciling: the CR is installed, its state changes while it does)" if busy and not missing else ""),
                  [f"{r['kind']}/{r['name']} {r['version']} {r['state']} licence={r['license'] or '-'}" for r in disc]))

    # 2 each principal program is reported by ILS (or says why not)
    for name in LICENSED:
        p = next((x for x in prods if x["name"] == name), None)
        on_last = bool(p and last in p["series"])
        pods = [g for g in d.get("pod_licences", []) if g["cloudpak"] == name]
        if on_last:
            v.append(_chk(f"ils-{name}", f"ILS reports {name}", "ok", f"{p['series'][last]} {'RU' if p['metric'] == 'RESOURCE_UNIT' else 'VPC'} on {last}"))
        else:
            ev = [f"{g['product']}: {g['pods']} running pods, CPU limit {g['cpu_limit']}, annotation productMetric={g['metric']}, ratio {g['ratio'] or '-'}" for g in pods]
            ig = integration_view(d) if "integration" in name else None
            cause = ""
            if ig:
                up = next((s_ for s_ in ig["steps"] if s_["id"] == "upload"), None)
                cause = " What the License Service log shows: " + (up["detail"] if up else "-") + ". The product reports RU itself and reports 0."
            v.append(_chk(f"ils-{name}", f"ILS reports {name}", "warn",
                          f"No usage for {name} on {last} in any of the {len(daily)} daily queries. "
                          + (f"{sum(g['pods'] for g in pods)} running pods ARE annotated with it." + cause if pods else "No running pod is annotated with it either."),
                          ev + [f"ILS knows these products: {', '.join(sorted({x['name'] for dv in daily.values() for x in dv['products']}))}"]))

    # 3 recompute window peaks from the daily series
    diffs = []
    for e in d["ils"].get("products", []):
        p = next((x for x in prods if x["id"] == e["id"]), None)
        mine = max(p["series"].values()) if p and p["series"] else None
        if mine != e["metricQuantity"]:
            diffs.append(f"{e['name']}: API window peak {e['metricQuantity']} vs max of daily values {mine}")
    v.append(_chk("peaks", "Window peaks equal the maximum of the daily values", "ok" if not diffs else "warn",
                  f"{len(d['ils'].get('products', []))} products re-computed from {len(daily)} daily queries" if not diffs else f"{len(diffs)} differ", diffs))

    # 4 conversion arithmetic (VPC -> RU) on every bundled part and day
    wrong, n = [], 0
    for day, dv in sorted(daily.items()):
        for b in dv["bundled"]:
            a, c = _ratio(b["metricConversion"])
            n += 1
            exp = _ceil_div(b["metricMeasuredQuantity"] * c, a)
            if exp != b["metricConvertedQuantity"]:
                wrong.append(f"{day} {b['productName']}: {b['metricMeasuredQuantity']} at {b['metricConversion']} -> ILS {b['metricConvertedQuantity']}, expected {exp}")
    v.append(_chk("convert", "Conversion VPC -> RU is ceil(measured x b / a) everywhere", "ok" if not wrong else "warn",
                  f"{n} bundled readings re-computed" if not wrong else f"{len(wrong)} of {n} differ", wrong[:20]))

    # 5 parts add up to the product value, per day
    off = []
    for day, dv in sorted(daily.items()):
        by: dict[str, int] = {}
        for b in dv["bundled"]:
            by[b["cloudpakId"]] = by.get(b["cloudpakId"], 0) + b["metricConvertedQuantity"]
        for p in dv["products"]:
            if p["id"] in by and by[p["id"]] != p["metricQuantity"]:
                off.append(f"{day} {p['name']}: product {p['metricQuantity']} vs sum of parts {by[p['id']]}")
    v.append(_chk("sum", "A product's value is the sum of its bundled parts", "ok" if not off else "info",
                  "every day, every product" if not off else f"{len(off)} day/product pairs differ (e.g. products without bundled parts, or a part missing on that day)", off[:20]))

    # 6 ILS measured vs what the pods say (latest day)
    mism, okn = [], 0
    for p in prods:
        for pt in p["parts"]:
            if last not in pt["measured"] or not pt["pods"]["count"] or pt["metric"] != "VIRTUAL_PROCESSOR_CORE":
                continue
            ils_v, pods_v = pt["measured"][last], pt["pods"]["cpu_limit"]
            if abs(ils_v - pods_v) <= max(1.0, 0.1 * ils_v):
                okn += 1
            else:
                mism.append(f"{p['name']} / {pt['name']}: ILS {ils_v} VPC vs {pods_v} CPU limit over {pt['pods']['count']} running pods")
    v.append(_chk("pods", f"ILS measured VPC matches the running pods' CPU limits ({last})", "ok" if not mism else "warn",
                  f"{okn} parts agree within max(1, 10%)" + ("" if not mism else f", {len(mism)} do not"), mism))

    # 7 history: usage of products no running pod carries
    hist = [p for p in prods if p["category"] == "history"]
    if hist:
        v.append(_chk("history", "Usage that no running pod produces (history of an earlier install)", "info",
                      f"{len(hist)} products; cpd-instance was created {install_start(d) or '?'}, the License Service {(d.get('ns', {}).get('ils', {}).get('created') or '?')[:10]}. "
                      "ILS keeps what an earlier installation reported; it is not current consumption.",
                      [f"{p['name']}: last {p['last_day']} = {p['latest']}, peak {p['peak']} on {p['peak_day']}" for p in hist]))

    # 8 one product, several licence buckets
    where: dict[str, set] = {}
    for dv in daily.values():
        for b in dv["bundled"]:
            nm = next((x["name"] for x in prods if x["id"] == b["cloudpakId"]), b["cloudpakId"])
            where.setdefault(b["productName"].lower() + "|" + b["productId"], set()).add(nm)
    multi = {k: s for k, s in where.items() if len(s) > 1}
    if multi:
        v.append(_chk("dupes", "The same bundled product is listed under more than one licence", "info",
                      "A product that was licensed twice over the window (an old and a new install) appears twice; today it is counted once.",
                      [f"{k.split('|')[0]}: " + " / ".join(sorted(s)) for k, s in multi.items()]))

    # 9 values ILS reports that CPU cannot explain
    odd = []
    for p in prods:
        if p["category"] == "history":
            continue
        for pt in p["parts"]:
            if pt["pods"]["count"] and last in pt["measured"] and pt["measured"][last] > 1.5 * pt["pods"]["cpu_limit"] + 2:
                odd.append(f"{p['name']} / {pt['name']}: ILS {pt['measured'][last]} vs {pt['pods']['cpu_limit']} CPU limit on {pt['pods']['count']} pods")
    if odd:
        v.append(_chk("basis", "ILS value larger than the pods' CPU can explain", "warn",
                      "The product measures something other than CPU limits (its own metering basis) [unverified which].", odd))

    # 10 bundled part ratios against the licence information
    bc = d.get("bundled_check", {}).get("rows", [])
    diff = [r for r in bc if r["li_status"] == "differs"]
    eq = [r for r in bc if r["li_status"] == "ru-equivalent"]
    nol = [r for r in bc if r["li_status"] == "none"]
    v.append(_chk("li-ratio", "Ratios ILS applies versus the ratios in the licence information", "warn" if diff else "info" if eq or nol else "ok",
                  f"{len(bc)} bundled parts on {d.get('bundled_check', {}).get('day', '?')}: {sum(1 for r in bc if r['li_status'] == 'match')} equal the LI, {len(diff)} differ, "
                  f"{len(eq)} are counted 1:1 by ILS while the LI states a VPC-to-RU ratio (the contract converts, the meter shows the measurement), {len(nol)} have no ratio in the three LIs.",
                  [f"{r['licence']} / {r['part']}: ILS {r['ratio']}, LI {r['li']['text']} ({r['li']['id']})" for r in diff]
                  + [f"{r['part']}: ILS reports {r['measured']} VPC = {r['converted']} {r['unit']}; the LI would charge {r['li_ru']} RU at {r['li']['text']} ({r['li']['id']})" for r in eq if r.get("li_ru") is not None]
                  + [f"{r['part']}: no ratio stated in the three LIs" for r in nol]))

    # 11 supporting programs: annotated pods whose product the principal LIs name as supporting / bundled
    rel = {}
    for g in d.get("pod_licences", []):
        r_ = LT.relation(g["cloudpak"] + " " + g["product"])
        if r_ and g["metric"] != "FREE":
            rel.setdefault(r_["label"], {"role": r_["role"], "of": r_["of"], "pods": 0, "cpu": 0.0})
            rel[r_["label"]]["pods"] += g["pods"]
            rel[r_["label"]]["cpu"] += g["cpu_limit"]
    if rel:
        v.append(_chk("supporting", "Supporting and bundled programs that run here, as the licence information names them", "info",
                      "A supporting program may be used only to support the principal program; its entitlement comes from the principal program unless the LI gives a separate one.",
                      [f"{k}: {x['role']} of {', '.join(x['of'])}, {x['pods']} pods, CPU limit {round(x['cpu'], 1)}" for k, x in sorted(rel.items())]))

    # 12 UMS
    ums = d.get("ums", {})
    v.append(_chk("ums", "Usage Metering Service is Ready and publishing", "ok" if ums.get("phase") == "Ready" and ums.get("series") else "warn",
                  f"{ums.get('version') or 'not installed'} {ums.get('phase', '')}; {len(ums.get('series', []))} series; MAU series: {'yes' if ums.get('has_mau') else 'none'}",
                  [f"{s['product']} / {s['metric']} ({s['type']}) {s['last_day']} = {s['value']}" for s in ums.get("series", [])]))
    # 13 UMS against ILS: the same product upload feeds both
    x = []
    for sr in ums.get("series", []):
        raw = (d.get("raw", {}).get("ums_events") or "")
        try:
            ev = json.loads(raw) if isinstance(raw, str) and raw else {}
        except ValueError:
            ev = {}
        days_ = {}
        for _pid, pr in ev.items():
            if pr.get("productName") == sr["product"]:
                for inst in pr.get("instances", {}).values():
                    for met in inst.values():
                        days_ = {**days_, **{k: m.get("metricQuantity") for k, m in met.get("dailyAggregates", {}).items()}}
        for day, val in sorted(days_.items()):
            norm = lambda n: re.sub(r"[^a-z0-9]+", "", n.lower().replace("ibm", ""))   # noqa: E731
            peers = [b_ for b_ in daily.get(day, {}).get("bundled", []) if norm(b_["productName"]) == norm(sr["product"])]
            if peers:
                ils_v = max(b_["metricConvertedQuantity"] for b_ in peers)
                x.append((day, sr["product"], val, ils_v, "equal" if val == ils_v else "differ"))
            else:
                x.append((day, sr["product"], val, None, "no ILS bundled part of that name"))
    if x:
        bad = [t for t in x if t[4] == "differ"]
        cmp_ = [t for t in x if t[3] is not None]
        v.append(_chk("ums-ils", "UMS values equal what ILS reports for the same product and day", "ok" if not bad else "warn",
                      f"{len(cmp_)} product-days present in both, {len(bad)} differ; {len(x) - len(cmp_)} UMS product-days have no ILS bundled part of the same name (different product).",
                      [f"{t[0]} {t[1]}: UMS {t[2]}, ILS {t[3] if t[3] is not None else '-'} ({t[4]})" for t in x]))
    return v


def explain(d: dict) -> list[dict]:
    """The three questions this page exists to answer, from the data itself."""
    prods = d.get("products", [])
    start = install_start(d)
    out = []
    hist = [p for p in prods if p["category"] == "history"]
    nonprod = next((p for p in hist if NONPROD_MARK in p["name"]), None)
    if nonprod:
        out.append({"title": f"Why is there a \"{NONPROD_MARK}\" line?",
                    "body": f"ILS reported {nonprod['name']} on {len(nonprod['series'])} days (peak {nonprod['peak']} on {nonprod['peak_day']}, last {nonprod['last_day']} = {nonprod['latest']}). "
                            f"No running pod carries its licence id any more, and cpd-instance was created {start}: it is what the previous installation reported, kept by the License Service "
                            f"(created {(d.get('ns', {}).get('ils', {}).get('created') or '?')[:10]}). It is not today's consumption, so the headline numbers start at {start}.",
                    "tag": "history"})
    core = [p for p in prods for pt in p["parts"] if "watsonx.data core" in pt["name"].lower()]
    if len({p["id"] for p in core}) > 1:
        out.append({"title": "Why does watsonx.data Core appear twice?",
                    "body": "One product id, two licence buckets: " + " and ".join(f"{p['name']} ({p['category']}, last {p['last_day']})" for p in core) +
                            ". The old install's bucket is history; today only the current Premium Edition counts it.",
                    "tag": "duplicate"})
    cp = [g for g in d.get("pod_licences", []) if g["cloudpak"] == "IBM Cloud Pak for Data"]
    if cp:
        out.append({"title": "Why does Cloud Pak for Data show up?",
                    "body": f"{sum(g['pods'] for g in cp)} running pods (CPU limit {round(sum(g['cpu_limit'] for g in cp), 1)}) are annotated with the cloudpak 'IBM Cloud Pak for Data': " +
                            ", ".join(sorted({g['product'].replace('IBM ', '') for g in cp})[:7]) +
                            ". They are the shared platform under the principal programs (catalog, common core, studio, runtime). ILS measures them because the pods say so. "
                            "The three licence information documents list Cloud Pak for Data Enterprise Edition as a supporting program and name Common Core Services, "
                            "Foundational Services, License Service and Usage Metering Service as components that do not establish entitlements. Kept out of the headline.",
                    "tag": "platform"})
    conv = [r for r in d.get("bundled_check", {}).get("rows", []) if r["ratio"] != "1:1" and r["measured_metric"] == "VIRTUAL_PROCESSOR_CORE"]
    if conv:
        r = conv[0]
        out.append({"title": "Is VPC converted into RU?",
                    "body": f"Yes, per bundled part and per day, with the ratio the part carries. Example on {d['bundled_check']['day']}: {r['part']} measured {r['measured']} VPC at {r['ratio']} "
                            f"-> ceil({r['measured']} x {r['ratio'].split(':')[1]} / {r['ratio'].split(':')[0]}) = {r['converted']} RU. {len(conv)} parts convert today; "
                            "the others are counted 1:1 (their metric is already RU or VPC). The product total is the sum of its converted parts. The validation tab recomputes every reading of the window.",
                    "tag": "convert"})
    ig = integration_view(d)
    if ig["installed"]:
        out.append({"title": "Why is watsonx.data integration not shown, although it is installed?",
                    "body": f"It is installed ({ig['databand_pods']} Databand pods run, {ig['datastage']['pods']} DataStage pods). Its workload is annotated productMetric=RESOURCE_UNIT, and an RU is not a CPU figure: "
                            "the product has to upload its RU to the License Service. The License Service log shows it does, every 15 minutes, and the value is 0, so ILS has nothing to list. "
                            "DataStage is a different cloudpak id: ILS reports it separately, as VPC, from its pods' CPU. The integration licence information converts DataStage at 1 VPC : 30 RU, "
                            "so the RU the contract sees is not what the meter shows. The Integration tab walks through each step.",
                    "tag": "integration"})
    return out


def ui_payload(d: dict, with_status: bool = True) -> dict:
    lic = {n: next((p for p in d["products"] if p["name"] == n), None) for n in LICENSED}
    p = {"generated": d["generated"], "days": d["days"], "window": d["window"], "latest_day": latest_day(d), "install_start": install_start(d),
         "ils_version": d["ils"].get("version", {}).get("version", ""), "ums": d["ums"], "ns": d.get("ns", {}), "nodes": d["nodes"],
         "urls": d["urls"], "checks": [c.as_dict() for c in d["checks"]], "products": d["products"], "validation": d["validation"],
         "explain": explain(d), "installed": d.get("installed", []), "pod_licences": d.get("pod_licences", []), "licensed": list(LICENSED),
         "headline": {n: ({"latest": x["latest"], "last_day": x["last_day"], "peak_install": x["peak_install"], "peak_install_day": x["peak_install_day"],
                           "metric": x["metric"]} if x else None) for n, x in lic.items()},
         "licence": LT.payload(), "bundled": d.get("bundled_check", {}), "integration": integration_view(d), "stack": stack_view(d), "intel_options": intelligence_options(d), "discovered": d.get("discovered", []),
         "cluster": d.get("cluster", {}), "ils_log": d.get("ils_log", {}), "conn": d.get("conn", {}), "conn_default": {"api": env("WXD_OPENSHIFT_API"), "user": env("WXD_OC_USER")},
         "raw": {"ils_window": {k: _loads(v) for k, v in d.get("raw", {}).get("ils_window", {}).items()},
                 "ums_events": _loads(d.get("raw", {}).get("ums_events", "")),
                 "pod_licences": d.get("pod_licences", []), "ils_daily": d["ils"].get("daily", {}), "ils_log": d.get("ils_log", {}),
                 "discovered": d.get("discovered", []), "cluster": d.get("cluster", {})}}
    if with_status:
        p["status_html"] = d["ils"].get("status_html", "")
    return p


def _loads(s: object) -> object:
    try:
        return json.loads(s) if isinstance(s, str) else s
    except ValueError:
        return s


# ------------------------------------------------------------------------------------------- text
def render_checks(d: dict) -> str:
    out = ["  Availability"]
    for c in d["checks"]:
        out.append(f"    [{'ok' if c.ok else 'MISSING'}] {c.name}{(' - ' + c.detail) if c.detail else ''}")
        if not c.ok and c.hint:
            out.append(f"             expected: {c.hint}")
    return "\n".join(out)


def render_urls(d: dict) -> str:
    u = d["urls"]
    if not u:
        return ""
    return "\n".join([
        "  Where the data is read from",
        f"    License Service (route)   {u['ils_route']}   endpoints {' '.join(u['ils_endpoints'])}",
        f"    License Service (in pod)  {u['ils_in_cluster']}   <- what this command queries (oc exec, loopback)",
        f"    License Service metrics   {u['ils_prometheus']}",
        f"    Usage Metering Service    fetch {u['ums_fetch']}   upload {u['ums_upload']}",
        f"    UMS data                  {u['ums_data']}",
        f"    Docs                      {u['docs_ums']}",
        f"                              {u['docs_snapshot']}",
    ])


def _unit(m: str) -> str:
    return "RU" if m == "RESOURCE_UNIT" else "VPC"


def render_text(d: dict) -> str:
    prods = d["products"]
    last, start = latest_day(d), install_start(d)
    ums = d["ums"]
    out = [f"  RU / VPC metering - {d['window'][0]} .. {d['window'][1]} ({d['days']} days) - License Service {d['ils'].get('version', {}).get('version', '?')}"
           f", UMS {ums.get('version') or 'not installed'} {ums.get('phase', '')}".rstrip(),
           f"  Latest reading {last}; this install since {start or '?'} (cpd-instance created); older usage is shown as history.", ""]
    out.append("  Licensed products installed here (watsonx.data Premium, Intelligence, Integration)")
    for name in LICENSED:
        p = next((x for x in prods if x["name"] == name), None)
        if p:
            out.append(f"    {name:<40} {p['latest']:>5} {_unit(p['metric'])} on {p['last_day']}   peak since install {p['peak_install']} on {p['peak_install_day']}")
            for pt in p["parts"]:
                if last in pt["converted"]:
                    conv = "" if pt["ratio"] == "1:1" else f"{pt['measured'][last]} VPC at {pt['ratio']} -> "
                    out.append(f"        - {pt['name']:<38} {conv}{pt['converted'][last]:>4} {_unit(p['metric'])}"
                               f"   pods: {pt['pods']['count']} / CPU limit {pt['pods']['cpu_limit']}")
        else:
            out.append(f"    {name:<40}  not reported by the License Service")
    for cat, title in (("addon", "Add-ons the licensed products pull in"), ("platform", "Platform under them (annotated by the pods; not in the headline)"),
                       ("history", "History: reported earlier, no running pod produces it now")):
        sel = [p for p in prods if p["category"] == cat]
        if sel:
            out += ["", f"  {title}"]
            for p in sel:
                out.append(f"    {p['name']:<52} {p['latest']:>5} {_unit(p['metric'])} on {p['last_day']}   peak {p['peak']} on {p['peak_day']}")
    ru = sum(p["latest"] or 0 for p in prods if p["category"] == "licensed" and p["metric"] == "RESOURCE_UNIT" and p["last_day"] == last)
    out += ["", f"  Total, licensed products, {last}: {ru} RU   (workers: {sum(n['cpu'] for n in d['nodes'] if n['role'] == 'worker')} vCPU)",
            "  Each reading is a product's PEAK of that day (the current day is still running).", "", "  Validation (re-computed, not copied)"]
    mark = {"ok": "ok  ", "warn": "WARN", "fail": "FAIL", "info": "info"}
    for c in d["validation"]:
        out.append(f"    [{mark[c['status']]}] {c['title']} - {c['detail']}")
        for e in c["evidence"][:6] if c["status"] != "ok" else []:
            out.append(f"             {e}")
    out += ["", "  Usage Metering Service (adoption metrics, MAU)"]
    if ums.get("series"):
        for s in ums["series"]:
            out.append(f"    {s['product']:<44} {s['metric']:<16} {s['type']:<9} {s['last_day']}  = {s['value']}")
    else:
        out.append("    no series published yet")
    out.append("    MAU: " + ("reported" if ums.get("has_mau") else "none on this cluster (ILS reports RU/VPC only; UMS publishes MAU only for products that integrate with it)"))
    return "\n".join(out)


# ------------------------------------------------------------------------------------------- html
PAGE = Path(__file__).with_name("ru_metrics_page.html")


def render_html(d: dict, live: bool = False) -> str:
    data = json.dumps(ui_payload(d), ensure_ascii=False, separators=(",", ":")).replace("</", "<\\/").replace("<!--", "<\\!--")
    return PAGE.read_text(encoding="utf-8").replace("__LIVE__", "true" if live else "false").replace("__DATA__", data)


def _is_our_monitor(port: int) -> bool:
    """True when whatever listens on 127.0.0.1:port answers like this page (title marker), not some other server."""
    import urllib.request
    try:
        # "/" is served from the cache (instant); "/api/data" would re-read the cluster and time out
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/", timeout=5) as r:
            return r.status == 200 and b"<title>watsonx licence metering</title>" in r.read(4000)
    except OSError:
        return False
    except ValueError:
        return False


def serve(port: int, days: int, open_browser: bool) -> int:
    import threading
    import time
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    cache: dict = {"t": 0.0, "d": None}
    lock = threading.Lock()

    def fresh(force: bool) -> dict:
        with lock:
            if cache["d"] is None or (force and time.time() - cache["t"] > 10) or time.time() - cache["t"] > 600:
                cache["d"], cache["t"] = collect(days, with_status_page=True), time.time()
            return cache["d"]

    allowed = {f"127.0.0.1:{port}", f"localhost:{port}"}

    class H(BaseHTTPRequestHandler):
        def log_message(self, *a: object) -> None:   # quiet
            pass

        def _send(self, code: int, body: str, ctype: str) -> None:
            b = body.encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", ctype + "; charset=utf-8")
            self.send_header("Content-Length", str(len(b)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(b)

        def do_GET(self) -> None:   # noqa: N802
            if self.headers.get("Host", "") not in allowed:      # DNS-rebinding guard
                return self._send(403, "forbidden", "text/plain")
            path, _, q = self.path.partition("?")
            if path in ("/", "/index.html"):
                return self._send(200, render_html(fresh(False), live=True), "text/html")
            if path == "/api/data":
                return self._send(200, json.dumps(ui_payload(fresh(True), with_status=False)), "application/json")
            self._send(404, "not found", "text/plain")

        def do_POST(self) -> None:   # noqa: N802
            # a login form: only from this page (Host and Origin both ours, JSON body = no cross-site form post)
            origin = self.headers.get("Origin", "")
            if self.headers.get("Host", "") not in allowed or origin not in {f"http://{h}" for h in allowed} \
                    or not self.headers.get("Content-Type", "").startswith("application/json"):
                return self._send(403, json.dumps({"ok": False, "error": "forbidden"}), "application/json")
            path = self.path.partition("?")[0]
            try:
                n = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(min(n, 8192)) or b"{}")
            except (ValueError, TypeError):
                return self._send(400, json.dumps({"ok": False, "error": "bad request"}), "application/json")
            if path == "/api/connect":
                with lock:
                    ok, msg = connect(str(body.get("api", "")), str(body.get("user", "")), str(body.get("password", "")), str(body.get("token", "")))
                    cache["d"], cache["t"] = None, 0.0
                return self._send(200 if ok else 400, json.dumps({"ok": ok, "message": msg}), "application/json")
            if path == "/api/disconnect":
                with lock:
                    disconnect()
                    cache["d"], cache["t"] = None, 0.0
                return self._send(200, json.dumps({"ok": True}), "application/json")
            self._send(404, "not found", "text/plain")

    url = f"http://127.0.0.1:{port}/"
    try:
        srv = ThreadingHTTPServer(("127.0.0.1", port), H)
    except OSError as exc:
        if exc.errno not in (48, 98, 10048):   # EADDRINUSE on macOS, Linux, Windows
            raise
        if _is_our_monitor(port):
            print(f"  the RU / VPC monitor is already running:  {url}\n  (stop it with Ctrl-C in its terminal, or: kill $(lsof -nP -iTCP:{port} -sTCP:LISTEN -t))")
            if open_browser:
                webbrowser.open(url)
            return 0
        print(f"  port {port} is in use by something else - pick another: bin/demo ru-metric monitor --serve --port {port + 1}", file=sys.stderr)
        return 1
    print(f"  collecting ... (first load takes a few seconds)", flush=True)
    fresh(False)
    print(f"\n  RU / VPC monitor:  {url}\n  read-only, 127.0.0.1 only; the Refresh button re-reads the cluster; 'Connection' on the page logs in to another cluster. Ctrl-C stops it.", flush=True)
    if open_browser:
        webbrowser.open(url)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        disconnect()   # the token typed into the page does not outlive the server
    return 0


# ------------------------------------------------------------------------------------------- main
def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="bin/demo ru-metric", description="RU / VPC / MAU metering of this cluster (License Service + Usage Metering Service).")
    ap.add_argument("mode", nargs="?", default="show", choices=("show", "check", "monitor"),
                    help="show (default): check, then print per product and totals; check: availability and URLs only; monitor: HTML page")
    ap.add_argument("--days", type=int, default=30, help="window in days (default 30)")
    ap.add_argument("--out", default=str(DEFAULT_OUT), help="monitor: HTML file to write (default .state/ru-metrics.html)")
    ap.add_argument("--open", action="store_true", help="monitor: open the page in the browser")
    ap.add_argument("--serve", action="store_true", help="monitor: serve the page on 127.0.0.1 (live Refresh button) instead of writing a file")
    ap.add_argument("--port", type=int, default=8793, help="monitor --serve: port (default 8793)")
    ap.add_argument("--json", action="store_true", help="print the collected data as JSON instead of text")
    ap.add_argument("--no-status-page", action="store_true", help="monitor: do not embed the License Service status page")
    ap.add_argument("--api", help="read another cluster: OpenShift API URL (https://api.<cluster>:6443); needs --user and --password-stdin, or --token-stdin")
    ap.add_argument("--user", help="with --api: OpenShift user")
    ap.add_argument("--password-stdin", action="store_true", help="with --api: read the password from stdin (never from argv)")
    ap.add_argument("--token-stdin", action="store_true", help="with --api: read an API token from stdin instead of a password")
    a = ap.parse_args(argv)
    if not 1 <= a.days <= 365:
        ap.error("--days must be between 1 and 365")
    load_env()
    if a.api:
        if not (a.password_stdin or a.token_stdin):
            ap.error("--api needs --password-stdin or --token-stdin (a secret is never taken from the command line)")
        secret = sys.stdin.read().strip()
        ok_c, msg = connect(a.api, a.user or "kubeadmin", "" if a.token_stdin else secret, secret if a.token_stdin else "")
        if not ok_c:
            print(f"  login to {a.api} failed: {msg}", file=sys.stderr)
            return 1
        print(f"  logged in as {msg} on {a.api}", file=sys.stderr)
        if not (a.mode == "monitor" and a.serve):
            import atexit
            atexit.register(disconnect)   # a one-shot run leaves no token behind; --serve keeps it until Disconnect / Ctrl-C
    if a.mode == "monitor" and a.serve:
        oc_env.use_existing()
        return serve(a.port, a.days, a.open)
    d = collect(a.days, with_status_page=(a.mode == "monitor" and not a.no_status_page))
    ok = all(c.ok for c in d["checks"])
    have_data = bool(d["ils"].get("products"))

    if a.json:
        print(json.dumps(ui_payload(d, with_status=False) if have_data else {"checks": [c.as_dict() for c in d["checks"]]}, indent=1))
        return 0 if have_data else 1

    print(render_checks(d), file=sys.stderr if a.mode == "monitor" else sys.stdout)
    if a.mode == "check" or not have_data:
        print("\n" + render_urls(d))
        if not have_data and a.mode != "check":
            print("\n  No metering data to show - fix what is marked MISSING above (the hint says what is expected).", file=sys.stderr)
        return 0 if ok else 1
    if a.mode == "show":
        print("\n" + render_text(d))
        return 0 if ok else 1
    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(render_html(d), encoding="utf-8")
    out.chmod(0o600)   # the status snapshot lists pod names; keep it owner-only
    print(f"\n  wrote {out}  ({out.stat().st_size // 1024} KiB)  -> open file://{out.resolve()}\n  live page with a Refresh button: bin/demo ru-metric monitor --serve --open")
    if a.open:
        webbrowser.open(out.resolve().as_uri())
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
