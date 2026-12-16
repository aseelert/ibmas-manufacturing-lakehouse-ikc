#!/usr/bin/env python3
"""preflight.py — "is everything the chain needs actually there?" (read-only)

`bin/demo preflight [--stages a,b] [--only SECTION] [--strict] [--plan]`
`bin/demo status`  is its own dashboard now: scripts/setup/status_dashboard.py
                  (this file's `--only state` section is one of its sections)
`preflight.py --doctor`  read-only environment doctor (see below)

Nothing is created, rotated or emitted: every probe is a file test, a version
query or an HTTP GET.

Sections (--only NAME)
  prereq    tools · container runtime (docker/OrbStack/podman) · Python packages in
            .venv · files each selected stage needs · input data · .env keys
  cpd       host reachable, API key authenticates, Presto engine present
  lineage   Marquez (local or remote) and Manta, probed the way dbt_env.sh probes them
  docker    each compose service: running / completed / missing
  plan      what the run will emit where, per backend
  state     last recorded result per stage (logs/run-history.jsonl) + how to redo it
  --plan    prereq + lineage + docker + plan  (what `run-all --list` prints)

"Created by setup": when the `setup` stage is part of the run, a missing .venv,
cpdctl, certs, packages or derived .env key is reported as `~ will be created by
setup`, not as a blocker — a first run on an empty checkout must be able to pass.
Without `setup` in --stages the same item blocks.

--doctor     read-only: .env placeholders · watsonx_data/instance_details.json vs .env ·
             CA certificate presence/validity · API-key -> token (the get_token.py
             authorize call, without its key rotation or .env writes) · container
             runtime. Every warning prints the exact fix; always exits 0.

--setup-gate [setup args]   internal: step 0 of `bin/demo setup` (scripts/cli/setup.sh).
             Every input setup needs — a Python >= 3.10 for .venv, .env and its login
             keys, `oc` when setup logs in, the Presto connection JSON — checked in about
             a second, BEFORE venv/pip/cpdctl. Same rules as the "setup inputs" lines of
             the prereq section, so preflight says NOT READY exactly when setup would stop.
             Exit 1 with one list of everything missing. Network: one TCP connect to
             WXD_OPENSHIFT_API when setup will log in (5 s cap); never docker.

Severity     required -> exit 1        optional -> warning
Lineage is optional unless --strict (a *configured* backend that is down fails — only
when dbt is in the run, and never a local Marquez the docker stage of the run starts).

TLS goes through scripts/lib/tls.py (the repo's one trust store) and every HTTP probe
through scripts/lib/health.py, so a certificate problem is reported as TLS, not as
"unreachable".

.env is read with inline "# comment" stripping (a hand parse that keeps the
comment turns a valid key into a 401 — see docs/reference/credentials.md).
"""
from __future__ import annotations

import argparse
import base64
import time
import json
import os
import platform
import re
import shutil
import subprocess
import sys
from pathlib import Path
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from lib import health, kafka_probe, tls  # noqa: E402  — shared read-only probes + the one trust store
from lib.names import marquez_namespace  # noqa: E402

tls.init()   # stdlib-safe: truststore only when installed (.venv), else a no-op

COMPOSE_FILE = ROOT / "docker" / "docker-compose.yml"
TIMEOUT = 8

# ── output ───────────────────────────────────────────────────────────────────
_TTY = sys.stderr.isatty() and not os.environ.get("NO_COLOR")
_ASCII = os.environ.get("DEMO_ASCII", "auto") == "1"
_COL = {"ok": "32", "warn": "33", "fail": "31", "skip": "90", "info": "36"}
_ICON = {"ok": "✓", "warn": "!", "fail": "✗", "skip": "-", "info": "·"}
if _ASCII:
    _ICON = {"ok": "OK", "warn": "!!", "fail": "XX", "skip": "--", "info": "  "}


def _c(kind: str, text: str) -> str:
    return f"\033[{_COL[kind]}m{text}\033[0m" if _TTY else text


class Report:
    def __init__(self) -> None:
        self.failed_required: list[str] = []
        self.warnings: list[str] = []

    def section(self, title: str) -> None:
        print(f"\n  {title}", file=sys.stderr)
        print("  " + "─" * 66, file=sys.stderr)

    def line(self, kind: str, name: str, detail: str = "") -> None:
        print(f"  {_c(kind, _ICON[kind])} {name:<34} {detail}", file=sys.stderr)

    def check(self, ok: bool, name: str, detail: str = "", *, required: bool,
              fix: str = "") -> bool:
        if ok:
            self.line("ok", name, detail)
        else:
            self.line("fail" if required else "warn", name, detail)
            if fix:
                print(f"      {_c('info', '→')} {fix}", file=sys.stderr)
            (self.failed_required if required else self.warnings).append(name)
        return ok

    def need(self, ok: bool, name: str, detail: str = "", *, creates: bool,
             setup_in_run: bool, fix: str = "", required: bool = True) -> bool:
        """A prerequisite. `creates`: the setup stage produces it, so on a run that
        includes setup its absence is expected, not a blocker."""
        if ok:
            self.line("ok", name, detail)
            return True
        if creates and setup_in_run:
            self.line("info", name, "~ will be created by the setup stage")
            return False
        return self.check(False, name, detail or "missing", required=required, fix=fix)

    def note(self, text: str) -> None:
        print(f"      {text}", file=sys.stderr)


# ── helpers ──────────────────────────────────────────────────────────────────
def load_env(path: Path) -> dict[str, str]:
    """Parse .env: KEY=VALUE, strip surrounding quotes and ' # inline comment'."""
    env: dict[str, str] = {}
    if not path.is_file():
        return env
    for raw in path.read_text(encoding="utf-8").splitlines():
        s = raw.strip()
        if not s or s.startswith("#") or "=" not in s:
            continue
        s = s.removeprefix("export ").lstrip()
        key, _, val = s.partition("=")
        val = val.strip()
        # quoted (python-dotenv's set_key, or prepare_env for a value bash would expand):
        # unwrap, and drop whatever follows the closing quote — `KEY='a b'  # note`
        end = val.find(val[0], 1) if val[:1] in ("'", '"') else -1
        if end > 0:
            val = val[1:end]
        else:
            val = re.split(r"\s+#", val, maxsplit=1)[0].strip()
        env[key.strip()] = val
    return env


def http(url: str, verify: bool | str, headers: dict[str, str] | None = None
         ) -> tuple[int, str]:
    """GET -> (status, body or error). status 0 = unreachable, -1 = TLS failure.
    `verify` is lib.tls.verify(); lib.health unwraps the URLError urllib puts
    around a certificate error, so a stale CA is never reported as a network fault."""
    p = health.http_probe(url, headers=headers, timeout=TIMEOUT, verify=verify)
    return p.status, (p.body or p.error)


def reach(code: int, err: str = "") -> str:
    """'HTTP 200' / 'TLS failure: ...' / 'unreachable' for one probe result."""
    if code > 0:
        return f"HTTP {code}"
    if code == -1:
        return f"TLS failure ({err.removeprefix('TLS: ')[:90]})"
    return "unreachable"


TLS_FIX = ("CA bundle in WXD_SSL_VERIFY / certs/watsonxdata-ca.pem does not match the cluster's "
           "ingress CA → bin/demo setup (re-writes the CA from the connection JSON)")


def is_local(url: str) -> bool:
    host = (urlparse(url).hostname or "").lower()
    return host in {"localhost", "127.0.0.1", "::1", "host.docker.internal"} \
        or host.startswith("127.")


# ── container runtime ───────────────────────────────────────────────────────
class Runtime:
    """docker (incl. OrbStack / Docker Desktop / Colima) or podman — same choice
    as scripts/cli/runtime.sh: DEMO_CONTAINER_CLI forces one, otherwise the first
    whose daemon answers."""
    bin = ""
    label = ""
    installed: list[str] = []
    compose_ok = False

    @classmethod
    def detect(cls) -> None:
        # one implementation, bounded timeouts: scripts/lib/health.py (also used by
        # `bin/demo status` and the run-all runtime gate)
        p = health.probe_runtime()
        cls.installed, cls.bin, cls.label, cls.compose_ok = p.installed, p.bin, p.label, p.compose


def _run(cmd: list[str], timeout: int = 20) -> subprocess.CompletedProcess:
    try:
        return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    except (OSError, subprocess.TimeoutExpired) as e:
        return subprocess.CompletedProcess(cmd, 127, "", str(e))


def compose(*args: str) -> tuple[int, str]:
    if not Runtime.bin:
        return 1, "no container runtime"
    p = _run([Runtime.bin, "compose", "-f", str(COMPOSE_FILE), *args], timeout=30)
    return p.returncode, p.stdout


# ── what each stage needs ───────────────────────────────────────────────────
STAGES = ["setup", "upload", "ingest", "dbt", "governance", "catalog"]
# run-all stages preflight has no checks for: accepted by --stages (and ignored)
# so `run-all --with docker` / the full stage table never makes preflight error.
EXTRA_STAGES = ["docker", "reporting", "kafka", "spark"]
# every run-all stage in run order — what the State section walks
ALL_STAGES = ["setup", "docker", "upload", "ingest", "dbt", "spark", "kafka", "governance", "catalog", "reporting"]

# files/dirs relative to the repo root
STAGE_FILES: dict[str, list[str]] = {
    "setup": ["requirements.txt", ".env.example", "scripts/setup/prepare_env.py",
              "scripts/setup/get_token.py"],
    "upload": ["scripts/data/upload_assets.py"],
    "ingest": ["scripts/ingest/cpdctl_ingest.py"],
    "dbt": ["01-dbt/dbt_project.yml", "01-dbt/profiles/profiles.yml",
            "01-dbt/macros/generate_schema_name.sql", "01-dbt/models/bronze/bronze_sources.yml",
            "scripts/setup/dbt_env.sh", "scripts/lineage/emit_openlineage.py"],
    "governance": ["governance/ikc/01_categories.csv", "governance/ikc/03_classifications.csv",
                   "governance/ikc/02_business_terms.csv", "governance/ikc/04_data_classes.csv",
                   "governance/ikc/06_rules.csv", "scripts/governance/provision_ikc.py"],
    "catalog": ["scripts/governance/provision_cpd_catalog.py",
                "scripts/governance/document_catalog.py", "01-dbt/models/schema.yml"],
    "spark": ["scripts/spark/submit_job.py", "scripts/spark/check_status.py",
              "02-spark/spark/load_medallion.py", "scripts/lineage/relay_spark_lineage.py"],
    "kafka": ["scripts/spark/submit_job.py", "02-spark/spark/merge_medallion.py",
              "03-kafka/csv_to_kafka.py", "03-kafka/verify_kafka_landing.py"],
}

# .env keys. The three BOOTSTRAP keys are what the user types (.env.example's REQUIRED
# block, plus the Presto JSON file); everything else is derived by the setup stage (oc
# login -> CPD host, instance id, engine, object store, WXD_CPD_PASSWORD ...).
BOOTSTRAP = ["WXD_OPENSHIFT_API", "WXD_OC_USER", "WXD_OC_PASSWORD"]
STAGE_ENV: dict[str, list[str]] = {
    "upload": ["WXD_OBJECT_STORE_ENDPOINT", "WXD_OBJECT_STORE_ACCESS_KEY",
               "WXD_OBJECT_STORE_SECRET_KEY"],
    "ingest": ["WXD_CPD_HOST", "WXD_API_KEY", "WXD_INSTANCE_ID"],
    "dbt": ["WXD_HOST", "WXD_PORT", "WXD_PRESTO_ENGINE_ID", "WXD_API_KEY", "WXD_USER",
            "WXD_INSTANCE_ID", "WXD_SSL_VERIFY"],
    "governance": ["WXD_CPD_HOST", "WXD_API_KEY"],
    "catalog": ["WXD_CPD_HOST", "WXD_API_KEY", "WXD_CPD_PASSWORD"],
}


def stage_env(stage: str) -> list[str]:
    """.env keys a stage needs. dbt/upload/... are listed above; spark and kafka reuse run_card.NEEDS
    (one list for the run card and for preflight, imported lazily: run_card imports this module)."""
    if stage in STAGE_ENV:
        return STAGE_ENV[stage]
    if stage in ("spark", "kafka"):
        try:
            import run_card
            return list(run_card.NEEDS.get(stage, []))
        except Exception:  # noqa: BLE001 - a missing card module must not break preflight
            return []
    return []


def _venv_packages() -> list[tuple[str, str]]:
    """(name, problem) for each requirements.txt entry that is missing / wrong version.
    Runs inside the venv's interpreter so it sees what dbt actually imports."""
    py = ROOT / ".venv/bin/python3"
    code = r"""
import re, sys, json
from importlib import metadata
bad = []
for line in open(sys.argv[1], encoding="utf-8"):
    line = line.split("#", 1)[0].strip()
    m = re.match(r"([A-Za-z0-9_.\-]+)\s*(==|>=|<=|~=|<|>)?\s*([0-9][^,;\s]*)?", line)
    if not m:
        continue
    name, op, ver = m.groups()
    try:
        have = metadata.version(name)
    except metadata.PackageNotFoundError:
        bad.append([name, "not installed"]); continue
    if op == "==" and ver and have != ver:
        bad.append([name, f"{have} installed, {ver} pinned"])
print(json.dumps(bad))
"""
    p = _run([str(py), "-c", code, str(ROOT / "requirements.txt")], timeout=40)
    try:
        return [tuple(x) for x in json.loads(p.stdout)]
    except (json.JSONDecodeError, ValueError):
        return [("requirements.txt", "could not be checked: " + (p.stderr.strip()[:80] or "?"))]


# ── Python for .venv — the same choice scripts/cli/setup.sh makes ───────────
# setup S1: an existing .venv is kept when it runs Python >= 3.10 with pip, else it is
# rebuilt with `pyenv which python3` (when that is >= 3.10) or the first of this ladder
# that is. Keep the two in step (setup.sh: _setup_find_python / _setup_venv_ok).
PY_FLOOR = (3, 10)
PY_LADDER = ["python3.14", "python3.13", "python3.12", "python3.11", "python3.10", "python3"]
PY_FIX = ("install Python >= 3.10: brew install python@3.11 (macOS) · sudo dnf install python3.11 "
          "(RHEL/Rocky) · sudo apt install python3.11 python3.11-venv (Debian/Ubuntu)")


def _py_version(py: str, extra: str = "") -> tuple[int, ...] | None:
    """(major, minor, micro) of an interpreter, None when it does not run (or `extra` fails)."""
    p = _run([py, "-c", f"import sys{extra}; print('%d.%d.%d' % sys.version_info[:3])"], timeout=15)
    try:
        return tuple(int(x) for x in p.stdout.strip().split(".")) if p.returncode == 0 else None
    except ValueError:
        return None


def _v(v: tuple[int, ...] | None) -> str:
    return ".".join(map(str, v)) if v else "?"


def venv_state() -> tuple[str, str]:
    """('ok' | 'missing' | 'broken', detail) for .venv, judged like setup S1."""
    py = ROOT / ".venv/bin/python3"
    if not py.exists():
        return "missing", ""
    v = _py_version(str(py))
    if v is None:
        return "broken", ".venv/bin/python3 does not run"
    if v[:2] < PY_FLOOR:
        return "broken", f".venv is Python {_v(v)} (< 3.10)"
    if _py_version(str(py), ", pip") is None:
        return "broken", f".venv (Python {_v(v)}) has no pip — setup repairs it (ensurepip) or rebuilds it"
    return "ok", f".venv/bin/python3 {_v(v)}"


def find_setup_python() -> tuple[str, str]:
    """(interpreter, 'x.y.z') setup would build .venv with, or ('', why none qualifies)."""
    seen: list[str] = []
    if shutil.which("pyenv"):
        p = _run(["pyenv", "which", "python3"], timeout=15)
        cand = p.stdout.strip() if p.returncode == 0 else ""
        if cand:
            v = _py_version(cand)
            if v and v[:2] >= PY_FLOOR:
                return cand, _v(v)
            seen.append(f"pyenv python3 {_v(v)}")
    for c in PY_LADDER:
        w = shutil.which(c)
        if not w:
            continue
        v = _py_version(w)
        if v and v[:2] >= PY_FLOOR:
            return w, _v(v)
        seen.append(f"{c} {_v(v)}")
    return "", ("only " + ", ".join(seen) if seen else "no python3 on PATH")


# ── setup's inputs — shared by the prereq section and `--setup-gate` ────────
def _env_is_empty(path: Path) -> bool:
    """prepare_env.py's own test for "run the bootstrap wizard": the file is missing or
    has no KEY=VALUE line. Must match scripts/setup/prepare_env.py::_env_is_empty."""
    if not path.is_file():
        return True
    return not any(s and not s.startswith("#") and "=" in s
                   for s in (ln.strip() for ln in path.read_text(encoding="utf-8").splitlines()))


def setup_blockers(env: dict[str, str], env_path: Path, *, oc_login: bool, tty: bool,
                   no_oc: bool = False, fetch_tokens: bool = True, cpd_password: bool = False,
                   presto_json: Path | None = None) -> tuple[list[tuple[str, str, str]], list[str]]:
    """([(item, problem, fix)], [notes]) — what makes `bin/demo setup` stop, or finish with
    nothing usable, mirroring scripts/setup/prepare_env.py:
      * no .env and no terminal: nothing to read and no wizard to ask (on a terminal the
        wizard asks for the OpenShift login, and always logs in);
      * oc logs in (private .state/kubeconfig) unless --no-oc-login / --no-oc; on a first
        run (.env has no WXD_CPD_HOST + WXD_API_KEY yet) that login is where everything
        else comes from, so it needs `oc` and real WXD_OPENSHIFT_API + WXD_OC_PASSWORD (or
        WXD_OC_TOKEN). A placeholder API URL with a real password makes the login fail;
      * the Presto JSON is loaded first: the file, or built from the cluster with the API
        key, the CPD password, or what the oc login discovers;
      * without a terminal nothing can be prompted for, so some credential must exist.
    The Python check is separate (find_setup_python); the caller decides."""
    out: list[tuple[str, str, str]] = []
    notes: list[str] = []
    g = lambda k: env.get(k, "")  # noqa: E731
    wizard = _env_is_empty(env_path) and tty
    if not env_path.is_file() and not tty:
        out.append((".env", "missing (and no terminal for the setup wizard)",
                    "cp .env.example .env && chmod 600 .env, then set WXD_OPENSHIFT_API, WXD_OC_USER, WXD_OC_PASSWORD "
                    "— or run `bin/demo setup` in a terminal: its wizard asks for them"))
        return out, notes
    if wizard:
        notes.append(".env is missing or empty — setup's wizard asks for the OpenShift API URL, "
                     "user and password")
    have_derived = not is_unset(g("WXD_CPD_HOST")) and not is_unset(g("WXD_API_KEY"))
    login_on = (oc_login or wizard) and not no_oc
    creds_real = not is_unset(g("WXD_OPENSHIFT_API")) and not (
        is_unset(g("WXD_OC_TOKEN")) and is_unset(g("WXD_OC_PASSWORD")))
    can_login = login_on and (wizard or creds_real)
    skip_hint = ("  (or `bin/demo setup --no-oc-login`: .env already has WXD_CPD_HOST + WXD_API_KEY)"
                 if have_derived else "")
    if login_on and not wizard:
        bad = [k for k in ("WXD_OPENSHIFT_API",) if is_unset(g(k))]
        if is_unset(g("WXD_OC_TOKEN")) and is_unset(g("WXD_OC_PASSWORD")):
            bad.append("WXD_OC_PASSWORD")
        # first run: the login is the only source; later: a placeholder URL with a real
        # password still makes the login itself fail (fatal in prepare_env)
        if bad and (not have_derived or (bad == ["WXD_OPENSHIFT_API"] and g("WXD_OPENSHIFT_API"))):
            out.append(("oc login values", "unset or still the .env.example placeholder: " + ", ".join(bad),
                        "edit .env: " + ", ".join(bad) + skip_hint))
    if login_on and not have_derived and not shutil.which("oc"):
        out.append(("oc", "not installed — the first setup logs in to OpenShift with it to discover "
                    "the CPD host, passwords and object store",
                    "install the OpenShift CLI (mirror.openshift.com/pub/openshift-v4/clients/ocp/stable/)  "
                    "· or fill .env yourself and run `bin/demo setup --no-oc-login`"))
    pj = presto_json or PRESTO_JSON
    host = not is_unset(g("WXD_CPD_HOST"))
    buildable = (have_derived or (host and (cpd_password or not is_unset(g("WXD_CPD_PASSWORD"))))
                 or (can_login and shutil.which("oc") is not None)
                 or (not no_oc and oc_env_kubeconfig().is_file()))   # an earlier private login
    if read_presto_json(pj) is None and not buildable:
        rel = pj.relative_to(ROOT) if pj.is_relative_to(ROOT) else pj
        out.append(("connection JSON", f"{rel} " + ("is not a valid connection export" if pj.is_file()
                                                     else "missing") + " and setup cannot build it",
                    "let setup build it: oc installed + WXD_OPENSHIFT_API and WXD_OC_PASSWORD in .env  · "
                    "or export it from the watsonx.data UI (Infrastructure > Engines > Presto > Connection "
                    f"info > Copy JSON) into {rel}"))
    if (fetch_tokens and not tty and not wizard and not have_derived and not can_login
            and not cpd_password and is_unset(g("WXD_CPD_PASSWORD")) and not out):
        out.append(("credentials", "nothing to log in with: no WXD_API_KEY, no oc login, no "
                    "WXD_CPD_PASSWORD (and no terminal to prompt)",
                    "set WXD_OPENSHIFT_API + WXD_OC_PASSWORD (setup derives the rest), or WXD_CPD_PASSWORD"))
    return out, notes


def openshift_api_blocker(env: dict[str, str], *, login: bool) -> "tuple[str, str, str] | None":
    """setup's oc login is its step 6; a typo'd host or a dropped VPN must not cost venv + pip
    + cpdctl first. One TCP connect to WXD_OPENSHIFT_API (5 s cap) when setup will log in —
    skipped behind a proxy (oc goes through it, a bare connect would not) and without oc."""
    api = env.get("WXD_OPENSHIFT_API", "")
    if (not login or is_unset(api) or not shutil.which("oc")
            or any(os.environ.get(k) for k in ("HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"))):
        return None
    why = _tcp_unreachable(api)
    return ("OpenShift API", f"unreachable: {why}",
            "check VPN / network and WXD_OPENSHIFT_API in .env  · "
            "reachable another way: bin/demo --skip-preflight setup") if why else None


def _tcp_unreachable(url: str, timeout: float = 5.0) -> str:
    """'' when a TCP connection to the URL's host:port opens within `timeout`, else why not."""
    import socket
    u = urlparse(url if "://" in url else "https://" + url)
    host, port = u.hostname or "", u.port or 443
    try:
        socket.create_connection((host, port), timeout=timeout).close()
        return ""
    except OSError as e:
        return f"{host}:{port} — {e.strerror or e}"


def oc_env_kubeconfig() -> Path:
    """.state/kubeconfig — scripts/lib/oc_env.py's private login (path only, nothing is run)."""
    return ROOT / ".state" / "kubeconfig"


def setup_gate(argv: list[str]) -> int:
    """`preflight.py --setup-gate [args bin/demo setup forwards to prepare_env.py]` —
    step 0 of scripts/cli/setup.sh. Read-only, one TCP connect, no docker; exit 1 = setup
    would stop, every reason listed once with its fix."""
    ap = argparse.ArgumentParser(add_help=False, allow_abbrev=False)   # --no-oc must not match --no-oc-login
    ap.add_argument("--oc-login", dest="oc_login", action="store_true", default=True)
    ap.add_argument("--no-oc-login", dest="oc_login", action="store_false")
    ap.add_argument("--fetch-tokens", dest="fetch_tokens", action="store_true", default=True)
    ap.add_argument("--no-fetch-tokens", dest="fetch_tokens", action="store_false")
    ap.add_argument("--no-oc", action="store_true")
    ap.add_argument("--cpd-password", default="")
    ap.add_argument("--presto-json", type=Path, default=None)
    ap.add_argument("--env-file", type=Path, default=Path(".env"))
    a, _ = ap.parse_known_args(argv)
    anchor = lambda p: (p.expanduser() if p.expanduser().is_absolute() else ROOT / p)  # noqa: E731 — like prepare_env
    env_path = anchor(a.env_file)
    env = load_env(env_path)
    blockers, notes = setup_blockers(env, env_path, oc_login=a.oc_login, tty=sys.stdin.isatty(),
                                     no_oc=a.no_oc, fetch_tokens=a.fetch_tokens,
                                     cpd_password=bool(a.cpd_password.strip()),
                                     presto_json=anchor(a.presto_json) if a.presto_json else None)
    if venv_state()[0] != "ok":
        py, why = find_setup_python()
        if not py:
            blockers.insert(0, ("Python >= 3.10", f"none found for .venv ({why})", PY_FIX))
    # prepare_env's login is fatal only with a credential (WXD_OC_TOKEN / a real WXD_OC_PASSWORD);
    # without one it skips the login and finishes on the derived keys — so no probe then
    # (a first run without one is already blocked above).
    creds = not (is_unset(env.get("WXD_OC_TOKEN", "")) and is_unset(env.get("WXD_OC_PASSWORD", "")))
    api_blocker = openshift_api_blocker(env, login=a.oc_login and not a.no_oc and creds)
    if api_blocker:
        blockers.append(api_blocker)
    for n in notes:
        print(f"      {_c('info', _ICON['info'])} {n}", file=sys.stderr)
    if not blockers:
        return 0
    print("  " + _c("fail", f"setup cannot start — {len(blockers)} input(s) missing "
                    "(nothing was installed or changed yet):"), file=sys.stderr)
    for name, problem, fix in blockers:
        print(f"    {_c('fail', _ICON['fail'])} {name:<18} {problem}", file=sys.stderr)
        print(f"        {_c('info', '→')} {fix}", file=sys.stderr)
    print("    Check everything at once: bin/demo preflight --stages setup", file=sys.stderr)
    return 1


def check_prereq(r: Report, env: dict[str, str], env_ok: bool, stages: list[str]) -> None:
    r.section("1. Prerequisites — tools, runtime, packages, files, .env")
    sup = "setup" in stages          # setup creates the venv, cpdctl, certs, derived .env keys
    fix_setup = "bin/demo setup"

    # ---- tools
    # Python: what .venv runs (setup S1 keeps a .venv only on >= 3.10 with pip), else what
    # setup would build it with — never this script's own interpreter (macOS /usr/bin/python3
    # is 3.9 and runs preflight fine, but setup refuses it).
    vstate, vdetail = venv_state()
    if vstate == "ok":
        r.line("ok", "python (.venv)", vdetail)
    else:
        spy, sver = find_setup_python()
        why = vdetail + " — " if vstate == "broken" else ""
        if spy:
            r.line("ok" if sup else "info", "python for .venv",
                   f"{why}setup {'re' if vstate == 'broken' else ''}builds .venv with {spy} {sver}")
        else:
            r.check(False, "python >= 3.10", f"{why}none found for .venv ({sver})", required=True, fix=PY_FIX)
    for tool, why in (("curl", "health probes, downloads"), ("awk", "compose project name"),
                      ("tar", "cpdctl install")):
        r.check(shutil.which(tool) is not None, tool, why, required=True)
    for tool, why, fx in (("perl", "run-log colour stripping", ""),
                          ("shellcheck", "bin/demo lint", "brew install shellcheck")):
        r.check(shutil.which(tool) is not None, tool, why, required=False, fix=fx)
    cpd = shutil.which("cpdctl") or str(ROOT / "bin/cpdctl")
    need_cpdctl = any(x in stages for x in ("ingest",))
    if not Path(cpd).exists() and platform.system() == "Linux" \
            and platform.machine().lower() in ("aarch64", "arm64"):
        # setup cannot create it: IBM publishes no linux/arm64 cpdctl (scripts/cli/setup.sh)
        r.check(False, "cpdctl", "no linux/arm64 build of cpdctl exists — setup cannot install it",
                required=need_cpdctl, fix="run ingest from an amd64 host, or put a cpdctl on PATH yourself")
    else:
        r.need(Path(cpd).exists(), "cpdctl", cpd if Path(cpd).exists() else "", creates=True,
               setup_in_run=sup, fix=fix_setup, required=need_cpdctl)

    # ---- container runtime
    if Runtime.bin:
        r.line("ok", "container runtime", Runtime.label + (
            "  · compose ✓" if Runtime.compose_ok else "  · compose MISSING"))
        if not Runtime.compose_ok:
            r.check(False, "compose plugin", f"`{Runtime.bin} compose version` failed",
                    required=False, fix="install the compose plugin (OrbStack/Docker Desktop include it)")
    elif Runtime.installed:
        r.check(False, "container runtime", f"{', '.join(Runtime.installed)} installed but its "
                "daemon is not running", required=False,
                fix="start OrbStack / Docker Desktop / `podman machine start` — needed only for local "
                    "Marquez, Metabase, OpenMetadata")
    else:
        r.check(False, "container runtime", "neither docker nor podman found", required=False,
                fix="install OrbStack (or Docker/podman) for the local services; remote Marquez/Manta work without")

    # ---- .env + venv + packages
    if not (sup and not env_ok):     # with setup in the run, setup_blockers judges a missing .env
        r.need(env_ok, ".env", "" if not env_ok else str(ROOT / ".env"), creates=False,
               setup_in_run=sup, fix="cp .env.example .env && chmod 600 .env, then fill the three bootstrap keys")
    venv_ok = vstate == "ok"
    r.need(venv_ok, ".venv", vdetail or "missing", creates=True, setup_in_run=sup,
           fix=f"{fix_setup}  (recreates a broken .venv)" if vstate == "broken" else fix_setup)
    if venv_ok:
        probs = _venv_packages()
        r.need(not probs, "python packages (requirements.txt)",
               "all installed" if not probs else "; ".join(f"{n}: {m}" for n, m in probs[:4]),
               creates=True, setup_in_run=sup, fix=f"{fix_setup}  (re-installs requirements)")
    ca = env.get("WXD_SSL_VERIFY", "")
    if ca and ca.lower() not in ("false", "0", "no", "true", "1", "yes"):
        cap = Path(ca).expanduser()
        cap = cap if cap.is_absolute() else ROOT / cap     # relative = repo root, as lib/tls.py reads it
        r.need(cap.is_file(), "CA certificate", str(cap), creates=True, setup_in_run=sup,
               fix=fix_setup)
    # The connection JSON matters with or without .env. With setup in the run a missing one
    # is built from the cluster — or, when setup cannot, setup_blockers below blocks on it.
    have_derived = bool(env.get("WXD_CPD_HOST") and env.get("WXD_API_KEY"))
    if read_presto_json() is not None or not sup:
        check_stale_json(r, env)
    else:
        r.line("info", "connection JSON", f"{PRESTO_JSON.relative_to(ROOT)} missing/invalid — "
               "setup builds it from the cluster when it can (build_presto_json.py)")

    # ---- files per stage
    for st in stages:
        missing = [f for f in STAGE_FILES.get(st, []) if not (ROOT / f).exists()]
        r.check(not missing, f"files: {st}",
                f"{len(STAGE_FILES.get(st, []))} present" if not missing else "missing: " + ", ".join(missing),
                required=True, fix="restore from git (git checkout -- <path>)")
    if "upload" in stages or "ingest" in stages:
        csvs = list((ROOT / "data/input/csv").glob("*.csv")) if (ROOT / "data/input/csv").is_dir() else []
        xl = [*(ROOT / "data/input/excel").glob("*.xls*")] if (ROOT / "data/input/excel").is_dir() else []
        r.check(bool(csvs or xl), "input data", f"{len(csvs)} CSV, {len(xl)} Excel in data/input/",
                required=True, fix="drop CSVs into data/input/csv/ (or Excel into data/input/excel/)")

    # ---- .env keys
    if "setup" in stages:
        # The rules `bin/demo setup` applies to itself before its slow steps (--setup-gate).
        # run-all passes --no-oc-login once .env has the derived credentials, so that is the
        # case modelled here; a plain `bin/demo setup` still logs in — said as a warning.
        env_path = ROOT / ".env"
        blockers, notes = setup_blockers(env, env_path, oc_login=not have_derived, tty=sys.stdin.isatty())
        for n in notes:
            r.line("info", "setup inputs", n)
        if not blockers and not have_derived:     # the login run-all's setup will make
            blockers = [b for b in [openshift_api_blocker(env, login=True)] if b]
        for name, problem, fix in blockers:
            r.check(False, f"setup input: {name}", problem, required=True, fix=fix)
        if not blockers:
            miss = [k for k in BOOTSTRAP if is_unset(env.get(k, ""))]
            if have_derived:
                r.line("ok", "setup inputs", ".env already has the derived credentials "
                       "(run-all skips the oc login)")
                plain, _ = setup_blockers(env, env_path, oc_login=True, tty=sys.stdin.isatty())
                if plain:
                    r.check(False, "plain `bin/demo setup`", "would stop: "
                            + "; ".join(f"{n}: {p}" for n, p, _ in plain), required=False,
                            fix="; ".join(f for _, _, f in plain))
            elif not notes:
                r.check(not miss, "setup inputs (bootstrap keys)", "all three set" if not miss
                        else "unset: " + ", ".join(miss) + " — setup skips the oc login and its discovery",
                        required=False, fix="edit .env: " + ", ".join(miss))
    keys: list[str] = []
    for st in stages:
        for k in stage_env(st):
            if k not in keys:
                keys.append(k)
    if keys:
        miss = [k for k in keys if is_unset(env.get(k, ""))]
        if not miss:
            r.line("ok", ".env keys", f"{len(keys)} required keys set")
        elif sup and "setup" in stages and all(k not in BOOTSTRAP for k in miss):
            r.line("info", ".env keys", f"{len(miss)} derived by the setup stage: {', '.join(miss)}")
        else:
            r.check(False, ".env keys", "unset: " + ", ".join(miss), required=True,
                    fix="bin/demo setup  (derives them), or set them in .env")


# ── stale connection JSON / doctor ──────────────────────────────────────────
PRESTO_JSON = ROOT / "watsonx_data" / "instance_details.json"
_PLACEHOLDER = re.compile(r"^(replace-with-|your-|changeme|todo|placeholder|<)", re.I)
# .env.example's WXD_OPENSHIFT_API is https://api.your-cluster.example.com:6443
_PLACEHOLDER_HOST = re.compile(r"(^|[/.@])(your-cluster|example\.(com|org|net))([.:/]|$)", re.I)


def is_unset(v: str) -> bool:
    v = (v or "").strip()
    return not v or bool(_PLACEHOLDER.match(v) or _PLACEHOLDER_HOST.search(v))


def read_presto_json(path: Path = PRESTO_JSON) -> dict[str, str] | None:
    """Flatten properties.connection[] of the exported Presto connection JSON
    into {name: value}; None when missing or unreadable."""
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return {str(x["name"]): str(x.get("value", ""))
                for x in data["properties"]["connection"]}
    except (OSError, ValueError, KeyError, TypeError):
        return None


def check_stale_json(r: Report, env: dict[str, str]) -> None:
    """Warn when instance_details.json (instance_id / engine_host) disagrees with
    .env (WXD_INSTANCE_ID / WXD_HOST). Mirrors the dbt repo's `doctor`."""
    rel = PRESTO_JSON.relative_to(ROOT)
    if not PRESTO_JSON.is_file():
        r.check(False, "connection JSON", f"{rel} missing", required=False,
                fix="bin/demo setup  (builds it from the cluster with the .env oc login "
                    "or API key), else export it from the watsonx.data UI: "
                    "Infrastructure > Engines > Presto > Connection info")
        return
    d = read_presto_json()
    if d is None:
        r.check(False, "connection JSON", f"{rel} is not a valid connection export",
                required=False, fix=f"delete {rel}, then bin/demo setup --skip-pip  (rebuilds it "
                                    "from the cluster; or re-export it from the UI)")
        return
    diffs = []
    for jk, ek in (("instance_id", "WXD_INSTANCE_ID"), ("engine_host", "WXD_HOST")):
        jv, ev = d.get(jk, ""), env.get(ek, "")
        if jv and ev and jv != ev:
            diffs.append(f"{jk} {jv[:36]} != {ek} {ev[:36]}")
    r.check(not diffs, "connection JSON vs .env",
            "instance/host agree" if not diffs else "; ".join(diffs), required=False,
            fix="bin/demo setup --skip-pip  (rebuilds the JSON from the cluster and writes its "
                "instance id / engine host into .env — no --overwrite needed; without oc or an "
                "API key, re-export the JSON from the UI first)")


def _cert_expiry(path: Path) -> tuple[bool, str]:
    """(valid, detail) for a PEM CA bundle. Uses `openssl x509 -checkend` on the
    first certificate; falls back to a PEM-marker test without openssl."""
    try:
        txt = path.read_text(encoding="utf-8", errors="replace")
    except OSError as e:
        return False, f"unreadable: {e}"
    if "BEGIN CERTIFICATE" not in txt:
        return False, "no PEM certificate inside"
    if not shutil.which("openssl"):
        return True, "PEM present (expiry not checked: openssl missing)"
    p = subprocess.run(["openssl", "x509", "-noout", "-enddate", "-checkend", "0"],
                       input=txt, capture_output=True, text=True)
    end = next((l.split("=", 1)[1] for l in p.stdout.splitlines() if l.startswith("notAfter=")), "?")
    if p.returncode != 0 and "will expire" in p.stdout:
        return False, f"first certificate expired {end}"
    if p.returncode != 0:
        return False, "first certificate is not parseable"
    return True, f"valid until {end}"


def _token_probe(r: Report, env: dict[str, str]) -> None:
    """Authenticate with WXD_API_KEY the way get_token.py auth_with_api_key does
    (POST <WXD_CPD_AUTH_URL> {username, api_key}). Read-only: unlike get_token.py
    it never falls back to the password, rotates the key or writes .env."""
    host, key = env.get("WXD_CPD_HOST", ""), env.get("WXD_API_KEY", "")
    if is_unset(host) or is_unset(key):
        r.check(False, "API key -> token", "WXD_CPD_HOST / WXD_API_KEY not set",
                required=False, fix="bin/demo setup")
        return
    url = env.get("WXD_CPD_AUTH_URL") or f"https://{host}/icp4d-api/v1/authorize"
    user = env.get("WXD_CPD_USERNAME") or "cpadmin"
    p = health.http_probe(url, method="POST", timeout=TIMEOUT, verify=tls.verify(label="preflight"),
                          headers={"Content-Type": "application/json"},
                          data=json.dumps({"username": user, "api_key": key}).encode())
    if p.status == 200:
        try:
            ok = bool(json.loads(p.body or "{}").get("token"))
        except ValueError:
            ok = False
        r.check(ok, "API key -> token", f"{user} authenticated" if ok else "HTTP 200 but no token",
                required=False, fix="bin/demo setup")
    elif p.status > 0:
        r.check(False, "API key -> token", f"HTTP {p.status} from {url}", required=False,
                fix="API key rejected (rotated/expired): bin/demo setup  (add --rotate-api-key only "
                    "if setup cannot recover it; rotating breaks other holders)" if p.status in (400, 401)
                else "bin/demo setup")
    elif p.status == -1:
        r.check(False, "API key -> token", f"{reach(p.status, p.error)} at {url}", required=False,
                fix=TLS_FIX)
    else:
        r.check(False, "API key -> token", f"cannot reach {url}: {p.error}",
                required=False, fix="check VPN/network and WXD_CPD_HOST in .env, then bin/demo setup")


def run_doctor(r: Report, env: dict[str, str], env_exists: bool) -> None:
    """Read-only environment doctor: every warning carries the exact fix."""
    r.section("Doctor — .env, connection JSON, CA cert, token, container runtime")
    # .env placeholders
    if not env_exists:
        r.check(False, ".env", "missing", required=False,
                fix="cp .env.example .env && chmod 600 .env, set WXD_OPENSHIFT_API, WXD_OC_USER, "
                    "WXD_OC_PASSWORD, then bin/demo setup")
    else:
        bad = [k for k in ("WXD_HOST", "WXD_INSTANCE_ID", "WXD_API_KEY", "WXD_CPD_HOST")
               if is_unset(env.get(k, ""))]
        r.check(not bad, ".env values", "no empty/placeholder keys" if not bad
                else "empty or placeholder: " + ", ".join(bad), required=False,
                fix="bin/demo setup")
    check_stale_json(r, env)
    # CA cert
    ca = env.get("WXD_SSL_VERIFY", "")
    cert = Path(ca) if ca and ca.lower() not in ("false", "true") else ROOT / "certs" / "watsonxdata-ca.pem"
    if not cert.is_absolute():
        cert = ROOT / cert
    if cert.is_file():
        ok, detail = _cert_expiry(cert)
        r.check(ok, "CA certificate", f"{cert.relative_to(ROOT) if cert.is_relative_to(ROOT) else cert}: {detail}",
                required=False, fix="bin/demo setup  (re-fetches the cluster CA)")
    else:
        r.check(False, "CA certificate", f"{cert} missing (TLS will fail)", required=False,
                fix="bin/demo setup")
    _token_probe(r, env)
    # container runtime
    if Runtime.bin:
        r.line("ok", "container runtime", Runtime.label + (
            "  · compose ✓" if Runtime.compose_ok else "  · compose MISSING"))
        if not Runtime.compose_ok:
            r.check(False, "compose plugin", f"`{Runtime.bin} compose version` failed", required=False,
                    fix="install the compose plugin (OrbStack/Docker Desktop include it)")
    else:
        r.check(False, "container runtime",
                (", ".join(Runtime.installed) + " installed but daemon not running") if Runtime.installed
                else "neither docker nor podman found", required=False,
                fix="start OrbStack / Docker Desktop / `podman machine start` (needed only for local "
                    "Marquez, Metabase, OpenMetadata; dbt/Spark/ingest do not need it)")


def check_cpd(r: Report, env: dict[str, str], ctx: bool | str) -> None:
    r.section("2. CPD / watsonx.data")
    host = env.get("WXD_CPD_HOST", "")
    if not r.check(bool(host), "WXD_CPD_HOST", host or "unset", required=True,
                   fix="bin/demo setup"):
        return
    code, err = http(f"https://{host}/", ctx)
    if code == -1:      # the host answered; its certificate is not trusted — not a network fault
        r.check(False, "CPD host TLS", f"verification failed for {host}: {reach(code, err)}",
                required=True, fix=TLS_FIX + "; or check WXD_SSL_VERIFY")
        return
    if not r.check(code > 0, "CPD host reachable", f"HTTP {code}" if code > 0
                   else "unreachable (VPN? cluster down?)", required=True):
        return

    key, user = env.get("WXD_API_KEY", ""), env.get("WXD_CPD_USERNAME") or "cpadmin"
    if not r.check(bool(key), "WXD_API_KEY", "set" if key else "unset",
                   required=True, fix="bin/demo setup"):
        return
    zen = base64.b64encode(f"{user}:{key}".encode()).decode()
    auth = {"Authorization": f"ZenApiKey {zen}"}
    # Auth is proven by the read-only engine list below (verified live). Do NOT
    # probe /usermgmt/v1/user/apiKey — on CPD 5.3 that mints a new key.
    inst = env.get("WXD_INSTANCE_ID", "")
    eng = env.get("WXD_PRESTO_ENGINE_ID", "")
    code, body = http(f"https://{host}/lakehouse/api/v3/presto_engines", ctx,
                      {**auth, "AuthInstanceId": inst})
    r.check(code not in (401, 403), "API key authenticates",
            f"{user} → HTTP {code}", required=True,
            fix=("403 with a valid key usually means WXD_INSTANCE_ID (sent as AuthInstanceId) "
                 "is stale — bin/demo setup --skip-pip re-reads it; if the key itself was "
                 "rotated: bin/demo rotate") if code == 403 else
                "key rotated or revoked (401): copy the current key into .env as WXD_API_KEY, "
                "or bin/demo rotate (mints a new one; asks first)")
    seen = code == 200 and (not eng or eng in body)
    detail = f"{eng or '?'} " + ("found" if seen else f"HTTP {code}"
                                  + (" (engine id not in list)" if code == 200 else ""))
    r.check(seen, "Presto engine", detail, required=True,
            fix="engine id drifts on restart — bin/demo env, or oc get wxdengine -A")


def _marquez_state(r: Report, env: dict[str, str], ctx: bool | str) -> dict:
    st = {"configured": False, "up": False, "where": "", "url": ""}
    url = env.get("OPENLINEAGE_URL", "").rstrip("/")
    if not url:
        r.line("skip", "Marquez", "OPENLINEAGE_URL not set — no Marquez emission")
        return st
    st.update(configured=True, url=url, where="local" if is_local(url) else "remote")
    code, err = http(f"{url}/api/v1/namespaces", ctx)
    st["up"] = code == 200
    fix = TLS_FIX if code == -1 else "bin/demo docker up" if st["where"] == "local" else \
        "check the route / VPN, or point OPENLINEAGE_URL at the local stack"
    r.check(st["up"], f"Marquez ({st['where']})", f"{url} → {reach(code, err)}",
            required=False, fix=fix)
    if st["where"] == "local" and not Runtime.bin:
        r.note("local Marquez is a container and no container runtime is running")
    ui = "http://localhost:3002" if st["where"] == "local" else \
        url.replace("marquez-api", "marquez-web")
    r.note(f"UI: {ui}   namespace: {env.get('OPENLINEAGE_NAMESPACE') or env.get('WXD_SCHEMA') or 'dbt_lh'}")
    spark = env.get("OPENLINEAGE_SPARK_URL", "") or \
        f"Manta, plus the OpenShift Marquez when marquez.{marquez_namespace()} exists (submit_job.py probes it)"
    r.note(f"Spark emits to: {spark}"
           + (" — a separate instance from the one dbt uses" if st["where"] == "local" else ""))
    return st


def _manta_state(r: Report, env: dict[str, str], ctx: bool | str) -> dict:
    """Is Manta there AND does it take our credential? Two read-only probes over
    verified TLS (ctx = lib.tls.verify()), the same pair emit_openlineage.manta_preflight
    runs before it sends: the scanner-service page (no credential), then GET
    /v2/catalogs with the ZenApiKey — a rotated WXD_API_KEY used to probe green here and
    then lose every event. Never /usermgmt/v1/user/apiKey: on CPD 5.3 that mints a key."""
    st = {"configured": False, "up": False, "url": ""}
    url = env.get("OPENLINEAGE_MANTA_URL", "").rstrip("/")
    if not url:
        r.line("skip", "Manta", "OPENLINEAGE_MANTA_URL not set — no Manta emission")
        return st
    st.update(configured=True, url=url)
    code, err = http(f"{url}/gov_lineage/v2/scanner-service/api/docs/static/index.html", ctx)
    if not r.check(code == 200, "Manta scanner-service", f"{url} → {reach(code, err)}", required=False,
                   fix=TLS_FIX if code == -1 else "gov_lineage not installed/ready on this cluster — "
                       "unset OPENLINEAGE_MANTA_URL or fix the service"):
        return st
    key, user = env.get("WXD_API_KEY", ""), env.get("WXD_CPD_USERNAME") or "cpadmin"
    if is_unset(key):
        r.check(False, "Manta credential", "WXD_API_KEY not set — events would be rejected",
                required=False, fix="bin/demo setup")
        return st
    zen = base64.b64encode(f"{user}:{key}".encode()).decode()
    code, err = http(f"{url}/v2/catalogs?limit=1", ctx,
                     {"Authorization": f"ZenApiKey {zen}", "Accept": "application/json"})
    if code in (401, 403):
        r.check(False, "Manta credential", f"{user} → HTTP {code} — every event would be rejected",
                required=False, fix="WXD_API_KEY no longer authenticates: bin/demo rotate "
                                    "(or copy the current key into .env)")
        return st
    # 2xx: accepted. Anything else (5xx, unreachable) cannot be classified — like the
    # emitter, only a clear "no" counts against the backend.
    r.line("ok" if 200 <= code < 300 else "warn", "Manta credential",
           f"{user} → {reach(code, err)}" + ("" if 200 <= code < 300 else " (not classified)"))
    st["up"] = True
    return st


def check_lineage(r: Report, env: dict[str, str], ctx: bool | str) -> tuple[dict, dict]:
    r.section("3. Lineage — dbt emits to each backend that is configured AND up")
    return _marquez_state(r, env, ctx), _manta_state(r, env, ctx)


ONE_SHOT = {"metabase-provision", "om-execute-migrate-all"}   # exit 0 by design


def check_docker(r: Report, env: dict[str, str], marquez: dict) -> None:
    r.section("4. Local services (compose)")
    if not Runtime.bin:
        r.line("skip", "compose services", "no container runtime running")
        return
    rc, out = compose("--profile", "*", "config", "--services")
    if rc != 0:
        r.line("warn", "compose services", "could not read docker-compose.yml")
        return
    services = [s for s in out.split() if s]
    rc, out = compose("ps", "-a", "--format", "json")
    state: dict[str, tuple[str, int]] = {}
    for ln in out.splitlines():
        ln = ln.strip()
        if not ln:
            continue
        try:
            objs = json.loads(ln)
        except json.JSONDecodeError:
            continue
        for o in objs if isinstance(objs, list) else [objs]:
            state[o.get("Service", "")] = (o.get("State", ""), o.get("ExitCode", 0))
    # Marquez is the only container the chain needs, and only when local Marquez
    # is the configured target. Metabase / OpenMetadata are the demo's consumers.
    need_marquez = marquez["configured"] and marquez["where"] == "local"
    if not state:
        r.check(False, "compose stack", f"0 of {len(services)} services present",
                required=False, fix="bin/demo docker up — starts Marquez + Metabase + OpenMetadata")
        return
    for svc in services:
        st, code = state.get(svc, ("missing", 0))
        good = st == "running" or (svc in ONE_SHOT and st == "exited" and code == 0)
        if good:
            r.line("ok", svc, st if st == "running" else "completed")
        else:
            r.check(False, svc, st, required=False,
                    fix="bin/demo docker up" if need_marquez and svc.startswith("marquez") else "")


def check_kafka(r: Report, env: dict[str, str], ctx: bool | str) -> None:
    """The OPTIONAL Kafka add-on (bin/demo help kafka). Never blocking: a stack that is not
    running is info, a connector that is up but failing is a warning."""
    r.section("Kafka add-on (optional, not part of run-all)")
    s = kafka_probe.summarize(env, live=True, verify=ctx, landing=False, force=True)
    for kind, name, detail in kafka_probe.describe(s):
        if kind == "warn":
            r.check(False, name, detail, required=False, fix="bin/demo kafka status")
        else:
            r.line("skip" if kind == "skip" else "ok" if kind == "ok" else "info", name, detail)
    for f, why in (("03-kafka/kafka-compose.yml", "compose file"), ("03-kafka/csv_to_kafka.py", "producer"),
                   ("03-kafka/verify_kafka_landing.py", "verifier")):
        if not (ROOT / f).is_file():
            r.line("warn", f, f"missing ({why})")
    if (ROOT / "03-kafka/kafka-compose.yml").is_file() and "cacerts" in (ROOT / "03-kafka/kafka-compose.yml").read_text(encoding="utf-8") \
            and not (ROOT / "certs/cacerts.jks").is_file():
        r.line("info", "certs/cacerts.jks", "missing - bash 03-kafka/build_truststore.sh before `kafka up`")


def explain_run(r: Report, env: dict[str, str], marquez: dict, manta: dict,
                strict: bool, stages: list[str], docker_in: bool = False) -> None:
    r.section("5. Run plan — where each thing goes")
    dbt_in = "dbt" in stages
    # one explicit line per backend, so "local or remote, up or not" is never a guess
    for name, st, var, hint in (
            ("Marquez", marquez, "OPENLINEAGE_URL",
             "set OPENLINEAGE_URL=http://localhost:5020 (local, bin/demo docker up) or the remote route"),
            ("Manta", manta, "OPENLINEAGE_MANTA_URL",
             "set OPENLINEAGE_MANTA_URL=https://<cpd-host> once gov_lineage is installed")):
        where = f" {st['where']}" if st.get("where") else ""
        if not st["configured"]:
            r.line("skip", f"lineage → {name}", f"not configured — {hint}")
        elif st["up"]:
            r.line("ok", f"lineage → {name}{where}", f"{st['url']} UP — "
                   + ("dbt will emit here" if dbt_in else "reachable (dbt is not in this run)"))
        elif name == "Marquez" and st.get("where") == "local" and docker_in:
            # the run's own docker stage starts it before dbt — nothing to block on
            r.line("info", f"lineage → {name}{where}", f"{st['url']} down — will be started by the docker stage")
        else:
            # --strict blocks only when it matters: dbt is the one thing that emits lineage
            kind = "fail" if strict and dbt_in else "warn"
            r.line(kind, f"lineage → {name}{where}", f"{st['url']} DOWN — {var} is set, "
                   + ("emission would be SKIPPED" if dbt_in else "dbt is not in this run — nothing would be emitted"))
            if strict and dbt_in:
                r.failed_required.append(f"{name} down")
    # in emission order: dbt_env.sh sends to Manta first, then to Marquez
    live = [n for n, st in (("Manta", manta), ("Marquez", marquez)) if st["configured"] and st["up"]]
    if dbt_in:
        r.line("ok" if live else "warn", "dbt run → OpenLineage",
               (" + ".join(live) + ("  [both, Manta then Marquez]" if len(live) == 2 else "")) if live
               else "NO lineage emitted (plain dbt)")
    else:
        r.line("info", "dbt run → OpenLineage", "dbt is not in this run — nothing emitted")
    spark = env.get("OPENLINEAGE_SPARK_URL") or "in-cluster Marquez (auto)"
    r.line("info", "Spark → OpenLineage", spark)
    r.line("info", "OpenMetadata Pass 2", "after dbt run (OM_AUTO_INGEST=1)"
           if env.get("OM_AUTO_INGEST") == "1" else "not automatic — bin/demo om-ingest")
    # not a .env setting: only --submit (or WXD_SPARK_DRY_RUN=false on that command line)
    # submits — scripts/cli/data.sh keeps the .env copy away from submit_job.py
    spark_in = "spark" in stages or "kafka" in stages
    r.line("info", "Spark medallion job", "runs in this run-all (spark/kafka stage: real submit, waits for the final state)"
           if spark_in else "not in this run · `bin/demo run-all spark`, or `bin/demo spark submit --submit`")
    r.line("info", "DataStage lineage", "OpenLineage push (datastage-demo / datastage-lineage) — the "
           "active workaround; the native scan fails on this build (getDatasourceDefinitionInfo() is null)")


def _hist() -> list[dict]:
    f = ROOT / "logs/run-history.jsonl"
    out: list[dict] = []
    if f.is_file():
        for ln in f.read_text(encoding="utf-8", errors="replace").splitlines():
            try:
                out.append(json.loads(ln))
            except json.JSONDecodeError:
                pass
    return out


def _ago(ts: float) -> str:
    d = max(0, int(time.time() - ts))
    for unit, n in (("d", 86400), ("h", 3600), ("min", 60)):
        if d >= n:
            return f"{d // n}{unit} ago"
    return f"{d}s ago"


def _fresh_hours() -> float:
    try:
        return float(os.getenv("WXD_RA_FRESH_HOURS", "") or 24)
    except ValueError:
        return 24.0


def run_lock() -> "dict | None":
    """The run lock's owner (scripts/cli/runtime.sh: .state/demo.lock/owner, KEY=VALUE lines:
    pid, cmd, started, log, stage) plus 'alive'; None when there is no lock."""
    try:
        text = (ROOT / ".state/demo.lock/owner").read_text()
    except OSError:
        return None
    own = dict(ln.split("=", 1) for ln in text.splitlines() if "=" in ln)
    try:
        pid = int(own.get("pid") or 0)
    except ValueError:
        pid = 0
    alive = False
    if pid > 0:
        try:
            os.kill(pid, 0)
            alive = True
        except PermissionError:      # exists, owned by another user — still running
            alive = True
        except OSError:
            alive = False
    return {**own, "pid": pid, "alive": alive}


def lineage_state() -> dict:
    """Per-backend outcome of the last OpenLineage emission ({} when none recorded):
    .state/lineage.json, written by scripts/lineage/emit_openlineage.py and
    scripts/datastage/emit_datastage_lineage.py — {backends: {name: {outcome, reason,
    url, events_ok, events_failed, ts}}}."""
    try:
        d = json.loads((ROOT / ".state/lineage.json").read_text())
    except (OSError, ValueError):
        return {}
    b = d.get("backends") if isinstance(d, dict) else None
    return {k: v for k, v in b.items() if isinstance(v, dict)} if isinstance(b, dict) else {}


def _lineage_lines(r: Report) -> None:
    """One line per backend of the last emission — the outcome dbt's own exit code hides."""
    for name, rec in sorted(lineage_state().items()):
        outcome = rec.get("outcome", "?")
        ok, bad = rec.get("events_ok", 0) or 0, rec.get("events_failed", 0) or 0
        when = _ago(rec["ts"]) if isinstance(rec.get("ts"), (int, float)) else "?"
        counts = f" {ok} event(s)" if outcome == "ok" else (f" {bad}/{ok + bad} rejected" if bad else "")
        reason = f" — {rec['reason']}" if rec.get("reason") and outcome != "ok" else ""
        kind = "ok" if outcome == "ok" else "info" if outcome == "skipped" else "warn"
        r.line(kind, f"lineage → {name}", f"last emit {outcome}{counts} {when}{reason}"[:220])
        if name == "spark-relay":
            if kind != "ok":
                r.note("Spark lineage relay to Manta: bin/demo spark relay  (after bin/demo catalog --dsd-only if the DSD is missing)")
            continue
        if outcome == "skipped" and name == "manta":
            r.note("re-emit once the Presto DSD exists: bin/demo catalog --dsd-only, then "
                   ".venv/bin/python scripts/lineage/emit_openlineage.py --project-dir 01-dbt "
                   "--target-path target --backend manta")
        elif kind == "warn":
            r.note("credential: bin/demo rotate · then re-run bin/demo dbt run (or re-emit: "
                   "scripts/lineage/emit_openlineage.py --backend " + name + ")")


def check_state(r: Report) -> None:
    r.section("State — what was last recorded (not a live check)")
    # The run lock (scripts/cli/runtime.sh) names what holds it — a refused second run
    # points here. While a run is in progress, logs/last-status.json still describes the
    # command BEFORE it, so that "last command" line is suppressed then.
    lock = run_lock()
    running = bool(lock and lock["alive"])
    if running:
        r.line("info", "RUNNING", f"bin/demo {lock.get('cmd', '?')} — pid {lock['pid']}, since "
               f"{lock.get('started', '?')}" + (f", stage {lock['stage']}" if lock.get("stage") else ""))
        if lock.get("log"):
            r.note(f"follow it: tail -f {lock['log']}")
        r.note("the results below are from before this run; another mutating bin/demo command "
               "waits for it (exit 4)")
    elif lock:
        r.line("skip", "run lock", f"stale — pid {lock['pid'] or '?'} ({lock.get('cmd', '?')}) is gone; "
               "the next bin/demo command takes the lock over")
    hist = _hist()
    # one reader for run-all --resume, the plan table and this section, so they
    # can never disagree about what is ok / stale
    try:
        sys.path.insert(0, str(ROOT / "scripts"))
        from lib import runlog
        states = runlog.stage_states(ALL_STAGES, _fresh_hours())
    except Exception:  # noqa: BLE001 — status must never fail on a history problem
        states = {}
    failed_stage = ""
    for st in ALL_STAGES:
        rows = [h for h in hist if h.get("step") == f"stage:{st}"]
        redo = f"bin/demo run-all --only {st}"
        if not rows:
            if st in STAGES:        # docker/reporting are optional: silence when never run
                r.line("skip", st, f"never recorded by run-all  → {redo}")
            continue
        last = rows[-1]
        okrow = [h for h in rows if h.get("ok")]
        state = states.get(st, ("ok" if last.get("ok") else "failed", None, None))[0]
        if state == "ok":
            r.line("ok", st, f"ok {_ago(last['ts'])} ({int(last.get('seconds', 0))}s)   redo: {redo}")
        elif state == "stale":
            r.line("skip", st, f"stale — ok {_ago(last['ts'])}, older than {_fresh_hours():g}h or than the last reset"
                               f"   → bin/demo run-all --resume   ({redo})")
        else:
            failed_stage = failed_stage or st
            lastok = f", last ok {_ago(okrow[-1]['ts'])}" if okrow else ", never succeeded"
            r.line("fail", st, f"FAILED {_ago(last['ts'])}{lastok}   → bin/demo run-all --resume   ({redo})")
    full = [h for h in hist if h.get("step") == "run-all"]
    r.line("ok" if full else "skip", "last full run-all",
           f"{_ago(full[-1]['ts'])} ({int(full[-1].get('seconds', 0))}s)" if full else "none recorded")
    _lineage_lines(r)
    ls = ROOT / "logs/last-status.json"
    if ls.is_file() and not running:
        try:
            d = json.loads(ls.read_text())
            r.line("ok" if d.get("exit_code") == 0 else "fail", "last command",
                   f"bin/demo {d.get('command')} {d.get('args', '')} → exit {d.get('exit_code')} "
                   f"({d.get('seconds')}s)")
            r.note(f"log: {d.get('log')}")
            stopped = d.get("stage") or ""
            if d.get("command") == "run-all" and d.get("exit_code") not in (0, None) and stopped:
                r.note(f"last run stopped at '{stopped}' after {d.get('stages_done', 0)} finished stage(s)")
                r.note(f"redo: bin/demo run-all --only {stopped}   ·   resume: bin/demo run-all --resume")
        except (json.JSONDecodeError, OSError):
            pass
    if failed_stage:
        r.note(f"failed stage '{failed_stage}': redo: bin/demo run-all --only {failed_stage}   ·   "
               "resume: bin/demo run-all --resume")
    r.note("live state: bin/demo preflight · CPD side: bin/demo catalog --status")


def main() -> int:
    if sys.argv[1:2] == ["--setup-gate"]:      # internal: scripts/cli/setup.sh step 0
        return setup_gate(sys.argv[2:])
    ap = argparse.ArgumentParser(description="Pre-run readiness check (read-only).")
    ap.add_argument("--strict", action="store_true",
                    help="fail when a configured lineage backend is not usable")
    ap.add_argument("--only", choices=["prereq", "cpd", "lineage", "docker", "plan", "state", "kafka"],
                    help="run a single section")
    ap.add_argument("--plan", action="store_true",
                    help="prerequisites + lineage routing + services + run plan (what `run-all --list` shows)")
    ap.add_argument("--doctor", action="store_true",
                    help="read-only doctor: .env placeholders, connection JSON vs .env, CA cert, "
                         "API-key token, container runtime; prints the exact fix per warning")
    ap.add_argument("--stages", default=",".join(STAGES),
                    help="comma-separated stages to validate (default: all)")
    args = ap.parse_args()

    requested = [x for x in args.stages.split(",") if x]
    bad = [x for x in requested if x not in STAGES + EXTRA_STAGES]
    if bad:
        print(f"  unknown stage(s): {', '.join(bad)} — valid: {', '.join(STAGES + EXTRA_STAGES)}", file=sys.stderr)
        return 2
    stages = [x for x in requested if x in STAGES or x in ("spark", "kafka")]  # docker/reporting: nothing to check ...
    docker_in = "docker" in requested               # ... but a docker stage starts local Marquez

    env_path = ROOT / ".env"
    env = load_env(env_path)
    os.environ.update({k: v for k, v in env.items() if k not in os.environ})   # tls.py reads os.environ
    Runtime.detect()
    r = Report()
    # the stages' own trust decision (lib/tls.py) — only when something will be probed over
    # https, so a blank checkout is not told "TLS verification is OFF" for nothing
    ctx = tls.verify(label="preflight") if any(env.get(k) for k in (
        "WXD_CPD_HOST", "OPENLINEAGE_URL", "OPENLINEAGE_MANTA_URL")) else True
    if args.doctor:
        print("\n  bin/demo preflight --doctor — read-only", file=sys.stderr)
        run_doctor(r, env, env_path.is_file())
        print("", file=sys.stderr)
        if r.warnings:
            print("  " + _c("warn", f"{len(r.warnings)} warning(s): {', '.join(r.warnings)} "
                            "— none fatal by themselves; fixes above"), file=sys.stderr)
        else:
            print("  " + _c("ok", "no problems found"), file=sys.stderr)
        return 0
    title = "bin/demo status" if args.only == "state" else "bin/demo preflight — read-only readiness check"
    print(f"\n  {title}", file=sys.stderr)
    if args.only != "state":
        print(f"  stages: {' → '.join(stages)}", file=sys.stderr)

    sections = {args.only} if args.only else \
        ({"prereq", "lineage", "docker", "plan"} if args.plan else
         {"prereq", "cpd", "lineage", "docker", "plan"})
    # lineage/plan need the lineage probes; docker needs to know where Marquez lives
    marquez = {"configured": False, "up": False, "where": "", "url": ""}
    manta = {"configured": False, "up": False, "url": ""}
    if "prereq" in sections:
        check_prereq(r, env, env_path.is_file(), stages)
    if "cpd" in sections and env.get("WXD_CPD_HOST"):
        check_cpd(r, env, ctx)
    elif "cpd" in sections:
        r.section("2. CPD / watsonx.data")
        r.line("info" if "setup" in stages else "fail", "CPD", "WXD_CPD_HOST not set yet"
               + (" — derived by the setup stage" if "setup" in stages else ""))
        if "setup" not in stages:
            r.failed_required.append("WXD_CPD_HOST")
    if sections & {"lineage", "plan", "docker"} and env:
        if "lineage" in sections or "plan" in sections:
            marquez, manta = check_lineage(r, env, ctx)
    if "docker" in sections:
        check_docker(r, env, marquez)
    if "plan" in sections and env:
        explain_run(r, env, marquez, manta, args.strict, stages, docker_in)
    if "state" in sections:
        check_state(r)
    # optional: only when asked for (--only kafka / --stages kafka) or when the add-on is in use;
    # --plan describes the run-all chain, which never includes it
    if "kafka" in requested or args.only == "kafka" or (
            not args.plan and not args.only and kafka_probe.configured(env)):
        check_kafka(r, env, ctx)

    print("", file=sys.stderr)
    if r.failed_required:
        print("  " + _c("fail", f"NOT READY — {len(r.failed_required)} blocking: "
                        + ", ".join(r.failed_required)), file=sys.stderr)
        return 1
    tail = f" ({len(r.warnings)} warning(s): {', '.join(r.warnings)})" if r.warnings else ""
    print("  " + _c("ok", "READY") + tail, file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
