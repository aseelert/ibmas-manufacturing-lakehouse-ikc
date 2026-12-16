"""Offline tests for scripts/setup/preflight.py — the setup input gate, the Python choice,
placeholder detection, the lineage --strict rules and the TLS classification.

    .venv/bin/python -m pytest -q scripts/setup/test_preflight_setup_gate.py
    python3 scripts/setup/test_preflight_setup_gate.py          # without pytest

Nothing here touches the cluster, docker, .env or .state: every file lives in a temp dir
and `shutil.which` / the private-kubeconfig path are patched per test.
"""
from __future__ import annotations

import json
import shutil
import ssl
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import preflight as pf  # noqa: E402

TEMPLATE = ("WXD_OPENSHIFT_API=https://api.your-cluster.example.com:6443\n"
            "WXD_OC_USER=kubeadmin\nWXD_OC_PASSWORD=replace-with-kubeadmin-password\n")
REAL = "WXD_OPENSHIFT_API=https://api.real.test:6443\nWXD_OC_USER=kubeadmin\nWXD_OC_PASSWORD=s3cret\n"
DERIVED = "WXD_CPD_HOST=cpd.real.test\nWXD_API_KEY=k3y\n"
JSON = {"properties": {"connection": [{"name": "instance_id", "value": "x"}]}}


class _Patch:
    """Minimal monkeypatch so the file also runs without pytest."""
    def __init__(self):
        self._undo = []

    def setattr(self, obj, name, value):
        self._undo.append((obj, name, getattr(obj, name)))
        setattr(obj, name, value)

    def undo(self):
        for obj, name, old in reversed(self._undo):
            setattr(obj, name, old)


def _case(tmp: Path, env_text: str | None, *, oc: bool, json_ok: bool, kube: bool = False):
    env_path = tmp / ".env"
    if env_text is not None:
        env_path.write_text(env_text)
    pj = tmp / "instance_details.json"
    if json_ok:
        pj.write_text(json.dumps(JSON))
    p = _Patch()
    real_which = shutil.which
    p.setattr(pf.shutil, "which", lambda c, *a, **k: ("/fake/oc" if oc else None) if c == "oc" else real_which(c, *a, **k))
    kc = tmp / "kubeconfig"
    if kube:
        kc.write_text("x")
    p.setattr(pf, "oc_env_kubeconfig", lambda: kc)
    return env_path, pj, p


def _names(res):
    return [b[0] for b in res[0]]


def _run_blockers(tmp, env_text, *, oc, json_ok, tty=False, kube=False, **kw):
    env_path, pj, p = _case(tmp, env_text, oc=oc, json_ok=json_ok, kube=kube)
    try:
        env = pf.load_env(env_path)
        return pf.setup_blockers(env, env_path, tty=tty, presto_json=pj, **{"oc_login": True, **kw})
    finally:
        p.undo()


def test_placeholders_are_unset():
    assert pf.is_unset("https://api.your-cluster.example.com:6443")
    assert pf.is_unset("replace-with-kubeadmin-password")
    assert pf.is_unset("")
    assert not pf.is_unset("https://api.cluster.example.com:6443")
    assert not pf.is_unset("kubeadmin")


def test_bootstrap_is_the_three_template_keys():
    assert pf.BOOTSTRAP == ["WXD_OPENSHIFT_API", "WXD_OC_USER", "WXD_OC_PASSWORD"]


def test_no_env_no_tty_blocks_only_on_env():
    with tempfile.TemporaryDirectory() as d:
        assert _names(_run_blockers(Path(d), None, oc=False, json_ok=False)) == [".env"]


def test_no_env_on_tty_runs_wizard_but_needs_oc():
    with tempfile.TemporaryDirectory() as d:
        blockers, notes = _run_blockers(Path(d), None, oc=False, json_ok=False, tty=True)
        # without oc the wizard's login cannot run, so the JSON cannot be built either
        assert [b[0] for b in blockers] == ["oc", "connection JSON"] and notes
    with tempfile.TemporaryDirectory() as d:
        assert _run_blockers(Path(d), None, oc=True, json_ok=False, tty=True)[0] == []


def test_template_env_lists_everything_at_once():
    with tempfile.TemporaryDirectory() as d:
        names = _names(_run_blockers(Path(d), TEMPLATE, oc=False, json_ok=False))
        assert names == ["oc login values", "oc", "connection JSON"], names


def test_real_first_run_values_build_the_json():
    with tempfile.TemporaryDirectory() as d:
        assert _run_blockers(Path(d), REAL, oc=True, json_ok=False)[0] == []


def test_run_all_style_no_oc_login_with_derived_credentials_passes():
    with tempfile.TemporaryDirectory() as d:
        assert _run_blockers(Path(d), TEMPLATE + DERIVED, oc=False, json_ok=False, oc_login=False)[0] == []


def test_plain_setup_with_derived_credentials():
    # placeholder password: prepare_env skips the login (not fatal) -> nothing blocks
    with tempfile.TemporaryDirectory() as d:
        assert _run_blockers(Path(d), TEMPLATE + DERIVED, oc=False, json_ok=True)[0] == []
    # placeholder URL with a real password: the login itself fails -> blocks, with the skip hint
    with tempfile.TemporaryDirectory() as d:
        env = "WXD_OPENSHIFT_API=https://api.your-cluster.example.com:6443\nWXD_OC_PASSWORD=s3cret\n" + DERIVED
        blockers, _ = _run_blockers(Path(d), env, oc=True, json_ok=True)
        assert [b[0] for b in blockers] == ["oc login values"] and "--no-oc-login" in blockers[0][2]


def test_json_buildable_from_cpd_password_without_oc():
    with tempfile.TemporaryDirectory() as d:
        env = "WXD_CPD_HOST=cpd.real.test\nWXD_CPD_PASSWORD=pw\n"
        names = _names(_run_blockers(Path(d), env, oc=False, json_ok=False, oc_login=False))
        assert "connection JSON" not in names, names


def test_no_credentials_without_tty():
    with tempfile.TemporaryDirectory() as d:
        names = _names(_run_blockers(Path(d), "WXD_OC_USER=kubeadmin\n", oc=True, json_ok=True, oc_login=False))
        assert names == ["credentials"], names


def test_setup_gate_cli_exit_codes():
    """The entry point setup.sh calls: exit 1 + the list on stderr, exit 0 when complete."""
    with tempfile.TemporaryDirectory() as d:
        tmp = Path(d)
        (tmp / ".env").write_text(TEMPLATE)
        cmd = [sys.executable, str(Path(pf.__file__)), "--setup-gate",
               "--env-file", str(tmp / ".env"), "--presto-json", str(tmp / "missing.json"), "--no-oc"]
        p = subprocess.run(cmd, capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=60)
        assert p.returncode == 1 and "setup cannot start" in p.stderr and "connection JSON" in p.stderr
        (tmp / "ok.json").write_text(json.dumps(JSON))
        (tmp / ".env").write_text(REAL + DERIVED)
        cmd[-2] = str(tmp / "ok.json")
        p = subprocess.run(cmd[:-1] + ["--no-oc-login"], capture_output=True, text=True,
                           stdin=subprocess.DEVNULL, timeout=60)
        # the only possible blocker left is this machine's Python, never an input
        assert p.returncode == 0 or "Python >= 3.10" in p.stderr, p.stderr


class _R(pf.Report):
    def __init__(self):
        super().__init__()
        self.lines = []

    def line(self, kind, name, detail=""):
        self.lines.append((kind, name, detail))

    def section(self, title):
        pass


def _down_marquez():
    return {"configured": True, "up": False, "where": "local", "url": "http://localhost:5020"}


def _no_manta():
    return {"configured": False, "up": False, "url": ""}


def test_strict_lineage_only_blocks_when_dbt_runs():
    r = _R()
    pf.explain_run(r, {}, _down_marquez(), _no_manta(), True, ["governance", "catalog"])
    assert r.failed_required == []
    r = _R()
    pf.explain_run(r, {}, _down_marquez(), _no_manta(), True, ["dbt"])
    assert r.failed_required == ["Marquez down"]


def test_strict_lineage_trusts_the_docker_stage():
    r = _R()
    pf.explain_run(r, {}, _down_marquez(), _no_manta(), True, ["dbt"], docker_in=True)
    assert r.failed_required == [] and any("docker stage" in d for _, _, d in r.lines)


def test_tls_failure_is_minus_one_not_unreachable():
    """A server with an untrusted certificate is a TLS failure (-1), never 'unreachable' (0)."""
    if not shutil.which("openssl"):
        return
    with tempfile.TemporaryDirectory() as d:
        key, crt = Path(d) / "k.pem", Path(d) / "c.pem"
        r = subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", str(key),
                            "-out", str(crt), "-days", "1", "-subj", "/CN=localhost",
                            "-addext", "subjectAltName=DNS:localhost"],
                           capture_output=True, timeout=60)
        if r.returncode != 0:
            return

        # The server runs in its own interpreter: in this one lib/tls may have injected
        # truststore into ssl, which is a client-side trust store, not a server context.
        server = (
            "import http.server, ssl, sys\n"
            "class H(http.server.BaseHTTPRequestHandler):\n"
            "    def do_GET(self):\n"
            "        self.send_response(200); self.end_headers()\n"
            "    def log_message(self, *a): pass\n"
            "srv = http.server.HTTPServer(('127.0.0.1', 0), H)\n"
            "ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)\n"
            "ctx.load_cert_chain(sys.argv[1], sys.argv[2])\n"
            "srv.socket = ctx.wrap_socket(srv.socket, server_side=True)\n"
            "print(srv.server_address[1], flush=True)\n"
            "srv.serve_forever()\n")
        proc = subprocess.Popen([sys.executable, "-I", "-c", server, str(crt), str(key)],
                                stdout=subprocess.PIPE, text=True)
        try:
            port = int(proc.stdout.readline().strip())
            url = f"https://localhost:{port}/"
            other = Path(d) / "other.pem"      # a CA bundle that does not contain the server's cert
            subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout",
                            str(Path(d) / "k2.pem"), "-out", str(other), "-days", "1", "-subj", "/CN=x"],
                           capture_output=True, timeout=60)
            code, err = pf.http(url, str(other))
            assert code == -1 and pf.reach(code, err).startswith("TLS failure"), (code, err)
            if not pf.tls.init():
                # plain OpenSSL trusts the bundle as given; with truststore (.venv) the macOS
                # policy also wants a real CA above the leaf, which this fixture does not build
                code, _ = pf.http(url, str(crt))
                assert code == 200, code
        finally:
            proc.kill()
            proc.wait(timeout=10)


# ── OpenShift API reachability (setup gate + preflight) and the run-lock "running now" line ──
def _closed_port() -> int:
    import socket
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()                       # nothing listens there now: connect is refused at once
    return port


def test_openshift_api_blocker_rules():
    import os
    import socket
    p = _Patch()
    p.setattr(pf.shutil, "which", lambda c, *a, **k: "/fake/oc")
    proxies = ("HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy")
    p.setattr(pf.os, "environ", {k: v for k, v in os.environ.items() if k not in proxies})
    srv = socket.socket()
    srv.bind(("127.0.0.1", 0))
    srv.listen(1)
    try:
        up = {"WXD_OPENSHIFT_API": f"https://127.0.0.1:{srv.getsockname()[1]}"}
        down = {"WXD_OPENSHIFT_API": f"https://127.0.0.1:{_closed_port()}"}
        assert pf.openshift_api_blocker(up, login=True) is None
        b = pf.openshift_api_blocker(down, login=True)
        assert b and b[0] == "OpenShift API" and "unreachable" in b[1] and "--skip-preflight" in b[2], b
        assert pf.openshift_api_blocker(down, login=False) is None                  # --no-oc-login
        assert pf.openshift_api_blocker({"WXD_OPENSHIFT_API": "https://api.your-cluster.example.com:6443"},
                                        login=True) is None                         # placeholder: other rule
        p.setattr(pf.os, "environ", {**pf.os.environ, "HTTPS_PROXY": "http://proxy:3128"})
        assert pf.openshift_api_blocker(down, login=True) is None                   # oc goes via the proxy
        p.setattr(pf.os, "environ", {kk: vv for kk, vv in pf.os.environ.items() if kk != "HTTPS_PROXY"})
        p.setattr(pf.shutil, "which", lambda c, *a, **k: None)
        assert pf.openshift_api_blocker(down, login=True) is None                   # no oc: its own blocker
    finally:
        srv.close()
        p.undo()


def test_check_state_shows_the_lock_holder_only_while_alive():
    import os

    class R(pf.Report):
        def __init__(self):
            self.lines = []

        def section(self, title):
            pass

        def line(self, kind, name, detail=""):
            self.lines.append((kind, name, detail))

        def note(self, text):
            self.lines.append(("note", text, ""))

    with tempfile.TemporaryDirectory() as d:
        p = _Patch()
        p.setattr(pf, "ROOT", Path(d))
        p.setattr(pf, "_hist", lambda: [])
        try:
            lock = Path(d) / ".state/demo.lock"
            lock.mkdir(parents=True)
            (lock / "owner").write_text(f"pid={os.getpid()}\ncmd=run-all --only dbt\nstarted=t0\n"
                                        "log=/x/logs/demo.log\nstage=dbt\n")
            r = R()
            pf.check_state(r)
            run = [x for x in r.lines if x[1] == "RUNNING"]
            assert run and "run-all --only dbt" in run[0][2] and "stage dbt" in run[0][2], r.lines
            assert any("tail -f /x/logs/demo.log" in x[1] for x in r.lines), r.lines
            (lock / "owner").write_text("pid=999999\ncmd=setup\n")              # holder gone: stale
            r = R()
            pf.check_state(r)
            assert not [x for x in r.lines if x[1] == "RUNNING"], r.lines
            assert [x for x in r.lines if x[1] == "run lock" and "stale" in x[2]], r.lines
        finally:
            p.undo()


if __name__ == "__main__":
    fails = 0
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            try:
                fn()
                print(f"ok    {name}")
            except Exception as e:  # noqa: BLE001
                fails += 1
                print(f"FAIL  {name}: {e!r}")
    sys.exit(1 if fails else 0)
