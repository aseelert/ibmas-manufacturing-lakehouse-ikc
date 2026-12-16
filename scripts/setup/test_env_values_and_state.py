#!/usr/bin/env python3
"""Offline tests for the .env value rules, secret masking, CPD name defaults, the oc timeouts,
the run-lock / lineage state lines and the authenticated Manta probe.

    .venv/bin/python -m pytest -q scripts/setup/test_env_values_and_state.py
    .venv/bin/python scripts/setup/test_env_values_and_state.py      # without pytest

Nothing here touches the cluster, docker, the real .env or .state: files live in temp dirs,
`oc` is a fake on PATH, HTTP goes to a throw-away local server.
"""
from __future__ import annotations

import io
import json
import os
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

HERE = Path(__file__).resolve().parent
SCRIPTS = HERE.parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(SCRIPTS))
os.environ["DEMO_NO_HISTORY"] = "1"

from lib import oc_env  # noqa: E402

oc_env.ensure = lambda: (None, "stubbed in tests")    # no import below may log in

import preflight as pf  # noqa: E402
import prepare_env as pe  # noqa: E402

TRICKY = {
    "PLAIN": "abc-123_XYZ.v",
    "DOLLAR": "pa$word",
    "SPACE": "two words",
    "HASH": "a#b",
    "HASH_SPACE": "a #b",
    "DQUOTE": 'say "hi"',
    "BACKSLASH": r"c:\path",
    "BACKTICK": "x`y`",
}


class EnvValueTests(unittest.TestCase):
    def test_write_then_every_reader_sees_the_same_value(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            env = Path(d) / ".env"
            pe._write_env(env, [], dict(TRICKY), backup=False)
            self.assertEqual(stat.S_IMODE(env.stat().st_mode), 0o600)
            self.assertEqual(pe._read_env(env)[1], TRICKY)
            self.assertEqual(pf.load_env(env), TRICKY)
            from dotenv import dotenv_values
            self.assertEqual(dict(dotenv_values(env, interpolate=False)), TRICKY)
            # bin/demo does `set -a; source .env`
            script = "set -a; source \"$1\"; set +a; " + "; ".join(
                f'printf "%s\\0" "${{{k}}}"' for k in TRICKY)
            out = subprocess.run(["bash", "-c", script, "x", str(env)], capture_output=True,
                                 text=True, check=True).stdout.split("\0")[:-1]
            self.assertEqual(dict(zip(TRICKY, out)), TRICKY)

    def test_read_env_unwraps_quotes_and_keeps_inner_hash(self) -> None:
        self.assertEqual(pe._parse_env_value("'abc'"), "abc")              # set_key's default
        self.assertEqual(pe._parse_env_value("'a # b'  # note"), "a # b")
        self.assertEqual(pe._parse_env_value('"x"   # note'), "x")
        self.assertEqual(pe._parse_env_value("pa#ss  # note"), "pa#ss")
        with tempfile.TemporaryDirectory() as d:
            env = Path(d) / ".env"
            env.write_text("WXD_DSD_ID='d-1'  # from set_key\nexport K=v\n")
            self.assertEqual(pe._read_env(env)[1], {"WXD_DSD_ID": "d-1", "K": "v"})
            self.assertEqual(pf.load_env(env), {"WXD_DSD_ID": "d-1", "K": "v"})

    def test_secrets_are_masked_by_name(self) -> None:
        for k in ("OM_FERNET_KEY", "WXD_OBJECT_STORE_SECRET_KEY", "WXD_OBJECT_STORE_ACCESS_KEY",
                  "WXD_REPORTING_PG_PASSWORD", "WXD_API_KEY", "WXD_SPARK_BEARER_TOKEN",
                  "SOME_PASSWD", "X_SECRET"):
            self.assertEqual(pe._display_env_value(k, "s3cr3t-value"), "<set>", k)
        for k in ("WXD_OBJECT_STORE_ACCESS_KEY_NAME", "WXD_OBJECT_STORE_SECRET_NAME", "WXD_HOST"):
            self.assertEqual(pe._display_env_value(k, "visible"), "visible", k)

    def test_cpd_names_derive_from_demo_name_only_on_a_fresh_env(self) -> None:
        fresh = pe._cpd_name_defaults("acme-demo", fresh=True)
        self.assertEqual(fresh["WXD_CPD_PROJECT"], "acme-demo-project")
        self.assertEqual(fresh["WXD_CPD_DSD"], "acme-demo-presto-dsd")
        self.assertEqual(fresh["WXD_CPD_PG_CONNECTION"], "acme-demo-reporting-pg-con")
        old = pe._cpd_name_defaults("acme-demo", fresh=False)
        self.assertEqual(old, pe._LEGACY_CPD_NAMES)
        self.assertNotIn("WXD_CPD_PG_CONNECTION", old)

    def test_backup_prune_never_touches_manual_backups(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            env = Path(d) / ".env"
            manual = Path(d) / ".env.backup.manual.20260909-100506"
            manual.write_text("keep me")
            os.utime(manual, (1, 1))
            for i in range(7):
                env.write_text(f"V={i}\n")
                (Path(d) / f".env.backup.2026010{i}-000000").write_text(f"V={i - 1}\n")
            os.environ.pop("DEMO_NO_ENV_BACKUP", None)
            pe._backup_env(env)
            self.assertTrue(manual.is_file())
            self.assertEqual(len(list(Path(d).glob(".env.backup.[0-9]*"))), pe._ENV_BACKUP_KEEP)

    def test_password_from_stdin_keeps_trailing_blanks(self) -> None:
        real = sys.stdin
        sys.stdin = io.StringIO("pw with blank \nignored\n")
        try:
            self.assertEqual(pe._read_password_stdin("x"), "pw with blank ")
        finally:
            sys.stdin = real


class OcTimeoutTests(unittest.TestCase):
    def test_slow_oc_gives_a_clear_reason_and_request_timeout(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            oc = Path(d) / "oc"
            log = Path(d) / "argv"
            oc.write_text(f'#!/bin/sh\necho "$@" > {log}\nsleep 5\n')
            oc.chmod(0o755)
            env = {**os.environ, "PATH": f"{d}:{os.environ['PATH']}",
                   "WXD_OPENSHIFT_API": "https://api.slow.test:6443"}
            old = dict(os.environ)
            os.environ.update(env)
            try:
                t0 = time.monotonic()
                with self.assertRaises(oc_env.OcTimeout) as cm:
                    oc_env._run(["oc", "whoami"], timeout=1)
                self.assertLess(time.monotonic() - t0, 4)
            finally:
                os.environ.clear()
                os.environ.update(old)
            self.assertIn("timed out after 1s", str(cm.exception))
            self.assertIn("api.slow.test", str(cm.exception))
            self.assertIn(f"--request-timeout={oc_env.OC_REQUEST_TIMEOUT}s", log.read_text())


class _Manta(BaseHTTPRequestHandler):
    catalogs = 200

    def log_message(self, *a) -> None:  # noqa: D401
        pass

    def do_GET(self) -> None:  # noqa: N802
        code = 200 if "scanner-service" in self.path else \
            type(self).catalogs if self.path.startswith("/v2/catalogs") else 404
        if self.path.startswith("/v2/catalogs") and not self.headers.get(
                "Authorization", "").startswith("ZenApiKey "):
            code = 401
        self.send_response(code)
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"{}")


class _R(pf.Report):
    def __init__(self) -> None:
        super().__init__()
        self.lines: list = []

    def section(self, title: str) -> None:
        pass

    def line(self, kind: str, name: str, detail: str = "") -> None:
        self.lines.append((kind, name, detail))

    def note(self, text: str) -> None:
        self.lines.append(("note", text, ""))


class StateAndMantaTests(unittest.TestCase):
    def test_manta_state_needs_an_accepted_credential(self) -> None:
        srv = HTTPServer(("127.0.0.1", 0), _Manta)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            env = {"OPENLINEAGE_MANTA_URL": f"http://127.0.0.1:{srv.server_port}",
                   "WXD_API_KEY": "k", "WXD_CPD_USERNAME": "cpadmin"}
            _Manta.catalogs = 200
            r = _R()
            self.assertTrue(pf._manta_state(r, env, False)["up"])
            _Manta.catalogs = 401
            r = _R()
            st = pf._manta_state(r, env, False)
            self.assertFalse(st["up"])
            self.assertTrue(any(n == "Manta credential" and "401" in d for _, n, d in r.lines), r.lines)
        finally:
            srv.shutdown()

    def _state(self, tmp: Path, *, lock_pid: "int | None") -> list:
        real_root, real_hist = pf.ROOT, pf._hist
        pf.ROOT, pf._hist = tmp, (lambda: [])
        try:
            (tmp / "logs").mkdir(exist_ok=True)
            (tmp / "logs/last-status.json").write_text(json.dumps(
                {"command": "reset", "args": "--dry-run", "exit_code": 0, "seconds": 1, "log": "x"}))
            (tmp / ".state").mkdir(exist_ok=True)
            (tmp / ".state/lineage.json").write_text(json.dumps({"backends": {
                "manta": {"outcome": "failed", "reason": "credential rejected (HTTP 401)",
                          "events_ok": 0, "events_failed": 26, "ts": time.time() - 60},
                "marquez": {"outcome": "ok", "events_ok": 26, "events_failed": 0, "ts": time.time()}}}))
            if lock_pid is not None:
                (tmp / ".state/demo.lock").mkdir(exist_ok=True)
                (tmp / ".state/demo.lock/owner").write_text(
                    f"pid={lock_pid}\ncmd=run-all\nstarted=t0\nstage=dbt\nlog=/l/x.log\n")
            r = _R()
            pf.check_state(r)
            return r.lines
        finally:
            pf.ROOT, pf._hist = real_root, real_hist

    def test_running_suppresses_last_command_and_lineage_is_shown(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            lines = self._state(Path(d), lock_pid=os.getpid())
            names = [n for _, n, _ in lines]
            self.assertEqual(names[0], "RUNNING")
            self.assertNotIn("last command", names)
            manta = [x for x in lines if x[1] == "lineage → manta"]
            self.assertTrue(manta and manta[0][0] == "warn" and "26/26 rejected" in manta[0][2], lines)
            self.assertTrue([x for x in lines if x[1] == "lineage → marquez" and x[0] == "ok"])

    def test_no_lock_shows_last_command(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            names = [n for _, n, _ in self._state(Path(d), lock_pid=None)]
            self.assertIn("last command", names)
            self.assertNotIn("RUNNING", names)


class SetupGateTests(unittest.TestCase):
    """Derived keys + a placeholder (or no) oc password: prepare_env skips the login, so the
    gate must not block on an unreachable API — but a real password makes the login fatal."""

    def gate(self, lines: list, *args: str) -> subprocess.CompletedProcess:
        with tempfile.NamedTemporaryFile("w", suffix=".env", delete=False) as f:
            f.write("\n".join(lines) + "\n")
        try:
            return subprocess.run([sys.executable, str(HERE / "preflight.py"), "--setup-gate",
                                   "--env-file", f.name, *args], stdin=subprocess.DEVNULL,
                                  capture_output=True, text=True, timeout=60)
        finally:
            os.unlink(f.name)

    def test_gate_skips_the_api_probe_without_a_login_credential(self) -> None:
        import socket
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
        s.close()                                   # nothing listens there now
        base = [f"WXD_OPENSHIFT_API=https://127.0.0.1:{port}", "WXD_CPD_HOST=h.invalid",
                "WXD_API_KEY=k"]
        p = self.gate(base + ["WXD_OC_PASSWORD=replace-with-kubeadmin-password"])
        self.assertEqual(p.returncode, 0, p.stderr)
        p = self.gate(base)
        self.assertEqual(p.returncode, 0, p.stderr)
        p = self.gate(base + ["WXD_OC_PASSWORD=real"])
        self.assertEqual(p.returncode, 1, p.stderr)
        self.assertIn("OpenShift API", p.stderr)
        p = self.gate(base + ["WXD_OC_PASSWORD=real"], "--no-oc-login")
        self.assertEqual(p.returncode, 0, p.stderr)


class SubmitDryRunTests(unittest.TestCase):
    def test_dry_run_without_targets_shows_placeholders(self) -> None:
        sys.path.insert(0, str(SCRIPTS / "spark"))
        import submit_job as sj
        saved = {k: os.environ.pop(k, None) for k in
                 ("WXD_SPARK_APPLICATIONS_ENDPOINT", "WXD_INSTANCE_ID", "WXD_SPARK_ENGINE_ID")}
        try:
            ep, iid, eng = sj._spark_target(required=False)
            self.assertIn("<unset: WXD_SPARK_APPLICATIONS_ENDPOINT>", ep)
            self.assertIn("<unset: WXD_INSTANCE_ID>", iid)
            self.assertIn("<unset: WXD_SPARK_ENGINE_ID>", eng)
            with self.assertRaises(SystemExit):
                sj._spark_target(required=True)
        finally:
            for k, v in saved.items():
                if v is not None:
                    os.environ[k] = v


class ValidatorEngineTests(unittest.TestCase):
    def test_engine_id_comes_from_env_list_or_json_never_a_literal(self) -> None:
        import importlib.util
        spec = importlib.util.spec_from_file_location(
            "wxd_validator", SCRIPTS / "mcp" / "watsonxdata-validator-mcp.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        listed = [{"type": "presto", "engine_id": "presto11"}, {"type": "presto", "engine_id": "presto22"}]
        mod.ENV = {"WXD_PRESTO_ENGINE_ID": "presto22"}
        self.assertEqual(mod._presto_engine_id(listed), "presto22")
        mod.ENV = {"WXD_PRESTO_ENGINE_ID": "gone99"}
        self.assertEqual(mod._presto_engine_id(listed), "presto11")
        mod.ENV = {"WXD_PRESTO_ENGINE_ID": "pinned"}
        self.assertEqual(mod._presto_engine_id([]), "pinned")
        with tempfile.TemporaryDirectory() as d:
            mod.ROOT = Path(d)
            mod.ENV = {}
            with self.assertRaises(ValueError):
                mod._presto_engine_id([])
            (Path(d) / "watsonx_data").mkdir()
            (Path(d) / "watsonx_data/instance_details.json").write_text(json.dumps(
                {"properties": {"connection": [{"name": "engine_id", "value": "presto77"}]}}))
            self.assertEqual(mod._presto_engine_id([]), "presto77")


if __name__ == "__main__":
    unittest.main(verbosity=2)
