#!/usr/bin/env python3
"""Tests for scripts/lib/health.py and scripts/setup/status_dashboard.py.

Offline: fake `docker` CLIs in a temp dir, a throw-away local HTTP server, a
temp repo tree. Run directly (``python3 scripts/setup/test_status_dashboard.py``)
or under pytest.
"""
from __future__ import annotations

import base64
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import unittest.mock
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(HERE))

from lib import health  # noqa: E402
import status_dashboard as sd  # noqa: E402


def jwt(exp: float) -> str:
    seg = base64.urlsafe_b64encode(json.dumps({"exp": exp}).encode()).decode().rstrip("=")
    return f"x.{seg}.y"


class FakeCli:
    """A `docker` executable in a temp dir; PATH and DEMO_CONTAINER_CLI point at it."""

    def __init__(self, script: str) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        exe = Path(self.tmp.name) / "docker"
        exe.write_text("#!/bin/sh\n" + script + "\n")
        exe.chmod(0o755)

    def __enter__(self) -> "FakeCli":
        self.saved = {k: os.environ.get(k) for k in ("PATH", "DEMO_CONTAINER_CLI")}
        os.environ["PATH"] = self.tmp.name + os.pathsep + "/usr/bin" + os.pathsep + "/bin"
        os.environ["DEMO_CONTAINER_CLI"] = "docker"
        return self

    def __exit__(self, *a) -> None:
        for k, v in self.saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        self.tmp.cleanup()


class HealthTests(unittest.TestCase):
    def test_token_seconds_left(self) -> None:
        now = 1_000_000.0
        self.assertAlmostEqual(health.token_seconds_left(jwt(now + 600), now), 600)
        self.assertLess(health.token_seconds_left(jwt(now - 5), now), 0)
        self.assertIsNone(health.token_seconds_left("not-a-jwt"))
        self.assertIsNone(health.token_seconds_left(jwt("soon") if False else "a.e30.b"))  # {} has no exp

    def test_fmt_span(self) -> None:
        self.assertEqual(health.fmt_span(42), "42s")
        self.assertEqual(health.fmt_span(303), "5m 03s")
        self.assertEqual(health.fmt_span(11 * 3600 + 24 * 60), "11h 24m")
        self.assertEqual(health.fmt_span(-90000), "1d 1h")

    def test_runtime_daemon_down(self) -> None:
        with FakeCli('echo "Cannot connect to the Docker daemon" >&2; exit 1'):
            p = health.probe_runtime(timeout=3)
        self.assertFalse(p.ok)
        self.assertEqual(p.installed, ["docker"])
        self.assertIn("not running", p.problem)
        self.assertIn("start", p.fix)

    def test_runtime_hung_daemon_is_bounded(self) -> None:
        with FakeCli("sleep 5"):
            t0 = time.monotonic()
            p = health.probe_runtime(timeout=0.5)
        self.assertLess(time.monotonic() - t0, 3)
        self.assertFalse(p.ok)
        self.assertIn("did not answer", p.problem)

    def test_runtime_up(self) -> None:
        with FakeCli('case "$1" in info) echo ok;; compose) exit 0;; *) echo x;; esac; exit 0'):
            p = health.probe_runtime(timeout=3)
        self.assertTrue(p.ok)
        self.assertTrue(p.compose)
        self.assertEqual(p.bin, "docker")

    def test_runtime_not_installed(self) -> None:
        saved = {k: os.environ.get(k) for k in ("PATH", "DEMO_CONTAINER_CLI")}
        os.environ["PATH"], os.environ["DEMO_CONTAINER_CLI"] = "/nonexistent", "docker"
        try:
            p = health.probe_runtime(timeout=1)
        finally:
            for k, v in saved.items():
                os.environ.pop(k, None) if v is None else os.environ.__setitem__(k, v)
        self.assertFalse(p.ok)
        self.assertIn("not installed", p.problem)

    def test_http_probe_statuses(self) -> None:
        class H(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                code = {"/ok": 200, "/denied": 401, "/moved": 302}.get(self.path, 404)
                self.send_response(code)
                if code == 302:
                    self.send_header("Location", "/ok")
                self.end_headers()
                self.wfile.write(b"hello")

            def log_message(self, *a) -> None:
                pass

        srv = HTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        base = f"http://127.0.0.1:{srv.server_port}"
        try:
            self.assertEqual(health.http_probe(base + "/ok").status, 200)
            self.assertEqual(health.http_probe(base + "/ok").body, "hello")
            self.assertEqual(health.http_probe(base + "/denied").status, 401)
            self.assertEqual(health.http_probe(base + "/moved").status, 302)   # not followed
            self.assertEqual(health.http_probe(base + "/nope").status, 404)
        finally:
            srv.shutdown()
        dead = health.http_probe("http://127.0.0.1:9/", timeout=1)
        self.assertEqual(dead.status, 0)
        self.assertTrue(dead.error)


class DashboardTests(unittest.TestCase):
    def test_summarize_orders_by_stage_and_merges(self) -> None:
        secs = [sd.Section("a", "A", [
            sd.gap("warn", "Marquez", "down", "docker", "bin/demo docker up"),
            sd.gap("fail", "raw tables", "missing", "ingest", "bin/demo run-all --only ingest"),
            sd.gap("fail", "API key", "REJECTED", "setup", "bin/demo rotate"),
            sd.gap("warn", "Metabase", "down", "docker", "bin/demo docker up"),
            sd.Item("ok", "fine", ""),
        ])]
        s = sd.summarize(secs)
        self.assertEqual([g["stage"] for g in s["gaps"]], ["setup", "docker", "ingest"])
        self.assertEqual(s["gaps"][1]["names"], ["Marquez", "Metabase"])
        self.assertEqual((s["required"], s["optional"], s["exit_code"]), (2, 2, 1))
        self.assertTrue(s["verdict"].startswith("NOT COMPLETE"))

    def test_verdicts_and_strict(self) -> None:
        warn = [sd.Section("a", "A", [sd.gap("warn", "x", "", "docker", "bin/demo docker up")])]
        self.assertEqual(sd.summarize(warn)["exit_code"], 0)
        self.assertEqual(sd.summarize(warn, strict=True)["exit_code"], 1)
        clean = [sd.Section("a", "A", [sd.Item("ok", "x")])]
        self.assertTrue(sd.summarize(clean)["verdict"].startswith("ALL GOOD"))
        self.assertTrue(sd.summarize(clean, live=False)["verdict"].startswith("LOCAL FILES OK"))

    def test_local_section_detects_stale_upload_and_missing_seed(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            (root / "01-dbt/models/bronze").mkdir(parents=True)
            (root / "01-dbt/seeds").mkdir()
            (root / ".state").mkdir()
            (root / "01-dbt/models/bronze/bronze_sources.yml").write_text(
                "tables:\n  - name: raw_a\n  - name: raw_b\n")
            (root / "01-dbt/seeds/raw_a.csv").write_text("h\n1\n2\n")
            (root / ".state/upload.json").write_text(json.dumps({
                "prefix": "p", "ts": 1, "files": {"p/raw/raw_a.csv": {"size": 1, "sha256": "0"}}}))
            items = {i.name: i for i in sd.sec_local(sd.Ctx(root, {}, live=False))}
        self.assertEqual(items["seeds (raw_*.csv)"].status, "fail")
        self.assertIn("raw_b", items["seeds (raw_*.csv)"].detail)
        self.assertEqual(items["seeds (raw_*.csv)"].stage, "setup")
        self.assertEqual(items["upload manifest"].status, "warn")
        self.assertIn("changed since upload", items["upload manifest"].detail)
        self.assertEqual(items["ingest state"].stage, "ingest")

    def test_credentials_never_print_secrets_and_flag_expired_token(self) -> None:
        secret = "SUPERSECRETKEY123"
        with tempfile.TemporaryDirectory() as td:
            env = {"WXD_CPD_HOST": "h.example", "WXD_HOST": "p.example", "WXD_INSTANCE_ID": "1",
                   "WXD_PRESTO_ENGINE_ID": "e", "WXD_API_KEY": secret,
                   "WXD_SPARK_BEARER_TOKEN": jwt(time.time() - 3600)}
            (Path(td) / ".env").write_text("x=1\n")
            items = sd.sec_credentials(sd.Ctx(Path(td), env, live=False))
        blob = json.dumps([sd.asdict(i) for i in items])
        self.assertNotIn(secret, blob)
        self.assertNotIn(env["WXD_SPARK_BEARER_TOKEN"], blob)
        tok = next(i for i in items if i.name == "WXD_SPARK_BEARER_TOKEN")
        self.assertEqual((tok.status, tok.cmd), ("warn", "bin/demo token"))
        self.assertIn("EXPIRED", tok.detail)

    def test_cli_no_live_json_shape_and_bad_section(self) -> None:
        r = subprocess.run([sys.executable, str(HERE / "status_dashboard.py"), "--no-live", "--json",
                            "--section", "local,state"], capture_output=True, text=True, timeout=60)
        self.assertIn(r.returncode, (0, 1), r.stderr)
        data = json.loads(r.stdout)
        self.assertEqual([s["key"] for s in data["sections"]], ["local", "state"])
        self.assertFalse(data["live"])
        self.assertIn("verdict", data)
        bad = subprocess.run([sys.executable, str(HERE / "status_dashboard.py"), "--section", "nope"],
                             capture_output=True, text=True, timeout=60)
        self.assertEqual(bad.returncode, 2)

    def test_require_runtime_gate(self) -> None:
        with FakeCli('echo down >&2; exit 1'):
            self.assertEqual(sd.gate_runtime(), 1)
        with FakeCli('exit 0'):
            self.assertEqual(sd.gate_runtime(), 0)


class OcProbeTests(unittest.TestCase):
    """The reporting probe uses the private .env login, never the ambient ~/.kube/config."""

    def _run(self, kubeconfig_exists: bool) -> "tuple[sd.Item, list[list[str]]]":
        calls: list[list[str]] = []

        def fake_run(cmd, timeout=20):
            calls.append(cmd)
            out = "https://api.c.test:6443" if "--show-server" in cmd else "1"
            return subprocess.CompletedProcess(cmd, 0, out, "")

        with tempfile.TemporaryDirectory() as td:
            kc = Path(td) / "kubeconfig"
            if kubeconfig_exists:
                kc.write_text("x")
            env = {"WXD_OPENSHIFT_API": "https://api.c.test:6443", "WXD_CPD_HOST": "cpd.apps.c.test"}
            with unittest.mock.patch.object(sd.shutil, "which", return_value="/fake/oc"), \
                    unittest.mock.patch.object(sd.preflight, "oc_env_kubeconfig", return_value=kc), \
                    unittest.mock.patch.object(sd.preflight, "_run", side_effect=fake_run):
                return sd._oc_probe(sd.Ctx(Path(td), env)), calls

    def test_no_private_login_means_no_oc_call(self) -> None:
        item, calls = self._run(False)
        self.assertEqual((item.status, calls), ("skip", []))
        self.assertIn(".state/kubeconfig", item.detail)

    def test_every_oc_call_names_the_private_kubeconfig(self) -> None:
        item, calls = self._run(True)
        self.assertEqual(item.status, "ok")
        self.assertEqual(len(calls), 3)
        self.assertTrue(all(c[0] == "oc" and c[1].startswith("--kubeconfig=") for c in calls), calls)


if __name__ == "__main__":
    unittest.main(verbosity=2)
