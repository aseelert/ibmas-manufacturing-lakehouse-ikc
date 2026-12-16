#!/usr/bin/env python3
"""Offline tests for scripts/lineage/emit_openlineage.py — a throw-away local
HTTP server plays Manta/CPD and Marquez; nothing reaches a cluster.

What is pinned here: the outcome of an emission is visible (exit code, the
``lineage:`` line, .state/lineage.json), the Manta preflight refuses to send on
a rejected credential or a missing Presto DSD, no trust anchor means no send,
and the temp transport config holding the API key is 0600 and removed.

History recording is off (DEMO_NO_HISTORY) and the state file is redirected to a
temp dir, so nothing under logs/ or .state/ is touched.

Run: ``python3 scripts/lineage/test_emit_openlineage.py`` or under pytest.
"""
from __future__ import annotations

import json
import os
import stat
import sys
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
os.environ["DEMO_NO_HISTORY"] = "1"

import emit_openlineage as eo  # noqa: E402

DSD = "test-presto-dsd"


class _Handler(BaseHTTPRequestHandler):
    cfg: dict = {}
    seen: list = []

    def log_message(self, *a) -> None:  # noqa: D401
        pass

    def _send(self, code: int, body: object = None) -> None:
        data = json.dumps(body).encode() if body is not None else b""
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:  # noqa: N802
        self.seen.append(("GET", self.path, self.headers.get("Authorization", "")))
        if self.path.startswith(eo.MANTA_PROBE_PATH):
            return self._send(self.cfg.get("probe", 200), {})
        if self.path.startswith("/v2/catalogs"):
            code = self.cfg.get("catalogs", 200)
            return self._send(code, {"catalogs": [
                {"metadata": {"guid": "pc"}, "entity": {"uid": "ibm-global-catalog"}}]})
        if self.path.startswith("/api/v1/namespaces"):
            return self._send(200, {"namespaces": []})
        if self.path.startswith("/v2/assets/"):
            # the direct read by WXD_DSD_ID, which does not go through the search index
            if self.cfg.get("dsd_by_id"):
                return self._send(200, {"metadata": {"name": DSD}})
            return self._send(404, {})
        self._send(404, {})

    def do_POST(self) -> None:  # noqa: N802
        n = int(self.headers.get("Content-Length") or 0)
        self.rfile.read(n)
        self.seen.append(("POST", self.path, self.headers.get("Authorization", "")))
        if self.path.startswith("/v2/asset_types/ibm_data_source/search"):
            names = [DSD] if self.cfg.get("dsd", True) else ["something-else"]
            return self._send(200, {"results": [{"metadata": {"name": x}} for x in names]})
        self._send(404, {})


class EmitTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.srv = HTTPServer(("127.0.0.1", 0), _Handler)
        threading.Thread(target=cls.srv.serve_forever, daemon=True).start()
        cls.url = f"http://127.0.0.1:{cls.srv.server_port}"

    @classmethod
    def tearDownClass(cls) -> None:
        cls.srv.shutdown()

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        d = Path(self.tmp.name)
        (d / "target").mkdir()
        (d / "target" / "run_results.json").write_text("{}")
        self.target = d / "target"
        self._env = dict(os.environ)
        for k in ("OPENLINEAGE_URL", "OPENLINEAGE_CONFIG", "WXD_SSL_VERIFY"):
            os.environ.pop(k, None)
        os.environ.update(OPENLINEAGE_MANTA_URL=self.url, WXD_API_KEY="k-secret",
                          WXD_CPD_USERNAME="cpadmin", WXD_CPD_DSD=DSD,
                          WXD_SSL_VERIFY="false")
        self._saved = (eo.LINEAGE_STATE, eo._send_events, eo.patch_openlineage)
        eo.LINEAGE_STATE = d / "lineage.json"
        eo.patch_openlineage = lambda: None
        self.sent: list[str] = []
        self.send_result = (0, 26, 0)

        def fake_send(args, project_dir, target_path, profile_name, label):
            self.sent.append(label)
            if label == "manta":
                # the transport config exists while sending, holds the key, is 0600
                cfg = Path(os.environ["OPENLINEAGE_CONFIG"])
                self.assertEqual(stat.S_IMODE(cfg.stat().st_mode), 0o600)
                self.assertIn("ZenApiKey", cfg.read_text())
                self.cfg_path = cfg
            return self.send_result
        eo._send_events = fake_send
        _Handler.cfg = {}
        _Handler.seen = []

    def tearDown(self) -> None:
        eo.LINEAGE_STATE, eo._send_events, eo.patch_openlineage = self._saved
        os.environ.clear()
        os.environ.update(self._env)
        self.tmp.cleanup()

    def run_main(self, *extra: str) -> int:
        return eo.main(["--project-dir", str(HERE), "--target-path", str(self.target),
                        "--backend", "manta", *extra])

    def state(self) -> dict:
        return json.loads(eo.LINEAGE_STATE.read_text())["backends"]

    def test_ok_records_outcome(self) -> None:
        self.assertEqual(self.run_main(), 0)
        self.assertEqual(self.sent, ["manta"])
        self.assertEqual(self.state()["manta"]["outcome"], "ok")
        self.assertEqual(self.state()["manta"]["events_ok"], 26)
        # the probe and the catalog checks carry the credential, the probe does not
        auth = {p.split("?")[0]: a for m, p, a in _Handler.seen}
        self.assertEqual(auth[eo.MANTA_PROBE_PATH], "")
        self.assertTrue(auth["/v2/catalogs"].startswith("ZenApiKey "))

    def test_rejected_events_fail_with_rc2(self) -> None:
        self.send_result = (2, 0, 26)
        self.assertEqual(self.run_main(), 2)
        rec = self.state()["manta"]
        self.assertEqual((rec["outcome"], rec["events_failed"]), ("failed", 26))

    def test_rejected_credential_never_sends(self) -> None:
        _Handler.cfg = {"catalogs": 401}
        self.assertEqual(self.run_main(), 2)
        self.assertEqual(self.sent, [])
        self.assertIn("credential rejected", self.state()["manta"]["reason"])

    def test_missing_dsd_skips_with_rc3(self) -> None:
        _Handler.cfg = {"dsd": False}
        self.assertEqual(self.run_main(), 3)
        self.assertEqual(self.sent, [])
        rec = self.state()["manta"]
        self.assertEqual(rec["outcome"], "skipped")
        self.assertIn("catalog --dsd-only", rec["reason"])

    def test_missing_dsd_can_be_overridden(self) -> None:
        _Handler.cfg = {"dsd": False}
        self.assertEqual(self.run_main("--no-dsd-check"), 0)
        self.assertEqual(self.sent, ["manta"])

    def test_unreachable_manta_is_a_failure(self) -> None:
        _Handler.cfg = {"probe": 404}
        self.assertEqual(self.run_main(), 2)
        self.assertEqual(self.state()["manta"]["outcome"], "unreachable")

    def test_no_trust_anchor_never_sends(self) -> None:
        os.environ.pop("WXD_SSL_VERIFY")
        saved = (eo.tls.DEFAULT_CA, eo.tls._os_store)
        eo.tls.DEFAULT_CA, eo.tls._os_store = Path(self.tmp.name) / "none.pem", False
        try:
            self.assertEqual(self.run_main(), 2)
        finally:
            eo.tls.DEFAULT_CA, eo.tls._os_store = saved
        self.assertEqual(self.sent, [])
        self.assertEqual(_Handler.seen, [])

    def test_empty_search_but_dsd_readable_by_id_sends(self) -> None:
        # the search index answers empty (wkc-search problem) while the DSD exists
        _Handler.cfg = {"dsd": False, "dsd_by_id": True}
        os.environ["WXD_DSD_ID"] = "d-123"
        self.assertEqual(self.run_main(), 0)
        self.assertEqual(self.sent, ["manta"])
        self.assertIn(("GET", "/v2/assets/d-123?catalog_id=pc"),
                      [(m, p) for m, p, _ in _Handler.seen])

    def test_empty_search_and_dsd_gone_by_id_skips(self) -> None:
        _Handler.cfg = {"dsd": False, "dsd_by_id": False}
        os.environ["WXD_DSD_ID"] = "d-123"
        self.assertEqual(self.run_main(), 3)
        self.assertEqual(self.sent, [])

    def test_emit_counter_counts_at_the_client(self) -> None:
        from openlineage.client.client import OpenLineageClient as cls
        real = cls.emit

        def fake_emit(client, event):
            if event == "bad":
                raise RuntimeError("HTTP 401")
            return None

        cls.emit = fake_emit
        try:
            with eo._EmitCounter() as c:
                for ev in ("ok", "bad", "ok"):
                    try:
                        cls.emit(None, ev)
                    except RuntimeError:
                        pass
            self.assertTrue(c.active)
            self.assertEqual((c.ok, c.failed), (2, 1))
            self.assertIs(cls.emit, fake_emit)          # restored on exit
            # the client counts win over log text that says something else
            log = eo._ProgressLogHandler()
            log.emitted, log.failed = 99, 0
            self.assertEqual(eo._delivery_counts(c, log), (2, 1))
            # nothing counted at the client (patch inactive or no event): the log lines decide
            self.assertEqual(eo._delivery_counts(eo._EmitCounter(), log), (99, 0))
        finally:
            cls.emit = real

    def test_state_merges_backends(self) -> None:
        eo.LINEAGE_STATE.write_text(json.dumps(
            {"backends": {"marquez": {"outcome": "ok"}}}))
        self.run_main()
        self.assertEqual(set(self.state()), {"manta", "marquez"})

    def test_counter_reads_library_log_lines(self) -> None:
        import logging
        c = eo._ProgressLogHandler()
        lg = logging.getLogger("t-emit")
        lg.addHandler(c)
        lg.propagate = False
        lg.setLevel(logging.INFO)
        lg.warning("OpenLineage client failed to emit event %s runId %s. Exception: %s",
                   "START", "r", "401 Client Error")
        lg.info("Emitted %d OpenLineage events", 25)
        self.assertEqual((c.failed, c.emitted), (1, 25))


class TempConfigCleanup(unittest.TestCase):
    def test_config_file_removed_at_exit(self) -> None:
        import subprocess
        with tempfile.TemporaryDirectory() as d:
            code = (
                "import os, sys; sys.path.insert(0, %r); import emit_openlineage as eo;"
                "os.environ['OPENLINEAGE_MANTA_URL']='https://x'; os.environ['WXD_API_KEY']='k';"
                "eo.resolve_manta_transport(True); print(os.environ['OPENLINEAGE_CONFIG'])"
            ) % str(HERE)
            env = {**os.environ, "TMPDIR": d, "DEMO_NO_HISTORY": "1"}
            out = subprocess.run([sys.executable, "-c", code], env=env, text=True,
                                 capture_output=True, check=True).stdout.strip()
            self.assertTrue(out.startswith(d) or "ol_manta_" in out)
            self.assertFalse(Path(out).exists())
            self.assertEqual([p for p in os.listdir(d) if p.startswith("ol_manta_")], [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
