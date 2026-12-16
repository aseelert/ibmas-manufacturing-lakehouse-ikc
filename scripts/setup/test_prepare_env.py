#!/usr/bin/env python3
"""Offline tests for the .env bootstrap: scripts/lib/oc_env.py, scripts/setup/prepare_env.py,
scripts/setup/build_presto_json.py and scripts/setup/get_token.py.

No cluster, no network: fake `openssl` CLIs in a temp dir, patched subprocess/requests, temp
files. oc_env.ensure is stubbed BEFORE build_presto_json is imported (it logs in at import), so
the repo's real .state/kubeconfig is never touched. Run directly
(``python3 scripts/setup/test_prepare_env.py``) or under pytest.
"""
from __future__ import annotations

import io
import json
import os
import stat
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(HERE))
os.environ["DEMO_NO_HISTORY"] = "1"      # get_token's steps must not land in logs/run-history.jsonl

from lib import oc_env  # noqa: E402

oc_env.ensure = lambda: (None, "stubbed in tests")   # build_presto_json calls use() at import

import build_presto_json as bpj  # noqa: E402
import get_token as gt  # noqa: E402
import prepare_env as pe  # noqa: E402

S_CLIENT = """CONNECTED(00000003)
---
Certificate chain
 0 s:CN=api.example.org
   i:OU=openshift, CN=kube-apiserver-lb-signer
   a:PKEY: rsaEncryption, 2048 (bit); sigalg: RSA-SHA256
-----BEGIN CERTIFICATE-----
LEAF
-----END CERTIFICATE-----
 1 s:OU=openshift, CN=kube-apiserver-lb-signer
   i:OU=openshift, CN=kube-apiserver-lb-signer
-----BEGIN CERTIFICATE-----
ROOT
-----END CERTIFICATE-----
---
"""


class FakeBin:
    """Executables in a temp dir, first on PATH."""

    def __init__(self, **scripts: str) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        for name, body in scripts.items():
            p = Path(self.tmp.name) / name
            p.write_text("#!/bin/sh\n" + body)
            p.chmod(0o755)
        self.patch = mock.patch.dict(os.environ, {"PATH": self.tmp.name + os.pathsep + os.environ["PATH"]})

    def __enter__(self):
        self.patch.start()
        return self

    def __exit__(self, *exc):
        self.patch.stop()
        self.tmp.cleanup()


class OcEnvTests(unittest.TestCase):
    def test_served_certs_parses_chain_and_roots(self):
        out = Path(tempfile.mkdtemp()) / "out.txt"
        out.write_text(S_CLIENT)
        with FakeBin(openssl=f"cat '{out}'\n"):
            certs = oc_env.served_certs("api.example.org", 6443)
        self.assertEqual([c["subject"] for c in certs],
                         ["CN=api.example.org", "OU=openshift, CN=kube-apiserver-lb-signer"])
        self.assertEqual(oc_env._roots(certs), [certs[1]["pem"]])           # only the self-signed root

    def test_served_certs_timeout_is_empty(self):
        with FakeBin(openssl="sleep 5\n"):
            self.assertEqual(oc_env.served_certs("h", 443, timeout=1), [])

    def test_kubeconfig_written_0600_with_ca_and_no_insecure(self):
        tmp = Path(tempfile.mkdtemp())
        with mock.patch.object(oc_env, "KUBECONFIG", tmp / ".state" / "kubeconfig"):
            oc_env._write_kubeconfig("https://api.x:6443", "sha256~tok", "/ca.pem")
            cfg = json.loads(oc_env.KUBECONFIG.read_text())
            mode = stat.S_IMODE(oc_env.KUBECONFIG.stat().st_mode)
            self.assertFalse(oc_env._insecure_kubeconfig())
        self.assertEqual(mode, 0o600)
        self.assertEqual(cfg["current-context"], "admin")
        self.assertEqual(cfg["clusters"][0]["cluster"], {"server": "https://api.x:6443",
                                                         "certificate-authority": "/ca.pem"})

    def test_no_pinnable_ca_still_verifies(self):
        # No certificate could be read to pin: the password-carrying OAuth request must still
        # verify (system trust store), and the kubeconfig must not say insecure-skip-tls-verify.
        import ssl
        ctx = oc_env._ssl_context(None)
        self.assertEqual(ctx.verify_mode, ssl.CERT_REQUIRED)
        self.assertTrue(ctx.check_hostname)
        tmp = Path(tempfile.mkdtemp())
        with mock.patch.object(oc_env, "KUBECONFIG", tmp / ".state" / "kubeconfig"):
            oc_env._write_kubeconfig("https://api.x:6443", "sha256~tok", None)
            cfg = json.loads(oc_env.KUBECONFIG.read_text())
        self.assertEqual(cfg["clusters"][0]["cluster"], {"server": "https://api.x:6443"})

    def test_old_insecure_kubeconfig_is_detected(self):
        tmp = Path(tempfile.mkdtemp()) / "kubeconfig"
        tmp.write_text("clusters:\n- cluster:\n    insecure-skip-tls-verify: true\n")
        with mock.patch.object(oc_env, "KUBECONFIG", tmp):
            self.assertTrue(oc_env._insecure_kubeconfig())

    def test_ensure_reasons_without_network(self):
        import importlib   # ensure is stubbed module-wide; reload for the real one, re-stub after
        fresh = importlib.reload(oc_env)
        try:
            tmp = Path(tempfile.mkdtemp())
            with mock.patch.object(fresh, "KUBECONFIG", tmp / "kubeconfig"), \
                    mock.patch.object(fresh, "ROOT", tmp), \
                    mock.patch.object(fresh.shutil, "which", return_value="/usr/bin/oc"), \
                    mock.patch.dict(os.environ, {"WXD_OPENSHIFT_API": "", "WXD_OC_PASSWORD": "",
                                                 "WXD_OC_TOKEN": ""}):
                self.assertEqual(fresh.ensure(), (None, "WXD_OPENSHIFT_API is not set in .env"))
                os.environ["WXD_OPENSHIFT_API"] = "https://api.x:6443"
                os.environ["WXD_OC_PASSWORD"] = "replace-with-kubeadmin-password"
                self.assertIn("placeholder", fresh.ensure()[1])
                # an unreachable API answers in seconds, before any 30-60 s certificate/OAuth step
                import socket
                s = socket.socket()
                s.bind(("127.0.0.1", 0))
                port = s.getsockname()[1]
                s.close()
                os.environ["WXD_OPENSHIFT_API"] = f"https://127.0.0.1:{port}"
                os.environ["WXD_OC_PASSWORD"] = "s3cret-pw"
                for k in ("HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"):
                    os.environ.pop(k, None)
                with mock.patch.object(fresh, "api_ca", side_effect=AssertionError("network step reached")):
                    path, why = fresh.ensure()
                self.assertIsNone(path)
                self.assertIn(f"127.0.0.1:{port} not reachable", why)
        finally:
            fresh.ensure = lambda: (None, "stubbed in tests")

    def test_oauth_token_from_location_fragment(self):
        resp = mock.Mock(status=302)
        resp.getheader.return_value = "https://oauth/oauth/token/implicit#access_token=sha256~abc&token_type=Bearer"
        conn = mock.Mock()
        conn.getresponse.return_value = resp
        with mock.patch.object(oc_env, "_oauth_issuer", return_value="https://oauth.x/oauth/authorize"), \
                mock.patch.object(oc_env.http.client, "HTTPSConnection", return_value=conn):
            tok, why = oc_env._oauth_token("https://api.x:6443", "kubeadmin", "p$w d", None)
            headers = conn.request.call_args.kwargs["headers"]
            resp.status = 401
            rejected = oc_env._oauth_token("https://api.x:6443", "u", "p", None)[1]
        self.assertEqual((tok, why), ("sha256~abc", ""))
        self.assertTrue(headers["Authorization"].startswith("Basic ") and headers["X-CSRF-Token"])
        self.assertIn("rejected", rejected)


class PrepareEnvTests(unittest.TestCase):
    def test_redact_masks_key_fields(self):
        self.assertEqual(pe._redact('body={"apiKey":"SECRET","uid":"1"}'), 'body={"apiKey":"***","uid":"1"}')
        self.assertNotIn("S2", pe._redact('[{"ApiKey": "S2", "access_token":"T"}]'))
        self.assertNotIn("T", pe._redact('[{"ApiKey": "S2", "access_token":"T"}]').replace("access_token", ""))

    def test_fields_lists_names_only(self):
        r = mock.Mock()
        r.json.return_value = [{"apiKey": "SECRET", "uid": 1}]
        self.assertEqual(pe._fields(r), "fields=apiKey,uid")

    def test_atomic_write_is_0600_even_from_0644(self):
        p = Path(tempfile.mkdtemp()) / ".env"
        p.write_text("A=1\n")
        p.chmod(0o644)
        pe._atomic_write_text(p, "A=2\n")
        self.assertEqual(stat.S_IMODE(p.stat().st_mode), 0o600)
        self.assertEqual(p.read_text(), "A=2\n")

    def test_run_builder_survives_timeout(self):
        with mock.patch.object(pe.subprocess, "run", side_effect=subprocess.TimeoutExpired("x", 240)), \
                redirect_stderr(io.StringIO()) as err:
            self.assertFalse(pe._run_builder({"WXD_CPD_HOST": "h"}))
        self.assertIn("timed out", err.getvalue())

    def test_builder_env_prefers_key_and_never_needs_one(self):
        self.assertEqual(pe._builder_env({"WXD_CPD_HOST": "h", "WXD_API_KEY": "k"}, None, use_oc=False),
                         {"WXD_CPD_HOST": "h", "WXD_API_KEY": "k"})
        env = pe._builder_env({"WXD_CPD_HOST": "cpd-x.apps.c.org", "WXD_CPD_PASSWORD": "pw"}, None, use_oc=False)
        self.assertEqual((env["WXD_CPD_PASSWORD"], env["WXD_API_KEY"]), ("pw", ""))
        self.assertIsNone(pe._builder_env({}, None, use_oc=False))


class BuildPrestoJsonTests(unittest.TestCase):
    def test_all_continues_after_presto_failure(self):
        emitted = []
        with mock.patch.object(bpj, "build", side_effect=bpj.ApiDown("presto_engines: HTTP 502")), \
                mock.patch.object(bpj, "build_spark", return_value={"x": 1}), \
                mock.patch.object(bpj, "_emit", side_effect=lambda new, out, *a: emitted.append(out.name) or 0), \
                mock.patch.object(sys, "argv", ["build_presto_json.py", "--all"]), \
                redirect_stderr(io.StringIO()):
            self.assertEqual(bpj.main(), 1)
        self.assertEqual(emitted, ["spark_details.json"])

    def test_verify_bundle_timeout_is_a_problem_not_a_crash(self):
        with mock.patch.object(bpj.shutil, "which", return_value="/usr/bin/openssl"), \
                mock.patch.object(bpj.subprocess, "run", side_effect=subprocess.TimeoutExpired("openssl", 30)):
            self.assertEqual(bpj.verify_bundle(["PEM"], ["h"]), ["h: no TLS answer within 30 s"])

    def test_oc_ready_timeout(self):
        with mock.patch.object(bpj.shutil, "which", return_value="/usr/bin/oc"), \
                mock.patch.object(bpj.subprocess, "run", side_effect=subprocess.TimeoutExpired("oc", 30)):
            self.assertIn("did not answer", bpj._oc_ready("cpd.apps.x"))

    def test_select_engine_is_sticky_then_lowest(self):
        engines = [{"id": "presto900", "status": "RUNNING"}, {"id": "presto083", "status": "RUNNING"}]
        up = lambda e: e["status"] == "RUNNING"  # noqa: E731
        with redirect_stderr(io.StringIO()):
            self.assertEqual(bpj.select_engine("Presto", engines, "", [(".env", "presto900")], up)["id"], "presto900")
            self.assertEqual(bpj.select_engine("Presto", engines, "", [], up)["id"], "presto083")


class GetTokenTests(unittest.TestCase):
    def setUp(self):
        self.env = Path(tempfile.mkdtemp()) / ".env"
        self.env.write_text("WXD_CPD_AUTH_URL=https://h/icp4d-api/v1/authorize\nWXD_CPD_HOST=h\n"
                            "WXD_INSTANCE_ID=1\nWXD_API_KEY=DEAD\nWXD_CPD_PASSWORD=pw\n")
        self.clean = mock.patch.dict(os.environ, {k: "" for k in ("WXD_API_KEY", "WXD_CPD_PASSWORD",
                                                                  "DEMO_ASSUME_YES", "WXD_CPD_HOST")})
        self.clean.start()
        for k in ("WXD_API_KEY", "WXD_CPD_PASSWORD", "WXD_CPD_HOST"):
            os.environ.pop(k, None)

    def tearDown(self):
        self.clean.stop()

    def test_rejected_key_never_mints_by_default(self):
        with mock.patch.object(gt, "auth_with_api_key", return_value=None), \
                mock.patch.object(gt, "regenerate_api_key", side_effect=AssertionError("minted")), \
                redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as cm:
                gt.main(["--env-file", str(self.env), "--no-backup"])
        self.assertIn("No new key is minted", str(cm.exception.code))
        self.assertIn("WXD_API_KEY=DEAD", self.env.read_text())

    def test_allow_rotate_mints(self):
        with mock.patch.object(gt, "auth_with_api_key", return_value=None), \
                mock.patch.object(gt, "auth_with_password", return_value="bearer"), \
                mock.patch.object(gt, "regenerate_api_key", return_value="NEWKEY") as regen, \
                mock.patch.object(gt, "validate_instance"), \
                redirect_stderr(io.StringIO()) as err, mock.patch("sys.stdout", io.StringIO()):
            self.assertEqual(gt.main(["--env-file", str(self.env), "--no-backup", "--allow-rotate"]), 0)
        regen.assert_called_once()
        self.assertIn("WXD_API_KEY=NEWKEY", self.env.read_text())
        self.assertNotIn("NEWKEY", err.getvalue())          # the key itself is never printed

    def test_refresh_key_refuses_non_interactive_without_yes(self):
        with mock.patch.object(sys.stdin, "isatty", return_value=False), \
                mock.patch.object(gt, "regenerate_api_key", side_effect=AssertionError("minted")), \
                redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as cm:
                gt.main(["--env-file", str(self.env), "--no-backup", "--refresh-key"])
        self.assertIn("--yes", str(cm.exception.code))

    def test_validate_instance_status_mapping(self):
        def fake(status, body=None):
            r = mock.Mock(status_code=status)
            r.json.return_value = body or {}
            return r
        with mock.patch.object(gt.requests, "get", return_value=fake(404)):
            with self.assertRaises(SystemExit):
                gt.validate_instance("h", "1", "t", True)
        with mock.patch.object(gt.requests, "get", side_effect=[
                fake(200, {"service_instance": {"addon_type": "watsonx-data", "display_name": "wxd"}}),
                fake(403)]):
            with self.assertRaises(SystemExit):
                gt.validate_instance("h", "1", "t", True)
        with mock.patch.object(gt.requests, "get", return_value=fake(502)), redirect_stderr(io.StringIO()):
            gt.validate_instance("h", "1", "t", True)          # 5xx: warning only


if __name__ == "__main__":
    unittest.main(verbosity=2)
