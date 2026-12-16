#!/usr/bin/env python3
"""Offline tests for scripts/lib/tls.py: explain() turns a failed HTTPS call into one line."""
from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))     # -> scripts/

from lib import tls  # noqa: E402

try:
    import requests
except ImportError:                                               # system python without the venv
    requests = None


@unittest.skipIf(requests is None, "requests not installed")
class ExplainTest(unittest.TestCase):
    def _exc(self, cls, msg: str):
        e = cls(msg)
        e.request = requests.Request("GET", "https://cpd.example/icp4d-api/v1/authorize?x=1").prepare()
        return e

    def test_certificate_failure_names_the_fix_and_drops_the_query(self):
        line = tls.explain(self._exc(requests.exceptions.SSLError, "certificate is not trusted"))
        self.assertIn("TLS verification failed (https://cpd.example/icp4d-api/v1/authorize)", line)
        self.assertIn("bin/demo setup", line)
        self.assertNotIn("x=1", line)
        self.assertNotIn("\n", line)

    def test_connection_and_timeout(self):
        self.assertIn("cannot connect", tls.explain(self._exc(requests.exceptions.ConnectionError, "refused")))
        self.assertIn("no answer in time", tls.explain(self._exc(requests.exceptions.ReadTimeout, "read timed out")))

    def test_other_errors_keep_the_type(self):
        line = tls.explain(requests.exceptions.InvalidURL("bad url"))
        self.assertTrue(line.startswith("InvalidURL"))


if __name__ == "__main__":
    unittest.main()
