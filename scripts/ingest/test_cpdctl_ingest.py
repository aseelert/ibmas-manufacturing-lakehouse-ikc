#!/usr/bin/env python3
"""Offline tests for scripts/ingest/cpdctl_ingest.py — no cluster, no cpdctl.

A fake ``cpdctl`` on PATH answers ``ingestion create`` / ``ingestion get`` from a
JSON plan file; Presto, auth and the state manifest are monkeypatched. History
recording is off (DEMO_NO_HISTORY) and the manifest lives in a temp dir, so
nothing under logs/ or .state/ is touched.

Run: ``python3 scripts/ingest/test_cpdctl_ingest.py`` or under pytest.
"""
from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
os.environ["DEMO_NO_HISTORY"] = "1"
os.environ.setdefault("WXD_INGEST_RETRY_DELAY", "0")

import cpdctl_ingest as ci  # noqa: E402

FAKE_CPDCTL = r"""#!/usr/bin/env python3
import json, os, sys
plan = json.load(open(os.environ["FAKE_PLAN"]))
args = sys.argv[1:]
job = args[args.index("--job-id") + 1] if "--job-id" in args else ""
log = os.environ["FAKE_LOG"]
with open(log, "a") as f:
    f.write(" ".join(args[:3]) + " " + job + "\n")
if args[:3] == ["wx-data", "ingestion", "create"]:
    sys.exit(plan.get("create", {}).get(job, 0))
if args[:3] == ["wx-data", "ingestion", "get"]:
    st = plan.get("get", {}).get(job)
    if st is None:
        print("Error: job not found (404)", file=sys.stderr)
        sys.exit(1)
    if st == "":
        sys.exit(0)          # answers, but no Status line -> 'unknown'
    print(f"Status   {st}")
    sys.exit(0)
sys.exit(0)
"""


class _Cursor:
    def __init__(self, fail: bool) -> None:
        self.fail = fail

    def execute(self, sql: str) -> None:
        if self.fail and sql.startswith("DROP"):
            raise RuntimeError("authenticator was not loaded")


class _Conn:
    def __init__(self, fail: bool) -> None:
        self.fail = fail

    def cursor(self) -> _Cursor:
        return _Cursor(self.fail)


class IngestTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        d = Path(self.tmp.name)
        (d / "cpdctl").write_text(FAKE_CPDCTL)
        (d / "cpdctl").chmod(0o755)
        self.plan = d / "plan.json"
        self.log = d / "calls.log"
        self.log.write_text("")
        self._env = dict(os.environ)
        os.environ.update(PATH=f"{d}{os.pathsep}{os.environ['PATH']}",
                          FAKE_PLAN=str(self.plan), FAKE_LOG=str(self.log),
                          WXD_SPARK_ENGINE_ID="spark-x", WXD_INSTANCE_ID="1",
                          WXD_SPARK_INPUT_BASE="s3a://b/raw", WXD_CPD_HOST="h")
        self._saved = {k: getattr(ci, k) for k in (
            "load_dotenv", "_ensure_cpdctl_auth", "_ensure_schema", "_plan_table",
            "_presto_conn", "_table_rowcount", "STATE_FILE", "INGEST_RETRY_DELAY")}
        ci.load_dotenv = None
        ci._ensure_cpdctl_auth = lambda: "p"
        ci._ensure_schema = lambda *a: None
        ci._plan_table = lambda *a: (False, "table missing")
        ci.STATE_FILE = d / "ingest.json"
        ci.INGEST_RETRY_DELAY = 0
        self.drop_fails = False
        self.rows: "int | None | Exception" = None
        ci._presto_conn = lambda *a, **k: _Conn(self.drop_fails)

        def _rows(target: str):
            if isinstance(self.rows, Exception):
                raise self.rows
            return self.rows
        ci._table_rowcount = _rows

    def tearDown(self) -> None:
        for k, v in self._saved.items():
            setattr(ci, k, v)
        os.environ.clear()
        os.environ.update(self._env)
        self.tmp.cleanup()

    def run_ingest(self, plan: dict, *argv: str) -> int:
        self.plan.write_text(json.dumps(plan))
        args = ci._parse_args(["--table", "raw_sap_operations", "--batch", "b1",
                               "--interval", "1", "--timeout", "30", *argv])
        return ci._run(args)

    def calls(self, verb: str) -> list[str]:
        return [ln.split()[-1] for ln in self.log.read_text().splitlines()
                if ln.startswith(f"wx-data ingestion {verb}")]

    # ── finding: failed DROP must not lead to an append ──────────────────────
    def test_failed_drop_with_table_present_never_submits(self) -> None:
        self.drop_fails, self.rows = True, 42
        rc = self.run_ingest({}, "--wait")
        self.assertEqual(rc, 1)
        self.assertEqual(self.calls("create"), [])
        self.assertEqual(self.calls("get"), [])      # nothing to poll

    def test_failed_drop_when_existence_cannot_be_checked_never_submits(self) -> None:
        self.drop_fails, self.rows = True, RuntimeError("engine paused")
        self.assertEqual(self.run_ingest({}), 1)
        self.assertEqual(self.calls("create"), [])

    def test_failed_drop_but_table_gone_loads(self) -> None:
        self.drop_fails, self.rows = True, None
        rc = self.run_ingest({"get": {"ingest-raw_sap_operations-b1": "finished"}})
        self.assertEqual(rc, 0)
        self.assertEqual(self.calls("create"), ["ingest-raw_sap_operations-b1"])

    # ── finding: --wait must not poll jobs that were never created ───────────
    def test_rejected_submits_fail_fast_without_polling(self) -> None:
        plan = {"create": {"ingest-raw_sap_operations-b1": 2,
                           "ingest-raw_sap_operations-b1-r2": 2}}
        rc = self.run_ingest(plan, "--wait")
        self.assertEqual(rc, 1)
        self.assertEqual(len(self.calls("create")), 2)
        self.assertEqual(self.calls("get"), [])

    def test_retry_success_after_failed_job_is_success(self) -> None:
        plan = {"get": {"ingest-raw_sap_operations-b1": "failed",
                        "ingest-raw_sap_operations-b1-r2": "finished"}}
        self.assertEqual(self.run_ingest(plan, "--wait"), 0)

    def test_status_wait_on_unknown_batch_is_terminal(self) -> None:
        self.plan.write_text("{}")
        rc = ci._report_status(["ingest-x-nope"], "1", "p", wait=True,
                               interval=1, timeout=600)
        self.assertEqual(rc, 1)
        # "not found" is believed once it repeats (NOT_FOUND_CONFIRMATIONS), then terminal
        self.assertEqual(len(self.calls("get")), ci.NOT_FOUND_CONFIRMATIONS)

    def test_status_wait_survives_one_transient_not_found(self) -> None:
        # first poll: a cpdctl error that merely says "not found"; second: the real state
        seq = Path(self.tmp.name) / "seq"
        seq.write_text("0")
        real = ci._job_status

        def flaky(job_id, instance_id, profile):
            n = int(seq.read_text())
            seq.write_text(str(n + 1))
            return "not_found" if n == 0 else "finished"

        ci._job_status = flaky
        try:
            rc = ci._report_status(["ingest-x-ok"], "1", "p", wait=True, interval=1, timeout=60)
        finally:
            ci._job_status = real
        self.assertEqual(rc, 0)
        self.assertEqual(seq.read_text(), "2")

    def test_job_status_not_found_vs_unknown(self) -> None:
        self.plan.write_text(json.dumps({"get": {"a": "", "b": "running"}}))
        self.assertEqual(ci._job_status("a", "1", "p"), "unknown")
        self.assertEqual(ci._job_status("b", "1", "p"), "running")
        self.assertEqual(ci._job_status("c", "1", "p"), "not_found")


if __name__ == "__main__":
    unittest.main(verbosity=2)
