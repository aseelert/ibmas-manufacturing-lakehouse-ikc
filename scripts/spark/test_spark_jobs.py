"""Offline checks that keep the Spark submit and the two PySpark jobs in step (no cluster, no pyspark).

    .venv/bin/python -m pytest -q scripts/spark/test_spark_jobs.py
"""
from __future__ import annotations

import os
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "scripts" / "spark"))
os.environ.setdefault("WXD_API_KEY", "x" * 12)

import submit_job as sj  # noqa: E402

LOAD = (ROOT / "02-spark" / "spark" / "load_medallion.py").read_text()
MERGE = (ROOT / "02-spark" / "spark" / "merge_medallion.py").read_text()


def _app_name(src: str) -> str:
    m = re.search(r'^APP_NAME = "([^"]+)"', src, re.M)
    assert m, "APP_NAME constant missing"
    return m.group(1)


def test_job_names_match_between_script_and_submit():
    assert _app_name(LOAD) == sj.MEDALLION_JOB_NAME
    assert _app_name(MERGE) == sj.MERGE_JOB_NAME


def test_job_names_say_the_use_case():
    assert "spark" in sj.MEDALLION_JOB_NAME and "kafka" not in sj.MEDALLION_JOB_NAME
    assert "kafka" in sj.MERGE_JOB_NAME and "merge" in sj.MERGE_JOB_NAME


def test_submit_conf_name_and_arguments(monkeypatch):
    monkeypatch.delenv("OPENLINEAGE_MANTA_URL", raising=False)
    monkeypatch.delenv("OPENLINEAGE_URL", raising=False)
    monkeypatch.setattr(sj, "_service_exists", lambda url: False)
    for mode, name in (("medallion", sj.MEDALLION_JOB_NAME),):
        d = sj._payload(mode)["application_details"]
        assert d["conf"]["spark.app.name"] == name
        assert d["arguments"][0] == "--batch-id" and d["arguments"][1]
    assert sj._payload("medallion")["application_details"]["conf"]["spark.sql.ansi.enabled"] == "false"


def test_jobs_read_the_batch_id_from_arguments():
    for src in (LOAD, MERGE):
        assert "def _cli_overrides" in src and '"batch-id"' in src


def test_null_state_flags_are_false_not_null():
    # dbt: `case when trim(x) in (...) then true else false end`
    for src in (LOAD, MERGE):
        assert re.search(r"coalesce\(F\.trim\(F\.col\(\"operating_state_short\"\)\)\.isin\(\*PRODUCTIVE_STATES\)", src)
        assert re.search(r"coalesce\(F\.trim\(F\.col\(\"operating_state_short\"\)\)\.isin\(\*DOWNTIME_STATES\)", src)


def test_normal_job_refuses_other_tracks_schemas():
    assert "refusing to write into" in LOAD and "WXD_SPARK_ALLOW_OTHER_SCHEMAS" in LOAD


def test_status_output_hides_the_openlineage_key():
    import check_status
    red = check_status._redact({"a": {"spark.openlineage.transport.transports.manta.auth.apiKey": "secret",
                                      "spark.hadoop.wxd.apiKey": "secret2", "ok": 1}})
    assert "secret" not in str(red) and red["a"]["ok"] == 1


def test_openlineage_jar_default_is_the_verified_one(monkeypatch):
    monkeypatch.delenv("OPENLINEAGE_SPARK_JAR_VERSION", raising=False)
    monkeypatch.delenv("OPENLINEAGE_SPARK_SCALA", raising=False)
    conf: dict = {}
    sj._merge_jar(conf, sj._openlineage_jar_version())
    assert conf["spark.jars.packages"] == "io.openlineage:openlineage-spark_2.13:1.55.0"


def test_openlineage_latest_falls_back_when_maven_is_unreachable(monkeypatch):
    import requests
    monkeypatch.setenv("OPENLINEAGE_SPARK_JAR_VERSION", "latest")
    monkeypatch.setattr(requests, "get", lambda *a, **k: (_ for _ in ()).throw(requests.ConnectionError()))
    assert sj._openlineage_jar_version() == sj.OPENLINEAGE_JAR_DEFAULT


def test_no_deprecated_months_call_left():
    for src in (LOAD, MERGE):
        code = [l for l in src.splitlines() if not l.lstrip().startswith("#")]
        assert not any("F.months(" in l for l in code)
