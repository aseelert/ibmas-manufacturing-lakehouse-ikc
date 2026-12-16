"""Offline checks for relay_spark_lineage.py (no network): the rewrite, the identity, the guards.

    .venv/bin/python -m pytest -q scripts/lineage/test_relay_spark_lineage.py
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "scripts" / "lineage"))
sys.path.insert(0, str(ROOT / "scripts" / "spark"))
import relay_spark_lineage as rl  # noqa: E402

PRESTO = "presto://host:443"


def _event(**kw):
    e = {
        "eventType": "COMPLETE", "eventTime": "2026-11-05T10:38:33.1Z", "producer": "x", "schemaURL": "y",
        "run": {"runId": "r1", "facets": {"parent": {
            "run": {"runId": "p"}, "job": {"namespace": "spark_lh", "name": "lakehouse_medallion_spark"},
            "root": {"run": {"runId": "p"}, "job": {"namespace": "spark_lh", "name": "lakehouse-medallion-spark"}}}}},
        "job": {"namespace": "spark_lh", "name": "lakehouse_medallion_spark.x"},
        "inputs": [{"namespace": "s3://iceberg-bucket", "name": "spark_lh_02_bronze/bronze_a", "facets": {"schema": {}}}],
        "outputs": [{"namespace": "s3://iceberg-bucket", "name": "spark_lh_03_silver/silver_a", "facets": {}}],
    }
    e.update(kw)
    return e


def test_job_and_parent_namespaces_become_the_manta_form():
    out = rl.rewrite(_event(), "lakehouse-medallion-spark", "spark_lh", PRESTO, "iceberg_data", "iceberg-bucket")
    want = "watsonx.data-spark://lakehouse-medallion-spark/spark_lh"
    assert out["job"]["namespace"] == want
    parent = out["run"]["facets"]["parent"]
    assert parent["job"]["namespace"] == want and parent["root"]["job"]["namespace"] == want


def test_dataset_names_become_the_dbt_identity():
    out = rl.rewrite(_event(), "app", "spark_lh", PRESTO, "iceberg_data", "iceberg-bucket")
    assert (out["inputs"][0]["namespace"], out["inputs"][0]["name"]) == (PRESTO, "iceberg_data.spark_lh_02_bronze.bronze_a")
    assert out["outputs"][0]["name"] == "iceberg_data.spark_lh_03_silver.silver_a"
    assert out["inputs"][0]["facets"] == {"schema": {}}          # facets are untouched


def test_helper_datasets_are_sent_as_captured():
    ev = _event(inputs=[{"namespace": "hive://thrift:8381", "name": "kafka_lh_02_bronze.bronze_a.history", "facets": {}},
                        {"namespace": "s3://iceberg-bucket", "name": "just-one-part", "facets": {}}])
    out = rl.rewrite(ev, "app", "spark_lh", PRESTO, "iceberg_data", "iceberg-bucket")
    assert [d["namespace"] for d in out["inputs"]] == ["hive://thrift:8381", "s3://iceberg-bucket"]


def test_the_original_event_is_not_modified():
    ev = _event()
    before = json.dumps(ev, sort_keys=True)
    rl.rewrite(ev, "app", "spark_lh", PRESTO, "iceberg_data", "iceberg-bucket")
    assert json.dumps(ev, sort_keys=True) == before


def test_no_presto_namespace_keeps_the_captured_names():
    out = rl.rewrite(_event(), "app", "spark_lh", "", "iceberg_data", "iceberg-bucket")
    assert out["inputs"][0]["namespace"] == "s3://iceberg-bucket"


def test_identity_is_stable_and_distinguishes_events():
    a, b = _event(), _event(eventType="START")
    assert rl.identity(a) == rl.identity(json.loads(json.dumps(a)))
    assert rl.identity(a) != rl.identity(b)
    assert rl.identity(a) != rl.identity(_event(eventTime="2026-11-05T10:38:34.1Z"))


def test_state_is_trimmed(tmp_path, monkeypatch):
    monkeypatch.setattr(rl, "STATE", tmp_path / "s.json")
    monkeypatch.setattr(rl, "STATE_KEEP", 3)
    rl.save_state({"sent": {f"k{i}": i for i in range(6)}})
    assert sorted(json.loads((tmp_path / "s.json").read_text())["sent"]) == ["k3", "k4", "k5"]


def test_nothing_is_relayed_when_the_job_already_sent_to_manta(monkeypatch, capsys):
    monkeypatch.setattr(rl, "_load_env", lambda: None)
    monkeypatch.setattr(rl, "marquez_url", lambda: (_ for _ in ()).throw(AssertionError("must not look up Marquez")))
    monkeypatch.setenv("OPENLINEAGE_SPARK_COMPOSITE", "true")
    monkeypatch.setenv("OPENLINEAGE_MANTA_URL", "https://m")
    assert rl.main(["--since", "2026-11-05T10:00:00Z"]) == 0
    assert "nothing to relay" in capsys.readouterr().out


def test_nothing_is_relayed_without_manta(monkeypatch, capsys):
    monkeypatch.setattr(rl, "_load_env", lambda: None)
    monkeypatch.setattr(rl, "marquez_url", lambda: (_ for _ in ()).throw(AssertionError("must not look up Marquez")))
    monkeypatch.delenv("OPENLINEAGE_SPARK_COMPOSITE", raising=False)
    monkeypatch.delenv("OPENLINEAGE_SPARK_PRIMARY", raising=False)
    monkeypatch.setenv("OPENLINEAGE_MANTA_URL", "")
    assert rl.main(["--since", "2026-11-05T10:00:00Z"]) == 0
    assert "not a target" in capsys.readouterr().out
