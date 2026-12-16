#!/usr/bin/env python3
"""Offline tests: the publish gate between stages and the data class link repair.

No cluster, no network: IKCClient methods are replaced by fakes.

    cd scripts/governance && ../../.venv/bin/python -m pytest -q test_provision_ikc_order.py
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
sys.path.insert(0, str(HERE))
os.environ.setdefault("WXD_CPD_HOST", "cpd.example.invalid")
os.environ["DEMO_NO_HISTORY"] = "1"

import provision_ikc as pik  # noqa: E402


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    monkeypatch.setattr(pik.time, "sleep", lambda *_a, **_k: None)


class FakeResp:
    def __init__(self, body, status=200):
        self._b, self.status_code = body, status


def make_client():
    c = pik.IKCClient.__new__(pik.IKCClient)
    c.dry_run = False
    c.verbose = False
    c.own_names = {}
    c.governance_root = None          # unscoped, as a bare client is
    # No workflow approvals waiting unless a test says otherwise (the wait loop asks).
    c.publish_pending_workflows = lambda artifact_type: (0, 0, [])
    return c


def test_gate_stops_run_when_classification_not_published(monkeypatch, tmp_path):
    """run_stage flags gate_failed after the budget; main()-level loop would return 1."""
    monkeypatch.setenv(pik.PUBLISH_WAIT_ENV, "10")
    stage = pik.STAGE_BY_KEY["classifications"]
    c = make_client()
    monkeypatch.setattr(pik, "csv_artifact_names", lambda s: ["Intern", "Vertraulich"])
    monkeypatch.setattr(pik, "split_csv_by_artifact", lambda p: [])
    monkeypatch.setattr(c, "import_supported", lambda t: True)
    monkeypatch.setattr(c, "wait_until_published", lambda t, st=None: (0, 0))
    monkeypatch.setattr(c, "publish_all_drafts", lambda t: (0, 0, []))
    monkeypatch.setattr(c, "search_published", lambda t, limit=200: [])
    monkeypatch.setattr(c, "published_names_via_api", lambda t: set())   # never published
    calls = []
    real = pik.check_stage_published
    monkeypatch.setattr(pik, "check_stage_published",
                        lambda *a: calls.append(1) or real(*a))
    res = pik.run_stage(c, stage, do_import=False, do_publish=True, mode="per-artifact")
    assert res.get("gate_failed") is True
    assert len(calls) > 1                      # it polled, not a single look
    assert any("NOT published" in f for f in res["failures"])


def test_gate_passes_when_publish_lands_during_wait(monkeypatch):
    monkeypatch.setenv(pik.PUBLISH_WAIT_ENV, "60")
    stage = pik.STAGE_BY_KEY["classifications"]
    c = make_client()
    seen = {"n": 0}

    def names(_t):
        seen["n"] += 1
        return set() if seen["n"] < 4 else {"Intern"}
    monkeypatch.setattr(pik, "csv_artifact_names", lambda s: ["Intern"])
    monkeypatch.setattr(c, "import_supported", lambda t: True)
    monkeypatch.setattr(c, "wait_until_published", lambda t, st=None: (0, 0))
    monkeypatch.setattr(c, "publish_all_drafts", lambda t: (0, 0, []))
    monkeypatch.setattr(c, "search_published", lambda t, limit=200: [])
    monkeypatch.setattr(c, "published_names_via_api", names)
    res = pik.run_stage(c, stage, do_import=False, do_publish=True, mode="per-artifact")
    assert not res.get("gate_failed")


def test_non_gate_stage_is_not_gated(monkeypatch):
    stage = pik.STAGE_BY_KEY["data_classes"]
    c = make_client()
    monkeypatch.setattr(pik, "csv_artifact_names", lambda s: ["X"])
    monkeypatch.setattr(c, "import_supported", lambda t: True)
    monkeypatch.setattr(c, "wait_until_published", lambda t, st=None: (0, 0))
    monkeypatch.setattr(c, "publish_all_drafts", lambda t: (0, 0, []))
    monkeypatch.setattr(c, "search_published", lambda t, limit=200: [])
    monkeypatch.setattr(c, "published_names_via_api", lambda t: set())
    res = pik.run_stage(c, stage, do_import=False, do_publish=True, mode="per-artifact")
    assert not res.get("gate_failed")


CSV = (
    "Name,Artifact Type,Category,Description,Tags,Classifications,Related Terms,Enabled,Definition\n"
    "A,data_class,Cat,d,,Intern,Cat >> T1,true,x\n"
    "B,data_class,Cat,d,,Intern,Cat >> T2,true,x\n"
    "C,data_class,Cat,d,,,,true,x\n"
)


def detail(cls, terms):
    def res(names):
        return {"resources": [{"entity": {"target_name": n}} for n in names]}
    return {"entity": {"classifications": res(cls), "terms": res(terms)}}


def test_link_repair_reimports_only_classes_with_gaps(monkeypatch, tmp_path):
    p = tmp_path / "04.csv"
    p.write_text(CSV, encoding="utf-8")
    stage = pik.Stage("data_classes", "data_class", "04.csv", "x", "y")
    monkeypatch.setattr(pik.Stage, "csv_path", property(lambda self: p))
    c = make_client()
    state = {"fixed": False}
    listing = {"resources": [{"metadata": {"name": n, "artifact_id": n, "version_id": "v"}}
                             for n in "ABC"]}

    def req(method, path, **kw):
        if path == "/v3/data_classes":
            return FakeResp(listing)
        if path.endswith("/versions/v"):
            n = path.split("/")[3]
            if n == "A":
                return FakeResp(detail(["Intern"], ["T1"]))
            if n == "B":
                return FakeResp(detail(["Intern"], ["T2"]) if state["fixed"]
                                else detail([], ["T2"]))
            return FakeResp(detail([], []))
        raise AssertionError(path)
    monkeypatch.setattr(c, "_request", req)
    monkeypatch.setattr(c, "_json", lambda r: r._b)
    imported = []

    def imp(t, fn, data, merge="all"):
        imported.append(data.decode().splitlines()[1].split(",")[0])
        state["fixed"] = True
        return {}
    monkeypatch.setattr(c, "import_csv_bytes", imp)
    monkeypatch.setattr(pik, "_publish_by_name", lambda *a: (True, "ok"))

    gaps = pik.data_class_link_gaps(c, stage)
    assert list(gaps) == ["B"]                 # A complete, C expects nothing
    out = pik.verify_repair_data_class_links(c, stage)
    assert imported == ["B"]
    assert out["repaired"] == ["B"] and not out["still_missing"]


def test_link_repair_reports_still_missing(monkeypatch, tmp_path):
    p = tmp_path / "04.csv"
    p.write_text(CSV, encoding="utf-8")
    stage = pik.Stage("data_classes", "data_class", "04.csv", "x", "y")
    monkeypatch.setattr(pik.Stage, "csv_path", property(lambda self: p))
    monkeypatch.setenv(pik.PUBLISH_WAIT_ENV, "10")
    c = make_client()
    monkeypatch.setattr(pik, "data_class_link_gaps", lambda cl, s, **kw: {"A": "classifications ['Intern']"})
    monkeypatch.setattr(c, "import_csv_bytes", lambda *a, **k: {})
    monkeypatch.setattr(pik, "_publish_by_name", lambda *a: (True, "ok"))
    out = pik.verify_repair_data_class_links(c, stage)
    assert "A" in out["still_missing"] and out["repaired"] == []


def test_only_term_relationships_is_bulk(monkeypatch):
    assert [s.key for s in pik.STAGES if s.bulk] == ["term_relationships"]
    c = make_client()
    calls = {"bulk": 0, "split": 0}
    monkeypatch.setattr(c, "import_supported", lambda t: True)
    monkeypatch.setattr(c, "import_csv", lambda t, p: calls.__setitem__("bulk", calls["bulk"] + 1) or {})
    monkeypatch.setattr(c, "import_csv_bytes", lambda *a, **k: {})
    monkeypatch.setattr(pik, "split_csv_by_artifact",
                        lambda p: calls.__setitem__("split", calls["split"] + 1) or [])
    monkeypatch.setattr(c, "publish_all_drafts", lambda t: (0, 0, []))
    monkeypatch.setattr(c, "wait_until_published", lambda t, st=None: (0, 0))
    monkeypatch.setattr(c, "search_published", lambda t, limit=200: [])
    monkeypatch.setattr(pik, "csv_artifact_names", lambda s: [])
    monkeypatch.setattr(pik.Stage, "csv_path", property(lambda self: HERE / "test_provision_ikc_order.py"))
    pik.run_stage(c, pik.STAGE_BY_KEY["term_relationships"], do_import=True,
                  do_publish=True, mode="per-artifact")
    assert calls == {"bulk": 1, "split": 0}
    pik.run_stage(c, pik.STAGE_BY_KEY["terms"], do_import=True,
                  do_publish=True, mode="per-artifact")
    assert calls == {"bulk": 1, "split": 1}


class Clock:
    """Fake time.monotonic: sleep and slow reads advance it."""
    def __init__(self):
        self.t = 0.0

    def monotonic(self):
        return self.t

    def sleep(self, s):
        self.t += s


def csv_stage(monkeypatch, tmp_path):
    p = tmp_path / "04.csv"
    p.write_text(CSV, encoding="utf-8")
    monkeypatch.setattr(pik.Stage, "csv_path", property(lambda self: p))
    return pik.Stage("data_classes", "data_class", "04.csv", "x", "y")


def test_repair_loop_honours_wall_clock_deadline(monkeypatch, tmp_path):
    stage = csv_stage(monkeypatch, tmp_path)
    monkeypatch.setenv(pik.PUBLISH_WAIT_ENV, "300")
    clock = Clock()
    monkeypatch.setattr(pik.time, "monotonic", clock.monotonic)
    monkeypatch.setattr(pik.time, "sleep", clock.sleep)
    c = make_client()
    reads = []

    def slow_gaps(cl, s, only=None, deadline=None):
        reads.append(only)
        if only is not None:
            clock.t += 100                      # every re-read costs 100 s
        return {"A": "classifications ['Intern']"}
    monkeypatch.setattr(pik, "data_class_link_gaps", slow_gaps)
    monkeypatch.setattr(c, "import_csv_bytes", lambda *a, **k: {})
    monkeypatch.setattr(pik, "_publish_by_name", lambda *a: (True, "ok"))
    out = pik.verify_repair_data_class_links(c, stage)
    assert "A" in out["still_missing"]
    assert len(reads) <= 1 + 4                  # 300 s budget / 100 s per read, not 60 passes
    assert clock.t < 300 + 100 + 10
    assert reads[1] == {"A"}                    # only the gapped class is re-read


def test_gap_reader_stops_at_deadline(monkeypatch, tmp_path):
    stage = csv_stage(monkeypatch, tmp_path)
    c = make_client()
    monkeypatch.setattr(c, "_request", lambda m, p, **kw: FakeResp(
        {"resources": [{"metadata": {"name": n, "artifact_id": n, "version_id": "v"}}
                       for n in "ABC"]}) if p == "/v3/data_classes"
        else (_ for _ in ()).throw(AssertionError("detail read after deadline")))
    monkeypatch.setattr(c, "_json", lambda r: r._b)
    monkeypatch.setattr(pik.time, "monotonic", lambda: 10.0)
    gaps = pik.data_class_link_gaps(c, stage, deadline=5.0)
    assert set(gaps) == {"A", "B"} and "budget" in gaps["A"]


def test_failed_listing_means_no_reimport(monkeypatch, tmp_path):
    stage = csv_stage(monkeypatch, tmp_path)
    c = make_client()
    monkeypatch.setattr(c, "_request", lambda m, p, **kw: FakeResp({}, status=500))
    monkeypatch.setattr(c, "_json", lambda r: r._b)
    monkeypatch.setattr(c, "describe_error", lambda r: "HTTP 500")
    with pytest.raises(pik.LinkListingError):
        pik.data_class_link_gaps(c, stage)
    imported = []
    monkeypatch.setattr(c, "import_csv_bytes", lambda *a, **k: imported.append(a) or {})
    out = pik.verify_repair_data_class_links(c, stage)
    assert imported == []
    assert out["unverifiable"] and not out["repaired"]
    monkeypatch.setattr(c, "_request", lambda m, p, **kw: None)     # no response at all
    assert pik.verify_repair_data_class_links(c, stage)["unverifiable"]
    assert imported == []


def test_failed_repair_publish_is_logged(monkeypatch, tmp_path):
    stage = csv_stage(monkeypatch, tmp_path)
    monkeypatch.setenv(pik.PUBLISH_WAIT_ENV, "5")
    c = make_client()
    monkeypatch.setattr(pik, "data_class_link_gaps",
                        lambda cl, s, **kw: {"A": "classifications ['Intern']"})
    monkeypatch.setattr(c, "import_csv_bytes", lambda *a, **k: {})
    monkeypatch.setattr(pik, "_publish_by_name", lambda *a: (False, "boom"))
    lines = []
    monkeypatch.setattr(pik.progress, "detail",
                        lambda src, msg, level="INFO": lines.append((level, msg)))
    out = pik.verify_repair_data_class_links(c, stage)
    assert out["publish_failed"] == ["A"]
    assert any(l == "WARN" and "repair publish failed" in m and "boom" in m for l, m in lines)


def _capture(monkeypatch):
    lines = []
    monkeypatch.setattr(pik.progress, "detail",
                        lambda src, msg, level="INFO": lines.append((level, msg)))
    return lines


def test_publish_by_name_fallback_is_silent_when_import_already_published(monkeypatch):
    # The common case: the import published the artifact itself, so there is no draft by name
    # and nothing under the root either. That is not a warning.
    c = make_client()
    monkeypatch.setattr(c, "scoped_drafts", lambda t, quiet=False: [])
    monkeypatch.setattr(c, "publish_all_drafts", lambda t: (0, 0, []))
    lines = _capture(monkeypatch)
    ok, _ = pik._publish_by_name(c, "data_class", "A")
    assert ok and not [m for l, m in lines if l in ("WARN", "FAIL")]
    assert not lines


def test_publish_by_name_fallback_traces_other_drafts_at_info(monkeypatch):
    c = make_client()
    monkeypatch.setattr(c, "scoped_drafts", lambda t, quiet=False: [])
    monkeypatch.setattr(c, "publish_all_drafts", lambda t: (2, 2, []))
    lines = _capture(monkeypatch)
    ok, _ = pik._publish_by_name(c, "data_class", "A")
    assert ok and any(l == "INFO" and "published 2 other draft" in m for l, m in lines)
    assert not [m for l, m in lines if l in ("WARN", "FAIL")]


def test_publish_by_name_fallback_failure_stays_loud(monkeypatch):
    c = make_client()
    monkeypatch.setattr(c, "scoped_drafts", lambda t, quiet=False: [])
    monkeypatch.setattr(c, "publish_all_drafts", lambda t: (0, 1, ["boom"]))
    lines = _capture(monkeypatch)
    ok, detail = pik._publish_by_name(c, "data_class", "A")
    assert not ok and "boom" in detail
    assert any(l == "WARN" and "failed" in m and "boom" in m for l, m in lines)


def test_reference_values_without_a_data_set_csv_are_silent_skip(monkeypatch, tmp_path):
    # This repo ships no 05_reference_data_sets.csv: the Retail demo's four value files are
    # not looked for, so there is no "value file missing" warning.
    monkeypatch.setattr(pik, "IKC_DIR", tmp_path)
    lines = _capture(monkeypatch)
    assert pik.load_reference_sets() == []
    pik.run_reference_values(make_client())
    assert not [m for l, m in lines if l in ("WARN", "FAIL")]
    assert any(l == "INFO" and "no reference data" in m for l, m in lines)


def test_reference_values_missing_file_warns_when_a_set_csv_exists(monkeypatch, tmp_path):
    (tmp_path / "05_reference_data_sets.csv").write_text("Name\n")
    monkeypatch.setattr(pik, "IKC_DIR", tmp_path)
    lines = _capture(monkeypatch)
    assert pik.load_reference_sets() == []
    assert any(l == "WARN" and "value file missing" in m for l, m in lines)


def gate_run(monkeypatch, names_fn, budget="20"):
    monkeypatch.setenv(pik.PUBLISH_WAIT_ENV, budget)
    clock = Clock()
    monkeypatch.setattr(pik.time, "monotonic", clock.monotonic)
    monkeypatch.setattr(pik.time, "sleep", clock.sleep)
    c = make_client()
    monkeypatch.setattr(pik, "csv_artifact_names", lambda s: ["Intern"])
    monkeypatch.setattr(c, "import_supported", lambda t: True)
    monkeypatch.setattr(c, "wait_until_published", lambda t, st=None: (0, 0))
    monkeypatch.setattr(c, "publish_all_drafts", lambda t: (0, 0, []))
    monkeypatch.setattr(c, "search_published",
                        lambda t, limit=200: [{"metadata": {"name": "Intern"}}])
    monkeypatch.setattr(c, "name_of", lambda r: "Intern")
    monkeypatch.setattr(c, "published_names_via_api", names_fn)
    return pik.run_stage(c, pik.STAGE_BY_KEY["classifications"], do_import=False,
                         do_publish=True, mode="per-artifact"), clock


def test_unreadable_api_never_passes_gate_from_search_index(monkeypatch):
    res, clock = gate_run(monkeypatch, lambda t: None)    # index says Intern is there
    assert res.get("gate_failed") is True
    assert clock.t >= 20                                  # retried until the deadline
    assert any("cannot be verified" in f for f in res["failures"])


def test_mode_flip_to_search_mid_wait_does_not_fail_or_pass_from_index(monkeypatch):
    seen = {"n": 0}

    def names(_t):
        seen["n"] += 1
        if seen["n"] == 1:
            return set()                 # api: missing
        if seen["n"] == 2:
            return None                  # flips to search (index lags / empty)
        return {"Intern"}                # api recovers
    res, _ = gate_run(monkeypatch, names)
    assert not res.get("gate_failed")


@pytest.mark.parametrize("extra", [[], ["--keep-going"]])
def test_gate_failure_stops_main_with_exit_1(monkeypatch, tmp_path, extra):
    """main() returns 1 at the failed gate stage, with and without --keep-going."""
    env = tmp_path / ".env"
    env.write_text("WXD_CPD_HOST=cpd.example.invalid\n")
    ran = []
    monkeypatch.setattr(pik, "load_dotenv", lambda *a, **k: None)
    monkeypatch.setattr(pik, "_ssl_verify", lambda: False)
    monkeypatch.setattr(pik, "resolve_token", lambda **k: "t" * 20)
    fake = make_client()
    fake.uid = "u"
    monkeypatch.setattr(pik, "IKCClient", lambda *a, **k: fake)
    monkeypatch.setattr(pik, "run_stage",
                        lambda client, stage, **kw: ran.append(stage.key) or {
                            "stage": stage.key, "failures": [], "gate_failed": True})
    monkeypatch.setattr(pik, "_print_summary", lambda *a, **k: None)
    monkeypatch.setattr(sys, "argv", ["provision_ikc.py", "--env-file", str(env),
                                      "--stage", "classifications", "--stage", "terms"]
                        + extra)
    assert pik.main() == 1
    assert ran == ["classifications"]            # terms never ran


def test_search_index_lag_is_info_not_a_warning(monkeypatch):
    # The artifact API confirms everything; one artifact is only missing from the lagging
    # /v3/search index. That must not print a WARN or add a "warn:" entry to the summary.
    lines = _capture(monkeypatch)
    c = make_client()
    monkeypatch.setattr(pik, "csv_artifact_names", lambda s: ["Intern", "Vertraulich"])
    monkeypatch.setattr(c, "import_supported", lambda t: True)
    monkeypatch.setattr(c, "wait_until_published", lambda t, st=None: (0, 0))
    monkeypatch.setattr(c, "publish_all_drafts", lambda t: (0, 0, []))
    monkeypatch.setattr(c, "search_published",
                        lambda t, limit=200: [{"metadata": {"name": "Intern"}}])
    monkeypatch.setattr(c, "name_of", lambda r: (r.get("metadata") or {}).get("name", ""))
    monkeypatch.setattr(c, "published_names_via_api", lambda t: {"Intern", "Vertraulich"})
    out = pik.run_stage(c, pik.STAGE_BY_KEY["classifications"], do_import=False,
                        do_publish=True, mode="per-artifact")
    assert not [f for f in out["failures"] if f.startswith(("warn:", "skipped:")) or f]
    assert not [m for l, m in lines if l in ("WARN", "FAIL")]
    assert any(l == "INFO" and "missing from the search index" in m for l, m in lines)


# --- publish via the workflow list (the draft list lags behind it) -----------------------

def _wf(name, atype="glossary_term", mode="import_create", cat="Kennzahlen", task="t-%s"):
    return {"entity": {
        "artifacts": [{"metadata": {"artifact_type": atype, "name": name,
                                    "artifact_id": "id-" + name,
                                    "primary_category": {"id": "c1", "name": cat,
                                                         "context": [{"name": "Manufacturing Lakehouse"}]}},
                       "workflow_data": {"draft_mode": mode}}],
        "user_tasks": [{"metadata": {"task_id": task % name}}]}}


def _client_with_workflows(monkeypatch, wfs):
    c = make_client()
    # use the REAL workflow-publish methods (make_client stubs them out for the gate tests)
    del c.publish_pending_workflows
    c.governance_root = "Manufacturing Lakehouse"
    monkeypatch.setattr(c, "publish_scope", lambda fresh=False, hint_parents=None: {"c1"})
    monkeypatch.setattr(c, "_request", lambda m, p, **kw: FakeResp({"resources": wfs}))
    monkeypatch.setattr(c, "_json", lambda r: r._b)
    return c


def test_workflow_route_finds_approvals_the_draft_list_missed(monkeypatch):
    c = _client_with_workflows(monkeypatch, [_wf("A"), _wf("B")])
    monkeypatch.setattr(c, "scoped_drafts", lambda t, items=None, quiet=False: [])   # draft list is empty
    done = []
    monkeypatch.setattr(c, "_complete_tasks",
                        lambda tasks: (done.append([t["metadata"]["task_id"] for t in tasks]) or True, "ok"))
    published, total, failures = c.publish_all_drafts("glossary_term")
    assert (published, total, failures) == (2, 2, [])
    assert sorted(x[0] for x in done) == ["t-A", "t-B"]


def test_workflow_route_never_touches_deletions_other_types_or_other_demos(monkeypatch):
    wfs = [_wf("Del", mode="marked_for_deletion"),
           _wf("Rule1", atype="rule"),
           {"entity": {"artifacts": [{"metadata": {"artifact_type": "glossary_term", "name": "Foreign",
                                                   "artifact_id": "x",
                                                   "primary_category": {"id": "other",
                                                                        "name": "Order",
                                                                        "context": [{"name": "Retail Medallion Lakehouse"}]}},
                                      "workflow_data": {"draft_mode": "import_create"}}],
                       "user_tasks": [{"metadata": {"task_id": "t-foreign"}}]}},
           _wf("Mine")]
    c = _client_with_workflows(monkeypatch, wfs)
    names = [i["name"] for i in c.pending_publish_workflows("glossary_term")]
    assert names == ["Mine"]


def test_unreadable_workflow_list_is_an_error_not_nothing_pending(monkeypatch):
    c = make_client()
    del c.publish_pending_workflows
    c.governance_root = "Manufacturing Lakehouse"
    monkeypatch.setattr(c, "publish_scope", lambda fresh=False, hint_parents=None: {"c1"})
    monkeypatch.setattr(c, "_request", lambda m, p, **kw: None)
    with pytest.raises(pik.IKCError):
        c.pending_publish_workflows("glossary_term")


def test_gate_wait_approves_waiting_workflows_then_confirms(monkeypatch):
    # The failing case from the live run: the artifact API says 4 unpublished, the draft list is
    # empty, the workflow list holds the approvals. The wait loop must approve them and pass.
    monkeypatch.setenv(pik.PUBLISH_WAIT_ENV, "20")
    clock = Clock()
    monkeypatch.setattr(pik.time, "monotonic", clock.monotonic)
    monkeypatch.setattr(pik.time, "sleep", clock.sleep)
    c = make_client()
    approved = {"n": 0}
    monkeypatch.setattr(c, "publish_pending_workflows",
                        lambda t: (approved.__setitem__("n", 4) or 4, 4, []))
    monkeypatch.setattr(pik, "check_stage_published",
                        lambda cl, st, w, sn: {"mode": "api", "missing": [] if approved["n"] else ["x"],
                                               "unconfirmable": [], "lag": [], "api_count": 1})
    out = pik.wait_stage_confirmed(c, pik.STAGE_BY_KEY["terms"], ["x"], set(),
                                   {"mode": "api", "missing": ["x"], "unconfirmable": [], "lag": [],
                                    "api_count": 0})
    assert approved["n"] == 4 and not out["missing"]
