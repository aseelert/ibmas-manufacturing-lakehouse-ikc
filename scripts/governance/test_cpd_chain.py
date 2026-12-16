#!/usr/bin/env python3
"""Offline tests for the CPD chain hardening — no cluster, no network.

Every HTTP call goes through a fake transport (FakeCPD / FakeIKC below) that
answers from a routing table, so the ownership guards, the tri-state lookups,
the job-run handling, the reporting reconcile and the draft scoping can be
exercised without touching the shared cluster.

    .venv/bin/python -m pytest -q scripts/governance/test_cpd_chain.py
    .venv/bin/python scripts/governance/test_cpd_chain.py      # same, no pytest
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))      # -> scripts/
sys.path.insert(0, str(HERE))

os.environ["DEMO_NAME"] = "ibmas-lakehouse-demo"
os.environ["DEMO_NO_HISTORY"] = "1"      # never append test steps to logs/run-history.jsonl
os.environ.setdefault("WXD_CPD_HOST", "cpd.example.invalid")
os.environ["WXD_CPD_CATALOG"] = "cat-x"
os.environ["WXD_CPD_PROJECT"] = "proj-x"
os.environ["WXD_CPD_CONNECTION"] = "conn-x"
os.environ["WXD_CPD_DSD"] = "dsd-x"

import provision_cpd_catalog as pcc  # noqa: E402
import document_catalog as dc  # noqa: E402
import provision_ikc as pik  # noqa: E402

pcc._build_names()
pcc.time.sleep = lambda *_a, **_k: None          # no real waits in tests
pik.time.sleep = lambda *_a, **_k: None

OURS = "something for the 'ibmas-lakehouse-demo' lakehouse"
FOREIGN = "Retail Medallion Lakehouse demo"


class Resp:
    def __init__(self, status=200, body=None, text=None):
        self.status_code = status
        self._body = body if body is not None else {}
        self.text = text if text is not None else str(self._body)
        self.headers = {"Content-Type": "application/json"}
        self.content = self.text.encode()

    def json(self):
        return self._body


class FakeCPD(pcc.CPD):
    """pcc.CPD with request() answered from `routes`: [(method, substr, Resp|fn)].

    The first matching route wins; writes are recorded in `self.writes`.
    """

    def __init__(self, routes, dry_run=False):
        super().__init__("cpd.example.invalid", "tok", False, dry_run=dry_run)
        self.routes = routes
        self.writes: list[tuple[str, str]] = []

    def request(self, method, path, *, write=False, **kw):
        if write and self.dry_run:
            return None
        if write:
            self.writes.append((method, path))
        for m, sub, ans in self.routes:
            if m == method and sub in path:
                return ans(path, kw) if callable(ans) else ans
        return Resp(404, {"reason": "not routed"})


def catalogs_body(*extra):
    return {"catalogs": [{"metadata": {"guid": "PLAT"},
                          "entity": {"uid": pcc.PLATFORM_CATALOG_UID, "name": "Platform"}},
                         *extra]}


# --------------------------------------------------------------------------- lookups
def test_lookup_tristate():
    api = FakeCPD([("GET", "/v2/connections", Resp(503, {"reason": "down"}))])
    try:
        pcc.find_connection(api, "conn-x", catalog_id="PLAT")
    except pcc.CPDError as exc:
        assert "503" in str(exc)
    else:
        raise AssertionError("a 503 must not read as 'absent'")
    api = FakeCPD([("GET", "/v2/connections", Resp(404, {}))])
    assert pcc.find_connection(api, "conn-x", catalog_id="PLAT") is None
    api = FakeCPD([("GET", "/v2/connections", Resp(200, {"resources": [
        {"metadata": {"asset_id": "C1"}, "entity": {"name": "conn-x"}}]}))])
    assert pcc.find_connection(api, "conn-x", catalog_id="PLAT") == "C1"


def test_find_dsd_is_a_read_in_dry_run():
    api = FakeCPD([("POST", "ibm_data_source/search", Resp(200, {"results": [
        {"metadata": {"name": "dsd-x", "asset_id": "D1", "description": OURS}}]}))],
        dry_run=True)
    assert pcc.find_dsd(api, "dsd-x", "PLAT") == "D1"


def test_confirm_gone_unknown_is_failure():
    def boom():
        raise pcc.CPDError("HTTP 503")
    assert pcc._confirm_gone("x", boom, attempts=2, delay=0) is False
    assert pcc._confirm_gone("x", lambda: False, attempts=2, delay=0) is True


def test_is_ours():
    assert pcc.is_ours(OURS)
    assert pcc.is_ours("anything " + pcc.owner_marker())
    assert not pcc.is_ours(FOREIGN)
    assert pcc.is_ours(FOREIGN, generator="ibmas-lakehouse-demo")
    assert pcc.is_ours("Created by scripts/governance/provision_reporting_pg.py.",
                       legacy=("scripts/governance/provision_reporting_pg.py",))
    assert pcc.owner_marker() in pcc.CONNECTION_DESC
    assert pcc.owner_marker() in pcc.TARGET_CATALOG_DESC


# --------------------------------------------------------------------------- drop
def _drop_routes(cat_desc, conn_desc, list_status=200):
    gone = set()

    def catalogs(path, kw):
        if list_status != 200:
            return Resp(list_status, {"reason": "boom"})
        extra = [] if "CAT" in gone else [
            {"metadata": {"guid": "CAT"}, "entity": {"name": "cat-x", "description": cat_desc}}]
        return Resp(200, catalogs_body(*extra))

    def conns(path, kw):
        rows = [] if "CONN" in gone else [
            {"metadata": {"asset_id": "CONN"}, "entity": {"name": "conn-x", "description": conn_desc}}]
        return Resp(200, {"resources": rows})

    def delete(path, kw):
        gone.add("CAT" if "catalogs/CAT" in path else "CONN")
        return Resp(204, {})

    return [("GET", "/v2/catalogs", catalogs),
            ("GET", "/v2/projects", Resp(200, {"resources": []})),
            ("GET", "/v2/connections", conns),
            ("POST", "ibm_data_source/search", Resp(200, {"results": []})),
            ("DELETE", "/v2/catalogs/CAT", delete),
            ("DELETE", "/v2/connections/CONN", delete)]


def test_drop_keeps_foreign_deletes_ours():
    api = FakeCPD(_drop_routes(FOREIGN, OURS))
    assert pcc.drop_cpd_chain(api, assume_yes=True) == 0
    assert ("DELETE", "/v2/catalogs/CAT") not in api.writes
    assert any(p.startswith("/v2/connections/CONN") for _, p in api.writes)


def test_drop_all_foreign_deletes_nothing():
    api = FakeCPD(_drop_routes(FOREIGN, FOREIGN))
    assert pcc.drop_cpd_chain(api, assume_yes=True) == 0
    assert api.writes == []


def test_drop_fails_when_listing_fails():
    api = FakeCPD(_drop_routes(OURS, OURS, list_status=503))
    assert pcc.drop_cpd_chain(api, assume_yes=True) == 1
    assert api.writes == []


# --------------------------------------------------------------------------- adopt
def test_refresh_refused_on_foreign_connection():
    routes = [("GET", "/v2/connections?", Resp(200, {"resources": [
                  {"metadata": {"asset_id": "C1"}, "entity": {"name": "conn-x",
                                                              "description": FOREIGN}}]})),
              ("GET", "/v2/connections/C1", Resp(200, {"entity": {"properties": {
                  "api_key": "old", "username": "cpadmin"}}})),
              ("PATCH", "/v2/connections/C1", Resp(200, {}))]
    api = FakeCPD(routes)
    pcc.ensure_connection(api, "conn-x", "T", {"api_key": "new"}, catalog_id="PLAT",
                          refresh=True)
    assert not any(m == "PATCH" for m, _ in api.writes)
    api = FakeCPD(routes)
    pcc.ensure_connection(api, "conn-x", "T", {"api_key": "new"}, catalog_id="PLAT",
                          refresh=True, adopt_foreign=True)
    assert any(m == "PATCH" for m, _ in api.writes)


def test_foreign_project_refused():
    api = FakeCPD([("GET", "/v2/projects", Resp(200, {"resources": [
        {"metadata": {"guid": "P1"}, "entity": {"name": "proj-x", "description": FOREIGN,
                                                 "generator": "provision-cpd-fabric"}}]}))])
    try:
        pcc.ensure_project(api, "proj-x")
    except pcc.CPDError as exc:
        assert "WXD_CPD_PROJECT" in str(exc)
    else:
        raise AssertionError("foreign project must be refused")
    assert pcc.ensure_project(api, "proj-x", adopt_foreign=True) == "P1"


def test_project_reference_mismatch_reported():
    api = FakeCPD([("GET", "/v2/connections?project_id", Resp(200, {"resources": [
        {"metadata": {"asset_id": "R1"}, "entity": {"name": "conn-x", "ref_asset_id": "OLD"}}]}))])
    problems: list[str] = []
    pcc.ensure_connection(api, "conn-x", "T", None, project_id="P1",
                          ref=("PLAT", "NEW"), problems=problems)
    assert problems and "OLD" in problems[0]


def test_mdi_drift():
    api = FakeCPD([("GET", "/v2/assets/M1", Resp(200, {"entity": {"metadata_import": {
        "scope": {"paths": ["/i/a", "/i/b"]}, "connection_id": "C1"}}}))])
    assert pcc.mdi_drift(api, "P", "M1", "C1", ["/i/b", "/i/a"]) == []
    d = pcc.mdi_drift(api, "P", "M1", "C2", ["/i/a", "/i/b", "/i/raw"])
    assert len(d) == 2 and "+/i/raw" in d[0] and "C2" in d[1]


# --------------------------------------------------------------------------- jobs
def test_wait_treats_canceling_as_busy():
    states = iter(["Running", "Canceling", "Canceled"])
    api = FakeCPD([("GET", "/v2/jobs/J/runs/R", lambda p, k: Resp(200, {
        "entity": {"job_run": {"state": next(states)}}}))])
    assert pcc.wait_for_job_run(api, "P", "J", "R", "x", tries=5, every=0) == "Canceled"
    api = FakeCPD([("GET", "/v2/jobs/J/runs/R", Resp(200, {
        "entity": {"job_run": {"state": "Canceling"}}}))])
    assert pcc.wait_for_job_run(api, "P", "J", "R", "x", tries=2, every=0) == "Canceling"


def test_active_run_is_adopted_not_restarted():
    api = FakeCPD([
        ("GET", "/v2/assets/M1", Resp(200, {"entity": {"metadata_import": {"job_id": "J"}}})),
        ("GET", "/v2/jobs/J/runs", Resp(200, {"results": [
            {"metadata": {"asset_id": "R0"}, "entity": {"job_run": {"state": "Running"}}}]}))])
    assert pcc.run_metadata_import(api, "P", "M1") == "R0"
    assert not any(m == "POST" for m, _ in api.writes)


def test_import_still_running_is_a_problem():
    api = FakeCPD([
        ("GET", "/v2/assets/M1", Resp(200, {"entity": {"metadata_import": {"job_id": "J"}}})),
        ("GET", "/v2/jobs/J/runs/R0", Resp(200, {"entity": {"job_run": {"state": "Running"}}})),
        ("GET", "/v2/jobs/J/runs", Resp(200, {"results": [
            {"metadata": {"asset_id": "R0"}, "entity": {"job_run": {"state": "Running"}}}]}))])
    orig = pcc.wait_for_job_run
    pcc.wait_for_job_run = lambda *a, **k: "Running"
    try:
        out = pcc.run_import_and_verify(api, "P", "M1")
    finally:
        pcc.wait_for_job_run = orig
    assert out and out[0].startswith(pcc.STILL_RUNNING_PREFIX)


# --------------------------------------------------------------------------- enrichment
def test_stale_enrichment_scope():
    pcc.LIVE_CATEGORY_IDS.clear()
    pcc.LIVE_CATEGORY_IDS.update({"N1", "N2"})
    api = FakeCPD([("GET", "metadata_enrichment_assets/E1", Resp(200, {"objective": {
        "governance_scope": [{"id": "O1"}, {"id": "O2"}]}}))])
    assert pcc.stale_enrichment_scope(api, "P", "E1", ["N1", "N2"]) == ["O1", "O2"]
    api = FakeCPD([("GET", "metadata_enrichment_assets/E1", Resp(200, {"objective": {
        "governance_scope": [{"id": "N1"}, {"id": "O2"}]}}))])
    assert pcc.stale_enrichment_scope(api, "P", "E1", ["N1", "N2"]) == []


def test_recreate_never_falls_back_to_adopt():
    api = FakeCPD([
        ("GET", "metadata_enrichment_assets?project_id", Resp(200, {
            "metadata_enrichment_assets": [{"name": pcc.MDE_DBT_NAME, "asset_id": "E1"}]})),
        ("GET", "/v2/assets/E1", Resp(200, {"entity": {"metadata_enrichment_area": {
            "job": {"id": "J"}}}})),
        ("POST", "/v2/asset_types/job/search", Resp(200, {"results": []})),
        ("GET", "/v2/jobs/J/runs", Resp(200, {"results": []})),
        ("DELETE", "metadata_enrichment_assets/E1", Resp(403, {"reason": "incomplete job runs"}))])
    try:
        pcc.ensure_metadata_enrichment(api, "P", [], ["N1"], ["M1"], None, recreate=True)
    except pcc.CPDError as exc:
        assert "could not be deleted" in str(exc)
    else:
        raise AssertionError("a refused delete must not adopt the old area")


# --------------------------------------------------------------------------- documentation
def test_document_everything_counts_failures():
    api = FakeCPD([
        ("PATCH", "/attributes/column_info", Resp(400, {"reason": "bad path"})),
        ("PATCH", "/v2/assets/", Resp(403, {"reason": "forbidden"})),
        ("GET", "/v2/assets/A1", Resp(200, {"entity": {"column_info": {"order_id": {}}}})),
        ("GET", "/v2/jobs", Resp(500, {"reason": "x"})),
        ("PATCH", "/v2/connections/", Resp(200, {})),
        ("POST", "/tags/", Resp(500, {"reason": "x"}))])
    orig = dc.load_dbt_docs
    dc.load_dbt_docs = lambda: {"silver_orders": {"layer": "silver", "description": "d",
                                                  "columns": {"order_id": "id"}}}
    try:
        s = dc.document_everything(api, "P", assets=[{"asset_id": "A1", "name": "silver_orders"}],
                                   connections=[("C", "project")])
    finally:
        dc.load_dbt_docs = orig
    assert s["assets_described"] == 0 and s["failed"] >= 2 and s["tag_failures"] == 4


def test_annotate_columns_tristate():
    api = FakeCPD([("GET", "/v2/assets/A1", Resp(500, {}))])
    assert dc.annotate_columns(api, "P", "A1", {"x": "y"}) is None
    api = FakeCPD([("GET", "/v2/assets/A1", Resp(200, {"entity": {"column_info": {}}}))])
    assert dc.annotate_columns(api, "P", "A1", {"x": "y"}) == 0


# --------------------------------------------------------------------------- build paths
def _asset(name, schema, aid):
    return {"metadata": {"asset_id": aid, "name": name,
                         "resource_key": f"lh_1:/iceberg_data/{schema}/{name}"}}


def _use_cases(env):
    keep = {k: os.environ.get(k) for k in env}
    os.environ.update(env)
    try:
        return {u.key: u for u in pcc.build_use_cases()}
    finally:
        for k, v in keep.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def test_build_use_cases_names_and_prefixes():
    ucs = _use_cases({"WXD_SCHEMA": "dbt_lh", "WXD_SPARK_SCHEMA": "spark_lh",
                      "WXD_KAFKA_MERGE_SCHEMA": "kafka_lh_02_bronze"})
    assert list(ucs) == list(pcc.USE_CASE_KEYS)
    # every build path carries its own suffix; the base name alone belongs to none of them
    assert ucs["dbt"].mdi_name == pcc.MDI_NAME + "-dbt" and ucs["dbt"].mde_name == pcc.MDE_NAME + "-dbt"
    assert ucs["spark"].mdi_name == pcc.MDI_NAME + "-spark" and ucs["kafka"].mde_name == pcc.MDE_NAME + "-kafka"
    assert pcc.MDI_DBT_NAME == ucs["dbt"].mdi_name and pcc.MDE_DBT_NAME == ucs["dbt"].mde_name
    assert ucs["spark"].prefix == "spark_lh" and ucs["spark"].raw == "spark_lh_01_raw"
    assert ucs["kafka"].prefix == "kafka_lh" and ucs["kafka"].raw is None
    assert len({u.mdi_name for u in ucs.values()}) == 3
    assert len({u.mde_name for u in ucs.values()}) == 3
    assert ucs["kafka"].layer_schemas() == ["kafka_lh_02_bronze", "kafka_lh_03_silver",
                                           "kafka_lh_04_gold"]


def test_use_case_scope_never_crosses_paths():
    ucs = _use_cases({"WXD_SCHEMA": "dbt_lh", "WXD_SPARK_SCHEMA": "spark_lh",
                      "WXD_KAFKA_MERGE_SCHEMA": "kafka_lh"})
    paths = ["/dbt_lh_01_raw", "/dbt_lh_02_bronze", "/dbt_lh_03_silver", "/dbt_lh_04_gold",
             "/spark_lh_01_raw", "/spark_lh_02_bronze", "/spark_lh_04_gold", "/information_schema"]
    assert pcc.use_case_scope(paths, ucs["dbt"], include_raw=False) == [
        "/dbt_lh_02_bronze", "/dbt_lh_03_silver", "/dbt_lh_04_gold"]
    assert "/dbt_lh_01_raw" in pcc.use_case_scope(paths, ucs["dbt"], include_raw=True)
    assert pcc.use_case_scope(paths, ucs["spark"], include_raw=False) == [
        "/spark_lh_02_bronze", "/spark_lh_04_gold"]
    assert pcc.use_case_scope(paths, ucs["kafka"], include_raw=True) == []


def test_asset_schema_and_filtered_listing():
    ucs = _use_cases({"WXD_SCHEMA": "dbt_lh", "WXD_SPARK_SCHEMA": "spark_lh"})
    assert pcc.asset_schema(_asset("t", "dbt_lh_03_silver", "A")) == "dbt_lh_03_silver"
    assert pcc.asset_schema({"metadata": {}}) == ""
    results = [_asset("silver_x", "dbt_lh_03_silver", "A1"),
               _asset("silver_x", "spark_lh_03_silver", "A2"),
               _asset("silver_x", "lakehouse_demo_silver", "OLD")]
    api = FakeCPD([("POST", "/v2/asset_types/data_asset/search",
                    Resp(200, {"results": results}))])
    assert pcc.list_data_assets(api, "P", ucs["dbt"]) == ["A1"]
    assert pcc.list_data_assets(api, "P", ucs["spark"]) == ["A2"]
    assert [a["asset_id"] for a in pcc.list_data_assets_full(api, "P")] == ["A1", "A2", "OLD"]


def test_enrichment_payload_takes_a_name():
    p = pcc.build_mde_payload([], ["N1"], ["M1"], None, name="other-mde")
    assert p["name"] == "other-mde"
    assert pcc.build_mde_payload([], ["N1"], ["M1"], None)["name"] == pcc.MDE_DBT_NAME


def test_enrichment_sampling_is_basic_and_expansion_follows_the_switch():
    """Basic preset = IBM's own definition: random, fixed, 1,000 rows, 100 classify values."""
    o = pcc.build_mde_payload([], ["N1"], ["M1"], None)["objective"]
    st = o["sampling"]["structured"]
    assert (st["method"], st["analysis_method"]) == ("random", "fixed")
    assert st["sample_size"] == {"name": "Basic",
                                 "options": {"row_number": 1000, "classify_value_number": 100}}
    # Expand metadata needs a foundation model; off unless WXD_CPD_MDE_EXPAND=true (see MDE_EXPAND_METADATA)
    assert o["enrichment_options"]["structured"]["semantic_expansion"] is pcc.MDE_EXPAND_METADATA
    # the payload gets its own copy: editing it must not change the module constant
    o["sampling"]["structured"]["method"] = "top"
    assert pcc.MDE_SAMPLING["structured"]["method"] == "random"


# --------------------------------------------------------------------------- reporting
def _reporting():
    """Import provision_reporting_pg without its import-time `oc login`.

    oc_env.use() would log in and write .state/kubeconfig; tests never do.
    """
    import importlib
    from lib import oc_env
    oc_env.use = lambda *a, **k: ""
    return importlib.import_module("provision_reporting_pg")


def test_zone_ids_live_shape():
    rp = _reporting()
    body = {"schema_zone_mapping": {"active": [{"schema_name": "manufacturing",
                                                "projects": [{"id": "P1"}], "catalogs": []}],
                                    "awating_commit": []}}
    assert rp._zone_ids(body, "manufacturing") == ({"P1"}, set())
    assert rp._zone_ids({}, "manufacturing") is None


def test_register_reconciles_missing_catalog():
    rp = _reporting()
    state = {"registered": True}

    def reg(path, kw):
        if not state["registered"]:
            return Resp(400, {"message": "IKCBI2008E Tenant not registered"})
        return Resp(200, {"platform_asset_connection_id": "PG", "user_apikey": "SECRET",
                          "status": {"status": "ACTIVE"},
                          "schema_zone_mapping": {"active": [{"schema_name": "manufacturing",
                                                              "projects": [{"id": "P1"}],
                                                              "catalogs": []}]}})

    def reset(path, kw):
        state["registered"] = False
        return Resp(200, {})

    api = FakeCPD([
        ("GET", "/v2/projects", Resp(200, {"resources": [
            {"metadata": {"guid": "P1"}, "entity": {"name": pcc.PROJECT_NAME}}]})),
        ("GET", "/v2/catalogs", Resp(200, catalogs_body(
            {"metadata": {"guid": "CAT"}, "entity": {"name": pcc.TARGET_CATALOG_NAME}}))),
        ("GET", "/v3/reporting/999/register", reg),
        ("POST", "/v3/reporting/999/reset", reset),
        ("POST", "/v3/reporting/999/register", Resp(200, {})),
        ("POST", "/v3/reporting/999/start", Resp(200, {}))])
    n = rp.names()
    rp.register_reporting(api, n, "PLAT", "PG")
    assert ("POST", "/v3/reporting/999/reset") in api.writes
    assert ("POST", "/v3/reporting/999/register") in api.writes


def test_register_up_to_date_writes_only_start():
    rp = _reporting()
    api = FakeCPD([
        ("GET", "/v2/projects", Resp(200, {"resources": [
            {"metadata": {"guid": "P1"}, "entity": {"name": pcc.PROJECT_NAME}}]})),
        ("GET", "/v2/catalogs", Resp(200, catalogs_body())),
        ("GET", "/v3/reporting/999/register", Resp(200, {
            "platform_asset_connection_id": "PG",
            "schema_zone_mapping": {"active": [{"schema_name": "manufacturing",
                                                "projects": [{"id": "P1"}]}]}})),
        ("POST", "/v3/reporting/999/start", Resp(200, {}))])
    rp.register_reporting(api, rp.names(), "PLAT", "PG")
    assert api.writes == [("POST", "/v3/reporting/999/start")]


def test_names_never_fall_back_to_cpd_password():
    rp = _reporting()
    os.environ.pop("WXD_REPORTING_PG_PASSWORD", None)
    os.environ["WXD_CPD_PASSWORD"] = "admin-secret"
    assert rp.names()["password"] == ""


# --------------------------------------------------------------------------- governance drafts
class FakeIKC(pik.IKCClient):
    def __init__(self, routes):
        super().__init__("cpd.example.invalid", "x.e30.x", False)
        self.routes = routes
        self.writes: list[tuple[str, str]] = []

    def _request(self, method, path, *, write=False, **kw):
        if write:
            self.writes.append((method, path))
        for m, sub, ans in self.routes:
            if m == method and sub in path:
                r = ans(path, kw) if callable(ans) else ans
                if r is not None and r.status_code < 400:
                    pass
                return r
        return Resp(404, {})


def _search(rows_by_type):
    def ans(path, kw):
        t = kw["json"]["query"]["bool"]["must"][0]["match"]["metadata.artifact_type"]
        return Resp(200, {"rows": rows_by_type.get(t, [])})
    return ans


def test_scoped_drafts_skip_foreign():
    cats = [{"artifact_id": "ROOT", "metadata": {"name": "Manufacturing Lakehouse"}, "categories": {}},
            {"artifact_id": "C1", "metadata": {"name": "Data Governance"},
             "categories": {"primary_category_id": "ROOT"}}]
    term_drafts = {"resources": [
        {"metadata": {"artifact_id": "T1", "name": "Mine", "state": "DRAFT"},
         "parent_category": {"artifact_id": "C1"}},
        {"metadata": {"artifact_id": "T2", "name": "Theirs", "state": "DRAFT"},
         "parent_category": {"artifact_id": "RETAIL"}}]}
    c = FakeIKC([("POST", "/v3/search", _search({"category": cats})),
                 ("GET", "/category", Resp(200, {"resources": []})),
                 ("GET", "/glossary_term", Resp(200, term_drafts))])
    c.governance_root = "Manufacturing Lakehouse"
    got = [c.artifact_id_of(d) for d in c.scoped_drafts("glossary_term")]
    assert got == ["T1"]
    c.governance_root = None
    assert len(c.scoped_drafts("glossary_term")) == 2


def test_root_draft_in_scope_on_fresh_cluster():
    drafts = {"resources": [
        {"metadata": {"artifact_id": "R", "name": "Manufacturing Lakehouse", "state": "DRAFT"}},
        {"metadata": {"artifact_id": "X", "name": "Retail Medallion Lakehouse", "state": "DRAFT"}}]}
    c = FakeIKC([("POST", "/v3/search", _search({})),
                 ("GET", "/category", Resp(200, drafts))])
    c.governance_root = "Manufacturing Lakehouse"
    assert [c.artifact_id_of(d) for d in c.scoped_drafts("category")] == ["R"]


def test_scope_search_failure_raises():
    c = FakeIKC([("POST", "/v3/search", Resp(503, {})),
                 ("GET", "/glossary_term", Resp(200, {"resources": [
                     {"metadata": {"artifact_id": "T", "name": "n", "state": "DRAFT"}}]}))])
    c.governance_root = "Manufacturing Lakehouse"
    try:
        c.scoped_drafts("glossary_term")
    except pik.IKCError:
        pass
    else:
        raise AssertionError("an unreadable scope must not act on every draft")


def test_drop_not_clean_when_search_fails():
    c = FakeIKC([("POST", "/v3/search", Resp(503, {}))])
    assert pik.drop_scope(c, "Manufacturing Lakehouse", dry_run=True) == 1


def test_drop_clean_only_when_api_agrees():
    base = [("POST", "/v3/search", _search({}))]
    c = FakeIKC(base + [("GET", "/v3/categories", Resp(200, {"resources": [
        {"metadata": {"name": "Retail Medallion Lakehouse", "state": "PUBLISHED"}}]})),
        ("GET", "/category", Resp(200, {"resources": []}))])
    assert pik.drop_scope(c, "Manufacturing Lakehouse", dry_run=True) == 0
    c = FakeIKC(base + [("GET", "/v3/categories", Resp(200, {"resources": [
        {"metadata": {"name": "Manufacturing Lakehouse", "state": "PUBLISHED"}}]})),
        ("GET", "/category", Resp(200, {"resources": []}))])
    assert pik.drop_scope(c, "Manufacturing Lakehouse", dry_run=True) == 1
    c = FakeIKC(base + [("GET", "/v3/categories", Resp(200, {"resources": []})),
                        ("GET", "/category", Resp(200, {"resources": [
                            {"metadata": {"artifact_id": "R", "name": "Manufacturing Lakehouse",
                                          "state": "DRAFT"}}]}))])
    assert pik.drop_scope(c, "Manufacturing Lakehouse", dry_run=True) == 1


def test_discard_wedged_matches_by_id():
    c = FakeIKC([("POST", "/v3/search", _search({"glossary_term": [
        {"artifact_id": "OTHER", "metadata": {"name": "Same Name"}}]}))])
    item = {"metadata": {"artifact_id": "MINE", "version_id": "V", "name": "Same Name"}}
    assert c.discard_wedged_draft("glossary_term", item, "Same Name") is False
    assert c.writes == []


def test_ensure_password_generates_unquoted_into_scratch_env(tmp_path=None):
    import tempfile
    rp = _reporting()
    d = Path(tmp_path or tempfile.mkdtemp())
    (d / ".env").write_text("WXD_CPD_PASSWORD=admin\n")
    orig = rp.REPO
    rp.REPO = d
    os.environ.pop("WXD_REPORTING_PG_PASSWORD", None)
    try:
        assert rp.ensure_password(dry_run=True, can_sync=True) is False
        try:
            rp.ensure_password(dry_run=False, can_sync=False)
        except RuntimeError as exc:
            assert "--skip-deploy" in str(exc)
        else:
            raise AssertionError("--skip-deploy must not mint an unsyncable password")
        assert rp.ensure_password(dry_run=False, can_sync=True) is True
        line = [ln for ln in (d / ".env").read_text().splitlines()
                if ln.startswith("WXD_REPORTING_PG_PASSWORD=")][0]
        value = line.split("=", 1)[1]
        assert value == os.environ["WXD_REPORTING_PG_PASSWORD"]
        assert not value.startswith(("'", '"')) and value != "admin" and len(value) >= 24
        assert rp.ensure_password(dry_run=False, can_sync=True) is False   # kept
    finally:
        rp.REPO = orig
        os.environ.pop("WXD_REPORTING_PG_PASSWORD", None)


def test_deploy_refuses_foreign_namespace(tmp_path=None):
    import stat
    import tempfile
    rp = _reporting()
    d = Path(tmp_path or tempfile.mkdtemp())
    oc = d / "oc"
    oc.write_text("#!/bin/sh\ncase \"$*\" in\n  whoami) echo kubeadmin ;;\n"
                  "  *jsonpath*part-of*) printf other ;;\n  *) : ;;\nesac\n")
    oc.chmod(oc.stat().st_mode | stat.S_IEXEC)
    old = os.environ["PATH"]
    os.environ["PATH"] = f"{d}{os.pathsep}{old}"
    try:
        rp.deploy(dry_run=True)
    except RuntimeError as exc:
        assert "not this demo's" in str(exc)
    else:
        raise AssertionError("must not deploy into a foreign namespace")
    finally:
        os.environ["PATH"] = old


def test_list_artifacts_pages_at_server_cap():
    seen = []

    def page(path, kw):
        p = kw["params"]
        seen.append((p["limit"], p["offset"]))
        if p["limit"] > 200:
            return Resp(400, {"errors": [{"message": "WKCBG2013E"}]})
        n = 200 if p["offset"] == 0 else 5
        return Resp(200, {"resources": [{"metadata": {"artifact_id": f"{p['offset']}-{i}"}}
                                        for i in range(n)]})
    c = FakeIKC([("GET", "/category", page)])
    rows = c.list_artifacts("category", limit=1000)
    assert len(rows) == 205 and c.last_list_ok and seen == [(200, 0), (200, 200)]


def test_dry_run_body_is_redacted():
    out = pcc._redact({"properties": {"api_key": "K", "host": "h"},
                       "ops": [{"op": "add", "path": "/properties/password", "value": "P"},
                               {"op": "add", "path": "/tags", "value": ["t"]}]})
    flat = str(out)
    assert "'K'" not in flat and "'P'" not in flat and "'h'" in flat and "['t']" in flat



# --------------------------------------------------------------------------- round 2
def _py(code: str, **env):
    """Run `code` in a fresh interpreter (cwd scripts/governance): import-time behaviour."""
    import subprocess
    return subprocess.run([sys.executable, "-c", code], cwd=str(HERE), capture_output=True,
                          text=True, timeout=120,
                          env={**os.environ, "DEMO_NO_HISTORY": "1", **env})


def test_names_are_populated_for_importers():
    # The stubs used to run AFTER the import-time _build_names() and reset every name to "".
    p = _py("import provision_cpd_catalog as p; print(p.DSD_NAME, p.MDI_NAME, p.PROJECT_NAME)",
            WXD_CPD_DSD="dsd-imp", WXD_CPD_MDI="mdi-imp", WXD_CPD_PROJECT="proj-imp")
    assert p.returncode == 0, p.stderr
    assert p.stdout.split() == ["dsd-imp", "mdi-imp", "proj-imp"], p.stdout


def test_reporting_import_does_not_log_in():
    code = ("import sys; sys.path.insert(0, '..')\n"
            "from lib import oc_env\n"
            "def boom(*a, **k): raise SystemExit(9)\n"
            "oc_env.use = boom; oc_env.use_existing = boom\n"
            "import provision_reporting_pg as rp\n"
            "print(len(rp.PG_LEGACY_MARKERS))")
    p = _py(code)
    assert p.returncode == 0 and p.stdout.strip() == "2", (p.returncode, p.stderr[-300:])


def test_reporting_dry_run_never_logs_in():
    rp = _reporting()
    from lib import oc_env
    calls = []
    real_use, real_existing = oc_env.use, oc_env.use_existing
    oc_env.use = lambda *a, **k: calls.append("use") or ""
    oc_env.use_existing = lambda *a, **k: calls.append("existing") or str(oc_env.UNUSABLE)
    rp._OC_STATE.clear()
    real_which = rp.shutil.which
    rp.shutil.which = lambda c, *a, **k: "/fake/oc" if c == "oc" else real_which(c, *a, **k)
    try:
        assert rp.deploy(dry_run=True) is False
    finally:
        oc_env.use, oc_env.use_existing = real_use, real_existing
        rp.shutil.which = real_which
        rp._OC_STATE.clear()
    assert calls == ["existing"], calls


def _probe_routes(probe_desc):
    gone = set()

    def search(path, kw):
        q = kw["json"]["query"]
        rows = []
        if "Native Lineage Probe" in q and "PROBE" not in gone:
            rows = [{"metadata": {"name": pcc.datastage_probe_dsd_name(), "asset_id": "PROBE",
                                  "description": probe_desc}}]
        return Resp(200, {"results": rows})

    def delete(path, kw):
        gone.add("PROBE")
        return Resp(204, {})

    return [("GET", "/v2/catalogs", Resp(200, catalogs_body())),
            ("GET", "/v2/projects", Resp(200, {"resources": []})),
            ("GET", "/v2/connections", Resp(200, {"resources": []})),
            ("POST", "ibm_data_source/search", search),
            ("DELETE", "/v2/assets/PROBE", delete)]


def test_drop_deletes_the_datastage_probe_dsd():
    for desc in (pcc.owner_marker(), "Probes IBM's documented DataStage-native lineage path"):
        api = FakeCPD(_probe_routes(desc))
        assert pcc.drop_cpd_chain(api, assume_yes=True) == 0
        assert ("DELETE", "/v2/assets/PROBE?catalog_id=PLAT") in api.writes, api.writes
    api = FakeCPD(_probe_routes(FOREIGN))               # same name, not ours: kept
    assert pcc.drop_cpd_chain(api, assume_yes=True) == 0
    assert api.writes == []


def test_probe_dsd_name_is_shared():
    from lib import names
    assert pcc.datastage_probe_dsd_name() == names.datastage_probe_dsd_name() \
        == "ibmas-lakehouse-demo - DataStage Native Lineage Probe"


def test_foreign_project_message_offers_mark_owned():
    api = FakeCPD([("GET", "/v2/projects", Resp(200, {"resources": [
        {"metadata": {"guid": "P1"}, "entity": {"name": "proj-x", "description": "by hand",
                                                 "generator": "cpd"}}]}))])
    try:
        pcc.ensure_project(api, "proj-x")
    except pcc.CPDError as exc:
        msg = str(exc)
        assert "--mark-owned" in msg and "--adopt-foreign" in msg and "WXD_CPD_PROJECT" in msg
    else:
        raise AssertionError("an unmarked project must be refused")


def _mark_routes(state):
    def projects(path, kw):
        return Resp(200, {"resources": [{"metadata": {"guid": "P1"}, "entity": {
            "name": "proj-x", "description": state["proj"], "generator": "cpd"}}]})

    def patch_project(path, kw):
        state["proj"] = kw["json"]["description"]
        return Resp(200, {})

    return [("GET", "/v2/catalogs", Resp(200, catalogs_body())),
            ("GET", "/v2/projects", projects),
            ("PATCH", "/v2/projects/P1", patch_project),
            ("GET", "/v2/connections", Resp(200, {"resources": []})),
            ("POST", "ibm_data_source/search", Resp(200, {"results": []}))]


def test_mark_owned_claims_and_verifies():
    state = {"proj": "made in the UI"}
    api = FakeCPD(_mark_routes(state))
    assert pcc.mark_owned(api, assume_yes=True) == 0
    assert state["proj"] == "made in the UI " + pcc.owner_marker()
    assert pcc.ensure_project(api, "proj-x") == "P1"            # no longer refused
    api = FakeCPD(_mark_routes(state))                          # idempotent: nothing to do
    assert pcc.mark_owned(api, assume_yes=True) == 0 and api.writes == []


def test_mark_owned_reports_a_write_that_did_not_stick():
    state = {"proj": "made in the UI"}
    routes = _mark_routes(state)
    routes[2] = ("PATCH", "/v2/projects/P1", Resp(200, {}))   # 200, but nothing changes
    api = FakeCPD(routes)
    assert pcc.mark_owned(api, assume_yes=True) == 1


def test_mark_owned_needs_confirmation():
    api = FakeCPD(_mark_routes({"proj": "made in the UI"}))
    real = sys.stdin
    sys.stdin = open(os.devnull)
    try:
        assert pcc.mark_owned(api) == 1
    finally:
        sys.stdin.close()
        sys.stdin = real
    assert api.writes == []


def test_root_draft_with_sentinel_parent_is_in_scope():
    drafts = {"resources": [
        {"metadata": {"artifact_id": "R", "name": "Manufacturing Lakehouse", "state": "DRAFT"},
         "parent_category": {"artifact_id": "SYSTEM-ROOT"}}]}
    c = FakeIKC([("POST", "/v3/search", _search({})),
                 ("GET", "/category", Resp(200, drafts))])
    c.governance_root = "Manufacturing Lakehouse"
    assert [c.artifact_id_of(d) for d in c.scoped_drafts("category")] == ["R"]


def test_root_found_by_id_when_search_is_empty():
    # /v3/search answers 200 and empty (broken index); the published root is read by id
    term_drafts = {"resources": [
        {"metadata": {"artifact_id": "T1", "name": "Mine", "state": "DRAFT"},
         "parent_category": {"artifact_id": "ROOT"}}]}
    c = FakeIKC([("POST", "/v3/search", _search({})),
                 ("GET", "/category", Resp(200, {"resources": []})),
                 ("GET", "/v3/categories/ROOT", Resp(200, {"metadata": {
                     "name": "Manufacturing Lakehouse", "state": "PUBLISHED"}})),
                 ("GET", "/glossary_term", Resp(200, term_drafts))])
    c.governance_root = "Manufacturing Lakehouse"
    assert [c.artifact_id_of(d) for d in c.scoped_drafts("glossary_term")] == ["T1"]


if __name__ == "__main__":
    failed = 0
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            try:
                fn()
                print(f"ok   {name}")
            except Exception as exc:          # noqa: BLE001
                failed += 1
                print(f"FAIL {name}: {type(exc).__name__}: {exc}")
    sys.exit(1 if failed else 0)
