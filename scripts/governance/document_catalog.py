#!/usr/bin/env python3
# =============================================================================
#  document_catalog.py — make the CPD demo self-explanatory.
#
#  A metadata import produces assets with correct types and no prose: no asset
#  description, no column descriptions, one auto-tag naming the schema. Someone
#  opening the project in the CPD UI sees a structurally complete catalogue and
#  learns nothing from it.
#
#  This module fills that in, and it does not invent the text. The dbt project
#  already carries reviewed model and column documentation in
#  `01-dbt/models/*/schema.yml`; that is the source of truth, and this pushes it
#  into CPD. Anything written here can be traced back to a line a human wrote in
#  the dbt repo, which is also why re-running after a dbt doc change is the
#  intended way to keep the two in step.
#
#  What it annotates
#    data assets      description + column descriptions + layer/domain tags
#    metadata import  description + tags        (the create-time description
#                                                lands on the entity, not the
#                                                asset — the UI reads the asset)
#    enrichment       description + tags
#    jobs             description + tags
#    connections      tags        (description is already set at create time)
#    Default catalog  optionally publishes the connection and every data asset
#
#  Used by provision_cpd_catalog.py; runnable on its own for a re-document pass.
# =============================================================================
"""Push the dbt documentation into the CPD project's catalogue assets.

This is a library, not a command: every function takes the caller's authenticated
``api`` handle, and there is nothing sensible to do without one. It is imported by
``scripts/governance/provision_cpd_catalog.py``, which owns the session, the
project id and the asset list — so there is deliberately no ``main()`` and no
argument parsing here. To re-document, run ``bin/demo catalog``.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # -> scripts/

from lib import progress  # noqa: E402

try:
    import yaml
except ImportError:  # pragma: no cover
    yaml = None

REPO = Path(__file__).resolve().parents[2]
DBT_MODELS = REPO / "01-dbt" / "models"
# Objects that exist only in the Kafka path (merge_state, _kafka_metadata) have no dbt model;
# their documentation lives next to the add-on, in the same schema.yml shape.
EXTRA_DOCS = (REPO / "03-kafka" / "catalog_docs.yml",)
SRC = "document"

JSON_PATCH = {"Content-Type": "application/json-patch+json"}
JSON_CT = {"Content-Type": "application/json"}


# ---------------------------------------------------------------------------
# The dbt project is the source of truth
# ---------------------------------------------------------------------------

def load_dbt_docs() -> dict[str, dict]:
    """Read every models/*/schema.yml into {model_name: {description, columns}}.

    dbt writes folded scalars (`description: >`), so the text arrives with
    newlines that are meaningful only to YAML. They are collapsed to single
    spaces here — CPD renders the description as one paragraph.
    """
    if yaml is None:
        progress.detail(SRC, "PyYAML is not installed — asset descriptions skipped",
                        "WARN")
        return {}

    docs: dict[str, dict] = {}
    for path in sorted(DBT_MODELS.rglob("schema.yml")):
        # models/<layer>/schema.yml → the layer; models/schema.yml → no layer.
        layer = "" if path.parent == DBT_MODELS else path.parent.name
        try:
            parsed = yaml.safe_load(path.read_text()) or {}
        except yaml.YAMLError as exc:
            progress.detail(SRC, f"{path.relative_to(REPO)} is not valid YAML: {exc}",
                            "WARN")
            continue
        for model in parsed.get("models", []) or []:
            name = model.get("name")
            if not name:
                continue
            cols = {}
            for col in model.get("columns", []) or []:
                cname, cdesc = col.get("name"), col.get("description")
                if cname and cdesc:
                    # CPD matches column names case-insensitively; the import
                    # lowercases them, so key on the lowercase form.
                    cols[cname.lower()] = _flatten(cdesc)
            docs[name] = {
                "layer": layer,
                "description": _flatten(model.get("description", "")),
                "columns": cols,
            }

    # Kafka-only objects. dbt stays the source of truth: a model dbt defines keeps its own
    # description and columns, and only gains the extra columns listed here.
    for path in EXTRA_DOCS:
        if not path.is_file():
            continue
        try:
            parsed = yaml.safe_load(path.read_text()) or {}
        except yaml.YAMLError as exc:
            progress.detail(SRC, f"{path.relative_to(REPO)} is not valid YAML: {exc}", "WARN")
            continue
        for model in parsed.get("models", []) or []:
            name = model.get("name")
            if not name:
                continue
            extra = {c["name"].lower(): _flatten(c["description"])
                     for c in model.get("columns", []) or [] if c.get("name") and c.get("description")}
            if name in docs:
                for cname, text in extra.items():
                    docs[name]["columns"].setdefault(cname, text)
            else:
                docs[name] = {"layer": "silver" if name == "merge_state" else "",
                              "description": _flatten(model.get("description", "")),
                              "columns": extra}
    return docs


def _flatten(text: str) -> str:
    """Collapse a dbt folded scalar into the single paragraph CPD renders.

    ``description: >`` keeps line breaks that mean something only inside YAML;
    CPD shows the description as one block, so the breaks arrive as stray gaps.
    """
    return " ".join(str(text).split()).strip()


# ---------------------------------------------------------------------------
# Tags
# ---------------------------------------------------------------------------

# Tags are how the CPD asset browser is filtered, so they are chosen to be
# *selective*, not decorative: a layer, the build path, and the subject area.
LAYER_TAGS = {
    "bronze": ["bronze", "raw-typed"],
    "silver": ["silver", "cleansed"],
    "gold": ["gold", "kpi-mart"],
}

DOMAIN_TAGS = {
    "production_orders": "manufacturing",
    "operations": "manufacturing",
    "complaints": "quality",
    "component_states": "operations",
    "quality_kpi": "kpi",
    "machine_availability": "kpi",
    "complaint_analysis": "quality",
}

# BASE_TAGS: "medallion" plus the build path ("dbt" by default; "spark" or
# "kafka" via `use_case`); the demo-specific prefix is read from the DEMO_NAME
# env var at import time so `bin/demo catalog` picks it up from .env without
# hard-coding any project name here.
import os as _os
BASE_TAGS = [_os.environ.get("DEMO_NAME", "medallion-lakehouse"), "medallion", "dbt"]


def tags_for(model_name: str, layer: str, use_case: str = "dbt") -> list[str]:
    """The tag set for one model: base, layer, and at most one subject area.

    Only the first matching domain tag is used, because the tags are the asset
    browser's filter — a model carrying three subject areas is findable under
    all of them and therefore selective under none.
    """
    tags = BASE_TAGS[:2] + [use_case]
    tags += LAYER_TAGS.get(layer, [])
    for needle, tag in DOMAIN_TAGS.items():
        if needle in model_name:
            tags.append(tag)
            break
    return sorted(set(tags))


# Last resort for a model with no schema.yml entry at all. Empty by design:
# the fix for an undocumented model is to document it in dbt, not to keep a
# second copy of the prose here, and the run warns loudly when this is hit.
FALLBACK_DESCRIPTIONS: dict[str, str] = {}


# ---------------------------------------------------------------------------
# Writing it back
# ---------------------------------------------------------------------------

def annotate_asset(api, project_id: str, asset_id: str, *,
                   description: str = "", tags: list[str] | None = None) -> bool:
    """Set an asset's description and tags.

    `PATCH /v2/assets/{id}` takes a **json-patch array** and requires
    `Content-Type: application/json-patch+json`. A plain merge body is rejected
    with `request_body_error`. This one call covers every CAMS asset type — data
    assets, metadata imports, enrichment areas and jobs alike.
    """
    ops = []
    if description:
        ops.append({"op": "add", "path": "/metadata/description",
                    "value": description[:4000]})
    if tags:
        ops.append({"op": "add", "path": "/metadata/tags", "value": sorted(set(tags))})
    if not ops:
        return True
    r = api.request("PATCH", f"/v2/assets/{asset_id}?project_id={project_id}",
                    write=True, headers=JSON_PATCH, json=ops)
    if api.dry_run:
        return True
    if not api.ok(r):
        # Said here, where the reason is, rather than only counted by the caller.
        progress.detail(SRC, f"description/tags PATCH failed for {asset_id} — "
                             f"{api.why(r)}", "WARN")
        return False
    return True


def annotate_columns(api, project_id: str, asset_id: str,
                     descriptions: dict[str, str]) -> int | None:
    """Set per-column descriptions without disturbing the enrichment's results.

    Returns the number of columns written, 0 when nothing matched, and None
    when the read or the PATCH failed — the caller has to be able to tell
    "nothing to do" from "it did not work". Never None in a dry run.

    `PATCH /v2/assets/{id}/attributes/column_info` also takes a json-patch array.

    The path matters. Patching `/<column>` **replaces the whole column object**,
    which would wipe the `column_terms` and `data_class` an enrichment wrote
    there. Patching `/<column>/column_description` merges into it, so this is
    safe to run before, during or after an enrichment.

    Columns absent from the asset are skipped rather than added: a stale name in
    schema.yml should not invent a column in the catalogue.
    """
    r = api.get(f"/v2/assets/{asset_id}?project_id={project_id}")
    if not api.ok(r):
        progress.detail(SRC, f"cannot read {asset_id}'s columns — {api.why(r)}", "WARN")
        return None
    present = (r.json().get("entity", {}) or {}).get("column_info", {}) or {}

    ops = []
    for col, text in descriptions.items():
        if col in present:
            ops.append({"op": "add", "path": f"/{col}/column_description",
                        "value": text[:4000]})
    if not ops:
        return 0
    rr = api.request("PATCH",
                     f"/v2/assets/{asset_id}/attributes/column_info"
                     f"?project_id={project_id}",
                     write=True, headers=JSON_PATCH, json=ops)
    if api.dry_run:
        return len(ops)
    if not api.ok(rr):
        progress.detail(SRC, f"column description PATCH failed for {asset_id} — "
                             f"{api.why(rr)}", "WARN")
        return None
    return len(ops)


def tag_connection(api, connection_id: str, tags: list[str], *,
                   project_id: str = "", catalog_id: str = "") -> bool:
    """Tag a connection.

    Connections are patched at `/v2/connections/{id}`, not `/v2/assets/{id}`,
    and the tag list sits at the top level of the entity — `/tags`, not
    `/metadata/tags`.
    """
    scope = f"project_id={project_id}" if project_id else f"catalog_id={catalog_id}"
    r = api.request("PATCH", f"/v2/connections/{connection_id}?{scope}",
                    write=True, headers=JSON_PATCH,
                    json=[{"op": "add", "path": "/tags", "value": sorted(set(tags))}])
    if api.dry_run:
        return True
    if r is not None and r.status_code == 400 and "reference connection" in (r.text or ""):
        # A project connection is a reference to the platform one (CLAUDE.md):
        # CPD only lets such a reference patch the DSD fields, never /tags.
        # The platform connection carries the tags; this is not a failure.
        progress.detail(SRC, f"connection {connection_id} is a reference "
                             "(tags live on the platform connection)", "SKIP")
        return True
    if not api.ok(r):
        progress.detail(SRC, f"tagging connection {connection_id} failed — "
                             f"{api.why(r)}", "WARN")
        return False
    return True


def add_project_tags(api, project_id: str, tags: list[str]) -> int:
    """Tag the project.

    Project tags are their own sub-resource — `POST /v2/projects/{id}/tags/{tag}`
    — and are **not** returned by `GET /v2/projects/{id}`; read them back from
    `GET /v2/projects/{id}/tags` or you will conclude they did not stick.
    The POST carries no body but still requires `Content-Type: application/json`.

    Returns the number of tags that did not stick (0 in a dry run). A 409 is
    "already there", not a failure [unverified: whether a re-POST answers 2xx or
    409 — both are accepted so a rerun never warns for a tag it already has].
    Tags the read-back already lists are not re-POSTed at all, so a rerun does
    not depend on that answer.
    """
    failed = 0
    have: set = set()
    g = api.get(f"/v2/projects/{project_id}/tags")
    if api.ok(g) and isinstance(g.json(), list):     # read live: a plain list of names
        have = {t for t in g.json() if isinstance(t, str)}
    for tag in sorted(set(tags) - have):
        r = api.request("POST", f"/v2/projects/{project_id}/tags/{tag}",
                        write=True, headers=JSON_CT)
        if api.dry_run or api.ok(r) or (r is not None and r.status_code == 409):
            continue
        failed += 1
        progress.detail(SRC, f"project tag '{tag}' not added — {api.why(r)}", "WARN")
    return failed


def publish_to_catalog(api, project_id: str, catalog_id: str,
                       connection_id: str, asset_ids: list[str]) -> tuple[int, int]:
    """Publish the connection and then the data assets into a catalog.

    Order is not a preference. Publishing a data asset whose connection is not
    yet in the target catalog fails with
    `ATTSV3055E … publish connection asset '<id>' first to the catalog '<id>'`.

    `catalog_id` goes in the **body**; passing it as a query parameter alongside
    `project_id` is rejected with `COMSV3013E: Both project_id and catalog_id
    query parameters ...`.
    """
    body = {"catalog_id": catalog_id}
    r = api.request("POST", f"/v2/assets/{connection_id}/publish?project_id={project_id}",
                    write=True, headers=JSON_CT, json=body)
    if not api.dry_run and not api.ok(r):
        progress.detail(SRC, f"publishing the connection failed — {api.why(r)}",
                        "WARN")
        return 0, len(asset_ids)

    ok = bad = 0
    primed = False
    for aid in asset_ids:
        rr = api.request("POST", f"/v2/assets/{aid}/publish?project_id={project_id}",
                         write=True, headers=JSON_CT, json=body)
        # A catalog that has never held an asset has no storage root, and the
        # first publish into it fails on that alone. Provision it once, retry.
        if (not api.dry_run and not api.ok(rr) and not primed
                and "Target root location does not exist" in (rr.text if rr else "")):
            from provision_cpd_catalog import prime_catalog_storage
            primed = prime_catalog_storage(api, catalog_id)
            rr = api.request("POST", f"/v2/assets/{aid}/publish?project_id={project_id}",
                             write=True, headers=JSON_CT, json=body)
        if api.dry_run or api.ok(rr):
            ok += 1
        else:
            bad += 1
            if bad == 1:
                progress.detail(SRC, f"first publish failure — {api.why(rr)}", "WARN")
    return ok, bad


# ---------------------------------------------------------------------------
# The stage
# ---------------------------------------------------------------------------

def document_everything(api, project_id: str, *, assets: list[dict],
                        mdi_id: str = "", mdi_description: str = "",
                        mde_id: str = "", mde_description: str = "",
                        connections: list[tuple[str, str]] | None = None,
                        catalog_id: str = "",
                        use_case: str = "dbt") -> dict:
    """Annotate every object the provisioner created. Returns a small summary.

    `assets` is a list of {"asset_id", "name"} as returned by the project's
    data_asset search; `connections` a list of (connection_id, scope) where
    scope is "project" or "catalog". `use_case` ("dbt", "spark", "kafka") is the
    build path the assets, import and enrichment belong to; it becomes a tag.
    """
    docs = load_dbt_docs()
    progress.detail(SRC, f"dbt documentation: {len(docs)} models "
                         f"({sum(len(d['columns']) for d in docs.values())} "
                         f"documented columns)")

    described = col_total = undocumented = failed = 0
    ordered = sorted(assets, key=lambda x: x["name"])
    for index, a in enumerate(ordered, start=1):
        name, aid = a["name"], a["asset_id"]
        step = progress.step(SRC, name, index=index, total=len(ordered),
                             history_step="document/asset").start()
        doc = docs.get(name)
        if doc:
            desc, layer = doc["description"], doc["layer"]
        else:
            desc = FALLBACK_DESCRIPTIONS.get(name, "")
            layer = next((l for l in LAYER_TAGS if name.startswith(l)), "")
            if not desc:
                undocumented += 1

        ok_asset = annotate_asset(api, project_id, aid, description=desc,
                                  tags=tags_for(name, layer, use_case))
        if ok_asset:
            described += 1
        n = annotate_columns(api, project_id, aid, doc["columns"]) if doc else 0
        cols_failed = n is None
        n = n or 0
        col_total += n
        if not ok_asset or cols_failed:
            # The PATCH answered, and not with success: the step says so instead
            # of closing OK over a write that did not land. Reason: WARN above.
            failed += 1
            step.warn("PATCH failed — "
                      + ", ".join(w for w, bad in (("description/tags", not ok_asset),
                                                   ("columns", cols_failed)) if bad))
        elif desc:
            step.ok(f"description + {n} column(s)")
        else:
            # Never invented here — the fix is a dbt edit. See the module header.
            step.warn(f"no dbt documentation — left blank ({n} column(s))")

    _demo = _os.environ.get("DEMO_NAME", "medallion-lakehouse")
    for oid, text, tags, label in (
            (mdi_id, mdi_description, [_demo, "medallion", use_case, "metadata-import"],
             "metadata import"),
            (mde_id, mde_description,
             [_demo, "medallion", use_case, "metadata-enrichment"],
             "metadata enrichment")):
        if not oid:
            continue
        if annotate_asset(api, project_id, oid, description=text, tags=tags):
            progress.detail(SRC, f"{label} annotated", "OK")
        else:
            failed += 1
            progress.detail(SRC, f"{label} NOT annotated", "WARN")

    # Jobs are CAMS assets too, and the Jobs list shows the asset description.
    r = api.get(f"/v2/jobs?project_id={project_id}")
    jobs = job_total = 0
    if not api.ok(r):
        failed += 1
        progress.detail(SRC, f"cannot list the project's jobs — {api.why(r)}", "WARN")
    else:
        for j in (r.json().get("results") or r.json().get("resources") or []):
            jid = j["metadata"]["asset_id"]
            ref = (j.get("entity", {}).get("job", {}) or {}).get("asset_ref_type", "")
            if ref == "metadata_import":
                text = ("Runs the metadata import that reads a build path's "
                        "medallion tables (dbt, Spark or Kafka) from watsonx.data "
                        "into this project. Re-run it after a build that adds or "
                        "changes columns.")
            elif ref == "metadata_enrichment_area":
                text = ("Runs the metadata enrichment: profiles the imported "
                        "tables, assigns data classes, and matches columns "
                        "against the governance business glossary.")
            else:
                text = ""
            job_total += 1
            if annotate_asset(api, project_id, jid, description=text,
                              tags=[_demo, "medallion", ref or "job"]):
                jobs += 1
            else:
                failed += 1
        progress.detail(SRC, f"jobs annotated: {jobs}/{job_total}",
                        "OK" if jobs == job_total else "WARN")

    tagged = 0
    for cid, scope in (connections or []):
        kwargs = {"project_id": project_id} if scope == "project" else {"catalog_id": catalog_id}
        if tag_connection(api, cid, [_demo, "lakehouse", "watsonx-data", "presto"], **kwargs):
            tagged += 1
        else:
            failed += 1
    progress.detail(SRC, f"connections tagged: {tagged}/{len(connections or [])}",
                    "OK" if tagged == len(connections or []) else "WARN")

    tag_failures = add_project_tags(api, project_id,
                                    [_demo, "lakehouse", "governance", "medallion"])
    progress.detail(SRC, "project tagged" if not tag_failures
                    else f"project tagged, {tag_failures} tag(s) failed",
                    "OK" if not tag_failures else "WARN")

    # `failed` and `tag_failures` are write failures; the caller turns them
    # into a problem line, so the run's summary cannot say "none" over them.
    return {"assets_described": described, "columns_described": col_total,
            "undocumented": undocumented, "jobs": jobs,
            "failed": failed, "tag_failures": tag_failures}
