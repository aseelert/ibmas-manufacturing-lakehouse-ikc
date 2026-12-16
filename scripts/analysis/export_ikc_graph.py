#!/usr/bin/env python3
# -----------------------------------------------------------------------------
#  export_ikc_graph.py — export the live IKC governance graph as JSON
#
#  Location  : scripts/analysis/export_ikc_graph.py
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : Manufacturing Lakehouse — dbt + IKC demo
# -----------------------------------------------------------------------------
"""Read the published governance model out of IKC and write it as a graph.

WHY READ THE CLUSTER, NOT THE CSVs
  The CSVs say what was requested. The cluster says what exists — including the
  reciprocal relationships IBM generates itself (has_type_of, has_part_of), which
  appear nowhere in the import files. A picture drawn from the CSVs would show
  half the edges and none of IBM's own inferences.

SCOPE
  By category ID reachable from the root, never by category NAME. This instance
  is shared and carries two categories called 'Data Governance', one under each
  demo root — a name filter pulls the other demo's artifacts into the graph.

OUTPUT
  scripts/analysis/ikc_graph.json  {nodes: [...], edges: [...]}
    node  {id, name, type, cat, desc}
    edge  {s, t, kind}   kind ∈ in_category | classifies | related |
                                is_type_of | has_type_of | is_part_of |
                                has_part_of | synonym
"""
import argparse
import collections
import csv
import importlib.util
import json
import os
import sys

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
OUT = os.path.join(REPO, "scripts", "analysis", "ikc_graph.json")
PROV = os.path.join(REPO, "scripts", "governance", "provision_ikc.py")

ARTIFACT_TYPES = ["glossary_term", "classification", "rule", "data_class"]


def load_provisioner():
    spec = importlib.util.spec_from_file_location("pikc", PROV)
    mod = importlib.util.module_from_spec(spec)
    sys.modules['pikc'] = mod   # py3.14: dataclasses look the module up
    spec.loader.exec_module(mod)
    return mod


def m_root_from_csv() -> str:
    """The glossary root: first top-level category in governance/ikc/01_categories.csv."""
    import csv
    path = os.path.join(REPO, "governance", "ikc", "01_categories.csv")
    try:
        with open(path, newline="", encoding="utf-8-sig") as fh:
            for row in csv.DictReader(fh):
                if (row.get("Artifact Type") or "").strip() == "category" and not (row.get("Category") or "").strip():
                    return (row.get("Name") or "").strip()
    except OSError:
        pass
    return ""


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--root",
                    default=(os.environ.get("DEMO_GOVERNANCE_ROOT", "").strip()
                             or m_root_from_csv() or "Manufacturing Lakehouse"),
                    help="Root category whose subtree is exported (default: DEMO_GOVERNANCE_ROOT, "
                         "else the first top-level category of governance/ikc/01_categories.csv). "
                         "DEMO_NAME is a CPD object prefix, not the glossary root.")
    ap.add_argument("--out", default=OUT)
    args = ap.parse_args()

    m = load_provisioner()
    verify = m._ssl_verify()
    host = m._env("WXD_CPD_HOST")
    token = m.resolve_token(
        auth_url=m._env("WXD_CPD_AUTH_URL"), cpd_host=host,
        username=m._env("WXD_CPD_USERNAME", "cpadmin"), verify=verify,
        env_path=m.ENV_FILE, method="auto", save_api_key=False, allow_prompt=False)
    api = m.IKCClient(host, token, verify)

    root, scope = api.category_scope(args.root)
    if not root:
        sys.exit(f"could not resolve a single category root named {args.root!r}")
    print(f"scope: {len(scope)} categories under {args.root!r}")

    nodes, edges = {}, []
    for cid, name in scope.items():
        nodes[cid] = {"id": cid, "name": name, "type": "category",
                      "cat": name, "desc": ""}

    for atype in ARTIFACT_TYPES:
        for a in api.search_published(atype, limit=1000):
            pid = ((a.get("categories") or {}) or {}).get("primary_category_id")
            if pid not in scope:
                continue
            md = a.get("metadata") or {}
            nodes[a["artifact_id"]] = {
                "id": a["artifact_id"], "name": md.get("name"), "type": atype,
                "cat": scope.get(pid, ""), "desc": (md.get("description") or "")[:500]}
            edges.append({"s": pid, "t": a["artifact_id"], "kind": "in_category"})
    print(f"nodes: {len(nodes)}")

    # Term-to-term. The target is FLAT on the relationship entity —
    # entity.target_id / target_name — not a nested artifact object.
    terms = [n for n in nodes.values() if n["type"] == "glossary_term"]
    for i, n in enumerate(terms):
        r = api._request("GET", f"/v3/glossary_terms/{n['id']}/relationships",
                         params={"type": "all", "limit": 100})
        if r is None or r.status_code >= 400:
            continue
        for key, val in r.json().items():
            if key == "parent_category":
                continue
            res = val.get("resources") if isinstance(val, dict) else (
                val if isinstance(val, list) else [])
            for x in (res or []):
                e = x.get("entity") or {}
                tid, kind = e.get("target_id"), e.get("relationship_type")
                if tid and kind and tid != n["id"]:
                    edges.append({"s": n["id"], "t": tid, "kind": kind})
        if i and i % 25 == 0:
            print(f"   relationships {i}/{len(terms)}")

    # Data class -> term. Held in the data class's Related Terms, which the
    # relationships endpoint above does not surface from the term side.
    by_name = {(n["name"], n["type"]): n["id"] for n in nodes.values()}
    dc_csv = os.path.join(REPO, "governance", "ikc", "04_data_classes.csv")
    if os.path.exists(dc_csv):
        with open(dc_csv, encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                if not (row.get("Name") or "").strip():
                    continue
                dc = by_name.get((row["Name"].strip(), "data_class"))
                leaf = (row.get("Related Terms") or "").rsplit(">>", 1)[-1].strip()
                tid = by_name.get((leaf, "glossary_term"))
                if dc and tid:
                    edges.append({"s": dc, "t": tid, "kind": "classifies"})

    seen, deduped = set(), []
    for e in edges:
        # keep only edges whose endpoints are both in scope
        if e["s"] not in nodes or e["t"] not in nodes:
            continue
        k = (e["s"], e["t"], e["kind"])
        if k in seen:
            continue
        seen.add(k)
        deduped.append(e)

    payload = {"nodes": sorted(nodes.values(), key=lambda n: (n["type"], n["name"] or "")),
               "edges": deduped}
    with open(args.out, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False, indent=1)

    print(f"edges: {len(deduped)} "
          f"{dict(collections.Counter(e['kind'] for e in deduped))}")
    print(f"types: {dict(collections.Counter(n['type'] for n in payload['nodes']))}")
    print(f"wrote {os.path.relpath(args.out, REPO)}")


if __name__ == "__main__":
    main()
