#!/usr/bin/env python3
"""seed_om_glossary.py - mirror the IKC business glossary into OpenMetadata.

Source of truth stays governance/ikc/*.csv (IKC). This only copies it so the
OpenMetadata catalogue shows the same vocabulary:

  * one glossary "Manufacturing Lakehouse"
  * one term per row of 02_business_terms.csv; the IKC category path is kept in
    the description (OpenMetadata glossaries have no category tree)
  * Related Terms / Synonyms of 02b_term_relationships.csv as relatedTerms /
    synonyms
  * with --columns: the term assignments IKC made on the CPD project's columns
    (data class -> term) are applied to the same-named OpenMetadata columns

Idempotent (PUT = create or update). OM_BASE defaults to http://localhost:8595.
"""
from __future__ import annotations

import argparse
import base64
import csv
import os
import sys
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[2]
OM_BASE = os.getenv("OM_BASE", "http://localhost:8595")
GLOSSARY = os.getenv("OM_GLOSSARY", "ManufacturingLakehouse")
SERVICE = os.getenv("OM_SERVICE", "lakehouse-watsonxdata-presto")


def _session() -> requests.Session:
    r = requests.post(f"{OM_BASE}/api/v1/users/login", timeout=30,
                      json={"email": "admin@open-metadata.org",
                            "password": base64.b64encode(b"admin").decode()})
    r.raise_for_status()
    s = requests.Session()
    s.headers.update({"Authorization": f"Bearer {r.json()['accessToken']}",
                      "Content-Type": "application/json"})
    return s


def _rows(name: str) -> list[dict]:
    with open(ROOT / "governance" / "ikc" / name, newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def _term_name(path: str) -> str:
    return path.split(">>")[-1].strip()


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--columns", action="store_true",
                    help="also apply the IKC column term assignments (needs the CPD project)")
    args = ap.parse_args()
    s = _session()

    def put(path: str, body: dict) -> dict:
        r = s.put(f"{OM_BASE}/api/v1/{path}", json=body, timeout=60)
        if r.status_code not in (200, 201):
            raise SystemExit(f"PUT /{path} failed ({r.status_code}): {r.text[:300]}")
        return r.json()

    put("glossaries", {"name": GLOSSARY, "displayName": "Manufacturing Lakehouse",
                       "description": "Business glossary mirrored from IBM Knowledge Catalog "
                                      "(governance/ikc/02_business_terms.csv). IKC is the source of truth."})
    terms = [r for r in _rows("02_business_terms.csv") if (r.get("Name") or "").strip()]
    for r in terms:
        name = r["Name"].strip()
        cat = (r.get("Category") or "").strip()
        desc = (r.get("Description") or "").strip()
        put("glossaryTerms", {"glossary": GLOSSARY, "name": name, "displayName": name,
                              "description": f"{desc}\n\n_IKC category: {cat}_" if cat else desc})
    print(f"[glossary] {len(terms)} terms in '{GLOSSARY}'")

    # 02b: one value per row; a row with an empty Name continues the previous term
    related: dict[str, list[str]] = {}
    synonyms: dict[str, list[str]] = {}
    cur = None
    for r in _rows("02b_term_relationships.csv"):
        if (r.get("Name") or "").strip():
            cur = r["Name"].strip()
        if not cur:
            continue
        if (r.get("Related Terms") or "").strip():
            related.setdefault(cur, []).append(_term_name(r["Related Terms"]))
        if (r.get("Synonyms") or "").strip():
            synonyms.setdefault(cur, []).append(_term_name(r["Synonyms"]))
    known = {r["Name"].strip() for r in terms}
    desc_of = {r["Name"].strip(): (r.get("Description") or "").strip() for r in terms}
    rel = syn = 0
    for name in sorted(set(related) | set(synonyms)):
        if name not in known:
            continue
        body = {"glossary": GLOSSARY, "name": name, "description": desc_of[name]}
        rl = sorted({t for t in related.get(name, []) if t in known and t != name})
        sy = sorted(set(synonyms.get(name, [])))
        if rl:
            body["relatedTerms"] = [f"{GLOSSARY}.{t}" for t in rl]
            rel += len(rl)
        if sy:
            body["synonyms"] = sy
            syn += len(sy)
        put("glossaryTerms", body)
    print(f"[glossary] {rel} related-term links, {syn} synonyms")

    if args.columns:
        return _apply_columns(s)
    return 0


def _apply_columns(s: requests.Session) -> int:
    """Copy the CPD column term assignments (made by the IKC enrichment) to OM."""
    sys.path.insert(0, str(ROOT / "scripts"))
    sys.path.insert(0, str(ROOT / "scripts" / "governance"))
    from dotenv import load_dotenv  # noqa: PLC0415
    load_dotenv(ROOT / ".env")
    import provision_cpd_catalog as pc  # noqa: PLC0415
    from lib import tls  # noqa: PLC0415
    pc._build_names()
    host = os.environ["WXD_CPD_HOST"]
    tok = pc.resolve_token(auth_url=f"https://{host}/icp4d-api/v1/authorize", cpd_host=host,
                           username="cpadmin", verify=tls.verify(), env_path=None, method="password")
    api = pc.CPD(host, tok, tls.verify())
    pid = pc.find_project(api, pc.PROJECT_NAME)
    res = api.request("POST", f"/v2/asset_types/data_asset/search?project_id={pid}&limit=200",
                      write=False, json={"query": "*:*"}).json().get("results") or []
    term_names = {r["Name"].strip() for r in _rows("02_business_terms.csv") if (r.get("Name") or "").strip()}
    done = miss = 0
    for a in res:
        aid = a["metadata"]["asset_id"]
        d = api.get(f"/v2/assets/{aid}?project_id={pid}").json()
        schema = pc.asset_schema(a) or ""
        table = d["metadata"].get("name")
        fqn = f"{SERVICE}.iceberg_data.{schema}.{table}"
        t = s.get(f"{OM_BASE}/api/v1/tables/name/{fqn}?fields=columns,tags", timeout=30)
        if t.status_code != 200:
            miss += 1
            continue
        cols = {c["name"]: c for c in t.json().get("columns", [])}
        patch = []
        for i, c in enumerate(t.json().get("columns", [])):
            info = ((d.get("entity") or {}).get("column_info") or {}).get(c["name"]) or {}
            names = [(x.get("term_display_name") or "").strip() if isinstance(x, dict) else str(x)
                     for x in (info.get("column_terms") or [])]
            names = [n for n in names if n in term_names]
            have = {g["tagFQN"] for g in c.get("tags", [])}
            tag = f"{GLOSSARY}.{names[0]}" if names else None
            if tag and tag not in have:
                # ADD next to whatever the classifier already put there (PII.* tags); the term is
                # applied as confirmed: IKC made the assignment, nobody has to approve it again
                patch.append({"op": "add", "path": f"/columns/{i}/tags/-",
                              "value": {"tagFQN": tag, "source": "Glossary",
                                        "labelType": "Manual", "state": "Confirmed"}})
        if patch:
            r = s.patch(f"{OM_BASE}/api/v1/tables/{t.json()['id']}", json=patch, timeout=60,
                        headers={"Content-Type": "application/json-patch+json"})
            if r.status_code == 200:
                done += len(patch)
            else:
                print(f"[glossary] {fqn}: patch {r.status_code} {r.text[:120]}", file=sys.stderr)
    print(f"[glossary] {done} column term assignments applied ({miss} CPD assets without an OM table)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
