#!/usr/bin/env python3
"""Read-only: prove governance/ikc/*.csv and IBM Knowledge Catalog agree.

For every row of the categories, classifications, business terms, data classes
and rules CSVs it checks that the artifact exists and is PUBLISHED, and that its
category path, description, tags, abbreviations, classifications, related terms,
enabled flag and (for data classes) the value and column-name regular
expressions match. The term-relationship CSV (02b) is compared against the
terms' related-term links.

Nothing is written: every call is a GET, or the POST /v3/search read that the
governance script itself uses to confirm a publish. Authentication and the REST
client are imported from provision_ikc.py, so a credential fix lands in one place.

Usage:  bin/demo governance check [--env-file PATH] [-v]
Exit:   0 everything matches · 1 any difference (or an unreachable cluster)

Relationship keys on the version detail (``classifications``, ``terms``,
``related_terms``, ``has_types_classifications``) follow the dbt reference
project; the ``related_terms`` key for glossary terms is [unverified] against
this cluster.
"""
from __future__ import annotations

import argparse
import csv
import html
import os
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import provision_ikc as pik  # noqa: E402  (auth + client, not duplicated here)
from dotenv import load_dotenv  # noqa: E402

SEP = " >> "
IKC_DIR = pik.IKC_DIR


# -- helpers -------------------------------------------------------------------
def norm(s) -> str:
    return re.sub(r"\s+", " ", (s or "").replace("\r", "")).strip()


def leaf(path: str) -> str:
    return path.split(">>")[-1].strip()


def split_multi(s: str) -> list[str]:
    return [x.strip() for x in (s or "").split(",") if x.strip()]


def read_groups(name: str) -> list[dict]:
    """One dict per artifact: every column holds all values across continuation rows."""
    path = IKC_DIR / name
    if not path.is_file():
        return []
    with path.open(newline="", encoding="utf-8-sig") as fh:
        rows = list(csv.reader(fh))
    if not rows:
        return []
    header, groups = rows[0], []
    for row in rows[1:]:
        if not row or all(not c.strip() for c in row):
            continue
        row = row + [""] * (len(header) - len(row))
        if row[0].strip():
            groups.append({h: [v] for h, v in zip(header, row)})
        elif groups:
            for h, v in zip(header, row):
                groups[-1][h].append(v)
    out = []
    for g in groups:
        d = {h: [x for x in vals if x.strip()] for h, vals in g.items()}
        d["Name"] = g["Name"][0].strip()
        out.append(d)
    return out


def first(d: dict, col: str) -> str:
    return ((d.get(col) or [""])[0]).strip()


def many(d: dict, col: str) -> list[str]:
    out: list[str] = []
    for v in d.get(col) or []:
        out += split_multi(v)
    return out


def xml_values(xml: str, tag: str) -> list[str]:
    """Inner text of every <tag>, CDATA unwrapped."""
    vals = re.findall(rf"<{tag}(?:\s[^>]*)?>(.*?)</{tag}>", xml or "", flags=re.S)
    out = []
    for v in vals:
        m = re.fullmatch(r"\s*<!\[CDATA\[(.*?)\]\]>\s*", v, flags=re.S)
        out.append(m.group(1) if m else html.unescape(v.strip()))
    return out


# -- cluster side ----------------------------------------------------------------
class Cluster:
    def __init__(self, client: "pik.IKCClient") -> None:
        self.c = client
        self._lists: dict[str, dict[str, list[dict]]] = {}
        self._search: dict[str, list[dict]] = {}

    def get(self, path: str, **params) -> dict:
        resp = self.c._request("GET", path, params=params or None)
        if resp is None or resp.status_code >= 400:
            return {}
        return self.c._json(resp)

    def listing(self, base: str) -> dict[str, list[dict]]:
        """name -> [metadata, ...] (names can repeat across category roots)."""
        if base in self._lists:
            return self._lists[base]
        out: dict[str, list[dict]] = {}
        off = 0
        while True:
            d = self.get(f"/v3/{base}", limit=200, offset=off)
            items = d.get("resources", []) or []
            for it in items:
                out.setdefault(it["metadata"]["name"], []).append(it["metadata"])
            if len(items) < 200:
                break
            off += 200
        self._lists[base] = out
        return out

    def detail(self, base: str, meta: dict) -> dict:
        return self.get(f"/v3/{base}/{meta['artifact_id']}/versions/{meta['version_id']}",
                        include_relationship="all", all_parents="true")

    def published(self, artifact_type: str) -> list[dict]:
        if artifact_type not in self._search:
            self._search[artifact_type] = self.c.search_published(artifact_type, limit=1000)
        return self._search[artifact_type]

    def path(self, detail: dict, aid: str) -> str:
        """Full '>>' category path from the parent_category chain."""
        rels = (detail.get("entity", {}).get("parent_category", {}) or {}).get("resources", []) or []
        up = {r["entity"]["child_id"]: (r["entity"]["parent_id"], r["entity"]["parent_name"]) for r in rels}
        names, cur = [], aid
        while cur in up:
            pid, pname = up[cur]
            names.append(pname)
            cur = pid
        return SEP.join(reversed(names))

    @staticmethod
    def names_of(detail: dict, key: str) -> list[str]:
        rs = (detail.get("entity", {}).get(key, {}) or {}).get("resources", []) or []
        out = []
        for r in rs:
            e = r.get("entity", {}) or {}
            out.append(e.get("target_name") or e.get("parent_name")
                       or e.get("child_name") or e.get("source_name") or "")
        return [n for n in out if n]

    def category_paths(self) -> dict[str, dict]:
        """Full path -> {id, row} for every published category (search + parent walk)."""
        rows = self.published("category")
        by_id = {r.get("artifact_id"): r for r in rows if r.get("artifact_id")}

        def nm(r):
            return (r.get("metadata", {}) or {}).get("name") or ""

        def parent(r):
            return ((r.get("categories") or {}) or {}).get("primary_category_id")

        out = {}
        for cid, r in by_id.items():
            names, cur, guard = [nm(r)], parent(r), 0
            while cur and cur in by_id and guard < 20:
                names.append(nm(by_id[cur]))
                cur = parent(by_id[cur])
                guard += 1
            out[SEP.join(reversed(names))] = {"id": cid, "row": r}
        return out


class Report:
    def __init__(self) -> None:
        self.rows: list[tuple[str, str, str]] = []
        self.notes: list[tuple[str, str, str]] = []   # low severity, never fail the run

    def check(self, kind: str, name: str, field: str, want, got) -> None:
        if want != got:
            self.rows.append((f"{kind}: {name}", field, f"file={want!r}  cluster={got!r}"))

    def note(self, kind: str, name: str, msg: str) -> None:
        self.notes.append((f"{kind}: {name}", "-", msg))

    def problem(self, kind: str, name: str, msg: str) -> None:
        self.rows.append((f"{kind}: {name}", "-", msg))


# -- per-type checks -----------------------------------------------------------------
def pick(cl: Cluster, base: str, metas: list[dict], want_path: str):
    """The cluster artifact with this name whose category path matches the file."""
    best = None
    for meta in metas:
        d = cl.detail(base, meta)
        if cl.path(d, meta["artifact_id"]) == want_path:
            return meta, d
        best = best or (meta, d)
    return best if best else (None, {})


def terms_extra(rep, cl, g, n, meta, d):
    rep.check("term", n, "tags", sorted(many(g, "Tags")), sorted(meta.get("tags") or []))
    ab = many(g, "Abbreviations")
    if ab:
        ent = d.get("entity", {})
        got = ent.get("abbreviations") or ([ent["abbreviation"]] if ent.get("abbreviation") else [])
        rep.check("term", n, "abbreviations", sorted(ab), sorted(got))


def classes_extra(rep, cl, g, n, meta, d):
    rep.check("data class", n, "tags", sorted(many(g, "Tags")), sorted(meta.get("tags") or []))
    rep.check("data class", n, "classifications",
              sorted(leaf(x) for x in many(g, "Classifications")),
              sorted(cl.names_of(d, "classifications")))
    rep.check("data class", n, "related terms",
              sorted(leaf(x) for x in many(g, "Related Terms")),
              sorted(cl.names_of(d, "terms")))
    want_en = first(g, "Enabled").upper() in ("TRUE", "YES", "1", "")
    got_en = d.get("entity", {}).get("enabled")
    if got_en is not None:
        rep.check("data class", n, "enabled", want_en, bool(got_en))
    want_xml, got_xml = first(g, "Definition"), d.get("entity", {}).get("definition") or ""
    rep.check("data class", n, "value regex",
              xml_values(want_xml, "RegularExpression"), xml_values(got_xml, "RegularExpression"))
    rep.check("data class", n, "column-name regex",
              xml_values(want_xml, "ColumnNameRegularExpression"),
              xml_values(got_xml, "ColumnNameRegularExpression"))


def classifications_extra(rep, cl, g, n, meta, d):
    pc = first(g, "Parent Classification")
    if not pc:
        return
    parent = leaf(pc)
    pmetas = cl.listing("classifications").get(parent) or []
    pd = cl.detail("classifications", pmetas[0]) if pmetas else {}
    kids = [r["entity"].get("target_name")
            for r in (pd.get("entity", {}).get("has_types_classifications", {}) or {}).get("resources", [])]
    if n not in kids:
        rep.problem("classification", n, f"is not a child of '{parent}' on the cluster")


def check_simple(rep, cl, kind, base, groups, extra) -> int:
    listing = cl.listing(base)
    for g in groups:
        n = g["Name"]
        metas = listing.get(n)
        if not metas:
            rep.problem(kind, n, "missing on cluster")
            continue
        meta, d = pick(cl, base, metas, first(g, "Category"))
        if str(meta.get("state", "")).upper() != "PUBLISHED":
            rep.problem(kind, n, f"state is {meta.get('state')}")
        ent = d.get("entity", {})
        rep.check(kind, n, "category path", first(g, "Category"), cl.path(d, meta["artifact_id"]))
        rep.check(kind, n, "description", norm(first(g, "Description")),
                  norm(ent.get("long_description") or ent.get("description") or meta.get("description")))
        extra(rep, cl, g, n, meta, d)
    return len(groups)


def check_categories(rep, cl, groups) -> int:
    paths = cl.category_paths()
    for g in groups:
        parent = first(g, "Category")
        full = f"{parent}{SEP}{g['Name']}" if parent else g["Name"]
        hit = paths.get(full)
        if not hit:
            rep.problem("category", g["Name"], f"not published at '{full}'")
            continue
        d = cl.get(f"/v3/categories/{hit['id']}")
        ent = d.get("entity", {}) or {}
        rep.check("category", g["Name"], "description", norm(first(g, "Description")),
                  norm(ent.get("long_description") or ent.get("description")))
    return len(groups)


def check_rules(rep, cl, groups) -> int:
    """Rules have no list endpoint here: confirm via published search + category."""
    paths = cl.category_paths()
    by_id = {v["id"]: k for k, v in paths.items()}
    rows = cl.published("rule")
    have: dict[str, set[str]] = {}
    for r in rows:
        nm = (r.get("metadata", {}) or {}).get("name") or ""
        pid = ((r.get("categories") or {}) or {}).get("primary_category_id")
        have.setdefault(nm, set()).add(by_id.get(pid, ""))
    for g in groups:
        n, want = g["Name"], first(g, "Category")
        if n not in have:
            rep.problem("rule", n, "not published on cluster")
        elif want not in have[n]:
            rep.problem("rule", n, f"published under {sorted(have[n])}, file says '{want}'")
    return len(groups)


# CSV column -> (detail key holding the links, symmetric?). Verified live: the
# stored side of is_type_of / is_part_of lives under ``is_a_type_of_terms`` /
# ``is_of_terms``; IBM adds the inverse (has_type_of / has_part_of) itself, so
# those inverse keys are never compared.
REL_COLUMNS = {
    "Related Terms": ("related_terms", True),
    "Type of Terms": ("is_a_type_of_terms", False),
    "Part of Terms": ("is_of_terms", False),
    "Synonyms": ("synonym_terms", True),
}
_REL_NAME_KEYS = ("target_name", "source_name", "parent_name", "child_name")


def linked_names(detail: dict, key: str, own: str) -> set[str]:
    """Names on the other end of every link under ``key`` (own name excluded)."""
    rs = (detail.get("entity", {}).get(key, {}) or {}).get("resources", []) or []
    out: set[str] = set()
    for r in rs:
        e = r.get("entity", {}) or {}
        out.update(e.get(k) for k in _REL_NAME_KEYS if e.get(k))
    out.discard(own)
    return out


def check_term_relationships(rep, cl, groups) -> int:
    """02b_term_relationships.csv against the terms' relationship links.

    Own listed links must all exist on the cluster (superset check; a missing one
    is a real problem). Related Terms and Synonyms are stored symmetrically, so a
    term also carries every term that lists it: those extras are expected and
    silent. An extra no row explains is reported as a low-severity note.
    Type-of / part-of: only the stated direction is compared, the auto-created
    inverse is never looked at.
    """
    listing = cl.listing("glossary_terms")
    reverse: dict[str, dict[str, set[str]]] = {c: {} for c, (_, sym) in REL_COLUMNS.items() if sym}
    for g in groups:
        for col in reverse:
            for x in many(g, col):
                reverse[col].setdefault(leaf(x), set()).add(g["Name"])
    for g in groups:
        metas = listing.get(g["Name"])
        if not metas:
            continue                      # already reported by the terms check
        if not any(many(g, c) for c in REL_COLUMNS) and not any(
                g["Name"] in reverse[c] for c in reverse):
            continue
        meta, d = pick(cl, "glossary_terms", metas, first(g, "Category"))
        for col, (key, symmetric) in REL_COLUMNS.items():
            want = {leaf(x) for x in many(g, col)}
            got = linked_names(d, key, g["Name"])
            for miss in sorted(want - got):
                rep.problem("term", g["Name"], f"missing {col.lower().rstrip('s')} {miss}")
            if symmetric:
                explained = want | reverse[col].get(g["Name"], set())
                for extra in sorted(got - explained):
                    rep.note("term", g["Name"], f"unexplained extra {col.lower().rstrip('s')} {extra}")
    return len(groups)


# -- main ----------------------------------------------------------------------------
def main() -> int:
    ap = argparse.ArgumentParser(
        description="Read-only: compare governance/ikc/*.csv with what is published in IKC.")
    ap.add_argument("--env-file", default=str(pik.ENV_FILE), help="Path to .env")
    ap.add_argument("-v", "--verbose", action="store_true", help="Log every HTTP call")
    args = ap.parse_args()

    env_path = Path(args.env_file).expanduser()
    if not env_path.exists():
        raise SystemExit(f".env not found at {env_path}")
    load_dotenv(env_path)

    host = pik._env("WXD_CPD_HOST")
    auth_url = os.getenv("WXD_CPD_AUTH_URL", "").strip() or f"https://{host}{pik.AUTHORIZE_PATH}"
    username = pik._env("WXD_CPD_USERNAME", "cpadmin")
    verify = pik._ssl_verify()
    try:
        token = pik.resolve_token(auth_url=auth_url, cpd_host=host, username=username,
                                  verify=verify, env_path=env_path, allow_prompt=False)
    except SystemExit as e:
        print(f"authentication failed: {e}", file=sys.stderr)
        return 1
    cl, rep, counts = Cluster(pik.IKCClient(host, token, verify, verbose=args.verbose)), Report(), {}

    counts["categories"] = check_categories(rep, cl, read_groups("01_categories.csv"))
    counts["classifications"] = check_simple(rep, cl, "classification", "classifications",
                                             read_groups("03_classifications.csv"), classifications_extra)
    counts["business terms"] = check_simple(rep, cl, "term", "glossary_terms",
                                            read_groups("02_business_terms.csv"), terms_extra)
    counts["term relations"] = check_term_relationships(rep, cl, read_groups("02b_term_relationships.csv"))
    counts["data classes"] = check_simple(rep, cl, "data class", "data_classes",
                                          read_groups("04_data_classes.csv"), classes_extra)
    counts["rules"] = check_rules(rep, cl, read_groups("06_rules.csv"))

    print(f"=== IKC source files vs cluster ({host}) ===")
    for k, v in counts.items():
        print(f"  {k:16s} {v:3d} in the file")
    if rep.notes:
        print(f"\n{len(rep.notes)} note(s) (low severity, not a failure):")
        for who, _, msg in rep.notes:
            print(f"  ~ {who} {msg}")
    if not rep.rows:
        print("\nAll artifacts exist, are published and match the source files.")
        return 0
    print(f"\n{len(rep.rows)} difference(s):")
    for who, field, msg in rep.rows:
        print(f"  - {who} [{field}] {msg}")
    print("\nFix: bin/demo governance   (re-imports and publishes in order)")
    return 1


if __name__ == "__main__":
    sys.exit(main())
