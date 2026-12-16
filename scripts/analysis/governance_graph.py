#!/usr/bin/env python3
# -----------------------------------------------------------------------------
#  governance_graph.py — render the IKC artifact dependency graph from the CSVs
#
#  Location  : scripts/analysis/governance_graph.py
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : Manufacturing Lakehouse — dbt + IKC demo
# -----------------------------------------------------------------------------
"""Generate the dependency-flow section of docs/governance/ikc.md.

WHY THIS IS GENERATED
  The governance CSVs in governance/ikc/ are the source of truth for what is
  imported into IBM Knowledge Catalog. A hand-drawn diagram of "which term sits
  in which category, and which data class binds to which term" drifts the first
  time somebody adds a term. This script reads the CSVs and rewrites the
  section between the BEGIN/END markers in the docs page, so the picture is
  always the artifacts that actually exist.

  Re-run it after editing anything in governance/ikc/:

      .venv/bin/python scripts/analysis/governance_graph.py

WHAT IT EMITS
  • a Mermaid graph: category tree, terms grouped by category, data classes
    bound to their related term, and the classification hierarchy
  • the data-class -> term binding table
  • coverage counts, including how many terms carry no data class
"""
import collections
import csv
import os
import re

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
GOV = os.path.join(REPO, "governance", "ikc")
PAGE = os.path.join(REPO, "docs", "governance", "ikc.md")
BEGIN = "<!-- BEGIN GENERATED: governance-graph -->"
END = "<!-- END GENERATED: governance-graph -->"

# Mermaid node ids must be identifier-safe; keep a stable map from artifact name.
def nid(prefix, name):
    return prefix + "_" + re.sub(r"[^A-Za-z0-9]", "", name)


def load(fname):
    with open(os.path.join(GOV, fname), encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def leaf(path):
    """'A >> B >> C' -> 'C'. Category paths use the '>>' separator."""
    return path.split(">>")[-1].strip() if path else ""


def build():
    cats = load("01_categories.csv")
    terms = load("02_business_terms.csv")
    classifications = load("03_classifications.csv")
    dcs = load("04_data_classes.csv")
    rules = load("06_rules.csv")

    root = next(c["Name"] for c in cats if not c["Category"])
    children = [c["Name"] for c in cats if c["Category"] == root]

    terms_by_cat = collections.defaultdict(list)
    for t in terms:
        terms_by_cat[leaf(t["Category"])].append(t["Name"])

    # data class -> the single term it is bound to (Related Terms is a full path)
    dc_term = {d["Name"]: leaf(d["Related Terms"]) for d in dcs if d["Related Terms"]}
    dc_class = {d["Name"]: d["Classifications"] for d in dcs}
    rules_by_cat = collections.defaultdict(list)
    for r in rules:
        rules_by_cat[leaf(r["Category"])].append(r["Name"])

    bound_terms = set(dc_term.values())
    unbound = [t["Name"] for t in terms if t["Name"] not in bound_terms]

    L = []
    L.append(BEGIN)
    L.append("")
    L.append("## Artifact dependency flow")
    L.append("")
    L.append(
        f"Generated from `governance/ikc/*.csv` — {len(cats)} categories, "
        f"{len(terms)} business terms, {len(dcs)} data classes, "
        f"{len(classifications)} classifications and {len(rules)} rules. "
        "Re-run `scripts/analysis/governance_graph.py` after changing any of them."
    )
    L.append("")
    L.append("### How the artifact types reference each other")
    L.append("")
    L.append("```mermaid")
    L.append("graph LR")
    L.append('    CAT["Category<br/><i>01_categories</i>"]')
    L.append('    TERM["Business term<br/><i>02_business_terms</i>"]')
    L.append('    CLS["Classification<br/><i>03_classifications</i>"]')
    L.append('    DC["Data class<br/><i>04_data_classes</i>"]')
    L.append('    RULE["Rule<br/><i>06_rules</i>"]')
    L.append('    COL["Catalogued column<br/><i>in watsonx.data</i>"]')
    L.append("    CAT -->|contains| TERM")
    L.append("    CAT -->|contains| DC")
    L.append("    CAT -->|contains| RULE")
    L.append("    CAT -->|contains| CLS")
    L.append("    DC -->|Related Terms| TERM")
    L.append("    DC -->|Classifications| CLS")
    L.append("    CLS -->|Parent Classification| CLS")
    L.append("    DC -.->|regex match during enrichment| COL")
    L.append("    TERM -.->|assigned to| COL")
    L.append("```")
    L.append("")
    L.append(
        "The dotted edges are what governance is *for*: a data class matches a column "
        "by regex during metadata enrichment, and the term bound to that data class "
        "is what gets assigned to the column. A term with no data class is never "
        "assigned automatically."
    )
    L.append("")
    L.append("### Category tree")
    L.append("")
    L.append(
        f"`{root}` is the single root category. The other {len(children)} are its "
        "direct children — the hierarchy is exactly two levels deep, with no "
        "nesting below that. Every term, data class and rule addresses its "
        f"category by the full path, e.g. `{root} >> SAP Production Orders`."
    )
    L.append("")
    L.append("```mermaid")
    L.append("graph LR")
    L.append(f'    r["{root}<br/><i>root category</i>"]')
    for cat in children:
        ts = terms_by_cat.get(cat, [])
        bound = sum(1 for t in ts if t in bound_terms)
        n_rules = len(rules_by_cat.get(cat, []))
        if cat == "Data Governance":
            detail = f"{len(classifications)} classifications"
        else:
            def plural(n, word):
                return f"{n} {word}" if n == 1 else f"{n} {word}es" if word.endswith("s") else f"{n} {word}s"
            detail = f"{plural(len(ts), 'term')} · {plural(bound, 'data class')}"
            if n_rules:
                detail += f" · {plural(n_rules, 'rule')}"
        L.append(f'    r --> {nid("c", cat)}_t["{cat}<br/><small>{detail}</small>"]')
    L.append("```")
    L.append("")
    L.append("### The artifacts that actually exist")
    L.append("")
    L.append(
        "One box per sub-category of `" + root + "` — the root is not redrawn here; "
        "see the tree above. A data class "
        "sits beside the term it binds to, so every arrow is a real `Related Terms` "
        "entry from `04_data_classes.csv`."
    )
    L.append("")
    L.append("```mermaid")
    L.append("graph TB")
    drawn = []
    # Place each data class inside the subgraph of the term it binds to, so the
    # edges stay short. Drawing them across the graph produced a hairball.
    dc_for_term = {}
    for d in dcs:
        t = leaf(d["Related Terms"])
        if t:
            dc_for_term.setdefault(t, []).append(d["Name"])
    for cat in children:
        ts = terms_by_cat.get(cat, [])
        if not ts:
            continue
        cid = nid("c", cat)
        L.append(f'    subgraph {cid}["{cat}"]')
        L.append("        direction LR")
        loose = []
        for t in ts:
            t_id = nid("t", t)
            if t in dc_for_term:
                for dname in dc_for_term[t]:
                    L.append(
                        f'        {nid("d", dname)}[/"{dname}"/] --> {t_id}["{t}"]'
                    )
            else:
                L.append(f'        {t_id}["{t} ○"]')
                loose.append(t_id)
        # Terms with no data class have no edges, so they stack one per row and
        # make the box needlessly tall. Chain them with invisible links to lay
        # them out along the subgraph's LR direction instead.
        for a, b in zip(loose, loose[1:]):
            L.append(f"        {a} ~~~ {b}")
        L.append("    end")
        drawn.append(cid)
    # Nothing links the category boxes to each other, so Mermaid packs them into
    # one very wide row. Invisible links (~~~) force a vertical stack that fits
    # the page width.
    for a, b in zip(drawn, drawn[1:]):
        L.append(f"    {a} ~~~ {b}")
    L.append("    classDef dc fill:#edf5ff,stroke:#0f62fe,stroke-width:1.5px;")
    L.append(
        "    class "
        + ",".join(nid("d", d["Name"]) for d in dcs if d["Related Terms"])
        + " dc;"
    )
    L.append("```")
    L.append("")
    L.append(
        f"Terms marked ○ carry **no data class** — {len(unbound)} of {len(terms)}. "
        "They are documented in the glossary but will not be attached to a column "
        "automatically during metadata enrichment."
    )
    L.append("")
    L.append("### Classification hierarchy")
    L.append("")
    L.append("```mermaid")
    L.append("graph LR")
    for c in classifications:
        L.append(f'    {nid("k", c["Name"])}(["{c["Name"]}"])')
    for c in classifications:
        if c["Parent Classification"]:
            L.append(
                f'    {nid("k", c["Parent Classification"])} --> {nid("k", c["Name"])}'
            )
    L.append("```")
    L.append("")
    used = collections.Counter(d["Classifications"] for d in dcs if d["Classifications"])
    only = ", ".join(f"**{k}** ({v} of {len(dcs)})" for k, v in used.most_common())
    L.append(
        f"Every data class is classified {only} — the edges are omitted from the "
        "graph above because they would all point at the same node. "
        "`Confidential Data` and `Personal Data` are defined and available but "
        "not yet applied to anything."
    )
    L.append("")
    L.append("### Data class → term bindings")
    L.append("")
    L.append("| Data class | Bound term | Category | Classification |")
    L.append("|---|---|---|---|")
    for d in dcs:
        L.append(
            f'| `{d["Name"]}` | {leaf(d["Related Terms"]) or "—"} '
            f'| {leaf(d["Category"])} | {d["Classifications"] or "—"} |'
        )
    L.append("")
    L.append("### Terms per category")
    L.append("")
    L.append("| Category | Terms | With a data class | Rules |")
    L.append("|---|---:|---:|---:|")
    for cat in children:
        ts = terms_by_cat.get(cat, [])
        bound = sum(1 for t in ts if t in bound_terms)
        L.append(
            f'| {cat} | {len(ts)} | {bound} | {len(rules_by_cat.get(cat, []))} |'
        )
    L.append("")
    L.append("### Term-to-term relationships are not defined yet")
    L.append("")
    L.append(
        "`02_business_terms.csv` currently uses the **base pass** columns "
        "(`Name, Artifact Type, Category, Description, Tags, Abbreviations`), so no "
        "term references another term. IKC supports it through a second import pass, "
        "which can only run **after** the data classes are published:"
    )
    L.append("")
    L.append("```")
    L.append("Name, Artifact Type, Category, Description, Tags,")
    L.append("Classifications, Data Classes, Abbreviations, Related Terms")
    L.append("```")
    L.append("")
    L.append(
        "`Related Terms` takes the full `>>` path, and **multiple relationships mean "
        "multiple rows** — not a comma-separated list. The obvious candidates in this "
        "model are the join keys and the derived measures, for example "
        "`Scrap Rate Unplanned` → `Ungeplanterausschuss` and `Auftragsmenge`, since "
        "the Gold measure is computed from those two SAP fields."
    )
    L.append("")
    L.append(END)
    return "\n".join(L)


def main():
    section = build()
    page = open(PAGE, encoding="utf-8").read()
    if BEGIN in page and END in page:
        page = re.sub(
            re.escape(BEGIN) + r".*?" + re.escape(END), lambda _: section, page, flags=re.S
        )
    else:
        anchor = "\n## Next Steps"
        if anchor not in page:
            raise SystemExit(f"cannot find insertion anchor '## Next Steps' in {PAGE}")
        page = page.replace(anchor, "\n" + section + "\n" + anchor, 1)
    open(PAGE, "w", encoding="utf-8").write(page)
    print(f"wrote dependency-flow section into {os.path.relpath(PAGE, REPO)}")


if __name__ == "__main__":
    main()
