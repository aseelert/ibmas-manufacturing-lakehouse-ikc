#!/usr/bin/env python3
"""Draws flow and lineage pictures as inline SVG from a small YAML file, in the style of the kit (.ln-* classes of extra.css).
The result is one line of HTML per picture, so Markdown keeps it as one block; include it with --8<-- "docs/snippets/<name>.html".
In the browser, hovering a node lights up everything upstream and downstream (kit file javascripts/lineage.js); a node or a
number badge with an href is a link to the table row or the SQL block it stands for.

    python3 <skill>/scripts/lineage.py [repo]            # write every snippet listed in docs/lineage.yml
    python3 <skill>/scripts/lineage.py [repo] --check    # exit 1 when a snippet is out of date or the file is inconsistent

docs/lineage.yml:
    pictures:
      - out: docs/snippets/lineage.html
        title: "Lineage of the demo: sources, bronze, silver and gold"      # screen reader text
        columns: [{id: src, title: SOURCES}, {id: bronze, title: "BRONZE · raw events"}, ...]
        nodes:                                   # kind: src | bronze | silver | gold | flink | off (the colours of the kit)
          - {id: pg, col: src, title: PostgreSQL, sub: customers, kind: src, href: "#pg"}   # row: optional, else in order
        edges:                                   # style: bad (red dashed) | dim (grey dashed); badge: a short number, e.g. a SQL file
          - {from: pg, to: raw, label: CDC}
          - {from: raw, to: clean, badge: "10", href: "#sql-10"}
        legend: "Flink SQL statement: the number of its file in <code>flink-sql/</code>"    # optional, explains the badge
        bad_legend: "rows that break a rule"                                                  # optional, explains style: bad
        steps_table: true      # also writes docs/snippets/<name>-steps.md: the table under "The flow at a glance" (needs `what` on every node)

Block-to-block links: a node's `href` is a path from the docs folder, "governance/ikc.md#categories", or "#anchor" for the same page. In the page it opens the
page that explains the box (the kit's lineage.js resolves the path against the site root, so the same snippet works on every page). `what` is the one-line
explanation, `more` the link text ("Governance"). With `steps_table: true` every node needs `what` and `href`; the table lists the nodes in reading order
(column by column, top to bottom) as: Box | What happens | Read more (boxes are not numbered, so they cannot be mixed up with numbered steps or badges). Include picture and table on the Overview, which is a page of the docs root:
    ## The flow at a glance
    --8<-- "docs/snippets/overview-flow.html"
    --8<-- "docs/snippets/overview-flow-steps.md"
"""
import pathlib
import re
import sys
from html import escape

try:
    import yaml
except ImportError:
    sys.exit("PyYAML is missing: pip install pyyaml")

W, H, STEP, GAP = 160, 44, 66, 215
KINDS = {"src", "bronze", "silver", "gold", "flink", "off"}
DEFS = ('<defs><marker id="ln-arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">'
        '<path d="M0,0 L10,5 L0,10 z" class="ln-arrowhead"/></marker></defs>')


def slug(t):
    t = re.sub(r"<[^>]+>|[`*_]", "", t).strip().lower()
    return re.sub(r"[\s]+", "-", re.sub(r"[^\w\s-]", "", t))


def anchors_of(path):
    """Heading slugs and explicit { #id } anchors of a Markdown file."""
    out = set()
    for m in re.finditer(r"^#{1,6}\s+(.+?)\s*$", path.read_text(encoding="utf-8"), re.M):
        h = m.group(1)
        mm = re.search(r"\{[^}]*#([\w-]+)", h)
        if mm:
            out.add(mm.group(1))
        out.add(slug(re.sub(r"\{[^}]*\}", "", h)))
    return out


def doc_url(href):
    """'governance/ikc.md#x' -> 'governance/ikc/#x' (the URL MkDocs builds); '#x' stays."""
    if href.startswith("#") or "://" in href:
        return href
    page, _, anchor = href.partition("#")
    page = re.sub(r"(^|/)index\.md$", r"\1", page)
    page = re.sub(r"\.md$", "/", page)
    return (page or "./") + ("#" + anchor if anchor else "")


def check_links(pic, docs):
    errs = []
    items = [(n["id"], n.get("href")) for n in pic.get("nodes", [])] + [(f"edge {e.get('from')}->{e.get('to')}", e.get("href")) for e in pic.get("edges", [])]
    for who, h in items:
        if not h or h.startswith("#") or "://" in h:
            continue
        page, _, anchor = h.partition("#")
        f = docs / page
        if not f.exists():
            errs.append(f"{who}: href {h} - {page} does not exist in docs/")
        elif anchor and anchor not in anchors_of(f):
            errs.append(f"{who}: href {h} - no heading or anchor '{anchor}' in {page}")
    if pic.get("steps_table"):
        for n in pic.get("nodes", []):
            if not n.get("what") or not n.get("href"):
                errs.append(f"node {n['id']}: steps_table needs 'what' and 'href' on every node")
    return errs


def steps_table(pic):
    cols = {c["id"]: i for i, c in enumerate(pic["columns"])}
    nodes = sorted(pic["nodes"], key=lambda n: (cols[n["col"]], n.get("row", 0)))
    rows = ["| Box | What happens | Read more |", "|---|---|---|"]
    for i, n in enumerate(nodes, 1):
        more = n.get("more") or n["title"]
        rows.append(f"| **{n['title']}** | {str(n['what']).replace('|', '/')} | [{more}]({n['href']}) |")
    return "\n".join(rows) + "\n"


def check_picture(pic):
    errs = []
    cols = [c["id"] for c in pic.get("columns", [])]
    ids = [n["id"] for n in pic.get("nodes", [])]
    for i in {x for x in ids if ids.count(x) > 1}:
        errs.append(f"node {i} is listed twice")
    for n in pic.get("nodes", []):
        if n.get("col") not in cols:
            errs.append(f"node {n['id']}: column {n.get('col')} is not in columns")
        if n.get("kind", "src") not in KINDS:
            errs.append(f"node {n['id']}: kind {n.get('kind')} is not one of {sorted(KINDS)}")
    for e in pic.get("edges", []):
        for k in ("from", "to"):
            if e.get(k) not in ids:
                errs.append(f"edge {e.get('from')} -> {e.get('to')}: {k} is not a node")
    return errs


def render(pic):
    cols = {c["id"]: i for i, c in enumerate(pic["columns"])}
    nodes = {}
    count = {}
    for n in pic["nodes"]:
        r = n.get("row", count.get(n["col"], 0))
        count[n["col"]] = r + 1 if "row" not in n else max(count.get(n["col"], 0), r + 1)
        h = n.get("h", H)
        x, y = cols[n["col"]] * GAP, 36 + r * STEP
        nodes[n["id"]] = dict(n, x=x, y=y, h=h, cx=x + W / 2, cy=y + h / 2)
    # ports: spread the edges that meet one side of a node
    right, left = {}, {}
    for i, e in enumerate(pic.get("edges", [])):
        a, b = nodes[e["from"]], nodes[e["to"]]
        if a["x"] == b["x"]:
            continue
        right.setdefault(e["from"], []).append(i)
        left.setdefault(e["to"], []).append(i)

    def port(table, node_id, i):
        lst = table[node_id]
        off = (lst.index(i) - (len(lst) - 1) / 2) * 7
        return off

    body, badges = [], []
    for i, e in enumerate(pic.get("edges", [])):
        a, b = nodes[e["from"]], nodes[e["to"]]
        cls = "ln-e" + (" ln-" + e["style"] if e.get("style") else "")
        attrs = f'data-from="{escape(e["from"])}" data-to="{escape(e["to"])}"'
        if a["x"] == b["x"]:                                        # same column: bottom of one to the top of the other
            down = b["y"] > a["y"]
            x1, y1 = a["cx"], a["y"] + a["h"] if down else a["y"]
            x2, y2 = b["cx"], b["y"] - 2 if down else b["y"] + b["h"] + 2
            d, pt = f"M{x1},{y1} L{x2},{y2}", lambda t: (x1 + (x2 - x1) * t, y1 + (y2 - y1) * t)
        else:
            fwd = b["x"] > a["x"]
            x1 = a["x"] + (W if fwd else 0)
            x2 = b["x"] - 2 if fwd else b["x"] + W + 2
            y1 = a["cy"] + port(right, e["from"], i)
            y2 = b["cy"] + port(left, e["to"], i)
            mx = (x1 + x2) / 2
            if abs(y1 - y2) < 1:
                d, pt = f"M{x1},{y1} L{x2},{y2}", lambda t: (x1 + (x2 - x1) * t, y1)
            else:
                d = f"M{x1},{y1} C{mx},{y1} {mx},{y2} {x2},{y2}"
                def pt(t, x1=x1, y1=y1, x2=x2, y2=y2, mx=mx):
                    u = 1 - t
                    return (u**3 * x1 + 3 * u * u * t * mx + 3 * u * t * t * mx + t**3 * x2,
                            u**3 * y1 + 3 * u * u * t * y1 + 3 * u * t * t * y2 + t**3 * y2)
        body.append(f'<path class="{cls}" {attrs} d="{d}" marker-end="url(#ln-arrow)"/>')
        if e.get("label"):
            lx, ly = pt(0.5)
            body.append(f'<text class="ln-l" x="{lx:.1f}" y="{ly - 7:.1f}">{escape(str(e["label"]))}</text>')
        if e.get("badge") is not None:
            bx, by = pt(float(e.get("at", 0.6)))
            g = (f'<g class="ln-b" data-edge="{i}"><circle cx="{bx:.1f}" cy="{by:.1f}" r="11"/>'
                 f'<text x="{bx:.1f}" y="{by + 4:.1f}">{escape(str(e["badge"]))}</text></g>')
            badges.append(f'<a href="{escape(doc_url(e["href"]))}" data-doc="{escape(doc_url(e["href"]))}">{g}</a>' if e.get("href") else g)
    parts = []
    for c in pic["columns"]:
        parts.append(f'<text class="ln-h" x="{cols[c["id"]] * GAP + W / 2}" y="14">{escape(c["title"])}</text>')
    for n in nodes.values():
        r = 22 if n.get("shape") == "pill" else 8
        t = (f'<text x="{n["cx"]}" y="{n["y"] + 19}" class="ln-t">{escape(n["title"])}</text>'
             f'<text x="{n["cx"]}" y="{n["y"] + 35}" class="ln-s">{escape(n["sub"])}</text>') if n.get("sub") else \
            f'<text x="{n["cx"]}" y="{n["cy"] + 5}" class="ln-t">{escape(n["title"])}</text>'
        g = (f'<g class="ln-node ln-{n.get("kind", "src")}" data-id="{escape(n["id"])}">'
             f'<rect x="{n["x"]}" y="{n["y"]}" width="{W}" height="{n["h"]}" rx="{r}"/>{t}</g>')
        parts.append(f'<a href="{escape(doc_url(n["href"]))}"' + ('' if n["href"].startswith("#") else f' data-doc="{escape(doc_url(n["href"]))}"') + f'>{g}</a>' if n.get("href") else g)
    width = len(cols) * GAP - (GAP - W)
    height = max(n["y"] + n["h"] for n in nodes.values()) + 16
    title = escape(pic.get("title", "Flow"))
    cap = ""
    if pic.get("legend") and any(e.get("badge") is not None for e in pic.get("edges", [])):
        first = next(e["badge"] for e in pic["edges"] if e.get("badge") is not None)
        cap += f'<span class="ln-key"><span class="ln-bk">{escape(str(first))}</span> {pic["legend"]}</span>'
    if pic.get("bad_legend"):
        cap += f'<span class="ln-key"><span class="ln-dash"></span> {escape(pic["bad_legend"])}</span>'
    cap = f"<figcaption>{cap}</figcaption>" if cap else ""
    return (f'<figure class="ln-figure"><svg class="ln" viewBox="-2 0 {width + 4} {height}" role="img" aria-label="{title}">'
            f'<title>{title}</title>{DEFS}{"".join(body)}{"".join(parts)}{"".join(badges)}</svg>{cap}</figure>')


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    root = pathlib.Path(args[0] if args else ".").resolve()
    check = "--check" in sys.argv
    files = sorted((root / "docs").glob("lineage*.yml"))     # lineage.yml, lineage-topics.yml, ...: several authors, several files
    if not files:
        sys.exit(f"no docs/lineage*.yml found")
    pics = [x for f in files for x in (yaml.safe_load(f.read_text(encoding="utf-8")) or {}).get("pictures", [])]
    bad = 0
    for pic in pics:
        errs = check_picture(pic) + check_links(pic, root / "docs")
        for e in errs:
            print("PROBLEM", pic.get("out"), e)
        bad += len(errs)
        if errs:
            continue
        outputs = [(root / pic["out"], render(pic) + "\n")]
        if pic.get("steps_table"):
            outputs.append((root / (re.sub(r"\.html$", "", pic["out"]) + "-steps.md"), steps_table(pic)))
        for out, html in outputs:
            old = out.read_text(encoding="utf-8") if out.exists() else None
            if check and old != html:
                print("PROBLEM", out.relative_to(root), "is out of date: run lineage.py"); bad += 1
            elif not check and old != html:
                out.parent.mkdir(parents=True, exist_ok=True); out.write_text(html, encoding="utf-8"); print("wrote", out.relative_to(root))
    if check and not bad:
        print("OK    lineage snippets are up to date")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
