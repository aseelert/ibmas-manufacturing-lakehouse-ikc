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


MINW, MAXW, MINGAP, TOP = 160, 264, 64, 36


def tw(text, size, bold=False):
    """Estimated width in px of a text in the kit's font (Inter): generous, so text never leaves its box."""
    return len(text) * size * (0.62 if bold else 0.58)


def wrap(text, size, bold, maxw):
    """Greedy wrap at spaces and after _ / , - so that every line fits maxw."""
    text = str(text)
    if tw(text, size, bold) <= maxw:
        return [text]
    units, lines, cur = re.findall(r"[^ _/,\-]*[ _/,\-]?", text), [], ""
    for u in [x for x in units if x]:
        if cur and tw((cur + u).rstrip(), size, bold) > maxw:
            lines.append(cur.rstrip()); cur = u.lstrip()
        else:
            cur += u
    if cur:
        lines.append(cur.rstrip())
    return lines


def inside(x, y, r, pad=3):
    return r["x"] - pad < x < r["x"] + r["w"] + pad and r["y"] - pad < y < r["y"] + r["h"] + pad


def render(pic, maxw=MAXW, mingap=MINGAP):
    """Returns (html, problems). Boxes are sized to their text, long text is wrapped, boxes in a column never overlap, edges are routed around
    boxes they would cross, and anything that still collides is reported as a problem (the generator then fails)."""
    problems = []
    colidx = {c["id"]: i for i, c in enumerate(pic["columns"])}
    ncol = len(pic["columns"])
    # 1. text and sizes
    info = {}
    for n in pic["nodes"]:
        tl = wrap(n["title"], 13, True, maxw - 28)
        sl = wrap(n["sub"], 11, False, maxw - 28) if n.get("sub") else []
        need = max([tw(x, 13, True) for x in tl] + [tw(x, 11) for x in sl]) + 28
        hc = 16 * len(tl) + (2 + 14 * len(sl) if sl else 0)
        info[n["id"]] = dict(tl=tl, sl=sl, need=need, h=max(n.get("h", 44), hc + 16))
    colw = [MINW] * ncol
    for n in pic["nodes"]:
        k = colidx[n["col"]]
        colw[k] = min(maxw, max(colw[k], int(info[n["id"]]["need"] + 0.999)))
    for c in pic["columns"]:                                        # a column title must fit above its column
        k = colidx[c["id"]]
        hw = tw(c["title"], 11, True) + len(c["title"]) * 0.7
        if hw > max(colw[k], MINW) + 40:
            problems.append(f"column title '{c['title']}' is too long for its column: shorten it")
    gaps = [mingap] * max(ncol - 1, 0)
    for e in pic.get("edges", []):
        a, b = sorted((colidx[next(n["col"] for n in pic["nodes"] if n["id"] == e["from"])], colidx[next(n["col"] for n in pic["nodes"] if n["id"] == e["to"])]))
        if b > a and e.get("label"):                                # the label sits in the gap next to a box: make the gap wide enough
            gaps[a] = max(gaps[a], int(tw(str(e["label"]), 11) + 28))
    xs = [0]
    for k in range(1, ncol):
        xs.append(xs[-1] + colw[k - 1] + gaps[k - 1])
    # 2. positions: rows, then push boxes of one column apart so they never overlap
    nodes, count = {}, {}
    for n in pic["nodes"]:
        r = n.get("row", count.get(n["col"], 0))
        count[n["col"]] = r + 1 if "row" not in n else max(count.get(n["col"], 0), r + 1)
        k = colidx[n["col"]]
        nodes[n["id"]] = dict(n, x=xs[k], w=colw[k], y=TOP + r * 66, h=info[n["id"]]["h"], **{"tl": info[n["id"]]["tl"], "sl": info[n["id"]]["sl"]})
    for c in pic["columns"]:
        col = sorted([v for v in nodes.values() if v["col"] == c["id"]], key=lambda v: v["y"])
        for a, b in zip(col, col[1:]):
            if b["y"] < a["y"] + a["h"] + 26:
                b["y"] = a["y"] + a["h"] + 26
    for v in nodes.values():
        v["cx"], v["cy"] = v["x"] + v["w"] / 2, v["y"] + v["h"] / 2
    rects = list(nodes.values())
    # 3. edges
    right, left = {}, {}
    for i, e in enumerate(pic.get("edges", [])):
        a, b = nodes[e["from"]], nodes[e["to"]]
        if a["x"] != b["x"]:
            right.setdefault(e["from"], []).append(i)
            left.setdefault(e["to"], []).append(i)

    def port(table, node_id, i):
        lst = table[node_id]
        return (lst.index(i) - (len(lst) - 1) / 2) * 7

    def bez(x1, y1, x2, y2, dy):
        mx = (x1 + x2) / 2
        def pt(t):
            u = 1 - t
            return (u**3 * x1 + 3 * u * u * t * mx + 3 * u * t * t * mx + t**3 * x2,
                    u**3 * y1 + 3 * u * u * t * (y1 + dy) + 3 * u * t * t * (y2 + dy) + t**3 * y2)
        d = f"M{x1},{y1} L{x2},{y2}" if (abs(y1 - y2) < 1 and dy == 0) else f"M{x1},{y1} C{mx},{y1 + dy} {mx},{y2 + dy} {x2},{y2}"
        return d, pt

    body, badges = [], []
    for i, e in enumerate(pic.get("edges", [])):
        a, b = nodes[e["from"]], nodes[e["to"]]
        cls = "ln-e" + (" ln-" + e["style"] if e.get("style") else "")
        attrs = f'data-from="{escape(e["from"])}" data-to="{escape(e["to"])}"'
        others = [r for r in rects if r["id"] not in (a["id"], b["id"])]
        vertical = False
        if a["x"] == b["x"]:
            down = b["y"] > a["y"]
            x1, y1 = a["cx"], a["y"] + a["h"] if down else a["y"]
            x2, y2 = b["cx"], b["y"] - 2 if down else b["y"] + b["h"] + 2
            d, pt = f"M{x1},{y1} L{x2},{y2}", (lambda t, x1=x1, y1=y1, x2=x2, y2=y2: (x1 + (x2 - x1) * t, y1 + (y2 - y1) * t))
            vertical = True
            if any(inside(*pt(k / 30), r) for r in others for k in range(2, 29)):          # boxes in between: go around, to the right of the column
                sx, ex = a["x"] + a["w"], b["x"] + b["w"]
                out = max(sx, ex) + 34
                d = f"M{sx},{a['cy']} C{out},{a['cy']} {out},{b['cy']} {ex + 2},{b['cy']}"
                vertical = False
                pt = lambda t, sx=sx, ex=ex, out=out, ya=a["cy"], yb=b["cy"]: ((1 - t) ** 3 * sx + 3 * (1 - t) ** 2 * t * out + 3 * (1 - t) * t * t * out + t ** 3 * (ex + 2),
                                                                         (1 - t) ** 3 * ya + 3 * (1 - t) ** 2 * t * ya + 3 * (1 - t) * t * t * yb + t ** 3 * yb)
        else:
            fwd = b["x"] > a["x"]
            x1 = a["x"] + (a["w"] if fwd else 0)
            x2 = b["x"] - 2 if fwd else b["x"] + b["w"] + 2
            y1, y2 = a["cy"] + port(right, e["from"], i), b["cy"] + port(left, e["to"], i)
            chosen = None
            for dy in [0] + [s * m for m in range(24, 217, 24) for s in (-1, 1)]:
                d, pt = bez(x1, y1, x2, y2, dy)
                if not any(inside(*pt(k / 160), r) for r in others for k in range(1, 160)):
                    chosen = (d, pt); break
            if chosen is None:
                chosen = bez(x1, y1, x2, y2, 0)
                hit = next(r for r in others if any(inside(*chosen[1](k / 160), r) for k in range(1, 160)))
                problems.append(f"edge {e['from']} -> {e['to']} runs through the box '{hit['title']}': move a box to another row or column, or add a step between them")
            d, pt = chosen
        body.append(f'<path class="{cls}" {attrs} d="{d}" marker-end="url(#ln-arrow)"/>')

        def free(x, y, w, h):
            box = dict(x=x - w / 2, y=y - h / 2, w=w, h=h)
            return not any(box["x"] < r["x"] + r["w"] and r["x"] < box["x"] + box["w"] and box["y"] < r["y"] + r["h"] and r["y"] < box["y"] + box["h"] for r in rects)
        if e.get("label") and vertical:                              # a label beside a vertical arrow, in the gap between two boxes
            w = tw(str(e["label"]), 11) + 6
            lx, ly = pt(0.5)
            if not free(lx + 8 + w / 2, ly, w, 13):
                problems.append(f"label '{e['label']}' of edge {e['from']} -> {e['to']} does not fit between the two boxes: shorten it")
            body.append(f'<text class="ln-l" x="{lx + 8:.1f}" y="{ly + 4:.1f}" style="text-anchor:start">{escape(str(e["label"]))}</text>')
        elif e.get("label"):
            w = tw(str(e["label"]), 11) + 6
            for t in (0.5, 0.4, 0.6, 0.3, 0.7, 0.2, 0.8, 0.12, 0.88):
                lx, ly = pt(t)
                if free(lx, ly - 11, w, 13):
                    break
            else:
                lx, ly = pt(0.5); problems.append(f"label '{e['label']}' of edge {e['from']} -> {e['to']} sits on a box: shorten it or move the boxes")
            body.append(f'<text class="ln-l" x="{lx:.1f}" y="{ly - 7:.1f}">{escape(str(e["label"]))}</text>')
        if e.get("badge") is not None:
            for t in [float(e.get("at", 0.6)), 0.5, 0.4, 0.7, 0.3, 0.8]:
                bx, by = pt(t)
                if free(bx, by, 26, 26):
                    break
            else:
                bx, by = pt(float(e.get("at", 0.6))); problems.append(f"badge {e['badge']} of edge {e['from']} -> {e['to']} sits on a box: change `at` or move the boxes")
            g = (f'<g class="ln-b" data-edge="{i}"><circle cx="{bx:.1f}" cy="{by:.1f}" r="11"/>'
                 f'<text x="{bx:.1f}" y="{by + 4:.1f}">{escape(str(e["badge"]))}</text></g>')
            badges.append(f'<a href="{escape(doc_url(e["href"]))}" data-doc="{escape(doc_url(e["href"]))}">{g}</a>' if e.get("href") else g)
    # 4. boxes and column titles
    parts = []
    for c in pic["columns"]:
        k = colidx[c["id"]]
        parts.append(f'<text class="ln-h" x="{xs[k] + colw[k] / 2}" y="14">{escape(c["title"])}</text>')
    for n in nodes.values():
        r = 22 if n.get("shape") == "pill" else 8
        tl, sl = n["tl"], n["sl"]
        hc = 16 * len(tl) + (2 + 14 * len(sl) if sl else 0)
        y0 = n["y"] + (n["h"] - hc) / 2
        t = "".join(f'<text x="{n["cx"]}" y="{y0 + 12 + 16 * j:.1f}" class="ln-t">{escape(x)}</text>' for j, x in enumerate(tl))
        t += "".join(f'<text x="{n["cx"]}" y="{y0 + 16 * len(tl) + 13 + 14 * j:.1f}" class="ln-s">{escape(x)}</text>' for j, x in enumerate(sl))
        g = (f'<g class="ln-node ln-{n.get("kind", "src")}" data-id="{escape(n["id"])}">'
             f'<rect x="{n["x"]}" y="{n["y"]}" width="{n["w"]}" height="{n["h"]}" rx="{r}"/>{t}</g>')
        parts.append(f'<a href="{escape(doc_url(n["href"]))}"' + ('' if n["href"].startswith("#") else f' data-doc="{escape(doc_url(n["href"]))}"') + f'>{g}</a>' if n.get("href") else g)
    width = xs[-1] + colw[-1]
    height = max(n["y"] + n["h"] for n in nodes.values()) + 16
    title = escape(pic.get("title", "Flow"))
    cap = ""
    if pic.get("legend") and any(e.get("badge") is not None for e in pic.get("edges", [])):
        first = next(e["badge"] for e in pic["edges"] if e.get("badge") is not None)
        cap += f'<span class="ln-key"><span class="ln-bk">{escape(str(first))}</span> {pic["legend"]}</span>'
    if pic.get("bad_legend"):
        cap += f'<span class="ln-key"><span class="ln-dash"></span> {escape(pic["bad_legend"])}</span>'
    cap = f"<figcaption>{cap}</figcaption>" if cap else ""
    html = (f'<figure class="ln-figure"><svg class="ln" viewBox="-2 0 {width + 4} {height}" style="min-width:{min(width, max(720, int(width * 0.78)))}px" role="img" aria-label="{title}">'
            f'<title>{title}</title>{DEFS}{"".join(body)}{"".join(parts)}{"".join(badges)}</svg>{cap}</figure>')
    return html, problems


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    root = pathlib.Path(args[0] if args else ".").resolve()
    check = "--check" in sys.argv
    files = sorted((root / "docs").glob("lineage*.yml"))     # lineage.yml, lineage-topics.yml, ...: several authors, several files
    if not files:
        sys.exit(f"no docs/lineage*.yml found")
    pics = [x for f in files for x in (yaml.safe_load(f.read_text(encoding="utf-8")) or {}).get("pictures", [])]
    for pic in pics:                                                  # YAML reads an unquoted `off` as False: accept it as the kind "off"
        for n in pic.get("nodes", []):
            if n.get("kind") is False:
                n["kind"] = "off"
    bad = 0
    for pic in pics:
        errs = check_picture(pic) + check_links(pic, root / "docs")
        for e in errs:
            print("PROBLEM", pic.get("out"), e)
        bad += len(errs)
        if errs:
            continue
        html, layout = render(pic)
        for params in ((224, 56), (196, 48), (172, 40)):                  # a picture wider than a page is scaled down and its text gets small: tighten
            if int(re.search(r'viewBox="-2 0 (\d+)', html).group(1)) <= 1180:
                break
            html, layout = render(pic, *params)
        wide = int(re.search(r'viewBox="-2 0 (\d+)', html).group(1))
        if wide > 1180:
            print("NOTE", pic.get("out"), f"is {wide}px wide even when tightened: on a normal page its text is scaled down; use fewer columns or shorter titles")
        for e in layout:
            print("PROBLEM", pic.get("out"), e)
        bad += len(layout)
        if layout:
            continue
        outputs = [(root / pic["out"], html + "\n")]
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
