#!/usr/bin/env python3
"""Builds the solution explainer: ONE self-contained HTML page (docs/explainer.html, no network needed) that walks a newcomer
through how the parts of the project work together, with a left menu, one section per idea, pictures from lineage.py and
light/dark mode. MkDocs copies it as it is; link it from the nav ("Solution guide: explainer.html") and from the overview.

    python3 <skill>/scripts/explainer.py [repo]            # write docs/explainer.html
    python3 <skill>/scripts/explainer.py [repo] --check    # exit 1 when it is out of date

docs/explainer.yml:
    title: How the pieces fit together
    intro: One paragraph for a first-time reader.
    sections:
      - id: producers                       # becomes the anchor and the menu entry
        title: Where the data comes from
        text: |                             # plain paragraphs; blank line starts a new one; `code` and **bold** work
          A generator writes rows ...
        picture: docs/snippets/overview-flow.html     # optional: a snippet made by lineage.py
        cards:                               # optional: small boxes next to each other
          - {title: Kafka, text: "The log that carries events."}
        takeaway: "One sentence to remember."         # optional
"""
import html
import pathlib
import re
import sys

try:
    import yaml
except ImportError:
    sys.exit("PyYAML is missing: pip install pyyaml")

KIT = pathlib.Path(__file__).resolve().parent.parent


def inline(t):
    t = html.escape(t)
    t = re.sub(r"`([^`]+)`", r"<code>\1</code>", t)
    return re.sub(r"\*\*([^*]+)\*\*", r"<strong>\1</strong>", t)


def paragraphs(t):
    return "".join(f"<p>{inline(p.strip())}</p>" for p in re.split(r"\n\s*\n", t.strip()) if p.strip())


def kit_css():
    css = (KIT / "docs/stylesheets/extra.css").read_text(encoding="utf-8")
    rules = re.findall(r"[^{}]+\{[^{}]*\}", css)
    return "\n".join(r.strip() for r in rules if re.search(r"\.ln\b|\.ln-|ln-figure|--ln", r) and "@media" not in r)


PAGE = """<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>{title}</title><style>
:root{{--fg:#191924;--mut:#5b5a68;--bg:#fff;--card:#f7f7fa;--line:#e4e3ea;--p:#6047ff}}
@media(prefers-color-scheme:dark){{:root{{--fg:#f2f2f5;--mut:#b4b3c0;--bg:#16151c;--card:#1f1e27;--line:#33323d;--p:#8b7bff}}}}
*{{box-sizing:border-box}}body{{margin:0;font:16px/1.65 Inter,system-ui,sans-serif;color:var(--fg);background:var(--bg);display:grid;grid-template-columns:260px 1fr}}
nav{{position:sticky;top:0;height:100vh;overflow:auto;padding:28px 20px;border-right:1px solid var(--line)}}
nav b{{font:600 18px Poppins,Inter,sans-serif;color:var(--p);display:block;margin-bottom:16px}}
nav a{{display:block;padding:6px 10px;border-radius:6px;color:var(--mut);text-decoration:none;font-size:14px}}nav a:hover{{background:var(--card);color:var(--fg)}}
main{{max-width:980px;padding:48px 56px 96px}}h1{{font:600 36px Poppins,Inter,sans-serif;margin:0 0 12px}}h2{{font:600 26px Poppins,Inter,sans-serif;margin:64px 0 12px}}
.lead{{font-size:19px;color:var(--mut)}}code{{background:var(--card);padding:1px 6px;border-radius:4px;font-size:.9em;color:#d1453b}}
.cards{{display:grid;grid-template-columns:repeat(auto-fit,minmax(200px,1fr));gap:12px;margin:20px 0}}.card{{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:14px 16px}}.card b{{display:block;margin-bottom:4px}}
.take{{border-left:4px solid var(--p);background:var(--card);padding:10px 16px;margin:20px 0;border-radius:0 8px 8px 0}}
a.back{{display:inline-block;margin-top:56px;color:var(--p)}}
{ln}
@media(max-width:860px){{body{{display:block}}nav{{position:static;height:auto}}main{{padding:24px}}}}
</style></head><body><nav><b>{title}</b>{menu}</nav><main><h1>{title}</h1><p class="lead">{intro}</p>{sections}
<a class="back" href="./">Back to the documentation</a></main></body></html>
"""


def build(root):
    d = yaml.safe_load((root / "docs/explainer.yml").read_text(encoding="utf-8"))
    menu, body = [], []
    for s in d["sections"]:
        menu.append(f'<a href="#{html.escape(s["id"])}">{html.escape(s["title"])}</a>')
        h = f'<section id="{html.escape(s["id"])}"><h2>{html.escape(s["title"])}</h2>{paragraphs(s.get("text", ""))}'
        if s.get("picture"):
            h += (root / s["picture"]).read_text(encoding="utf-8")
        if s.get("cards"):
            h += '<div class="cards">' + "".join(f'<div class="card"><b>{inline(c["title"])}</b>{inline(c.get("text", ""))}</div>' for c in s["cards"]) + "</div>"
        if s.get("takeaway"):
            h += f'<div class="take"><strong>Remember:</strong> {inline(s["takeaway"])}</div>'
        body.append(h + "</section>")
    return PAGE.format(title=html.escape(d["title"]), intro=inline(d.get("intro", "")), menu="".join(menu), sections="".join(body), ln=kit_css())


if __name__ == "__main__":
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    root = pathlib.Path(args[0] if args else ".").resolve()
    out, page = root / "docs/explainer.html", build(root)
    old = out.read_text(encoding="utf-8") if out.exists() else None
    if "--check" in sys.argv:
        print("OK    explainer.html is up to date" if old == page else "PROBLEM docs/explainer.html is out of date: run explainer.py")
        sys.exit(0 if old == page else 1)
    out.write_text(page, encoding="utf-8"); print("wrote docs/explainer.html")
