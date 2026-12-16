#!/usr/bin/env python3
"""One file, repo-meta.yml in the repository root, holds what describes the project to the outside: the site title, the GitHub
description, the homepage, the topics (tags), and the text of the link-preview image. This script checks it against GitHub's
limits, compares it with the repository on GitHub, applies it with the gh CLI and draws the social card.

    python3 <skill>/scripts/repo-meta.py [repo]                 # check the file (limits, mkdocs.yml agrees)
    python3 <skill>/scripts/repo-meta.py [repo] --diff          # what GitHub has now versus the file (needs gh and network)
    python3 <skill>/scripts/repo-meta.py [repo] --apply         # set description, homepage and topics on GitHub (after the user approved the --diff)
    python3 <skill>/scripts/repo-meta.py [repo] --social        # draw docs/assets/social-card.png from the file and the logo

repo-meta.yml:
    title: Confluent Platform on Docker          # site_name of mkdocs.yml
    brand: Streaming Local                       # name next to the logo on the social card
    headline: One sentence for the social card.
    description: "One or two sentences, at most 350 characters. GitHub's About text and mkdocs site_description."
    homepage: https://<owner>.github.io/<repo>/
    topics: [kafka, confluent, docker-compose]   # lowercase, digits, hyphens; at most 20, 50 characters each
    chips: [Kafka, Debezium, Flink SQL]          # 4 to 8 short tags for the social card
    footer: Apache-2.0                           # optional line on the social card
GitHub has no API for the social preview image: upload docs/assets/social-card.png under Settings -> Social preview by hand."""
import json
import pathlib
import re
import subprocess
import sys

try:
    import yaml
except ImportError:
    sys.exit("PyYAML is missing: pip install pyyaml")

SKILL = pathlib.Path(__file__).resolve().parent


def load(root):
    f = root / "repo-meta.yml"
    if not f.exists():
        sys.exit(f"{f} not found: copy templates/repo-meta.yml from the skill and fill it in")
    return yaml.safe_load(f.read_text(encoding="utf-8")) or {}


def problems(root, m):
    e = []
    for k in ("title", "brand", "headline", "description", "homepage", "topics", "chips"):
        if not m.get(k):
            e.append(f"{k} is missing")
    d = str(m.get("description", ""))
    if len(d) > 350:
        e.append(f"description has {len(d)} characters, GitHub allows 350")
    if d and not d.rstrip().endswith("."):
        e.append("description should be full sentences and end with a full stop")
    t = m.get("topics") or []
    if len(t) > 20:
        e.append(f"{len(t)} topics, GitHub allows 20")
    for x in t:
        if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,49}", str(x)):
            e.append(f"topic '{x}': lowercase letters, digits and hyphens only, at most 50 characters")
    if not 4 <= len(m.get("chips") or []) <= 8:
        e.append("chips: 4 to 8 short tags")
    if m.get("homepage") and not str(m["homepage"]).startswith("https://"):
        e.append("homepage should start with https://")
    mk = root / "mkdocs.yml"
    if mk.exists():
        s = mk.read_text(encoding="utf-8")
        name = re.search(r"^site_name:\s*(.+)$", s, re.M)
        desc = re.search(r"^site_description:\s*(.+)$", s, re.M)
        if name and name.group(1).strip().strip("\"'") != m.get("title"):
            e.append("mkdocs.yml site_name differs from title")
        if desc and desc.group(1).strip().strip("\"'") != d:
            e.append("mkdocs.yml site_description differs from description")
    return e


def gh(*a):
    return subprocess.run(["gh", *a], capture_output=True, text=True)


def current(root):
    r = gh("repo", "view", "--json", "description,homepageUrl,repositoryTopics,nameWithOwner")
    if r.returncode:
        sys.exit("gh could not read the repository: " + r.stderr.strip())
    j = json.loads(r.stdout)
    return j["nameWithOwner"], j.get("description") or "", j.get("homepageUrl") or "", sorted(t["name"] for t in (j.get("repositoryTopics") or []))


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    root = pathlib.Path(args[0] if args else ".").resolve()
    m = load(root)
    errs = problems(root, m)
    for e in errs:
        print("PROBLEM", e)
    if "--diff" in sys.argv or "--apply" in sys.argv:
        if errs:
            sys.exit(1)
        import os
        os.chdir(root)
        name, desc, home, topics = current(root)
        want = sorted(m["topics"])
        print(f"repository {name}")
        for label, a, b in (("description", desc, m["description"]), ("homepage", home, m["homepage"]), ("topics", topics, want)):
            print(f"  {label}: {'same' if a == b else 'CHANGE'}")
            if a != b:
                print(f"    now:  {a}\n    file: {b}")
        if "--apply" in sys.argv:
            cmd = ["repo", "edit", "--description", m["description"], "--homepage", m["homepage"]]
            for t in want:
                if t not in topics:
                    cmd += ["--add-topic", t]
            for t in topics:
                if t not in want:
                    cmd += ["--remove-topic", t]
            r = gh(*cmd)
            print("applied" if r.returncode == 0 else "gh failed: " + r.stderr.strip())
            sys.exit(r.returncode)
    elif "--social" in sys.argv:
        if errs:
            sys.exit(1)
        logo = root / "overrides/partials/icons"
        icons = list(logo.glob("*.svg"))
        mk = (root / "mkdocs.yml").read_text(encoding="utf-8")
        prod = re.search(r"^\s+product:\s*(\S+)", mk, re.M)
        svg = logo / f"{prod.group(1)}.svg" if prod else None
        if not svg or not svg.exists():
            svg = root / "docs/assets/logo.svg"
        url = re.sub(r"^https://", "", m["homepage"]).rstrip("/")
        if not (SKILL / "social_card.py").exists():
            sys.exit("social_card.py is not next to this copy: run --social from the skill's own scripts folder")
        cmd = [sys.executable, str(SKILL / "social_card.py"), "--logo", str(svg), "--brand", m["brand"], "--headline", m["headline"],
               "--chips", ",".join(m["chips"]), "--url", url, "--out", str(root / "docs/assets/social-card.png")]
        if m.get("footer"):
            cmd += ["--footer", m["footer"]]
        sys.exit(subprocess.run(cmd).returncode)
    elif not errs:
        print("OK    repo-meta.yml is valid")
    sys.exit(1 if errs else 0)


if __name__ == "__main__":
    main()
