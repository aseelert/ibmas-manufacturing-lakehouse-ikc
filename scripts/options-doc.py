#!/usr/bin/env python3
"""Options reference generator: one file, docs/options.yml, describes every option of a project. This script turns it into

  - the generated section of docs/configure.md (and README.md when listed): the .env file, presets, one table per group
    with Required, Default, Example, meaning and RELATIONS, and a short table of what each switch pulls in;
  - docs/assets/options.json, which the option configurator of the kit reads.

    python3 <skill>/scripts/options-doc.py [repo]            # write the files
    python3 <skill>/scripts/options-doc.py [repo] --check    # exit 1 when a file is out of date or options.yml is inconsistent
    python3 <skill>/scripts/options-doc.py [repo] --init     # draft docs/options.yml from the .env file of a repo that has none

Relations an option can declare (all optional):
    requires:  [NAME]   option names that must be on or set when this one is used. The configurator switches toggles on by itself.
    needs:     [text]   something outside the options: "Docker with 10 GB of memory", "a Confluent license".
    creates:   [text]   what appears by itself when the option is on: "volume oracle-data", "topic insurance.bronze.customers".
    conflicts: [NAME]   option names that must not be on at the same time.
    redact_values: [NAME]   (top level) variables whose VALUE must never be published, for example a host, an IP, a user:
               the embedded .env block shows `NAME=<your value>`, the tables show "your value", options.json carries no default,
               and the check does not compare their default. Their example in options.yml must be a placeholder.
    first:     true     an optional setting a first-time user usually sets: it joins the required ones in the short table under
               "## 2. Edit .env: set the required values" of docs/quickstart.md (generated between the options-required markers).
    external:  true     an option the code reads that .env.example does not list (set in the shell, or by a script): not checked against the file.
    enabled / disabled: text   for a toggle: what happens when it is on, and what when it is off
               (not 'on' and 'off': YAML reads those words as true and false).
The check also compares options.yml with the repository's .env.example (every name, every default).
Needs PyYAML (installed with mkdocs-material)."""
import json
import pathlib
import re
import sys

try:
    import yaml
except ImportError:
    sys.exit("PyYAML is missing: pip install pyyaml")

START = "<!-- options:start (written by scripts/options-doc.py, do not edit by hand) -->"
END = "<!-- options:end -->"
RSTART = "<!-- options-required:start (written by scripts/options-doc.py, do not edit by hand) -->"
REND = "<!-- options-required:end -->"


def load(root):
    f = root / "docs" / "options.yml"
    if not f.exists():
        sys.exit(f"{f} not found. Draft one with: options-doc.py {root} --init")
    return yaml.safe_load(f.read_text(encoding="utf-8")) or {}


def norm(data):
    """Fill defaults: type (toggle when the default is true/false), as (env), lists."""
    for g in data.get("groups", []):
        for o in g.get("options", []):
            d = o.get("default")
            o["default"] = "" if d is None else (str(d).lower() if isinstance(d, bool) else str(d))
            o.setdefault("as", "env")
            o.setdefault("type", "toggle" if o["default"] in ("true", "false") or o["as"] == "flag" else "value")
            for k in ("requires", "needs", "creates", "conflicts"):
                o[k] = o.get(k) or []
            o["required"] = bool(o.get("required", False))
            o["example"] = "" if o.get("example") is None else str(o["example"])
    red = set(data.get("redact_values") or [])
    for o in all_options(data):
        o["redacted"] = o.get("name") in red
        if o["redacted"]:
            o["default"] = ""
    for p in data.get("presets", []) or []:
        p["set"] = {k: ("true" if v is True else "false" if v is False else str(v)) for k, v in (p.get("set") or {}).items()}
    data["presets"] = data.get("presets") or []
    return data


def all_options(data):
    return [o for g in data.get("groups", []) for o in g.get("options", [])]


def parse_env(path):
    """name -> (value, active). A line '#NAME=value' is a switched-off example: active False."""
    out = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        m = re.match(r"^(#?)\s*([A-Z][A-Z0-9_]*)=(.*)$", line)
        if m:
            val = m.group(3).strip()
            if not val.startswith(("'", '"')):
                val = re.sub(r"\s+#.*$", "", val)          # an inline comment is not part of the value
            out[m.group(2)] = (val, m.group(1) == "")
    return out


# ---------------------------------------------------------------- checks
def problems(root, data):
    errs, opts = [], all_options(data)
    names = [o.get("name") for o in opts]
    for n in {x for x in names if names.count(x) > 1}:
        errs.append(f"option {n} is listed twice")
    byname = {o["name"]: o for o in opts}
    for o in opts:
        n = o.get("name")
        if not n:
            errs.append("an option has no name"); continue
        if not (o.get("meaning") or "").strip():
            errs.append(f"{n}: no 'meaning' text")
        if not o["example"] and o["type"] != "toggle":
            errs.append(f"{n}: no 'example'")
        if o["required"] and o["default"] != "":
            errs.append(f"{n}: marked required but has the default '{o['default']}' (a setting with a default is optional)")
        if o["as"] == "flag" and not o.get("flag"):
            errs.append(f"{n}: as: flag needs a 'flag:' text, for example --profile flink")
        if o["type"] == "toggle" and not (o.get("enabled") and o.get("disabled")):
            errs.append(f"{n}: a toggle needs 'enabled:' and 'disabled:' (what happens when it is on, and when it is off)")
        for k in ("requires", "conflicts"):
            for r in o[k]:
                if r not in byname:
                    errs.append(f"{n}: {k} {r}, which is not an option")
                if r == n:
                    errs.append(f"{n}: {k} itself")
        for r in o["requires"]:
            if r in o["conflicts"]:
                errs.append(f"{n}: requires and conflicts with {r}")
    # requires cycles
    def walk(n, stack):
        if n in stack:
            errs.append("requires cycle: " + " -> ".join(stack + [n])); return
        for r in byname.get(n, {}).get("requires", []):
            if r in byname:
                walk(r, stack + [n])
    for n in byname:
        walk(n, [])
    errs = list(dict.fromkeys(errs))
    # the example file
    env = data.get("env_file")
    if env:
        ef = root / env
        if not ef.exists():
            errs.append(f"env_file {env} does not exist")
        else:
            file_vars = parse_env(ef)
            env_opts = {o["name"]: o for o in opts if o["as"] == "env"}
            for n in file_vars:
                if n not in env_opts:
                    errs.append(f"{env} has {n}, but options.yml does not describe it")
            for n, o in env_opts.items():
                if n not in file_vars and o.get("external"):
                    continue
                if n not in file_vars:
                    errs.append(f"options.yml describes {n}, but {env} does not list it")
                    continue
                val, active = file_vars[n]
                if o["redacted"]:
                    continue
                if active and val != o["default"] and not (o["required"] and val == ""):
                    errs.append(f"{n}: {env} sets '{val}', options.yml says the default is '{o['default']}'")
    # presets
    for p in data["presets"]:
        for k in p["set"]:
            if k not in byname:
                errs.append(f"preset {p.get('id')}: sets {k}, which is not an option")
        on = {k for k, v in p["set"].items() if byname.get(k, {}).get("type") == "toggle" and v == "true"}
        for k in on:
            for c in byname[k]["conflicts"]:
                if c in on:
                    errs.append(f"preset {p.get('id')}: {k} and {c} conflict")
    return errs


# ---------------------------------------------------------------- output
def cell(t):
    return str(t).replace("|", "\\|").replace("\n", " ")


def code(t):
    return f"`{t}`" if t != "" else "none"


def hide(text, names):
    """Replace the value of every redacted variable in the embedded .env text."""
    for n in names:
        text = re.sub(rf"^(#?\s*{re.escape(n)}=).*$", r"\1<your value>", text, flags=re.M)
    # built in, also inside comment lines: IP addresses and cluster route domains never reach a public page
    text = re.sub(r"(?<![\d.vV])(?!0\.|127\.|10\.|192\.0\.2\.|198\.51\.100\.|203\.0\.113\.|172\.(1[6-9]|2\d|3[01])\.|192\.168\.)\d{1,3}(\.\d{1,3}){3}(?![\d.]*\d)", "<ip-address>", text)
    text = re.sub(r"\bcpadmin\b", "<cpd-admin-user>", text)          # the default CPD admin user name
    text = re.sub(r"\bapps\.[a-z0-9][a-z0-9.-]*\.[a-z]{2,}", "apps.<cluster-domain>", text)
    return text


def relations(o):
    r = []
    if o["requires"]:
        r.append("**Needs** " + ", ".join(f"`{x}`" for x in o["requires"]))
    if o["needs"]:
        r.append("**Also needs** " + "; ".join(o["needs"]))
    if o["creates"]:
        r.append("**Creates** " + "; ".join(o["creates"]))
    if o["conflicts"]:
        r.append("**Not together with** " + ", ".join(f"`{x}`" for x in o["conflicts"]))
    return "<br>".join(r)


def meaning(o):
    m = o["meaning"].strip()
    if o["type"] == "toggle":
        m += f" **On:** {o['enabled'].strip()} **Off:** {o['disabled'].strip()}"
    return m


def mermaid(opts):
    rel = [o for o in opts if o["requires"] or o["creates"] or o["conflicts"]]
    if not rel:
        return ""
    ident = lambda s: re.sub(r"\W", "_", s)
    lines, k = ["```mermaid", "graph LR"], 0
    for o in rel:
        a = ident(o["name"])
        for r in o["requires"]:
            lines.append(f'  {a}["{o["name"]}"] -->|needs| {ident(r)}["{r}"]')
        for c in o["creates"]:
            k += 1
            lines.append(f'  {a}["{o["name"]}"] -->|creates| c{k}(["{c.replace(chr(34), chr(39))}"])')
        for c in o["conflicts"]:
            if o["name"] < c or not any(o["name"] in x["conflicts"] for x in opts if x["name"] == c):
                lines.append(f'  {a}["{o["name"]}"] -.-|not together| {ident(c)}["{c}"]')
    lines.append("```")
    return "\n".join(lines)


def product_links(root, text):
    """A line that links the official documentation of every product (docs/stack.yml) named in the generated text."""
    f = root / "docs" / "stack.yml"
    if not f.exists():
        return ""
    prods = (yaml.safe_load(f.read_text(encoding="utf-8")) or {}).get("products") or []
    hit = [p for p in prods if p.get("docs") and any(re.search(rf"(?<![\w.]){re.escape(n)}(?![\w])", text) for n in [p["name"]] + list(p.get("aliases") or []))]
    return ("**Product documentation:** " + ", ".join(f"[{p['name']}]({p['docs']})" for p in hit) + ".") if hit else ""


def section(root, data, prefix, configurator):
    opts, out = all_options(data), []
    if data.get("env_file") and (root / data["env_file"]).exists():
        out += [f"### The file {pathlib.Path(data['env_file']).name.replace('.example', '')} {{ #full-env-example }}", "",
                "Copy the example once. Your copy is ignored by git.", "", "```bash",
                f"cp {data['env_file']} {data['env_file'].replace('.example', '')}", "```", "",
                "This is the whole file. A line that starts with `#` is switched off: remove the `#` to use it.", "",
                f'```bash title="{data["env_file"]}"', hide((root / data["env_file"]).read_text(encoding="utf-8").rstrip("\n"), data.get("redact_values") or []), "```", ""]
    if configurator:
        out += ["### Try it: the configurator", "",
                "Switch options on and off. It shows the `.env` lines and the start command, switches on what an option needs, "
                "lists what gets created for you, and warns about options that do not work together.", "",
                '<div id="configurator" data-src="../assets/options.json">The configurator needs JavaScript. '
                "The tables below list every option.</div>", ""]
    if data["presets"]:
        out += ["### Presets", "", "Ready-made combinations. Each one lists what to set and the command to run.", ""]
        for p in data["presets"]:
            out += [f'=== "{p["title"]}"', "", f'    {p.get("description", "").strip()}', ""]
            if p["set"]:
                out += ["    ```bash", *[f"    {k}={v}" for k, v in p["set"].items()], "    ```", ""]
            cmd = p.get("command") or data.get("command")
            if cmd:
                out += ["    ```bash", f"    {cmd}", "    ```", ""]
    out += ["### Every option, by topic", "",
            "*Required* means the project does not work until you set it. *Default* is what runs when the line is missing or empty. "
            "*Relations* say what an option needs, what it creates for you and what it cannot be combined with.", ""]
    for g in data["groups"]:
        out += [f"#### {g['title']}", ""]
        if g.get("intro"):
            out += [g["intro"].strip().replace("{docs}", prefix), ""]
        out += ["| Setting | Required? | Default | Example | What it changes | Relations |", "|---|---|---|---|---|---|"]
        for o in g["options"]:
            name = o["flag"] if o["as"] == "flag" else o["name"]
            out.append(f"| `{name}` | {'**required**' if o['required'] else 'optional'} | {'*your value*' if o['redacted'] else code(o['default'])} | "
                       f"{code(o['example']) if o['example'] else '`true`'} | {cell(meaning(o))} | {cell(relations(o))} |")
        out.append("")
    sw = [o for o in opts if (o["type"] == "toggle" or o["as"] == "flag") and (o["requires"] or o["needs"] or o["creates"] or o["conflicts"])]
    if sw:
        out += ["### What switching a part on pulls in", "",
                "A short list of the switches that need something, create something by themselves, or cannot be combined with another one. "
                "The configurator above does the same for you.", "",
                "| Switch | Needs | Creates for you | Not together with |", "|---|---|---|---|"]
        for o in sw:
            name = o["flag"] if o["as"] == "flag" else o["name"]
            needs = ", ".join([f"`{x}`" for x in o["requires"]] + o["needs"])
            out.append(f"| `{name}` | {cell(needs) or '-'} | {cell('; '.join(o['creates'])) or '-'} | {cell(', '.join(f'`{x}`' for x in o['conflicts'])) or '-'} |")
        out.append("")
    text = "\n".join(out)
    links = product_links(root, text)
    return text + ("\n\n" + links if links else "")


def replace_section(text, body, start=START, end=END):
    a, b = text.find(start), text.find(end)
    if a < 0 or b < 0:
        return None
    return text[:a] + start + "\n" + body + "\n" + text[b:]


def required_section(data, prefix):
    """The short 'set the required values' part of the quick start. It always ends with the link to the complete example."""
    env = pathlib.Path(data["env_file"]).name.replace(".example", "") if data.get("env_file") else ".env"
    pick = sorted([o for o in all_options(data) if o["required"] or o.get("first")], key=lambda o: not o["required"])
    out = []
    if pick:
        out += [f"Open `{env}` and set the values below. **Every other setting has a default** and can stay as it is.", "",
                "| Setting | Required? | Example | What to put there |", "|---|---|---|---|"]
        for o in pick:
            name = o["flag"] if o["as"] == "flag" else o["name"]
            out.append(f"| `{name}` | {'**required**' if o['required'] else 'recommended'} | `{o['example'] or 'true'}` | {cell(o['meaning'])} |")
        out.append("")
    else:
        out += [f"Nothing is required: **every setting has a default**, so you can start without editing `{env}`.", ""]
    out.append(f"The complete file with every setting, its default and what it changes: [Full `{env}` example]({prefix}configure.md#full-env-example).")
    return "\n".join(out)


def options_json(data):
    return json.dumps({"command": data.get("command", ""), "presets": [
        {k: p.get(k) for k in ("id", "title", "description", "set", "command")} for p in data["presets"]],
        "groups": [{"title": g["title"], "open": g is data["groups"][0], "options": [
            {k: o.get(k) for k in ("name", "type", "as", "flag", "required", "default", "example", "meaning", "enabled", "disabled", "requires", "needs", "creates", "conflicts")}
            for o in g["options"]]} for g in data["groups"]]}, indent=1, ensure_ascii=False) + "\n"


def targets(data):
    t = data.get("targets") or ["docs/configure.md"]
    return [(x, "docs/" if x.lower() == "readme.md" else "") for x in t]


def run(root, check):
    data = norm(load(root))
    errs = problems(root, data)
    todo = []
    for f, prefix in targets(data):
        p = root / f
        if not p.exists():
            errs.append(f"{f} does not exist (the generated section needs the markers {START[:20]}... and {END})"); continue
        body = section(root, data, prefix, configurator=(f != "README.md"))
        new = replace_section(p.read_text(encoding="utf-8"), body)
        if new is None:
            errs.append(f"{f} has no markers: add {START} and {END} where the section should go"); continue
        todo.append((p, new))
    qf = data.get("quickstart", "docs/quickstart.md")
    if (root / qf).exists():
        new = replace_section((root / qf).read_text(encoding="utf-8"), required_section(data, ""), RSTART, REND)
        if new is None:
            errs.append(f"{qf} has no markers: put {RSTART} and {REND} under the heading '## 2. Edit .env: set the required values'")
        else:
            todo.append((root / qf, new))
    todo.append((root / "docs/assets/options.json", options_json(data)))
    for p, new in todo:
        old = p.read_text(encoding="utf-8") if p.exists() else None
        if check and old != new:
            errs.append(f"{p.relative_to(root)} is out of date: run options-doc.py")
        elif not check and old != new and not [e for e in errs if "markers" in e]:
            p.parent.mkdir(parents=True, exist_ok=True); p.write_text(new, encoding="utf-8"); print("wrote", p.relative_to(root))
    for e in errs:
        print("PROBLEM", e)
    if not errs:
        print("OK    options.yml is consistent, files are up to date" if check else "OK")
    return 1 if errs else 0


def init(root):
    """Draft options.yml from a .env.example: groups from '# ---- Title ---' lines, meaning from the comment lines above a name."""
    ef = next((root / n for n in (".env.example", "env.example", ".env.sample") if (root / n).exists()), None)
    if not ef:
        sys.exit("no .env.example found; write docs/options.yml by hand (see the skill's templates/options.yml)")
    out = root / "docs" / "options.yml"
    if out.exists():
        sys.exit(f"{out} exists already")
    groups, cur, notes = [], None, []
    for line in ef.read_text(encoding="utf-8").splitlines():
        h = re.match(r"^#\s*-{2,}\s*(.+?)\s*-{2,}.*$", line)
        if h:
            cur = {"title": h.group(1).strip().capitalize(), "options": []}; groups.append(cur); notes = []; continue
        m = re.match(r"^(#?)\s*([A-Z][A-Z0-9_]*)=(.*)$", line)
        if m:
            if cur is None:
                cur = {"title": "Settings", "options": []}; groups.append(cur)
            val = m.group(3).strip()
            cur["options"].append({"name": m.group(2), "required": False, "default": val if not m.group(1) else "",
                                   "example": val or "TODO", "meaning": " ".join(notes) or "TODO: what this changes",
                                   "requires": [], "creates": [], "conflicts": []})
            notes = []
        elif line.startswith("#") and line.strip("# ").strip():
            notes.append(line.lstrip("# ").strip())
        else:
            notes = []
    doc = {"env_file": ef.name, "command": "TODO: the start command", "targets": ["docs/configure.md"], "groups": groups,
           "presets": [{"id": "default", "title": "Defaults", "description": "Nothing changed.", "set": {}}]}
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("# Draft from " + ef.name + ". Fill every TODO, add requires / creates / conflicts / needs, and enabled / disabled for toggles.\n"
                   + yaml.safe_dump(doc, sort_keys=False, allow_unicode=True, width=120), encoding="utf-8")
    print("wrote", out, "- fill in every TODO, then run the check")


if __name__ == "__main__":
    args = [a for a in sys.argv[1:] if not a.startswith("--")]
    root = pathlib.Path(args[0] if args else ".").resolve()
    if "--init" in sys.argv:
        init(root)
    else:
        sys.exit(run(root, "--check" in sys.argv))
