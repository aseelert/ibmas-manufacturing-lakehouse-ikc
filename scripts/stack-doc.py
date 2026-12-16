#!/usr/bin/env python3
"""Two sections every site must have, written from one file, docs/stack.yml:

  1. "The products in short" on docs/index.md (between the products markers): for every product the project uses, what it is in plain words
     for a first-time reader, what it does HERE, and a link to its official documentation. A reader who has never seen the stack must know
     what each name is and where to read more.
  2. "Tested stack" on docs/requirements.md (between the tested-stack markers): EXACTLY what the instructions were tested on: the computer,
     the container runtime and the resources given to it, the external platform with its version, every container image with its tag
     (read from the compose files), and the pinned tools (read from requirements files).

    python3 <skill>/scripts/stack-doc.py [repo]            # write both sections
    python3 <skill>/scripts/stack-doc.py [repo] --check    # exit 1 when a section is out of date or stack.yml is incomplete
    python3 <skill>/scripts/stack-doc.py [repo] --collect  # measure THIS computer (model, chip, memory, OS, Docker/OrbStack) into stack.yml

docs/stack.yml:
    products:
      - name: IBM watsonx.data
        aliases: [watsonx.data]            # other spellings the lint looks for when it checks that pages link the product
        what: "A lakehouse: ..."           # plain words for a newcomer, 1 to 3 sentences
        role: "Stores the Iceberg tables and runs the Presto and Spark engines."
        docs: https://www.ibm.com/docs/en/watsonx/watsonxdata/   # the official documentation page
        version: "2.x"                     # optional
    tested:
      date: 2026-12-16
      host: {computer: ..., processor: ..., memory: ..., os: ...}        # written by --collect, then reviewed
      runtime: {name: ..., docker: ..., compose: ..., resources: ...}    # written by --collect (Docker), resources you give Docker by hand
      external: [{name: ..., version: ..., role: ..., docs: ...}]        # platforms the repository does not start
      compose_files: [docker-compose.yml]  # every `image:` is listed with its tag; ${VAR:-default} is resolved from env_file
      requirements: [requirements.txt]     # pinned tools
      env_file: .env.example
      extra: [{name: ..., version: ...}]   # anything else that matters (CLI versions...)
Only the computer details a reader needs are collected: no host name, no serial number, no user name."""
import pathlib
import platform
import re
import subprocess
import sys

try:
    import yaml
except ImportError:
    sys.exit("PyYAML is missing: pip install pyyaml")

PSTART = "<!-- products:start (written by scripts/stack-doc.py, do not edit by hand) -->"
PEND = "<!-- products:end -->"
TSTART = "<!-- tested-stack:start (written by scripts/stack-doc.py, do not edit by hand) -->"
TEND = "<!-- tested-stack:end -->"


def cell(t):
    return str(t if t is not None else "").replace("|", "\\|").replace("\n", " ").strip()


def load(root):
    f = root / "docs" / "stack.yml"
    if not f.exists():
        sys.exit(f"{f} not found: copy templates/stack.yml from the skill and fill it in")
    return yaml.safe_load(f.read_text(encoding="utf-8")) or {}


def sh(*cmd):
    try:
        return subprocess.run(cmd, capture_output=True, text=True, timeout=20).stdout.strip()
    except Exception:
        return ""


def collect():
    """Measure this computer. No host name, serial number or user name."""
    host, rt = {}, {}
    if sys.platform == "darwin":
        hw = sh("system_profiler", "SPHardwareDataType")
        g = lambda k: (re.search(rf"^\s*{k}:\s*(.+)$", hw, re.M) or [None, ""])[1].strip()
        name, ident, chip, mem, cores = g("Model Name"), g("Model Identifier"), g("Chip"), g("Memory"), g("Total Number of Cores")
        host["computer"] = f"{name} ({ident})".strip()
        host["processor"] = f"{chip}, {cores}".strip(", ") if cores else chip
        host["memory"] = mem
        host["os"] = f"macOS {sh('sw_vers', '-productVersion')} ({platform.machine()})"
    else:
        cpu = re.search(r"model name\s*:\s*(.+)", pathlib.Path("/proc/cpuinfo").read_text()) if pathlib.Path("/proc/cpuinfo").exists() else None
        memk = re.search(r"MemTotal:\s+(\d+) kB", pathlib.Path("/proc/meminfo").read_text()) if pathlib.Path("/proc/meminfo").exists() else None
        host["computer"] = platform.node() and "Linux computer"
        host["processor"] = (cpu.group(1).strip() if cpu else platform.processor()) + f", {sh('nproc')} threads"
        host["memory"] = f"{round(int(memk.group(1)) / 1024 / 1024)} GB" if memk else ""
        host["os"] = f"{platform.system()} {platform.release()} ({platform.machine()})"
    ver = sh("docker", "version", "--format", "{{.Server.Version}}")
    info = sh("docker", "info", "--format", "{{.OperatingSystem}}|{{.NCPU}}|{{.MemTotal}}")
    if ver:
        osname, ncpu, mem = (info.split("|") + ["", "", ""])[:3]
        rt = {"name": osname or "Docker", "docker": ver, "compose": sh("docker", "compose", "version", "--short"),
              "resources": f"{ncpu} CPUs and {round(int(mem) / 1024 ** 3)} GB memory available to containers" if ncpu and mem.isdigit() else ""}
    return host, rt


def resolve(value, env):
    return re.sub(r"\$\{(\w+)(?::?-([^}]*))?\}", lambda m: env.get(m.group(1), m.group(2) if m.group(2) is not None else m.group(0)), str(value))


def parse_env(path):
    out = {}
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            m = re.match(r"^\s*#?\s*([A-Z][A-Z0-9_]*)=(.*)$", line)
            if m:
                val = m.group(2).strip()
                if not val.startswith(("'", '"')):
                    val = re.sub(r"\s+#.*$", "", val)          # an inline comment is not part of the value
                out.setdefault(m.group(1), val)
    return out


def images(root, t, env):
    rows = []
    for cf in t.get("compose_files") or []:
        p = root / cf
        if not p.exists():
            continue
        try:
            doc = yaml.safe_load(p.read_text(encoding="utf-8")) or {}
        except yaml.YAMLError:
            continue
        for svc, spec in (doc.get("services") or {}).items():
            img = (spec or {}).get("image")
            if img:
                img = resolve(img, env)
                name, _, tag = img.rpartition(":") if re.search(r":[^/]+$", img) else (img, "", "latest")
                rows.append((svc, name or img, tag or "latest", cf))
    return rows


def pins(root, t):
    rows = []
    for rf in t.get("requirements") or []:
        p = root / rf
        if p.exists():
            for line in p.read_text(encoding="utf-8").splitlines():
                m = re.match(r"^\s*([A-Za-z0-9_.\-\[\]]+)\s*(==|>=|~=|<=|<|>)\s*([\w.*+\-]+)", line)
                if m:
                    rows.append((m.group(1), m.group(2) + m.group(3), rf))
    return rows


def products_section(d):
    out = ["Short briefings on every product in this project, for readers who meet them for the first time. Each name links to its official documentation.", "",
           "| Product | What it is | What it does here | Official documentation |", "|---|---|---|---|"]
    for p in d.get("products") or []:
        v = f" {p['version']}" if p.get("version") else ""
        out.append(f"| **{cell(p['name'])}**{cell(v)} | {cell(p.get('what'))} | {cell(p.get('role'))} | [{cell(p['name'])} docs]({p['docs']}) |")
    return "\n".join(out)


def tested_section(root, d):
    t = d.get("tested") or {}
    env = parse_env(root / t.get("env_file", ".env.example"))
    out = [f"This is exactly what the instructions were run and checked on (tested {t.get('date', 'date missing')}). If your setup differs, expect small differences.", ""]
    h = t.get("host") or {}
    out += ["### The computer", "", "The container parts ran on this computer.", "", "| | |", "|---|---|"]
    for label, k in (("Computer", "computer"), ("Processor", "processor"), ("Memory", "memory"), ("Operating system", "os")):
        out.append(f"| {label} | {cell(h.get(k))} |")
    r = t.get("runtime") or {}
    if r:
        out += ["", "### Container runtime", "", "The runtime, its version, and what it gave to the containers.", "", "| | |", "|---|---|",
                f"| Runtime | {cell(r.get('name'))} |", f"| Docker engine | {cell(r.get('docker'))} |", f"| Docker Compose | {cell(r.get('compose'))} |",
                f"| Resources for containers | {cell(r.get('resources'))} |"]
    ext = t.get("external") or []
    if ext:
        out += ["", "### Platform the project does not start", "", "These run outside the project; their version matters.", "",
                "| Platform | Version | Role | Documentation |", "|---|---|---|---|"]
        for e in ext:
            out.append(f"| {cell(e['name'])} | {cell(e.get('version'))} | {cell(e.get('role'))} | [docs]({e['docs']}) |" if e.get("docs") else
                       f"| {cell(e['name'])} | {cell(e.get('version'))} | {cell(e.get('role'))} | |")
    im = images(root, t, env)
    if im:
        out += ["", "### Images that run", "", "Every container image with the tag the project pins, read from the compose files.", "",
                "| Service | Image | Tag | Defined in |", "|---|---|---|---|"]
        out += [f"| `{s}` | `{n}` | `{tg}` | `{cf}` |" for s, n, tg, cf in im]
    pn = pins(root, t)
    ex = t.get("extra") or []
    if pn or ex:
        out += ["", "### Tools and libraries", "", "The pinned versions of the tools that run on the host.", "", "| Tool | Version | Defined in |", "|---|---|---|"]
        out += [f"| {cell(n)} | `{v}` | `{f}` |" for n, v, f in pn]
        out += [f"| {cell(e['name'])} | {cell(e.get('version'))} | stated by the author |" for e in ex]
    return "\n".join(out)


def problems(d):
    e = []
    for p in d.get("products") or []:
        for k in ("name", "what", "role", "docs"):
            if not p.get(k):
                e.append(f"product {p.get('name', '?')}: '{k}' is missing")
        if p.get("docs") and not str(p["docs"]).startswith("https://"):
            e.append(f"product {p.get('name')}: docs must be an https:// link to the official documentation")
    if not d.get("products"):
        e.append("products: list every product the project uses")
    t = d.get("tested") or {}
    h = t.get("host") or {}
    for k in ("computer", "processor", "memory", "os"):
        if not h.get(k):
            e.append(f"tested.host.{k} is missing: run stack-doc.py --collect on the computer the project was tested on")
    if not t.get("date"):
        e.append("tested.date is missing")
    if not (t.get("compose_files") or t.get("external")):
        e.append("tested: list compose_files and/or external platforms, so the stack is stated exactly")
    return e


def replace(text, body, a, b):
    i, j = text.find(a), text.find(b)
    return None if i < 0 or j < 0 else text[:i] + a + "\n" + body + "\n" + text[j:]


def main():
    args = [x for x in sys.argv[1:] if not x.startswith("--")]
    root = pathlib.Path(args[0] if args else ".").resolve()
    if "--collect" in sys.argv:
        f = root / "docs" / "stack.yml"
        d = yaml.safe_load(f.read_text(encoding="utf-8")) if f.exists() else {}
        d = d or {}
        host, rt = collect()
        t = d.setdefault("tested", {})
        t["host"], t["runtime"] = host, {**(t.get("runtime") or {}), **rt}
        t["date"] = __import__("datetime").date.today().isoformat()      # the date of the measurement
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text(yaml.safe_dump(d, sort_keys=False, allow_unicode=True, width=130), encoding="utf-8")
        print("measured this computer into", f, "\n ", host, "\n ", rt)
        return 0
    check = "--check" in sys.argv
    d = load(root)
    errs = problems(d)
    todo = []
    for rel, a, b, body in (("docs/index.md", PSTART, PEND, products_section(d)), ("docs/requirements.md", TSTART, TEND, tested_section(root, d))):
        p = root / rel
        if not p.exists():
            errs.append(f"{rel} does not exist"); continue
        new = replace(p.read_text(encoding="utf-8"), body, a, b)
        if new is None:
            errs.append(f"{rel} has no markers: add {a} and {b}"); continue
        todo.append((p, new))
    for p, new in todo:
        old = p.read_text(encoding="utf-8")
        if check and old != new:
            errs.append(f"{p.relative_to(root)} is out of date: run stack-doc.py")
        elif not check and old != new and not [e for e in errs if "markers" in e]:
            p.write_text(new, encoding="utf-8"); print("wrote", p.relative_to(root))
    for e in errs:
        print("PROBLEM", e)
    if not errs:
        print("OK    stack.yml is complete, sections are up to date" if check else "OK")
    return 1 if errs else 0


if __name__ == "__main__":
    sys.exit(main())
