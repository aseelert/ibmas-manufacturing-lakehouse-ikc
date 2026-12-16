#!/usr/bin/env python3
# =============================================================================
#  check_mcp_cluster.py — which cluster is each MCP server actually talking to?
#
#  MCP servers carry their own endpoint and their own credentials, baked into
#  .bob/mcp.json and .claude/.mcp.json (DI_SERVICE_URL, DI_APIKEY, CPD_ENDPOINT,
#  CPD_PASSWORD). Nothing links them to .env. So an MCP tool can read and WRITE
#  governance artifacts on a completely different instance from the one every
#  script in this repo is talking to, and nothing in the output would say so —
#  the import "succeeds", the artifacts are just somewhere else.
#
#  We deliberately keep SEVERAL clusters configured at once:
#
#      …-chemnitz   CPD on example.com   (this repo's cluster)
#      …-toronto    watsonx.data Intelligence SaaS, ca-tor
#      …-dach       CPD on the DACH TechZone cluster
#
#  so "a server whose host differs from .env" is NOT drift — it is the point.
#  What matters is that the naming makes the target obvious and that the .env
#  cluster is actually represented. This script therefore checks:
#
#    * at least one cluster-bound server matches .env → those are the ACTIVE ones
#      (several different servers on the active cluster is normal — a docs
#      retriever and the intelligence API both belong there)
#    * every cluster-bound server carries a site suffix, so nobody has to read a
#      URL to know which cluster a tool call lands on
#    * a site label never maps to two hosts, and a host never hides behind two
#      different site labels
#    * the same server does not carry different credentials in the two config
#      files — whichever client loads first would silently decide who you are
#    * every ACTIVE server's credentials actually match .env. Cross-file
#      agreement is not enough: a stale password identical in both files passes
#      every other check and still authenticates as nobody. That happened here —
#      watsonxdata-documents carried a password .env had rotated away from, and
#      the server had been failing 401 silently.
#
#  **.env wins.** WXD_CPD_HOST is the single source of truth for which cluster
#  this repo operates on. When a config disagrees, the config is wrong — fix the
#  config, never the .env, and never "the MCP one works, use that".
#
#  Usage
#  -----
#    bin/demo mcp-check           # report, non-zero exit on a real problem
#    bin/demo mcp-check --quiet   # only complain
#    bin/demo mcp-check --fix     # sync the ACTIVE server's credentials from .env
# =============================================================================
"""Verify the MCP servers are unambiguous and that one of them matches .env."""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from urllib.parse import urlparse

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # -> scripts/

from lib import progress  # noqa: E402

REPO = Path(__file__).resolve().parents[2]
SRC = "mcp-check"

CONFIG_FILES = [
    REPO / ".bob" / "mcp.json",
    REPO / ".claude" / ".mcp.json",
    REPO / ".mcp.json",
]

# Which client actually reads which file. Printed next to each path because
# getting this wrong is silent: Claude Code reads <repo>/.mcp.json and ignores
# .claude/.mcp.json entirely, so a correct config in the wrong file looks fine
# in every check while the servers never load.
CONFIG_CLIENTS = {
    ".bob/mcp.json":       "Bob",
    ".claude/.mcp.json":   "not read by Claude Code — see .mcp.json",
    ".mcp.json":           "Claude Code",
}

# Different IBM MCP servers spell the endpoint differently; all are checked.
HOST_KEYS = ("DI_SERVICE_URL", "CPD_ENDPOINT", "CPD_URL", "WXD_CPD_HOST",
             "WATSONX_DATA_BASE_URL", "SERVICE_URL", "LH_HOST")
# Credential keys — compared for drift, never printed.
SECRET_KEYS = ("DI_APIKEY", "CPD_PASSWORD", "CPD_APIKEY", "API_KEY", "APIKEY")

# For a server on the .env cluster, each of these must equal the named .env
# value. An MCP server holds its own copy, so a credential rotated in .env
# leaves the copy behind and the server quietly starts failing to authenticate.
ENV_BOUND = {
    "DI_APIKEY": "WXD_API_KEY",
    "CPD_APIKEY": "WXD_API_KEY",
    "CPD_PASSWORD": "WXD_CPD_PASSWORD",
    "DI_USERNAME": "WXD_CPD_USERNAME",
    "CPD_USERNAME": "WXD_CPD_USERNAME",
}

# The site suffixes expected on a cluster-bound server name. Extend when a new
# cluster joins; the point is that the set is explicit rather than inferred.
KNOWN_SITES = ("chemnitz", "toronto", "dach")

# A host that is still a template rather than a real endpoint.
PLACEHOLDER = re.compile(r"(REPLACE|CHANGE|EXAMPLE|TODO|<|>|\bxxx\b)", re.I)


def host_of(value: str) -> str:
    """Bare hostname from a URL or a bare host, lowercased."""
    value = (value or "").strip()
    if not value:
        return ""
    if "://" in value:
        return (urlparse(value).hostname or "").lower()
    return value.split("/")[0].lower()


def site_of(server_name: str) -> str:
    """The site suffix in a server name: 'intelligence-chemnitz' → 'chemnitz'."""
    lowered = server_name.lower()
    for site in KNOWN_SITES:
        if lowered.endswith(f"-{site}") or f"-{site}-" in lowered:
            return site
    return ""


def read_env(key: str) -> str:
    """One value out of .env, without importing dotenv or parsing everything."""
    env = REPO / ".env"
    if not env.is_file():
        raise SystemExit(f" [FAIL] {env} not found — run bin/demo setup first")
    for line in env.read_text().splitlines():
        line = line.strip()
        if line.removeprefix("export ").lstrip().startswith(f"{key}="):
            # The same rules as python-dotenv: a quoted value is unwrapped (a `#` inside
            # it is kept); otherwise only a `#` after whitespace starts a comment — a
            # password may contain `#` (prepare_env writes such a value single-quoted).
            value = line.split("=", 1)[1].strip()
            end = value.find(value[0], 1) if value[:1] in ("'", '"') else -1
            return value[1:end] if end > 0 else re.split(r"\s+#", value, maxsplit=1)[0].strip()
    return ""


def scan(path: Path) -> list[dict]:
    """Every server in one config file, as flat rows the checks can compare.

    An unparseable file becomes a single row carrying the error rather than an
    exception: one broken config must not hide the servers defined in the other
    files, since a half-checked MCP setup is the state this script exists to
    catch.
    """
    try:
        cfg = json.loads(path.read_text())
    except json.JSONDecodeError as exc:
        return [{"server": "(unparseable)", "file": path, "error": str(exc)}]
    out = []
    for name, spec in (cfg.get("mcpServers") or {}).items():
        env = spec.get("env") or {}
        raw = next((env[k] for k in HOST_KEYS if env.get(k)), "")
        out.append({
            "server": name,
            "file": path,
            "host": host_of(raw),
            "placeholder": bool(raw and PLACEHOLDER.search(str(raw))),
            "site": site_of(name),
            "secrets": {k: v for k, v in env.items()
                        if any(s in k.upper() for s in SECRET_KEYS) and v},
            "env": env,
            "disabled": bool(spec.get("disabled")),
        })
    return out


def apply_fix(path: Path, expected_host: str, api_key: str,
              password: str, username: str) -> list[str]:
    """Sync credentials on the server that matches .env — and only that one.

    The other clusters are legitimate and their credentials are none of .env's
    business, so they are left alone. This never repoints a host: a server named
    for another site and pointing at that site is correct, and rewriting it would
    quietly destroy the multi-cluster setup.
    """
    cfg = json.loads(path.read_text())
    changed: list[str] = []
    for name, spec in (cfg.get("mcpServers") or {}).items():
        env = spec.get("env") or {}
        raw = next((env[k] for k in HOST_KEYS if env.get(k)), "")
        if host_of(raw) != expected_host:
            continue
        for key, val in (("DI_APIKEY", api_key), ("CPD_APIKEY", api_key),
                         ("CPD_PASSWORD", password), ("DI_USERNAME", username),
                         ("CPD_USERNAME", username)):
            if key in env and val and env[key] != val:
                env[key] = val
                changed.append(f"{name}.{key}")
    if changed:
        path.write_text(json.dumps(cfg, indent=2) + "\n")
    return changed


def main(argv: list[str] | None = None) -> int:
    """Report — or repair — which cluster each MCP server points at.

    Exit 1 means a real ambiguity, not a difference: several clusters configured
    at once is the intended state, so the failures are the ones where a tool call
    could land somewhere other than the name says, or where the active server
    would authenticate with a credential .env no longer holds.
    """
    ap = argparse.ArgumentParser(
        description="Verify the MCP servers are unambiguous and that one matches .env.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=".env (WXD_CPD_HOST) is the source of truth. Fix the config, never .env.",
    )
    ap.add_argument("--quiet", action="store_true",
                    help="print nothing unless something is wrong")
    ap.add_argument("--fix", action="store_true",
                    help="sync the ACTIVE server's credentials from .env")
    args = ap.parse_args(argv)

    expected = host_of(read_env("WXD_CPD_HOST"))
    if not expected:
        raise SystemExit(" [FAIL] WXD_CPD_HOST is not set in .env")

    if args.fix:
        api_key, password = read_env("WXD_API_KEY"), read_env("WXD_CPD_PASSWORD")
        username = read_env("WXD_CPD_USERNAME") or "cpadmin"
        progress.banner("MCP credential sync — .env wins",
                        [("Active host", expected)])
        total = 0
        for path in CONFIG_FILES:
            if not path.is_file():
                continue
            changed = apply_fix(path, expected, api_key, password, username)
            total += len(changed)
            progress.detail(SRC, f"{path.relative_to(REPO)}: "
                            + (", ".join(changed) if changed else "already correct"),
                            "OK" if changed else "SKIP")
        progress.summary(SRC, [
            ("Rewritten", f"{total} value(s)"),
            ("Next", "restart the MCP clients — configs are read at startup"
                     if total else "nothing to change"),
        ], ok=True)
        return 0

    rows: list[dict] = []
    for path in CONFIG_FILES:
        if path.is_file():
            rows.extend(scan(path))
    if not rows:
        progress.detail(SRC, "no MCP servers configured — nothing to check", "WARN")
        return 0

    problems: list[str] = []
    if not args.quiet:
        progress.banner("MCP cluster check", [(".env WXD_CPD_HOST", expected)])

    for path in CONFIG_FILES:
        here = [r for r in rows if r.get("file") == path]
        if not here:
            continue
        if not args.quiet:
            rel = str(path.relative_to(REPO))
            client = CONFIG_CLIENTS.get(rel)
            progress.detail(SRC, rel + (f"   ({client})" if client else ""))
        for r in here:
            if r.get("error"):
                problems.append(f"{path.name}: not valid JSON — {r['error']}")
                continue
            name = r["server"]
            if not r["host"]:
                if not args.quiet:
                    how = "follows .env" if r["site"] else "not cluster-bound"
                    tag = f"  [{r['site']}]" if r["site"] else ""
                    progress.detail(SRC, f"  {name:34} {how}{tag}", "--")
                continue
            if r["placeholder"]:
                if not args.quiet:
                    progress.detail(SRC, f"  {name:34} {r['host']}", "tmpl")
                continue
            mark = "ACTIVE" if r["host"] == expected else "--"
            tag = f"  [{r['site']}]" if r["site"] else "  [NO SITE SUFFIX]"
            dis = "  [disabled]" if r["disabled"] else ""
            if not args.quiet:
                progress.detail(SRC, f"  {name:34} {r['host']}{tag}{dis}", mark)
            if not r["site"]:
                problems.append(
                    f"{name} has no site suffix — name it <server>-<site> (one "
                    f"of {', '.join(KNOWN_SITES)}) so a tool call's target is "
                    f"obvious from the name alone")

    real = [r for r in rows if r.get("host") and not r["placeholder"]]
    active = {r["server"] for r in real if r["host"] == expected}

    # A server that carries no endpoint of its own reads .env at launch, so it
    # targets the .env cluster *by construction* — it cannot point anywhere
    # else, and there is no credential copy in the config to go stale. Both
    # -chemnitz servers are like this since the launcher moved to scripts/mcp.
    # Whether such a server's LABEL is still honest is the separate check below.
    active |= {r["server"] for r in rows
               if not r.get("error") and not r.get("host") and r.get("site")}

    # Which site label the .env cluster currently answers to.
    active_site = {r["site"] for r in real if r["host"] == expected and r["site"]}

    # A server with a site suffix but no endpoint of its own reads .env at
    # runtime — ibm-watsonx-data-lakehouse-chemnitz does. That makes it immune
    # to credential drift, but NOT to its own label: repoint .env at another
    # cluster and a tool still called "-chemnitz" quietly queries that one,
    # which is the exact ambiguity the suffixes exist to prevent.
    for r in rows:
        if r.get("error") or r.get("host") or not r.get("site"):
            continue
        if active_site and r["site"] not in active_site:
            problems.append(
                f"{r['server']} follows .env but is labelled '{r['site']}', "
                f"while .env now points at '{'/'.join(sorted(active_site))}' — "
                f"rename it, or point .env back")

    # Several *different* servers on the active cluster is normal and expected —
    # a docs retriever and the intelligence API both belong there. What would be
    # wrong is none of them being there at all.
    if not active:
        problems.append(
            f"no MCP server targets {expected} (the .env cluster) — MCP tools "
            f"would operate on a different instance than every script here")

    # One site can legitimately carry several *different services* on different
    # hosts — Data Intelligence SaaS and the watsonx.data lakehouse are separate
    # products with separate endpoints in the same region. So the invariant is
    # per server FAMILY (the name with its site suffix stripped), not per site:
    # the same server must not mean two hosts for one site.
    by_family: dict[tuple[str, str], set[str]] = {}
    by_host: dict[str, set[str]] = {}
    for r in real:
        if not r["site"]:
            continue
        family = r["server"].lower().replace(f"-{r['site']}", "")
        by_family.setdefault((family, r["site"]), set()).add(r["host"])
        by_host.setdefault(r["host"], set()).add(r["site"])
    for (family, site), hosts in by_family.items():
        if len(hosts) > 1:
            problems.append(f"'{family}' at site '{site}' maps to several "
                            f"hosts: " + ", ".join(sorted(hosts)))
    # A single host under two site labels is always wrong — the label is then
    # telling you something untrue about where a call lands.
    for host, sites in by_host.items():
        if len(sites) > 1:
            problems.append(f"host {host} is labelled as several sites: "
                            + ", ".join(sorted(sites)))

    # An ACTIVE server must carry the credentials .env holds. This is the check
    # that catches a rotated secret: the two config files can agree perfectly
    # with each other and still both be stale.
    env_vals = {k: read_env(k) for k in set(ENV_BOUND.values())}
    for r in real:
        if r["host"] != expected:
            continue  # another cluster's credentials are not .env's business
        for key, env_key in ENV_BOUND.items():
            have, want = r["env"].get(key), env_vals.get(env_key)
            if have and want and have != want:
                problems.append(
                    f"{r['server']}.{key} does not match {env_key} in .env — "
                    f"the server authenticates with a stale credential. "
                    f"Run: bin/demo mcp-check --fix")

    # Same server, different credentials across the two config files.
    creds: dict[str, tuple[str, str]] = {}
    for r in real:
        for key, val in r.get("secrets", {}).items():
            k = f"{r['server']}.{key}"
            prev = creds.get(k)
            if prev and prev[0] != val:
                problems.append(
                    f"{k} differs between {prev[1]} and {r['file'].name} — the "
                    f"two clients authenticate as different credentials")
            creds[k] = (val, r["file"].name)

    problems = list(dict.fromkeys(problems))
    if problems:
        for problem in problems:
            progress.detail(SRC, problem, "FAIL")
        progress.summary(SRC, [
            ("Problems", len(problems)),
            ("Rule", ".env decides which cluster this repo uses"),
            ("Fix", "change the MCP config to match .env, never the reverse"),
        ], ok=False)
        return 1

    if not args.quiet:
        others = sorted({r["site"] or r["server"] for r in real
                         if r["host"] != expected})
        progress.summary(SRC, [
            ("Active", f"{', '.join(sorted(active))} → {expected}"),
            ("Also configured", ", ".join(others) if others else "(none)"),
        ], ok=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
