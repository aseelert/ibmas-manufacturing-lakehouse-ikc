#!/usr/bin/env python3
"""run_card.py - the "what will this run do" card for `bin/demo run-all` (read-only).

    run_card.py --use-case kafka --stages setup,upload,ingest,kafka --skipped docker:off,dbt:other-use-case \
                --options "--enable-governance" [--json]

Prints ONE compact card, only what is related to the chosen use case:

  RUN       use case, stages that run, stages left out and why, the options you gave
  INPUTS    the three values you type (WXD_OPENSHIFT_API / WXD_OC_USER / WXD_OC_PASSWORD) and which
            .env values the stage set needs: present, or "setup derives it"
  TARGETS   schemas it writes, where lineage goes (Manta / local Marquez / OpenShift Marquez, each
            probed: reachable or skipped with the reason) - for the stages that emit lineage only
  OPTIONAL  what is switched off and the flag that turns it on (governance, docker services)

Nothing is created or changed: file reads and bounded HTTP GETs through scripts/lib/health.py and the
repo's TLS trust (scripts/lib/tls.py). Exit 0 always; a missing REQUIRED value is shown, and the
real gate stays `bin/demo preflight` (run before this card).
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "scripts" / "setup"))
from lib import health, tls  # noqa: E402

import preflight as pf  # noqa: E402  (load_env, is_unset, BOOTSTRAP)

TIMEOUT = 5

# stage -> .env keys it needs. The BOOTSTRAP three are typed by the user; every other key is written by
# the setup stage (oc login -> CPD host, instance id, engine ids, object store, API key ...).
NEEDS: dict[str, list[str]] = {
    "setup": ["WXD_OPENSHIFT_API", "WXD_OC_USER", "WXD_OC_PASSWORD"],
    "upload": ["WXD_OBJECT_STORE_ENDPOINT", "WXD_OBJECT_STORE_ACCESS_KEY", "WXD_OBJECT_STORE_SECRET_KEY"],
    "ingest": ["WXD_CPD_HOST", "WXD_API_KEY", "WXD_INSTANCE_ID", "WXD_SPARK_ENGINE_ID"],
    "dbt": ["WXD_HOST", "WXD_PORT", "WXD_PRESTO_ENGINE_ID", "WXD_API_KEY", "WXD_USER", "WXD_INSTANCE_ID"],
    "spark": ["WXD_SPARK_APPLICATIONS_ENDPOINT", "WXD_INSTANCE_ID", "WXD_API_KEY", "WXD_SPARK_ENGINE_ID"],
    "kafka": ["WXD_API_KEY", "WXD_HOST", "WXD_SPARK_APPLICATIONS_ENDPOINT"],
    "governance": ["WXD_CPD_HOST", "WXD_API_KEY"],
    "catalog": ["WXD_CPD_HOST", "WXD_API_KEY", "WXD_CPD_PASSWORD"],
    "reporting": ["WXD_CPD_HOST", "WXD_API_KEY"],
}
SCHEMAS = {"dbt": "WXD_SCHEMA:dbt_lh", "spark": "WXD_SPARK_SCHEMA:spark_lh", "kafka": "WXD_KAFKA_MERGE_SCHEMA:kafka_lh"}
LINEAGE_STAGES = {"dbt", "spark", "kafka"}          # the stages that send OpenLineage events
OFF_BY_DEFAULT = {
    "governance": "--enable-governance", "catalog": "--enable-governance", "reporting": "--enable-governance",
    "docker": "--enable-docker[=metabase,marquez,openmetadata]",
}


def _probe(url: str, path: str, verify) -> tuple[bool, str]:
    p = health.http_probe(url.rstrip("/") + path, timeout=TIMEOUT, verify=verify)
    if p.status == 200:
        return True, "reachable"
    if p.status == -1:
        return False, "TLS check failed"
    return False, f"unreachable ({p.status or 'no answer'})"


def lineage_targets(env: dict[str, str], use_case: str, verify) -> list[dict]:
    """Every OpenLineage target for this use case with its probe result. Mirrors the senders:
    dbt and the Kafka events run on the workstation (all three); Spark runs in pods (Manta + OCP Marquez)."""
    rows: list[dict] = []
    manta = env.get("OPENLINEAGE_MANTA_URL", "").rstrip("/")
    local = env.get("OPENLINEAGE_URL", "").rstrip("/")
    ocp = env.get("OPENLINEAGE_OCP_URL", "").rstrip("/")
    if not ocp and env.get("WXD_CPD_HOST", "") and "." in env["WXD_CPD_HOST"]:
        ocp = "https://marquez-api." + env["WXD_CPD_HOST"].split(".", 1)[1]
    pods = use_case == "spark"        # the Spark job itself; the Kafka events and dbt run here
    if manta:
        ok, why = _probe(manta, "/gov_lineage/v2/scanner-service/api/docs/static/index.html", verify)
        rows.append({"target": "Manta (CPD)", "url": manta, "ok": ok, "why": why, "used": ok})
    else:
        rows.append({"target": "Manta (CPD)", "url": "", "ok": False, "why": "OPENLINEAGE_MANTA_URL not set", "used": False})
    if local:
        ok, why = _probe(local, "/api/v1/namespaces", verify)
        if pods:
            rows.append({"target": "Marquez local (Docker)", "url": local, "ok": ok, "used": False,
                         "why": "a Spark pod cannot reach a workstation address"})
        else:
            rows.append({"target": "Marquez local (Docker)", "url": local, "ok": ok, "why": why, "used": ok})
    if ocp:
        ok, why = _probe(ocp, "/api/v1/namespaces", verify)
        rows.append({"target": "Marquez OpenShift", "url": ocp, "ok": ok, "used": ok,
                     "why": why if ok else why + " - docker/ocp/install-marquez-ocp.sh installs it"})
    return rows


def build(args) -> dict:
    env = pf.load_env(ROOT / ".env")
    os.environ.update({k: v for k, v in env.items() if k not in os.environ})
    stages = [s for s in args.stages.split(",") if s]
    skipped = [x.split(":", 1) for x in args.skipped.split(",") if x]
    uc = args.use_case

    # INPUTS: typed vs derived vs missing
    typed = [(k, "set" if not pf.is_unset(env.get(k, "")) else "missing") for k in pf.BOOTSTRAP]
    need: list[str] = []
    for st in stages:
        for k in NEEDS.get(st, []):
            if k not in pf.BOOTSTRAP and k not in need:
                need.append(k)
    derived = [(k, "set" if not pf.is_unset(env.get(k, "")) else "setup") for k in need]
    in_run_setup = "setup" in stages
    missing_after = [k for k, st in derived if st == "setup" and not in_run_setup]

    # TARGETS
    prefix, default = SCHEMAS.get(uc, SCHEMAS["dbt"]).split(":")
    base = env.get(prefix, "") or default
    schemas = [f"{base}_0{i}_{n}" for i, n in ((1, "raw"), (2, "bronze"), (3, "silver"), (4, "gold"))]
    if uc == "kafka":
        schemas = schemas[1:]
    lineage: list[dict] = []
    if LINEAGE_STAGES & set(stages):
        lineage = lineage_targets(env, uc, tls.verify(label="run-card"))

    off, seen_flags = [], set()
    for st, flag in OFF_BY_DEFAULT.items():
        if st in stages or flag in seen_flags:      # it runs, or the same flag was already listed
            continue
        seen_flags.add(flag)
        names = [x for x, f in OFF_BY_DEFAULT.items() if f == flag and x not in stages]
        off.append(("+".join(names), flag))
    return {"use_case": uc, "stages": stages, "skipped": skipped, "options": args.options,
            "typed": typed, "derived": derived, "setup_in_run": in_run_setup, "missing_after": missing_after,
            "schemas": schemas, "lineage": lineage, "off": off}


def render(c: dict) -> str:
    asc = bool(os.environ.get("DEMO_ASCII"))
    ok_, no_, dot, arr = ("OK", "--", "..", "->") if asc else ("✓", "✗", "·", "→")
    out: list[str] = []
    w = out.append
    bar = "─" * 70
    w("")
    w(f"  RUN  {c['use_case']}   {f' {arr} '.join(c['stages'])}")
    if c["options"]:
        w(f"       options: {c['options']}")
    for st, why in c["skipped"]:
        w(f"       {dot} {st:<11} left out ({why})")
    w("  " + bar)

    w("  INPUTS")
    t = "  ".join(f"{k.replace('WXD_', '').lower()} {ok_ if s == 'set' else no_}" for k, s in c["typed"])
    w(f"       you type   {t}")
    if all(s == "set" for _, s in c["typed"]):
        n_set = sum(1 for _, s in c["derived"] if s == "set")
        n_setup = sum(1 for _, s in c["derived"] if s == "setup")
        w(f"       from .env  {n_set} of {len(c['derived'])} needed values present"
          + (f"; {n_setup} written by the setup stage: " + ", ".join(k for k, s in c["derived"] if s == "setup")
             if n_setup and c["setup_in_run"] else ""))
        if c["missing_after"]:
            w(f"       {no_} missing and setup is not in this run: {', '.join(c['missing_after'])}"
              f"  -> bin/demo run-all --from setup")
    else:
        w(f"       {no_} set the missing ones in .env (everything else is fetched by the setup stage)")
    w("  " + bar)

    w("  WRITES  " + ", ".join(c["schemas"]))
    if c["lineage"]:
        w("  LINEAGE (sent to every target that answers; the rest is skipped)")
        for r in c["lineage"]:
            mark = ok_ if r["used"] else dot
            note = r["why"] if not r["used"] or not r["ok"] else "will receive events"
            w(f"       {mark} {r['target']:<24} {note}")
    w("  " + bar)
    if c["off"]:
        w("  OFF     " + "   ".join(f"{st} ({flag})" for st, flag in c["off"]))
    return "\n".join(out)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--use-case", default="dbt", choices=("dbt", "spark", "kafka"))
    ap.add_argument("--stages", required=True, help="comma list of the stages that will run")
    ap.add_argument("--skipped", default="", help="comma list of stage:reason")
    ap.add_argument("--options", default="", help="the options the user gave, for display")
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)
    card = build(args)
    if args.json:
        print(json.dumps(card, indent=2))
    else:
        print(render(card), file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
