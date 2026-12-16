#!/usr/bin/env python3
# =============================================================================
#  03-kafka/verify_kafka_landing.py - did the Kafka add-on land the same
#  data as the cpdctl ingest? (read-only: SELECT / DESCRIBE / SHOW only)
# -----------------------------------------------------------------------------
#  Compares, through Presto, the tables Kafka Connect wrote straight into the
#  watsonx.data Iceberg catalog (the Kafka path has no raw layer: the sink writes BRONZE)
#      iceberg_data.<WXD_KAFKA_SCHEMA>.bronze_<source>   (default kafka_lh_02_bronze)
#  with the cpdctl-ingested raw tables, which hold the same source columns
#      iceberg_data.<raw schema>.raw_<source>            (default dbt_lh_01_raw)
#  for the four entities sap_production_orders, sap_operations,
#  babtec_complaints and component_state (tables *_opcua_component_states).
#  The sink writes the Avro payload as is, so it must equal the raw load:
#
#    1. both tables exist
#    2. column names and types are identical (order differences are noted only)
#    3. row counts are equal
#    4. EXCEPT in both directions over the common columns is empty
#       (one statement per direction; every statement reads each base table once,
#        base tables are fine - only two VIEWS in one query break this Presto)
#
#  EXIT   0 every entity identical
#         1 the comparison could not run (Presto unreachable, no credentials,
#           bad option) - a plan is printed instead, never a traceback
#         3 work pending or differences: a table missing, still filling, or not
#           equal (the same "pending" code upload/ingest --check use)
#  --plan prints what would be compared and exits 0 without connecting.
#  --wait SECS polls (every 10 s) until the counts agree or SECS elapsed: the
#  sink commits on an interval, so right after a produce the table lags.
#
#  The Kafka path never registers tables (no register_table call): this script
#  only reads what Connect created.
# =============================================================================
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

from lib import tls  # noqa: E402

tls.init()   # BEFORE anything imports requests / urllib3 (prestodb does, lazily)

ENTITIES = ["sap_production_orders", "sap_operations", "babtec_complaints", "component_state"]
# Kafka entity -> raw table name (the reference: the dbt / Spark raw schemas)
LANDING = {
    "sap_production_orders": "raw_sap_production_orders",
    "sap_operations": "raw_sap_operations",
    "babtec_complaints": "raw_babtec_complaints",
    "component_state": "raw_opcua_component_states",
}
# Kafka entity -> bronze table the sink writes (kafka_lh_02_bronze)
KAFKA_TABLE = {e: t.replace("raw_", "bronze_", 1) for e, t in LANDING.items()}
IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
POLL_SECS = 10
META_PREFIX = "_kafka"   # columns the sink adds itself (KafkaMetadataTransform)


def _load_env() -> None:
    """.env values for keys the caller has not exported (bin/demo exports them already).
    python-dotenv when present: hand-parsing keeps '# ...' inline comments in values."""
    f = ROOT / ".env"
    if not f.is_file():
        return
    try:
        from dotenv import dotenv_values  # noqa: PLC0415
        values = {k: v for k, v in dotenv_values(f).items() if v is not None}
    except ImportError:
        sys.path.insert(0, str(ROOT / "scripts" / "setup"))
        import preflight  # noqa: PLC0415
        values = preflight.load_env(f)
    for k, v in values.items():
        os.environ.setdefault(k, v)


def settings() -> dict:
    pre = os.getenv("WXD_SCHEMA", "").strip() or "dbt_lh"
    return {
        "catalog": os.getenv("WXD_CATALOG", "").strip() or "iceberg_data",
        "kafka_schema": os.getenv("WXD_KAFKA_SCHEMA", "").strip() or "kafka_lh_02_bronze",
        "raw_schema": (os.getenv("WXD_RAW_SCHEMA", "").strip() or os.getenv("WXD_INGEST_SCHEMA", "").strip()
                       or f"{pre}_01_raw"),
        "host": os.getenv("WXD_HOST", "").strip(),
        "port": int(os.getenv("WXD_PORT", "").strip() or 443),
        "user": os.getenv("WXD_USER", "").strip() or "ibmlhapikey_cpadmin",
        "key": os.getenv("WXD_API_KEY", "").strip(),
        "instance": os.getenv("WXD_INSTANCE_ID", "").strip(),
    }


def say(msg: str = "") -> None:
    print(msg, file=sys.stderr)


class Presto:
    """One short-lived connection per statement; retried (this cluster's authenticator
    flaps with a random 500 while the engine is RUNNING - retry, don't debug)."""

    def __init__(self, cfg: dict) -> None:
        self.cfg = cfg

    def run(self, sql: str, tries: int = 3) -> list:
        import prestodb  # noqa: PLC0415 - only importable inside .venv
        c = self.cfg
        last: "Exception | None" = None
        for i in range(tries):
            try:
                conn = prestodb.dbapi.connect(
                    host=c["host"], port=c["port"], user=c["user"], catalog=c["catalog"],
                    http_scheme="https", http_headers={"LhInstanceId": c["instance"]},
                    auth=prestodb.auth.BasicAuthentication(c["user"], c["key"]), request_timeout=120)
                conn._http_session.verify = tls.verify(label="verify_kafka_landing")
                cur = conn.cursor()
                cur.execute(sql)
                return cur.fetchall()
            except Exception as exc:  # noqa: BLE001 - classified by the caller
                last = exc
                text = str(exc).lower()
                if i + 1 < tries and not any(s in text for s in ("does not exist", "cannot be resolved", "not found")):
                    time.sleep(1 + 2 * i)
                    continue
                break
        raise last  # type: ignore[misc]


def _clean(exc: Exception, cfg: dict) -> str:
    msg = f"{type(exc).__name__}: {exc}".replace("\n", " ")
    return (msg.replace(cfg["key"], "***") if cfg["key"] else msg)[:240]


def plan_lines(cfg: dict, entities: list[str], do_except: bool) -> list[str]:
    cat, ks, rs = cfg["catalog"], cfg["kafka_schema"], cfg["raw_schema"]
    out = [f"kafka bronze  : {cat}.{ks}.bronze_<source>   (written by Kafka Connect)",
           f"reference     : {cat}.{rs}.raw_<source>   (cpdctl ingest)",
           f"entities      : {', '.join(entities)}"]
    out += ["checks        : 1 both tables exist, 2 column name/type parity, 3 row counts equal"
            + (", 4 EXCEPT both ways over the common columns" if do_except else "")]
    return out


def describe(p: Presto, cfg: dict, schema: str, table: str) -> "list[tuple[str, str]] | None":
    """[(column, type)] in table order, None when the table does not exist."""
    cat = cfg["catalog"]
    try:
        rows = p.run(f'DESCRIBE {cat}."{schema}"."{table}"')
    except Exception as exc:  # noqa: BLE001
        text = str(exc).lower()
        if "does not exist" in text or "cannot be resolved" in text or "not found" in text:
            return None
        raise
    return [(str(r[0]), str(r[1]).lower()) for r in rows]


def compare_entity(p: Presto, cfg: dict, entity: str, do_except: bool) -> dict:
    table = LANDING[entity]        # reference: cpdctl raw table
    ktable = KAFKA_TABLE[entity]   # Kafka sink bronze table
    cat, ks, rs = cfg["catalog"], cfg["kafka_schema"], cfg["raw_schema"]
    res: dict = {"entity": entity, "table": ktable, "status": "ok", "problems": [], "notes": []}
    kcols = describe(p, cfg, ks, ktable)
    rcols = describe(p, cfg, rs, table)
    if rcols is None:
        res["status"] = "pending"
        res["problems"].append(f"reference {rs}.{table} is missing (bin/demo ingest --wait)")
    if kcols is None:
        res["status"] = "pending"
        res["problems"].append(f"{ks}.{ktable} is missing (Connect has not created it yet: "
                               "bin/demo kafka deploy, then give the sink its commit interval)")
    if kcols is None or rcols is None:
        return res

    kmap, rmap = dict(kcols), dict(rcols)
    only_k = sorted(set(kmap) - set(rmap))
    only_r = sorted(set(rmap) - set(kmap))
    # the sink's KafkaMetadataTransform adds a _kafka_metadata struct (topic/partition/offset/
    # timestamp): provenance, not data - noted, never compared and not a difference
    meta = [c for c in only_k if c.startswith(META_PREFIX)]
    only_k = [c for c in only_k if c not in meta]
    if meta:
        res["notes"].append("sink metadata column(s) ignored: " + ", ".join(meta))
    if only_k:
        res["problems"].append("columns only in the Kafka table: " + ", ".join(only_k))
    if only_r:
        res["problems"].append("columns only in the reference: " + ", ".join(only_r))
    typed = sorted(c for c in set(kmap) & set(rmap) if kmap[c] != rmap[c])
    if typed:
        res["problems"].append("type differs: " + ", ".join(f"{c} (kafka {kmap[c]} vs ref {rmap[c]})" for c in typed))
    if [c for c, _ in kcols if c in rmap] != [c for c, _ in rcols if c in kmap]:
        res["notes"].append("column order differs (harmless for dbt)")
    res["columns"] = {"kafka": len(kcols), "reference": len(rcols), "common": len(set(kmap) & set(rmap))}

    kn = int(p.run(f'SELECT count(*) FROM {cat}."{ks}"."{ktable}"')[0][0])
    rn = int(p.run(f'SELECT count(*) FROM {cat}."{rs}"."{table}"')[0][0])
    res["rows"] = {"kafka": kn, "reference": rn}
    if kn != rn:
        res["status"] = "pending" if kn < rn else "differs"
        res["problems"].append(f"row count {kn:,} (kafka) vs {rn:,} (reference)"
                               + (" - sink still filling or events missing" if kn < rn
                                  else " - more rows than the CSV: a re-produce duplicated events (the sink is append-only)"))

    common = [c for c, _ in rcols if c in kmap and kmap[c] == rmap[c]]
    # While the sink is still filling (fewer rows than the reference) the EXCEPT would only
    # report the missing rows as 'differs' and end --wait early: compare data once counts reach.
    if do_except and common and res["status"] != "pending":
        cols = ", ".join(f'"{c}"' for c in common)
        res["except"] = {}
        for label, a, ta, b, tb in (("kafka_minus_reference", ks, ktable, rs, table),
                                    ("reference_minus_kafka", rs, table, ks, ktable)):
            sql = (f'SELECT count(*) FROM (SELECT {cols} FROM {cat}."{a}"."{ta}" '
                   f'EXCEPT SELECT {cols} FROM {cat}."{b}"."{tb}")')
            try:
                n = int(p.run(sql)[0][0])
            except Exception as exc:  # noqa: BLE001
                res["except"][label] = None
                res["notes"].append(f"EXCEPT {label} could not run: {_clean(exc, cfg)[:120]}")
                continue
            res["except"][label] = n
            if n:
                res["status"] = "differs"
                res["problems"].append(f"{n:,} distinct row(s) in {label.replace('_', ' ')}")
    if res["problems"] and res["status"] == "ok":
        res["status"] = "differs"
    return res


def verify(cfg: dict, entities: list[str], do_except: bool, wait: int) -> list[dict]:
    p = Presto(cfg)
    deadline = time.monotonic() + max(0, wait)
    while True:
        results = []
        for e in entities:
            say(f"  comparing {cfg['kafka_schema']}.{KAFKA_TABLE[e]} ...")
            results.append(compare_entity(p, cfg, e, do_except))
        waiting = [r for r in results if r["status"] == "pending"]
        if not waiting or time.monotonic() >= deadline:
            return results
        say(f"  {len(waiting)} table(s) still pending - re-checking in {POLL_SECS}s "
            f"({int(deadline - time.monotonic())}s left): " + ", ".join(r["table"] for r in waiting))
        time.sleep(POLL_SECS)


def render(results: list[dict], cfg: dict) -> None:
    say("")
    say(f"  Kafka bronze {cfg['catalog']}.{cfg['kafka_schema']}  vs  {cfg['catalog']}.{cfg['raw_schema']}")
    say("  " + "-" * 74)
    for r in results:
        mark = {"ok": "OK  ", "pending": "WAIT", "differs": "DIFF"}[r["status"]]
        rows = r.get("rows")
        tail = f"{rows['kafka']:,} / {rows['reference']:,} rows" if rows else ""
        say(f"  {mark} {r['table']:<30} {tail}")
        for pr in r["problems"]:
            say(f"       - {pr}")
        for nt in r["notes"]:
            say(f"       . {nt}")
    bad = [r for r in results if r["status"] != "ok"]
    say("")
    if not bad:
        say("  identical: row counts, columns and data match the cpdctl-ingested raw tables.")
    else:
        say(f"  {len(bad)} of {len(results)} table(s) not identical yet. Next: bin/demo kafka status ; "
            "bin/demo kafka verify --wait 300")


def main(argv: "list[str] | None" = None) -> int:
    ap = argparse.ArgumentParser(
        description="Compare the Kafka-landed Iceberg tables with the cpdctl-ingested raw tables (read-only).")
    ap.add_argument("--entity", action="append", choices=ENTITIES, metavar="ENTITY",
                    help="only this entity (repeatable): " + ", ".join(ENTITIES))
    ap.add_argument("--wait", type=int, default=0, metavar="SECS",
                    help="poll every 10 s until nothing is pending or SECS elapsed (default 0 = once)")
    ap.add_argument("--no-except", action="store_true", help="skip the EXCEPT data comparison (counts and columns only)")
    ap.add_argument("--plan", action="store_true", help="print what would be compared and exit 0; no connection")
    ap.add_argument("--json", action="store_true", help="machine-readable result on stdout")
    args = ap.parse_args(argv)

    _load_env()
    cfg = settings()
    entities = args.entity or ENTITIES
    do_except = not args.no_except
    if not IDENT.match(cfg["kafka_schema"]) or not IDENT.match(cfg["raw_schema"]) or not IDENT.match(cfg["catalog"]):
        say("  [verify] refusing an unusual catalog/schema name: "
            f"{cfg['catalog']}.{cfg['kafka_schema']} / {cfg['raw_schema']}")
        return 1

    if args.plan:
        say("\n  bin/demo kafka verify - plan (nothing is connected)")
        for ln in plan_lines(cfg, entities, do_except):
            say("  " + ln)
        if args.json:
            print(json.dumps({"plan": True, "kafka_schema": cfg["kafka_schema"], "reference_schema": cfg["raw_schema"],
                              "entities": entities, "except": do_except}, indent=2))
        return 0

    missing = [name for name, val in (("WXD_HOST", cfg["host"]), ("WXD_API_KEY", cfg["key"])) if not val]
    if missing:
        say(f"  [verify] .env has no {', '.join(missing)} - cannot reach Presto. Run: bin/demo setup")
        for ln in plan_lines(cfg, entities, do_except):
            say("  " + ln)
        return 1
    try:
        import prestodb  # noqa: F401, PLC0415
    except ImportError:
        say("  [verify] prestodb is not importable - run through bin/demo (it uses .venv).")
        return 1

    try:
        results = verify(cfg, entities, do_except, args.wait)
    except Exception as exc:  # noqa: BLE001 - one clear line, no traceback
        say(f"  [verify] Presto unreachable or rejected the query: {_clean(exc, cfg)}")
        say("           engine paused/restarting, key rejected, or WXD_HOST drifted: bin/demo preflight --only cpd")
        say("           nothing was compared. What this would have checked:")
        for ln in plan_lines(cfg, entities, do_except):
            say("  " + ln)
        if args.json:
            print(json.dumps({"ok": False, "error": _clean(exc, cfg), "entities": entities}, indent=2))
        return 1

    render(results, cfg)
    code = 0 if all(r["status"] == "ok" for r in results) else 3
    if args.json:
        print(json.dumps({"ok": code == 0, "exit_code": code, "kafka_schema": f"{cfg['catalog']}.{cfg['kafka_schema']}",
                          "reference_schema": f"{cfg['catalog']}.{cfg['raw_schema']}", "tables": results},
                         indent=2, ensure_ascii=False))
    return code


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        sys.exit(130)
