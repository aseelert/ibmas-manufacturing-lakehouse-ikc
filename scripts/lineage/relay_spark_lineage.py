#!/usr/bin/env python3
# -----------------------------------------------------------------------------
#  relay_spark_lineage.py - copy a Spark run's CAPTURED OpenLineage events from the OpenShift
#  Marquez to Manta, once each.
#
#  WHY
#  ---
#  A Spark pod can send OpenLineage events to Manta, to the in-cluster Marquez, or to both through
#  the composite transport. On this cluster the composite delivered nothing to Marquez in three
#  runs (jar 1.32.0 and 1.55.0), so a Spark job sends to ONE backend: Marquez. Manta then gets no
#  Spark lineage. This script closes that gap after the run, from the workstation.
#
#  WHAT THESE EVENTS ARE
#  ---------------------
#  They are the events openlineage-spark captured in the Spark job. Nothing is invented. Two things
#  are rewritten so Manta can use them, and nothing else:
#    1. job namespace   spark_lh / kafka_lh  ->  watsonx.data-spark://<application>/<namespace>
#       (the form Manta maps to its Spark/Job template; also in the parent/root run facets)
#    2. dataset names   s3://<bucket> + <schema>/<table>  ->  presto://<host>:<port> +
#       <catalog>.<schema>.<table>, the identity dbt uses, so Manta resolves them to the real
#       catalog tables through the Presto DSD instead of creating orphan nodes. Names that are not
#       <schema>/<table> (hive snapshot/history helpers) are sent as captured.
#  This is therefore NOT one of the hand-built exceptions in CLAUDE.md.
#
#  EXACTLY ONCE
#  ------------
#  Each event is sent once: its identity (runId, eventType, eventTime, job) is kept in
#  .state/lineage-relay.json. Re-running sends only what is new. It does nothing when the job already
#  sent to Manta itself (OPENLINEAGE_SPARK_COMPOSITE=true or OPENLINEAGE_SPARK_PRIMARY=manta), so
#  Manta never gets an event twice.
#
#  Usage
#  -----
#    bin/demo spark relay                    # the last Spark submit (.state/spark-last.json)
#    bin/demo spark relay --dry-run          # show what would be sent
#    bin/demo spark relay --since 2026-11-05T10:00:00Z --use-case spark
#
#  Exit codes (bin/demo run-all depends on them):
#    0  relayed, everything already relayed, or OFF BY CHOICE (the job sends to Manta itself, or
#       OPENLINEAGE_MANTA_URL is not set at all)
#    1  configuration error (no --since and no .state/spark-last.json)
#    2  Manta rejected events / the credential or TLS failed
#    3  NOTHING WAS RELAYED ALTHOUGH IT WAS EXPECTED (Manta is configured): no OpenShift Marquez known,
#       Marquez not readable, zero captured events (after a short wait when the app FINISHED), Manta
#       unreachable or not verifiable, or the Presto DSD is missing (events are then NOT marked as sent,
#       so a later run sends them: bin/demo catalog --dsd-only, then bin/demo spark relay)
# -----------------------------------------------------------------------------
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "scripts" / "lineage"))
from lib import progress, tls  # noqa: E402

tls.init()

import requests  # noqa: E402

SRC = "spark-relay"
STATE = ROOT / ".state" / "lineage-relay.json"
LAST = ROOT / ".state" / "spark-last.json"
MANTA_ENDPOINT_DEFAULT = "/gov_lineage/v2/lineage_events/openlineage"
SLACK = timedelta(seconds=90)           # clock difference between this workstation and the pods
STATE_KEEP = 20000                      # remembered event identities
PAGE = 500


def _env(k: str, d: str = "") -> str:
    return os.environ.get(k, d).strip()


def _flag(k: str) -> bool:
    return _env(k).lower() in {"1", "true", "yes", "on"}


# ------------------------------------------------------------------------------------------ source
def marquez_url() -> str:
    from emit_openlineage import derived_ocp_marquez_url
    return derived_ocp_marquez_url()


def fetch_events(base: str, after: datetime, before: datetime, namespaces: set[str], verify) -> list[dict]:
    """Every event of the window from Marquez, oldest first, restricted to the given job namespaces."""
    out: list[dict] = []
    offset = 0
    while True:
        r = requests.get(f"{base.rstrip('/')}/api/v1/events/lineage", timeout=60, verify=verify, params={
            "after": after.strftime("%Y-%m-%dT%H:%M:%SZ"), "before": before.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "limit": PAGE, "offset": offset, "sortDirection": "asc"})
        r.raise_for_status()
        body = r.json()
        batch = body.get("events") or []
        out += [e for e in batch if (e.get("job") or {}).get("namespace") in namespaces]
        offset += len(batch)
        if not batch or offset >= int(body.get("totalCount") or 0):
            return out


# ------------------------------------------------------------------------------------------ rewrite
def _manta_job_ns(app: str, ol_ns: str) -> str:
    return f"watsonx.data-spark://{app}/{ol_ns}"


EXIT_NOTHING_RELAYED = 3
TERMINAL_EVENTS = {"COMPLETE", "FAIL", "ABORT"}


def _presto_ns() -> str:
    host = _env("WXD_HOST")
    return f"presto://{host}:{_env('WXD_PORT', '443')}" if host else ""


def _dataset(ds: dict, presto_ns: str, catalog: str, bucket_ns: str) -> dict:
    """s3://<bucket> + schema/table -> presto://host:port + catalog.schema.table (else unchanged)."""
    if not presto_ns or ds.get("namespace") != bucket_ns:
        return ds
    name = ds.get("name", "")
    parts = name.split("/")
    if len(parts) != 2 or "." in parts[0] or not all(parts):
        return ds
    out = dict(ds)
    out["namespace"], out["name"] = presto_ns, f"{catalog}.{parts[0]}.{parts[1]}"
    return out


def rewrite(ev: dict, app: str, ol_ns: str, presto_ns: str, catalog: str, bucket: str) -> dict:
    e = json.loads(json.dumps(ev))
    mns = _manta_job_ns(app, ol_ns)
    e["job"]["namespace"] = mns
    parent = ((e.get("run") or {}).get("facets") or {}).get("parent")
    if isinstance(parent, dict):
        if isinstance(parent.get("job"), dict):
            parent["job"]["namespace"] = mns
        root = parent.get("root")
        if isinstance(root, dict) and isinstance(root.get("job"), dict):
            root["job"]["namespace"] = mns
    bucket_ns = f"s3://{bucket}"
    e["inputs"] = [_dataset(d, presto_ns, catalog, bucket_ns) for d in e.get("inputs") or []]
    e["outputs"] = [_dataset(d, presto_ns, catalog, bucket_ns) for d in e.get("outputs") or []]
    return e


def identity(ev: dict) -> str:
    key = "|".join([(ev.get("run") or {}).get("runId", ""), ev.get("eventType", ""), ev.get("eventTime", ""),
                    (ev.get("job") or {}).get("name", "")])
    return hashlib.sha256(key.encode()).hexdigest()[:24]


# ------------------------------------------------------------------------------------------ state
def load_state() -> dict:
    try:
        d = json.loads(STATE.read_text())
        return d if isinstance(d, dict) and isinstance(d.get("sent"), dict) else {"sent": {}}
    except (OSError, ValueError):
        return {"sent": {}}


def save_state(st: dict) -> None:
    sent = st["sent"]
    if len(sent) > STATE_KEEP:
        for k in sorted(sent, key=sent.get)[: len(sent) - STATE_KEEP]:
            del sent[k]
    try:
        STATE.parent.mkdir(parents=True, exist_ok=True)
        tmp = STATE.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(st) + "\n")
        os.replace(tmp, STATE)
    except OSError as exc:
        progress.detail(SRC, f"could not write {STATE}: {exc}", "WARN")


def record(outcome: str, reason: str, url: str, ok: int = 0, bad: int = 0) -> None:
    try:
        from emit_openlineage import record_outcomes, _outcome
        record_outcomes({"spark-relay": _outcome(outcome, reason, url, ok, bad)})
    except Exception as exc:  # noqa: BLE001 - the state file is a report only
        progress.detail(SRC, f"could not record the outcome: {exc}", "WARN")


# ------------------------------------------------------------------------------------------ main
def _load_env() -> None:
    """.env is read when the script RUNS, not when it is imported (a test import must not change os.environ)."""
    try:
        from dotenv import load_dotenv
        load_dotenv(ROOT / ".env")
    except ImportError:
        pass


def main(argv: list[str] | None = None) -> int:
    _load_env()
    ap = argparse.ArgumentParser(description="Copy a Spark run's captured OpenLineage events from the OpenShift "
                                 "Marquez to Manta, once each (see the header of this file).")
    ap.add_argument("--use-case", choices=("spark", "kafka"), help="default: the mode of the last submit")
    ap.add_argument("--since", help="ISO time (UTC); default: the last submit (.state/spark-last.json)")
    ap.add_argument("--dry-run", action="store_true", help="show what would be sent, send nothing")
    ap.add_argument("--keep-dataset-names", action="store_true",
                    help="send s3:// dataset names as captured (default: presto:// like dbt)")
    args = ap.parse_args(argv)

    if _flag("OPENLINEAGE_SPARK_COMPOSITE") or _env("OPENLINEAGE_SPARK_PRIMARY").lower() == "manta":
        print("relay: the Spark job sends to Manta itself (OPENLINEAGE_SPARK_COMPOSITE / _PRIMARY=manta) - "
              "nothing to relay")
        return 0
    manta = _env("OPENLINEAGE_MANTA_URL")
    if not manta:
        print("relay: OPENLINEAGE_MANTA_URL is not set - Manta is not a target (off by choice), nothing to relay")
        return 0
    src = marquez_url()
    if not src:
        print("relay: EXPECTED to copy Spark lineage to Manta, but no OpenShift Marquez is known "
              "(OPENLINEAGE_OCP_URL / WXD_CPD_HOST) - nothing relayed")
        record("skipped", "no OpenShift Marquez known", manta)
        return EXIT_NOTHING_RELAYED

    try:
        last = json.loads(LAST.read_text())
    except (OSError, ValueError):
        last = {}
    use_case = args.use_case or ("kafka" if last.get("mode") == "merge" else "spark")
    ol_ns = (_env("OPENLINEAGE_KAFKA_NAMESPACE") or _env("WXD_KAFKA_MERGE_SCHEMA") or "kafka_lh") \
        if use_case == "kafka" else (_env("OPENLINEAGE_SPARK_NAMESPACE") or _env("WXD_SPARK_SCHEMA") or "spark_lh")
    sys.path.insert(0, str(ROOT / "scripts" / "spark"))
    import submit_job as sj          # the application names (one source: also what the job registers)
    app = sj.MERGE_JOB_NAME if use_case == "kafka" else sj.MEDALLION_JOB_NAME

    now = datetime.now(timezone.utc)
    if args.since:
        after = datetime.fromisoformat(args.since.replace("Z", "+00:00"))
    elif last.get("ts"):
        after = datetime.fromtimestamp(int(last["ts"]), timezone.utc) - SLACK
    else:
        print("relay: no .state/spark-last.json and no --since - run a Spark job first or pass --since")
        return 1
    before = now + SLACK

    verify = tls.verify(label="spark-relay")
    # The app FINISHED (submit_job recorded it) but Marquez may not have its COMPLETE event yet: the
    # listener posts asynchronously. Wait a little (default 5 x 12 s) instead of relaying a half run.
    finished = str(last.get("final_state") or "").upper() == "FINISHED" and not args.since
    tries = max(1, int(_env("WXD_SPARK_RELAY_RETRIES", "5") or 5)) if finished else 1
    pause = max(1, int(_env("WXD_SPARK_RELAY_WAIT", "12") or 12))
    events: list[dict] = []
    for attempt in range(1, tries + 1):
        try:
            events = fetch_events(src, after, before, {ol_ns}, verify)
        except requests.RequestException as exc:
            print(f"relay: EXPECTED events, but the OpenShift Marquez is not readable at {src}: "
                  f"{type(exc).__name__} {str(exc)[:120]} - nothing relayed")
            record("skipped", "Marquez not readable", src)
            return EXIT_NOTHING_RELAYED
        if not finished or any(e.get("eventType") in TERMINAL_EVENTS for e in events):
            break
        if attempt < tries:
            print(f"relay: application FINISHED but no COMPLETE event in Marquez yet "
                  f"({len(events)} event(s)); waiting {pause}s ({attempt}/{tries})")
            time.sleep(pause)
    if not events:
        print(f"relay: EXPECTED captured events of namespace {ol_ns} since {after:%Y-%m-%d %H:%M:%S}Z in "
              f"Marquez ({src}), found none - nothing relayed (was the job started with Marquez as lineage "
              f"target? see 'Spark lineage:' in the submit log)")
        record("skipped", "no captured events", src)
        return EXIT_NOTHING_RELAYED
    if finished and not any(e.get("eventType") in TERMINAL_EVENTS for e in events):
        print("relay: WARN the run has no COMPLETE event in Marquez after waiting; relaying what is there")
    st = load_state()
    todo = [e for e in events if identity(e) not in st["sent"]]
    print(f"relay: {len(events)} captured event(s) of namespace {ol_ns} since {after:%Y-%m-%d %H:%M:%S}Z in "
          f"Marquez; {len(events) - len(todo)} already relayed, {len(todo)} to send as {_manta_job_ns(app, ol_ns)}")
    if not todo:
        return 0

    presto_ns = "" if args.keep_dataset_names else _presto_ns()
    if not presto_ns and not args.keep_dataset_names:
        print("relay: WARN WXD_HOST is not set - dataset names stay s3://<bucket> + schema/table and will NOT "
              "resolve to the catalog tables in Manta")
    catalog = _env("WXD_SPARK_CATALOG") or _env("WXD_CATALOG") or "iceberg_data"
    bucket = _env("WXD_SPARK_ASSET_BUCKET") or "iceberg-bucket"
    out = [rewrite(e, app, ol_ns, presto_ns, catalog, bucket) for e in todo]
    if args.dry_run:
        ex = next((e for e in out if e.get("outputs")), out[0])
        print("  example job   :", ex["job"]["namespace"], "|", ex["job"]["name"])
        for d in (ex.get("inputs") or [])[:1] + (ex.get("outputs") or [])[:1]:
            print("  example dataset:", d["namespace"], "|", d["name"])
        print(f"  [dry run] {len(out)} event(s) would be POSTed to {manta.rstrip('/')}{MANTA_ENDPOINT_DEFAULT}")
        return 0

    import emit_openlineage as eo
    mv, why = eo.manta_verify()
    if mv is None:
        print(f"relay: Manta skipped: {why} - {len(todo)} event(s) NOT relayed")
        record("skipped", why, manta)
        return EXIT_NOTHING_RELAYED
    # check_dsd=True: Manta resolves presto://host:port only through the Presto DSD. Without it the
    # events would land as orphan nodes, and marking them sent would make that permanent.
    outcome, reason = eo.manta_preflight(manta, mv, check_dsd=True)
    if outcome != "ok":
        print(f"relay: Manta not usable ({outcome}): {reason} - {len(todo)} event(s) NOT relayed, "
              f"not marked as sent")
        record("skipped" if outcome in ("unreachable", "skipped") else "failed", reason, manta)
        return 2 if outcome == "failed" else EXIT_NOTHING_RELAYED

    url = manta.rstrip("/") + _env("OPENLINEAGE_MANTA_ENDPOINT", MANTA_ENDPOINT_DEFAULT)
    headers = {"Authorization": eo._manta_auth_header(), "Content-Type": "application/json"}
    ok = bad = 0
    first_error = ""
    for original, ev in zip(todo, out):
        try:
            r = requests.post(url, headers=headers, json=ev, timeout=30, verify=mv)
            good = r.status_code in (200, 201, 202, 204)
            if not good and not first_error:
                first_error = f"HTTP {r.status_code} {r.text[:160]}"
        except requests.RequestException as exc:
            good = False
            first_error = first_error or f"{type(exc).__name__}"
        if good:
            ok += 1
            st["sent"][identity(original)] = int(time.time())
        else:
            bad += 1
    save_state(st)
    print(f"relay: Manta accepted {ok} of {ok + bad} event(s)" + (f"; first error: {first_error}" if bad else ""))
    record("ok" if not bad else "failed", "" if not bad else f"{bad} of {ok + bad} rejected: {first_error}", manta, ok, bad)
    return 0 if not bad else 2


if __name__ == "__main__":
    sys.exit(main())
