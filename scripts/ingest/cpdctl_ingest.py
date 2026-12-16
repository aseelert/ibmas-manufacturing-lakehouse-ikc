#!/usr/bin/env python3
# -----------------------------------------------------------------------------
#  cpdctl_ingest.py — Load demo CSVs into watsonx.data via cpdctl
#
#  Location  : scripts/ingest/cpdctl_ingest.py
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : IBM Medallion Lakehouse — dbt + IKC demo
#  Author    : Alexander Seelert
# -----------------------------------------------------------------------------
"""Load ALL demo CSV files into watsonx.data with the native ingestion service.

WHY cpdctl instead of `dbt seed`
----------------------------------
dbt seed sends CSV data as parameterised Presto INSERT...VALUES statements against
the 4 GB Presto engine on CPD — which OOMKills the coordinator for anything over
~5k rows at the adapter's default batch size.  cpdctl is the IBM-supported path:

  1. Reads CSVs directly from MinIO (no Presto memory pressure).
  2. Uses Spark to write Iceberg PARQUET files in one go.
  3. Appears in the watsonx.data console → Data manager → Ingestion (history).

Tables loaded (all 4 source CSVs):
  raw_sap_production_orders  5,552 rows   SAP production orders
  raw_sap_operations        66,496 rows   SAP operation steps per order
  raw_babtec_complaints      2,329 rows   Babtec quality complaints
  raw_opcua_component_states 1,000 rows   OPC-UA machine state telemetry

Usage
-----
    # 0. Upload CSVs to MinIO first (only needed once):
    bin/demo spark upload

    # 1. Submit the ingestion jobs (2 at a time) and wait for completion:
    bin/demo ingest --wait  # runs with --parallel 2 by default

    # 2. Check status of a previous run:
    bin/demo ingest --status --batch <batch-id>

    # 3. Submit / check a single table:
    bin/demo ingest --table raw_sap_operations --wait

Prerequisites
-------------
1. cpdctl installed and on PATH:
       https://github.com/IBM/cpdctl/releases

2. A valid WXD_API_KEY in .env.  If it is rejected (rotated elsewhere), copy the
   current key into .env, or mint a new one — this invalidates it for every other
   holder, which `bin/demo rotate` then repairs (Metabase, OpenMetadata):
       bin/demo rotate
   (or: python scripts/setup/get_token.py --export --allow-rotate)

3. The demo CSVs already uploaded to MinIO object storage:
       python scripts/03a_upload_spark_assets.py

   The script expects them at:
       s3://<WXD_SPARK_ASSET_BUCKET>/<WXD_SPARK_ASSET_PREFIX>/raw/raw_sap_operations.csv
   (WXD_SPARK_INPUT_BASE in .env, with s3a:// → s3:// for cpdctl)

Progress reporting
------------------
All narration goes through ``scripts/lib/progress.py``, so this stage reads the
same way as every other ``bin/demo`` stage and every finished job lands in
``logs/run-history.jsonl`` for the next run to set expectations from. That
matters most here: an ingestion job is invisible for minutes at a time, and
"still running at 45% of the expected six minutes" is the difference between
waiting and killing the run.

Each table holds **its own** :class:`progress.Step` handle, created inside
``_ingest_attempt``. Up to four attempts run concurrently in the
``ThreadPoolExecutor`` below, so any module-level "current step" bookkeeping
would attribute one table's elapsed time to whichever thread started last and
write the wrong duration into the history that the next run reads back.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import shutil
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

# bin/demo launches this file by absolute path, so Python only puts
# scripts/ingest/ on sys.path — `lib` lives one level up and would not import.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from lib import progress, runlog, tls  # noqa: E402

tls.init()   # before requests/urllib3 are imported

#: Source tag on every progress line this script emits.
SRC = "ingest"

# ---------------------------------------------------------------------------
# State constants
# ---------------------------------------------------------------------------
# "not_found" is ours, not the server's: `cpdctl ingestion get` answered that
# the job does not exist (a submit that was rejected, or a wrong --batch).
TERMINAL_STATES = {"finished", "completed", "success", "succeeded",
                   "failed", "error", "cancelled", "canceled", "not_found"}
SUCCESS_STATES  = {"finished", "completed", "success", "succeeded"}
#: Consecutive "not found" answers before --wait treats a job as gone (see _report_status).
NOT_FOUND_CONFIRMATIONS = 2

# How many times a single table's ingestion is attempted before it counts as
# failed, and how long to pause between attempts so the engine can free the
# slot that the previous attempt could not get.
INGEST_ATTEMPTS     = int(os.getenv("WXD_INGEST_ATTEMPTS", "2"))
INGEST_RETRY_DELAY  = int(os.getenv("WXD_INGEST_RETRY_DELAY", "30"))

try:
    from dotenv import load_dotenv
except ImportError:
    load_dotenv = None

try:
    import requests
    from requests.packages.urllib3.exceptions import InsecureRequestWarning
    requests.packages.urllib3.disable_warnings(InsecureRequestWarning)
except ImportError:
    requests = None

ROOT = Path(__file__).resolve().parents[2]

CPDCTL_TIMEOUT        = 120   # quick config/get cpdctl subcommands
CPDCTL_CREATE_TIMEOUT = 600   # `ingestion create` submission (66k rows needs time)
PRESTO_REQUEST_TIMEOUT = 60   # per-request socket timeout for Presto HTTP calls

# ---------------------------------------------------------------------------
# Tables to ingest via cpdctl.
#
# Key  = CSV filename under WXD_SPARK_INPUT_BASE/
# NOTE: WXD_SPARK_INPUT_BASE already ends with /raw (e.g. s3a://bucket/lakehouse_demo/raw)
#       Do NOT append /raw/ again — that produces a double path.
# Value = target table name in WXD_INGEST_SCHEMA
#
# ALL four source tables are loaded via cpdctl — dbt seed is NOT used.
# Reasons: Presto 4 GB OOM for large files; cpdctl is the supported IBM path;
# results appear in the watsonx.data console → Data manager → Ingestion.
# ---------------------------------------------------------------------------
TABLES = {
    "raw_sap_production_orders.csv": "raw_sap_production_orders",
    "raw_sap_operations.csv":        "raw_sap_operations",
    "raw_babtec_complaints.csv":     "raw_babtec_complaints",
    "raw_component_state.csv":       "raw_opcua_component_states",
}

# ---------------------------------------------------------------------------
# Explicit DDL schemas to pass to cpdctl --schema.
#
# cpdctl --schema types map to Spark StructType names — NOT Presto/Iceberg SQL:
#   long (not bigint)  string (not varchar)  double  integer  float  boolean
#
# Rules applied:
#   • Dates stored as strings in CSV → "string" (bronze models cast with try_cast)
#   • Float-looking integers (NNN.0) → "double" (silver casts double→integer)
#   • True integers → "integer"
#   • row_id (pandas artefact) → "integer" kept in bronze
# ---------------------------------------------------------------------------
TABLE_SCHEMAS: dict[str, list[dict] | None] = {

    "raw_sap_production_orders.csv": [
        {"header_name": "autoIncID",                 "type": "long",    "field_id": 1},
        {"header_name": "Werk",                      "type": "integer", "field_id": 2},
        {"header_name": "AuftragsNummer",            "type": "string",  "field_id": 3},
        {"header_name": "ErfassungsDatum",           "type": "string",  "field_id": 4},
        {"header_name": "Auftragsfreigabe",          "type": "string",  "field_id": 5},
        {"header_name": "geplanterStartTermin",      "type": "string",  "field_id": 6},
        {"header_name": "BedarfKomponente",          "type": "string",  "field_id": 7},
        {"header_name": "geplanterEndTermin",        "type": "string",  "field_id": 8},
        {"header_name": "ersteRueckMeldung",         "type": "string",  "field_id": 9},
        {"header_name": "letzteRueckMeldung",        "type": "string",  "field_id": 10},
        {"header_name": "AuftragsMenge",             "type": "integer", "field_id": 11},
        {"header_name": "WarenEingangsMenge",        "type": "integer", "field_id": 12},
        {"header_name": "eingeplanterAusschuss",     "type": "integer", "field_id": 13},
        {"header_name": "ungeplanterAusschuss",      "type": "integer", "field_id": 14},
        {"header_name": "BasisMengenEinheit",        "type": "string",  "field_id": 15},
        {"header_name": "Lieferdatum",               "type": "string",  "field_id": 16},
        {"header_name": "AuftragsArt",               "type": "string",  "field_id": 17},
        {"header_name": "Disponent",                 "type": "double",  "field_id": 18}, # stored as NNN.0
        {"header_name": "FertigungsSteuerer",        "type": "double",  "field_id": 19}, # stored as NNN.0
        {"header_name": "PruefLos",                  "type": "long",    "field_id": 20},
        {"header_name": "technischesAbschlussdatum", "type": "string",  "field_id": 21},
        {"header_name": "Abschlussdatum",            "type": "string",  "field_id": 22}, # 100% null — kept for schema parity
        {"header_name": "TagesDatum",                "type": "string",  "field_id": 23},
    ],

    "raw_sap_operations.csv": [
        {"header_name": "autoIncID",                           "type": "long",    "field_id": 1},
        {"header_name": "WerksNummer",                         "type": "integer", "field_id": 2},
        {"header_name": "AuftragsNummer",                      "type": "string",  "field_id": 3},
        {"header_name": "Vorgangsnummer",                      "type": "integer", "field_id": 4},
        {"header_name": "Arbeitsplatz",                        "type": "string",  "field_id": 5},
        {"header_name": "ParalleleFolge",                      "type": "double",  "field_id": 6},  # N.0 e.g. 0.0
        {"header_name": "Kurzbezeichnung",                     "type": "string",  "field_id": 7},
        {"header_name": "MengeZumVorgang",                     "type": "integer", "field_id": 8},
        {"header_name": "GutmengeGesamtRueckgemeldet",         "type": "integer", "field_id": 9},
        {"header_name": "AusschussmengeZumVorgang",            "type": "integer", "field_id": 10},
        {"header_name": "AusschussGesamtRueckgemeldet",        "type": "double",  "field_id": 11}, # NNN.0
        {"header_name": "MengenEinheitZumVorgang",             "type": "string",  "field_id": 12},
        {"header_name": "VerantwortlicherZumArbeitsplatz",     "type": "double",  "field_id": 13}, # NNN.0
        {"header_name": "KurztextZumVorgang",                  "type": "string",  "field_id": 14},
        {"header_name": "SpaetesterTerminierterDurchfuehrStart","type": "string",  "field_id": 15},
        {"header_name": "SpaetesteTerminierteDurchfuehrEnde",   "type": "string",  "field_id": 16},
        {"header_name": "IstStartVorgang",                     "type": "string",  "field_id": 17},
        {"header_name": "IstEndeVorgang",                      "type": "string",  "field_id": 18},
    ],

    "raw_babtec_complaints.csv": [
        {"header_name": "autoIncID",                      "type": "long",   "field_id": 1},
        {"header_name": "REK_VORGANG_NR",                 "type": "string", "field_id": 2},
        {"header_name": "REK_ANGELEGT_AM",                "type": "string", "field_id": 3},
        {"header_name": "REK_BEENDET_AM",                 "type": "string", "field_id": 4},
        {"header_name": "REKT_BEZ",                       "type": "string", "field_id": 5},
        {"header_name": "ART_NR",                         "type": "double", "field_id": 6},  # stored as NNNNNN.0
        {"header_name": "ART_BEZ1",                       "type": "string", "field_id": 7},
        {"header_name": "FH_MC",                          "type": "string", "field_id": 8},
        {"header_name": "FH_BEZ",                         "type": "string", "field_id": 9},
        {"header_name": "ABTEILUNG_ERSTELLER",            "type": "string", "field_id": 10},
        {"header_name": "FAUF",                           "type": "string", "field_id": 11},
        {"header_name": "REK_STATUS",                     "type": "string", "field_id": 12},
        {"header_name": "ABTEILUNG_QMANAGER",             "type": "string", "field_id": 13},
        {"header_name": "REKA_GRUND",                     "type": "string", "field_id": 14},
        {"header_name": "REKLAMATION_BENUTZER_STANDORT",  "type": "string", "field_id": 15},
        {"header_name": "ABTEILUNG_ERSTELLER_CoC",        "type": "string", "field_id": 16},
    ],

    "raw_component_state.csv": [
        {"header_name": "row_id",                     "type": "integer", "field_id": 1},
        {"header_name": "component_type_name",        "type": "string",  "field_id": 2},
        {"header_name": "component_state_start",      "type": "string",  "field_id": 3},
        {"header_name": "component_state_end",        "type": "string",  "field_id": 4},
        {"header_name": "operating_state_short",      "type": "string",  "field_id": 5},
        {"header_name": "operating_state_description","type": "string",  "field_id": 6},
    ],
}

# Per-table cpdctl submission timeout (seconds).
# `cpdctl wx-data ingestion create` BLOCKS until the job is accepted by the
# watsonx.data API — for large CSVs this can take 2–3 min before returning.
TABLE_SUBMIT_TIMEOUTS: dict[str, int] = {
    "raw_sap_operations.csv":        300,   # 66k rows — slow submission
    "raw_sap_production_orders.csv": 300,   # 5.5k rows
    "raw_babtec_complaints.csv":     300,   # 8.4k rows
    "raw_component_state.csv":       120,   # 1k rows — fast
}

# Per-table wait timeout (seconds) — how long to poll for the job to reach
# a terminal state (FINISHED / FAILED / CANCELED) after submission returns.
# Spark startup alone takes ~2 min; add generous buffer for Spark run time.
TABLE_WAIT_TIMEOUTS: dict[str, int] = {
    "raw_sap_operations.csv":        1200,  # 66k rows → ~12 min Spark run
    "raw_sap_production_orders.csv":  900,  # 5.5k rows → ~8 min
    "raw_babtec_complaints.csv":      900,  # 8.4k rows → ~8 min
    "raw_component_state.csv":        900,  # 1k rows — still needs ~5 min Spark start
}

# Sequential ingestion: each table waits for completion before the next is submitted.

#: Local copy of each source CSV (what `bin/demo upload` sends to MinIO).
SEEDS_DIR = ROOT / "01-dbt" / "seeds"
#: Runtime state (NOT logs, never credentials): what the last ingest loaded.
STATE_FILE = ROOT / ".state" / "ingest.json"
#: Exit code of ``--check`` when at least one table would be (re)loaded.
EXIT_WOULD_RUN = 3


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _positive_int(text: str) -> int:
    """argparse type for a duration in seconds that must be greater than zero.

    ``--interval 0`` turns the polling loop into a busy loop that hammers
    ``cpdctl ingestion get`` for the whole twelve minutes a large table takes,
    and ``--timeout 0`` makes every wait expire before the first poll, so a run
    where all four tables loaded correctly reports a timeout. Both are silently
    accepted by a bare ``type=int``, which is why the check lives here rather
    than in the body.
    """
    try:
        value = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"expected an integer, got {text!r}") from None
    if value <= 0:
        raise argparse.ArgumentTypeError(f"must be greater than 0, got {value}")
    return value


#: Characters a batch id may contain. It is interpolated straight into the
#: cpdctl ``--job-id``, and the watsonx.data API rejects the resulting job with
#: an opaque 400 if anything else creeps in — a shell-quoted value with a space
#: in it used to fail four submissions in a row before anyone read the payload.
_BATCH_ID_OK = set("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_.")


def _batch_id(text: str) -> str:
    """argparse type for ``--batch``: the fragment that names every job id."""
    value = text.strip()
    if not value:
        raise argparse.ArgumentTypeError("batch id must not be empty")
    bad = sorted(set(value) - _BATCH_ID_OK)
    if bad:
        raise argparse.ArgumentTypeError(
            f"batch id may only contain letters, digits, '-', '_' and '.'; "
            f"found {''.join(bad)!r}"
        )
    return value


def _env(name: str, default: str | None = None) -> str:
    """Read a required setting from the environment, or stop the run.

    Everything here comes out of ``.env``, and a missing value surfaces
    otherwise as a cpdctl call with an empty ``--instance-id`` that answers 404
    several minutes into the stage. Failing at read time names the variable.
    """
    value = os.getenv(name, default)
    if value is None or value == "":
        raise SystemExit(f"Missing required environment variable: {name}")
    return value


def _ssl_verify() -> bool | str:
    """What to hand ``requests``/prestodb as ``verify`` — see scripts/lib/tls.py."""
    return tls.verify(label="ingest")


def _presto_conn(catalog: str = "iceberg_data"):
    """Return a live prestodb connection (raises ImportError if not installed)."""
    import prestodb  # noqa: PLC0415
    user = _env("WXD_USER", "ibmlhapikey_cpadmin")
    host = _env("WXD_HOST")
    port = int(_env("WXD_PORT", "443"))
    conn = prestodb.dbapi.connect(
        host=host, port=port, user=user, catalog=catalog,
        http_scheme="https",
        http_headers={"LhInstanceId": _env("WXD_INSTANCE_ID")},
        auth=prestodb.auth.BasicAuthentication(user, _env("WXD_API_KEY")),
        request_timeout=PRESTO_REQUEST_TIMEOUT,
    )
    conn._http_session.verify = _ssl_verify()
    return conn


def _ensure_schema(catalog: str, schema: str) -> None:
    """Create the target schema via Presto so ingestion has somewhere to land."""
    try:
        conn = _presto_conn(catalog)
    except ImportError:
        progress.detail(
            SRC, "prestodb not installed — cpdctl will create the schema", "SKIP")
        return

    host = _env("WXD_HOST")
    port = int(_env("WXD_PORT", "443"))
    progress.detail(SRC, f"connecting to Presto {host}:{port} (catalog={catalog})")
    cur = conn.cursor()
    sql = f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}"
    progress.detail(SRC, f"SQL> {sql}")
    cur.execute(sql)
    cur.fetchall()
    progress.detail(SRC, f"schema {catalog}.{schema} ready", "OK")


def _cpdctl(*args: str, timeout: int = CPDCTL_TIMEOUT) -> subprocess.CompletedProcess:
    """Run a cpdctl subcommand, capturing output. Never raises — callers check returncode."""
    try:
        return subprocess.run(
            ["cpdctl", *args], text=True, capture_output=True, timeout=timeout
        )
    except subprocess.TimeoutExpired:
        progress.detail(
            SRC, f"cpdctl {' '.join(args[:4])} timed out after {timeout}s", "FAIL")
        return subprocess.CompletedProcess(["cpdctl", *args], returncode=124, stdout="",
                                           stderr=f"timed out after {timeout}s")


def _validate_api_key() -> None:
    """Confirm WXD_API_KEY authenticates against CPD before touching cpdctl."""
    if requests is None:
        progress.detail(SRC, "requests not installed — no pre-flight key check", "SKIP")
        return
    resp = requests.post(
        _env("WXD_CPD_AUTH_URL"),
        json={"username": _env("WXD_CPD_USERNAME", "cpadmin"), "api_key": _env("WXD_API_KEY")},
        verify=_ssl_verify(), timeout=30,
    )
    if resp.status_code == 200:
        progress.detail(SRC, "WXD_API_KEY valid", "OK")
        return
    if resp.status_code == 401:
        raise SystemExit(
            "WXD_API_KEY rejected (401) — rotated or revoked. Either copy the current key\n"
            "into .env as WXD_API_KEY, or mint a new one (it invalidates the old key for\n"
            "every holder; rotate repairs Metabase/OpenMetadata):\n"
            "  bin/demo rotate      (or: python scripts/setup/get_token.py --export --allow-rotate)"
        )
    raise SystemExit(f"CPD auth check failed ({resp.status_code}): {resp.text[:200]}")


def _sync_cpdctl_credentials() -> str:
    """Push validated .env credentials into cpdctl's cached config. Returns profile name."""
    profile  = os.getenv("WXD_CPDCTL_PROFILE", "wxd-demo")
    user     = os.getenv("WXD_CPDCTL_USER", f"{profile}_user")
    username = _env("WXD_CPD_USERNAME", "cpadmin")
    api_key  = _env("WXD_API_KEY")
    url      = f"https://{_env('WXD_CPD_HOST')}"

    progress.detail(SRC, f"syncing cpdctl profile '{profile}' from .env")
    # The API key is in cpdctl's argv for the one `config user set` call below (visible
    # in `ps` for that moment). cpdctl offers no other way in: `config user set` takes
    # --apikey / --password / --token-file only, and the binary reads no CPD_APIKEY /
    # CPD_USERNAME variables (checked offline against cpdctl 1.8.233: its env names are
    # CPD_CONFIG, CPD_PROFILE, CPD_CONTEXT, CPD_SCOPE, CPD_URL). --token-file would keep
    # it out but stores a bearer token that expires mid-run; [unverified] on this
    # cluster, so the key path stays. cpdctl keeps it in its own config afterwards.
    # `step` would shadow nothing, but progress.step is the vocabulary now and a
    # local of the same name reads as one — this is a cpdctl argv, so say so.
    for cfg_argv in [
        ("config", "user",    "set", user,    "--username", username, "--apikey", api_key),
        ("config", "profile", "set", profile, "--url", url, "--user", user),
        ("config", "profile", "use", profile),
    ]:
        r = _cpdctl(*cfg_argv)
        if r.returncode != 0:
            shown = " ".join(s if s != api_key else "***" for s in cfg_argv)
            raise SystemExit(
                f"cpdctl {shown} failed (exit {r.returncode}):\n"
                f"  {r.stderr.strip() or r.stdout.strip()}"
            )
    progress.detail(SRC, f"cpdctl profile '{profile}' ready", "OK")
    return profile


def _ensure_cpdctl_auth() -> str:
    """Validate .env key then make cpdctl use it. Returns profile name."""
    progress.detail(SRC, "checking authentication")
    _validate_api_key()
    return _sync_cpdctl_credentials()


_NOT_FOUND_TEXT = ("not found", "not_found", "404", "does not exist")


def _job_status(job_id: str, instance_id: str, profile: str) -> str:
    """Current status of one ingestion job: the server's state (lowercase),
    'not_found' when the server says the job does not exist, else 'unknown'.

    'not_found' is terminal so ``--wait`` fails fast on a job that was never
    created; 'unknown' (a cpdctl timeout, rc 124, or unparsable output) stays
    non-terminal because the next poll may well answer.
    """
    r = _cpdctl("wx-data", "ingestion", "get",
                "--instance-id", instance_id, "--job-id", job_id, "--profile", profile)
    for line in r.stdout.splitlines():
        if line.strip().startswith("Status") and not line.strip().startswith('"'):
            parts = line.split()
            if len(parts) >= 2:
                return parts[1].lower()
    if r.returncode not in (0, 124):
        text = f"{r.stdout}\n{r.stderr}".lower()
        if any(t in text for t in _NOT_FOUND_TEXT):
            return "not_found"
    return "unknown"


def _report_status(job_ids: list[str], instance_id: str, profile: str,
                   wait: bool, interval: int, timeout: int) -> int:
    """Report status per job. If wait=True, poll until all terminal or timeout.

    This is the authoritative answer about a run, which is why it is separate
    from the per-table steps above: ``cpdctl ingestion create`` blocks while the
    job runs, so a client-side submit timeout says nothing about whether the
    server accepted and finished the job. Everything here is a detail line
    rather than a Step — the work is already over; this only reads its outcome,
    and recording it as a step would put wait time into the ingest history.
    """
    deadline = time.time() + timeout
    statuses: dict[str, str] = {}
    started = time.time()
    # Backstop for a job that never shows up on the server and is not answered
    # with a recognisable "not found" either: stop waiting for it after about
    # three minutes of nothing but 'unknown' instead of burning the full --timeout.
    unknown_limit = max(3, -(-180 // max(interval, 1)))
    unknown_runs: dict[str, int] = {}
    # A "not found" text from cpdctl is believed only when it repeats: one transient
    # cpdctl/API error whose message happens to contain "404" or "not found" must not
    # end --wait for a job that is running fine. Without --wait it is reported as read.
    not_found_runs: dict[str, int] = {}
    while True:
        statuses = {j: _job_status(j, instance_id, profile) for j in job_ids}
        for jid, st in statuses.items():
            not_found_runs[jid] = not_found_runs.get(jid, 0) + 1 if st == "not_found" else 0
            if wait and st == "not_found" and not_found_runs[jid] < NOT_FOUND_CONFIRMATIONS:
                statuses[jid] = st = "not_found?"          # non-terminal: ask again
            unknown_runs[jid] = unknown_runs.get(jid, 0) + 1 if st == "unknown" else 0
            if wait and unknown_runs[jid] >= unknown_limit:
                statuses[jid] = "not_found"
                progress.detail(
                    SRC, f"{jid}: no status after {unknown_runs[jid]} polls — the job never "
                         f"appeared on the server (check WXD_SPARK_ENGINE_ID, the bucket, "
                         f"WXD_INGEST_STORAGE_NAME)", "FAIL")
        progress.detail(
            SRC, f"ingestion status ({runlog.fmt_duration(time.time() - started)}):")
        for jid, st in statuses.items():
            marker = "OK" if st in SUCCESS_STATES else (
                "FAIL" if st in TERMINAL_STATES else None)
            progress.detail(SRC, f"  {st:<12} {jid}", marker)
        pending = [j for j, st in statuses.items() if st not in TERMINAL_STATES]
        if not wait or not pending:
            break
        if time.time() >= deadline:
            progress.detail(
                SRC,
                f"timed out after {timeout}s — {len(pending)} job(s) still running",
                "WARN")
            break
        progress.detail(SRC, f"waiting {interval}s ...")
        time.sleep(interval)

    failed = [j for j, st in statuses.items() if st not in SUCCESS_STATES]
    if failed:
        progress.detail(
            SRC, f"{len(failed)} job(s) not successful: {', '.join(failed)}", "FAIL")
        return 1
    progress.detail(SRC, f"all {len(job_ids)} job(s) finished successfully", "OK")
    return 0


# ---------------------------------------------------------------------------
# Idempotency helpers: row counts and the .state/ingest.json manifest
# ---------------------------------------------------------------------------

def _truthy(name: str) -> bool:
    return os.getenv(name, "").strip().lower() in {"1", "true", "yes", "on"}


def _csv_rowcount(path: Path) -> int | None:
    """Data rows in a CSV (header excluded), or None when the file is missing.

    Parsed with the csv module, not ``wc -l``: a quoted field may contain a
    newline, and a physical-line count would then disagree with Spark's.
    """
    try:
        with path.open(newline="", encoding="utf-8-sig") as fh:
            reader = csv.reader(fh)
            next(reader, None)
            return sum(1 for _ in reader)
    except OSError:
        return None


def _csv_sha256(path: Path) -> str | None:
    """Hex sha256 of a CSV, or None when it is missing."""
    try:
        digest = hashlib.sha256()
        with path.open("rb") as fh:
            for chunk in iter(lambda: fh.read(1 << 20), b""):
                digest.update(chunk)
        return digest.hexdigest()
    except OSError:
        return None


def _table_rowcount(target: str) -> int | None:
    """``count(*)`` of a fully qualified table, or None when it does not exist.

    Any other failure (auth, network, engine paused) is re-raised: reading
    "unreachable" as "missing" would make the default path DROP a good table.
    """
    try:
        cur = _presto_conn().cursor()
        cur.execute(f"SELECT count(*) FROM {target}")
        rows = cur.fetchall()
        return int(rows[0][0])
    except Exception as exc:  # noqa: BLE001 - classified just below
        text = str(exc).lower()
        if "does not exist" in text or "not_found" in text:
            return None
        raise


def _load_state() -> dict:
    """The manifest, or {} when missing/corrupt — unknown means 'do not skip'."""
    try:
        data = json.loads(STATE_FILE.read_text())
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


_STATE_LOCK = threading.Lock()

# The manifest is keyed by table name. The Spark use case loads the same four CSVs
# into its own raw schema, so its entries get a "spark/" prefix and never collide
# with (or hide) the dbt entries that bin/demo status reads.
STATE_KEY_PREFIX = ""


def _state_key(table: str) -> str:
    return f"{STATE_KEY_PREFIX}{table}"


def _save_state(state: dict) -> None:
    """Atomic write (tmp + os.replace), mode 0600. Failure is a warning only."""
    try:
        STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
        tmp = STATE_FILE.with_name(STATE_FILE.name + f".tmp{os.getpid()}")
        tmp.write_text(json.dumps(state, indent=2, sort_keys=True) + "\n")
        os.chmod(tmp, 0o600)
        os.replace(tmp, STATE_FILE)
    except OSError as exc:
        progress.detail(SRC, f"could not write {STATE_FILE}: {exc}", "WARN")


def _record_table(table: str, csv_sha: str | None, rows: int | None) -> None:
    """Record one successfully loaded table (read-modify-write under a lock)."""
    with _STATE_LOCK:
        state = _load_state()
        tables = state.get("tables")
        if not isinstance(tables, dict):
            tables = {}
        tables[_state_key(table)] = {"csv_sha256": csv_sha, "rows": rows, "ts": int(time.time())}
        state["tables"] = tables
        state["ts"] = int(time.time())
        _save_state(state)


def _record_result(result: str) -> None:
    with _STATE_LOCK:
        state = _load_state()
        state["last_result"] = result
        state["ts"] = int(time.time())
        _save_state(state)


def _plan_table(csv_name: str, table: str, target: str, state: dict,
                force: bool, keep_data: bool) -> tuple[bool, str]:
    """Decide one table: (skip?, reason). Never writes and never drops."""
    if force:
        return False, "forced"
    local_csv = SEEDS_DIR / csv_name
    local = _csv_rowcount(local_csv)
    try:
        remote = _table_rowcount(target)
    except Exception as exc:  # noqa: BLE001
        if keep_data:
            return True, f"kept (could not count rows: {exc})"
        return False, f"cannot verify existing table ({exc})"
    if remote is None:
        return False, "table missing"
    if keep_data:
        if local is not None and local != remote:
            progress.detail(SRC, f"{table}: remote has {remote} rows, local CSV {local} "
                                 f"- kept anyway (--keep-data); use --force to reload",
                            "WARN")
        return True, f"kept ({remote} rows)"
    if local is None:
        return False, "local CSV not found, cannot compare"
    if remote != local:
        return False, f"row count differs (remote {remote}, local {local})"
    rec = (state.get("tables") or {}).get(_state_key(table)) or {}
    if rec.get("csv_sha256") != _csv_sha256(local_csv):
        return False, "CSV changed or not recorded since last load"
    return True, f"{remote} rows match"


def _ui_url() -> str:
    """Deep link to the console page that shows this run's ingestion history.

    Printed at the end because the CLI only ever reports a status word: when a
    job fails, the Spark driver log behind this page is the only place the
    actual reason appears.
    """
    base = os.getenv("WXD_CONSOLE_URL", f"https://{_env('WXD_CPD_HOST')}/watsonx-data/#")
    return f"{base.rstrip('/')}/data-manager?instanceId={_env('WXD_INSTANCE_ID')}"


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Build the CLI and reject values the body cannot act on.

    Every option is typed and bounded here rather than checked later, because
    the cheap failures in this script are the ones that only show up minutes in:
    a zero poll interval, a timeout that expires before the first status read,
    or a batch id with a space in it that the watsonx.data API turns into an
    opaque 400 on submission number one of four.
    """
    parser = argparse.ArgumentParser(
        description="Load demo CSVs into watsonx.data via cpdctl ingestion."
    )
    parser.add_argument("--status", action="store_true",
                        help="Don't submit; just report status of the batch's jobs.")
    parser.add_argument("--wait", action="store_true",
                        help="After submitting (or with --status), poll until all jobs finish.")
    parser.add_argument("--batch", type=_batch_id, metavar="ID",
                        help="Batch id to check (default: current Unix timestamp).")
    parser.add_argument("--interval", type=_positive_int, default=20, metavar="SECONDS",
                        help="Seconds between status polls when waiting (default: 20).")
    parser.add_argument("--timeout", type=_positive_int, default=900, metavar="SECONDS",
                        help="Max seconds to wait for all jobs (default: 900).")
    # Two, not four, and not one.
    #
    # RUNBOOK.md has always said "Firing 4 jobs simultaneously caused eventlog
    # directory collisions and silent FAILED status" — and the default here was
    # 4 anyway, so the documented failure mode was the shipped behaviour. It
    # reproduces: on 2026-09-07 raw_component_state died at 134s with a bare
    # `user_error` while the other three were still starting, and the identical
    # command succeeded on its own.
    #
    # Sequential is the safe extreme but costs the most: one job alone takes
    # ~395s regardless of row count (Spark start-up dominates), so four in a row
    # is ~26 minutes. Two at a time runs in two waves of ~395s — about 13
    # minutes, close to the ~8 minutes four-at-once achieves when it works and
    # well under the ~15 minutes it costs once a retry fires.
    parser.add_argument("--parallel", type=int, default=2, choices=range(1, 5),
                        metavar="{1,2,3,4}",
                        help="Ingestion jobs to run at once (default: 2). "
                             "1 = fully sequential; 4 = all tables at once, which "
                             "contends for Spark executor slots.")
    # No metavar on purpose: argparse renders the choices in its place, and the
    # table names are long enough that "one of these four" is the only usable
    # help. A typo here otherwise creates an empty `tables` dict and the run
    # succeeds having ingested nothing.
    parser.add_argument("--table", type=str, choices=sorted(TABLES.values()),
                        help="Submit/check only this table.")
    parser.add_argument("--target", choices=("dbt", "spark"), default="dbt",
                        help="Which use case's raw schema to load: dbt = WXD_INGEST_SCHEMA "
                             "(<WXD_SCHEMA>_01_raw, default), spark = WXD_SPARK_RAW_SCHEMA "
                             "(<WXD_SPARK_SCHEMA>_01_raw). Same CSVs, separate tables.")
    parser.add_argument("--force", action="store_true",
                        help="Reload every table: DROP + ingest, even when it already "
                             "matches (env: WXD_INGEST_FORCE=1).")
    parser.add_argument("--keep-data", dest="keep_data", action="store_true",
                        help="Never DROP: skip every table that already exists (warns "
                             "when its row count differs from the local CSV).")
    parser.add_argument("--check", action="store_true",
                        help="Plan only, change nothing. Exit 0 = every table current, "
                             "3 = something would be loaded, other = error.")
    return parser.parse_args(argv)


def _precheck_s3(input_base: str, csv_names: list[str]) -> None:
    """Fail early (before any DROP) when a source CSV is not in object storage.

    Best effort: with no boto3, endpoint, credentials or a reachable endpoint the
    check is skipped with a warning - cpdctl would then report the problem itself.
    Only a definite "not found" stops the run.
    """
    from urllib.parse import urlparse
    parsed = urlparse(input_base)
    bucket, base_key = parsed.netloc, parsed.path.strip("/")
    endpoint = os.getenv("WXD_OBJECT_STORE_ENDPOINT", "").strip()
    if not endpoint or not bucket:
        progress.detail(SRC, "S3 pre-check skipped (WXD_OBJECT_STORE_ENDPOINT not set)", "WARN")
        return
    try:
        import importlib.util
        import boto3
        import botocore.config
        from botocore.exceptions import ClientError
        spec = importlib.util.spec_from_file_location(
            "_upload_assets", ROOT / "scripts" / "data" / "upload_assets.py")
        up = importlib.util.module_from_spec(spec)
        sys.modules['_upload_assets'] = up   # py3.14: dataclasses look the module up
        spec.loader.exec_module(up)
        endpoint = up._normalise_endpoint(endpoint)
        access_key, secret_key = up._object_store_credentials()
        s3 = boto3.client(
            "s3", endpoint_url=endpoint, aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            region_name=os.getenv("WXD_OBJECT_STORE_REGION", "us-east-1"),
            verify=tls.verify(label="ingest"),
            config=botocore.config.Config(connect_timeout=5, read_timeout=20,
                                          retries={"max_attempts": 1}))
        missing = []
        for name in csv_names:
            key = f"{base_key}/{name}" if base_key else name
            try:
                s3.head_object(Bucket=bucket, Key=key)
            except ClientError as exc:
                code = str(exc.response.get("Error", {}).get("Code", ""))
                if code in {"404", "NoSuchKey", "NotFound"}:
                    missing.append(f"s3://{bucket}/{key}")
                else:
                    raise
    except (Exception, SystemExit) as exc:  # noqa: BLE001 - advisory pre-check only
        progress.detail(SRC, f"S3 pre-check skipped ({type(exc).__name__}: {exc})", "WARN")
        return
    if missing:
        raise SystemExit("  [ingest] source CSV(s) not in object storage:\n    "
                         + "\n    ".join(missing)
                         + "\n  Run `bin/demo upload` first. Nothing was dropped or submitted.")
    progress.detail(SRC, f"S3 pre-check: {len(csv_names)} source CSV(s) present", "OK")


def _run(args: argparse.Namespace) -> int:
    """Do the ingestion. Split from :func:`main` only so the whole stage can be
    timed and recorded around it on every exit path, including a SystemExit
    raised by a missing environment variable."""
    if load_dotenv is not None:
        load_dotenv(ROOT / ".env")

    if not args.check and shutil.which("cpdctl") is None:
        raise SystemExit(
            "cpdctl not found on PATH.\n"
            "Install from: https://github.com/IBM/cpdctl/releases\n"
            "Then re-run this script."
        )

    catalog      = _env("WXD_SPARK_CATALOG", "iceberg_data")
    engine_id    = _env("WXD_SPARK_ENGINE_ID")
    global STATE_KEY_PREFIX
    if args.target == "spark":
        ingest_schema = os.getenv(
            "WXD_SPARK_RAW_SCHEMA", f"{os.getenv('WXD_SPARK_SCHEMA', 'spark_lh')}_01_raw")
        STATE_KEY_PREFIX = "spark/"
    else:
        ingest_schema = os.getenv("WXD_INGEST_SCHEMA", f"{os.getenv('WXD_SCHEMA', 'dbt_lh')}_01_raw")
        STATE_KEY_PREFIX = ""
    instance_id  = _env("WXD_INSTANCE_ID")
    # cpdctl uses s3:// (not s3a://)
    # WXD_SPARK_INPUT_BASE = s3a://bucket/lakehouse_demo/raw  — already the raw/ directory
    # Canonical default (same rule as upload/submit): s3a://<bucket>/<prefix>/raw.
    _bucket = os.getenv("WXD_SPARK_ASSET_BUCKET", "").strip() or "iceberg-bucket"
    _prefix = (os.getenv("WXD_SPARK_ASSET_PREFIX", "").strip() or "lakehouse_demo").strip("/")
    _base_env = os.getenv("WXD_SPARK_INPUT_BASE", "").strip()
    if not _base_env:
        _base_env = f"s3a://{_bucket}/{_prefix}/raw"
        progress.detail(SRC, f"WXD_SPARK_INPUT_BASE is not set; using the canonical default "
                             f"{_base_env}", "WARN")
    input_base   = _base_env.replace("s3a://", "s3://").rstrip("/")
    batch        = args.batch or os.getenv("WXD_INGEST_BATCH_ID") or str(int(time.time()))

    tables = dict(TABLES)
    if args.table:
        tables = {k: v for k, v in TABLES.items() if v == args.table}

    # Every source CSV must exist locally before anything is dropped or submitted:
    # a FileNotFoundError inside a worker used to kill the pool and skip the summary.
    if not args.status:
        missing_csv = [n for n in tables if not (SEEDS_DIR / n).is_file()]
        if missing_csv:
            raise SystemExit(
                "  [ingest] missing local seed CSV(s) in 01-dbt/seeds: "
                + ", ".join(missing_csv)
                + "\n  Run `bin/demo setup` (converts data/input/* into the seeds), then "
                  "`bin/demo upload`. Nothing was dropped or submitted.")

    job_ids = [f"ingest-{tbl}-{batch}" for tbl in tables.values()]
    if args.target == "spark":
        job_ids = [f"ingest-spark-{tbl}-{batch}" for tbl in tables.values()]

    progress.banner("Medallion Lakehouse — cpdctl CSV Ingestion", [
        ("Catalog",       catalog),
        ("Spark engine",  engine_id),
        ("Target schema", f"{catalog}.{ingest_schema}  (--target {args.target})"),
        ("Source base",   f"{input_base}/"),
        ("Batch",         batch),
        ("Tables",        ", ".join(tables.values())),
    ])

    force = args.force or _truthy("WXD_INGEST_FORCE")
    if force and args.keep_data:
        raise SystemExit("--force and --keep-data contradict each other; pick one.")

    if args.check:
        # Presto only: no cpdctl config sync, no schema creation, no writes.
        state = _load_state()
        would = 0
        for csv_name, table in tables.items():
            target = f"{catalog}.{ingest_schema}.{table}"
            skip, why = _plan_table(csv_name, table, target, state, force, args.keep_data)
            progress.detail(SRC, f"{'current' if skip else 'would load':<10} {table}  ({why})",
                            "OK" if skip else "WARN")
            would += 0 if skip else 1
        progress.detail(SRC, f"{len(tables) - would}/{len(tables)} table(s) current, "
                             f"{would} would load", "OK" if not would else "WARN")
        return EXIT_WOULD_RUN if would else 0

    cpdctl_profile = _ensure_cpdctl_auth()

    if args.status:
        return _report_status(job_ids, instance_id, cpdctl_profile,
                              args.wait, args.interval, args.timeout)

    progress.detail(SRC, "ensuring target schema exists")
    _ensure_schema(catalog, ingest_schema)

    # Decide per table before anything is dropped: a table that already holds
    # the same rows from the same CSV is left alone (the skip path never DROPs).
    state = _load_state()
    table_list = []
    skipped = 0
    for csv_name, table in tables.items():
        target = f"{catalog}.{ingest_schema}.{table}"
        skip, why = _plan_table(csv_name, table, target, state, force, args.keep_data)
        if skip:
            skipped += 1
            progress.detail(SRC, f"skip {table} ({why})", "OK")
        else:
            progress.detail(SRC, f"load {table} ({why})")
            table_list.append((csv_name, table))
    if table_list and not args.keep_data:
        progress.detail(
            SRC, "note: tables being loaded are DROPped first, so a failed load leaves "
                 "that table missing until the next run (--keep-data never drops)",
            "WARN")
    if not table_list:
        progress.summary(SRC, [("Result", f"skipped {skipped} table(s) - all current"),
                               ("Reload", "bin/demo ingest --force")], ok=True)
        _record_result("skipped")
        return 0

    _precheck_s3(input_base, [c for c, _t in table_list])

    failures  = 0
    rejected  = 0          # tables for which no job was ever created
    submitted = []

    # The history bucket for the per-table steps. arg_signature() keeps
    # --parallel's value and drops positional values, so `--wait --parallel 2`
    # is one bucket whichever table it ran and however the batch id was named.
    history_args = list(sys.argv[1:])

    def _ingest_attempt(idx: int, csv_name: str, table: str,
                        attempt: int) -> tuple[str, str]:
        """Submit + wait for one ingestion job. Returns (job_id, outcome).

        outcome is "ok"; "failed" (the job ran and did not succeed);
        "running" (the submit or the wait timed out, so the job may still be
        writing to the table); or "rejected" (no job was created — the DROP or
        the submit call failed).

        The Step handle is a local, deliberately. Up to four of these run at
        once in the ThreadPoolExecutor below, so a shared "current step" would
        stamp one table's elapsed time onto another's history record and make
        every future estimate wrong in a way nothing would ever flag.
        """
        target    = f"{catalog}.{ingest_schema}.{table}"
        # A retry needs its own job id: cpdctl keys the run by it, so reusing
        # one would collide with the failed run instead of starting a new one.
        _jp       = "ingest-spark-" if args.target == "spark" else "ingest-"
        job_id    = f"{_jp}{table}-{batch}" if attempt == 1 \
                    else f"{_jp}{table}-{batch}-r{attempt}"
        submit_to = TABLE_SUBMIT_TIMEOUTS.get(csv_name, CPDCTL_CREATE_TIMEOUT)
        wait_to   = TABLE_WAIT_TIMEOUTS.get(csv_name, CPDCTL_CREATE_TIMEOUT)
        s3_path   = f"{input_base}/{csv_name}"
        # Detail lines from concurrent tables interleave, so each one still
        # carries the [idx/N] tag the step frame shows.
        tag       = f"[{idx}/{len(table_list)}]" if attempt == 1 \
                    else f"[{idx}/{len(table_list)} try {attempt}]"

        st = progress.step(SRC, table, index=idx, total=len(table_list),
                           attempt=attempt, sub="table", history_step="ingest",
                           args=history_args)
        st.start()
        try:
            progress.detail(SRC, f"{tag} {csv_name} → {target}")

            # cpdctl maps CSV columns to the schema BY POSITION, so a header that
            # differs from TABLE_SCHEMAS lands values in the wrong column with no
            # error (a dropped empty column once shifted TagesDatum into
            # Abschlussdatum). Refuse to load rather than load shifted data.
            schema = TABLE_SCHEMAS.get(csv_name)
            if schema is not None:
                with open(SEEDS_DIR / csv_name, encoding="utf-8", newline="") as fh:
                    header = next(csv.reader(fh), [])
                expected = [c["header_name"] for c in schema]
                if header != expected:
                    st.fail(f"{csv_name}: header does not match TABLE_SCHEMAS "
                            f"(csv {len(header)} cols, schema {len(expected)}); "
                            f"first difference: "
                            f"{next((f'{a!r} vs {b!r}' for a, b in zip(header, expected) if a != b), 'length')}"
                            f" — not loading (cpdctl maps by position)")
                    return job_id, "rejected"

            # Drop table first so re-runs start clean (cpdctl appends by default).
            # A failed DROP aborts this attempt unless the table is confirmed gone:
            # loading on top of the old rows would duplicate the raw data.
            # --keep-data never drops: a table only reaches here when it is missing.
            if not args.keep_data:
                try:
                    cur = _presto_conn().cursor()
                    cur.execute(f"DROP TABLE IF EXISTS {target}")
                    progress.detail(SRC, f"{tag} DROP TABLE IF EXISTS {target}", "OK")
                except Exception as exc:  # noqa: BLE001
                    try:
                        still_there = _table_rowcount(target) is not None
                    except Exception:  # noqa: BLE001 - cannot confirm it is gone
                        still_there = True
                    if still_there:
                        st.fail(f"could not drop {target}: {exc} — not loading "
                                f"(cpdctl would append to the old rows)")
                        return job_id, "rejected"
                    progress.detail(
                        SRC, f"{tag} DROP raised ({exc}) but {target} is gone", "WARN")

            cmd = [
                "cpdctl", "wx-data", "ingestion", "create",
                "--instance-id",       instance_id,
                "--source-data-files", s3_path,
                "--source-file-type",  "csv",
                "--target-table",      target,
                "--engine-id",         engine_id,
                "--job-id",            job_id,
            ]
            schema = TABLE_SCHEMAS.get(csv_name)
            if schema is not None:
                cmd += ["--schema", json.dumps(schema)]
            cmd += ["--profile", cpdctl_profile]
            if storage := os.getenv("WXD_INGEST_STORAGE_NAME"):
                cmd += ["--storage-name", storage]

            progress.detail(SRC, f"{tag} submitting: $ " + " ".join(cmd))

            try:
                result = subprocess.run(cmd, text=True, timeout=submit_to)
            except subprocess.TimeoutExpired:
                st.fail(f"submission timed out after {submit_to}s")
                return job_id, "running"

            if result.returncode != 0:
                st.fail(f"submission failed (exit {result.returncode})")
                return job_id, "rejected"

            progress.detail(SRC, f"{tag} submitted {job_id}", "OK")

            # Poll until terminal state.
            progress.detail(
                SRC, f"{tag} waiting for {job_id} to complete (up to {wait_to}s)")
            deadline  = time.time() + wait_to
            status    = "unknown"
            while time.time() < deadline:
                status = _job_status(job_id, instance_id, cpdctl_profile)
                if status in TERMINAL_STATES:
                    # The closing ok()/fail() line below reports this poll; a
                    # tick as well would print the same outcome twice.
                    break
                # tick() carries elapsed against expected and the percentage,
                # which is what separates a slow Spark start-up from a hung one.
                st.tick(status)
                time.sleep(args.interval)

            if status not in SUCCESS_STATES:
                st.fail(f"{job_id} ended with status '{status}'")
                return job_id, "failed" if status in TERMINAL_STATES else "running"

            st.ok(job_id)
            # Record what is now in the table so the next run can skip it.
            try:
                rows_now = _table_rowcount(target)
            except Exception:  # noqa: BLE001 - state is an optimisation only
                rows_now = None
            _record_table(table, _csv_sha256(SEEDS_DIR / csv_name), rows_now)
            return job_id, "ok"
        except BaseException as exc:
            # _close() is idempotent, so this only fires for something the body
            # did not anticipate. Without it an unexpected error would leave the
            # step open: no closing line, and no record of the attempt at all.
            st.fail(f"{type(exc).__name__}: {exc}")
            raise

    def _ingest_one(idx: int, csv_name: str, table: str) -> tuple[str, bool]:
        """Run one table's ingestion, retrying a failed attempt.

        Returns (the id of the last job the server accepted, or "" when every
        attempt was rejected, success). A later accepted job supersedes an
        earlier failed one. A rejected submit created no job, so its id is never
        returned — polling it would only wait out --timeout. An attempt that
        timed out is not retried: its job may still be running and a retry would
        DROP the table underneath it; the --wait status check decides instead.

        Each job asks the Spark engine for its own 2G driver plus a 2G
        executor, so concurrent submissions compete for executor slots. When
        the engine is already busy, a job can die during start-up with a bare
        `user_error` and return code 1 — the same CSV, schema and command then
        succeed on their own. That is a scheduling outcome, not a data defect,
        so it must not take the whole pipeline down; a genuinely bad CSV fails
        every attempt and still reports failure.

        `--parallel` (default 2) limits how many run at once; the retry here is
        the second line of defence for the contention that remains.
        """
        accepted = ""
        for attempt in range(1, INGEST_ATTEMPTS + 1):
            job_id, outcome = _ingest_attempt(idx, csv_name, table, attempt)
            if outcome != "rejected":
                accepted = job_id
            if outcome == "ok":
                return accepted, True
            if outcome == "running":
                progress.detail(
                    SRC, f"[{idx}/{len(table_list)}] {table}: {job_id} may still be "
                         f"running — not retrying (a retry would DROP its table)", "WARN")
                break
            if attempt < INGEST_ATTEMPTS:
                progress.detail(
                    SRC,
                    f"[{idx}/{len(table_list)}] retrying {table} "
                    f"(attempt {attempt + 1}/{INGEST_ATTEMPTS}) in "
                    f"{INGEST_RETRY_DELAY}s",
                    "WARN")
                time.sleep(INGEST_RETRY_DELAY)
        return accepted, False

    workers = max(1, min(args.parallel, len(table_list)))
    mode    = "parallel (workers={})".format(workers) if workers > 1 else "sequential"
    progress.detail(SRC, f"ingestion mode: {mode}")

    # ── Parallel ingestion via ThreadPoolExecutor ────────────────────────────
    # workers=1  → sequential (original safe default)
    # workers=4  → all 4 tables submitted and waited for concurrently
    # Each thread runs _ingest_one() independently and holds its own Step, so
    # the lines interleave on stderr but every one of them — step frame and
    # detail alike — carries the [idx/N] tag that identifies its table.
    # ─────────────────────────────────────────────────────────────────────────
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = {
            pool.submit(_ingest_one, idx, csv_name, table): (csv_name, table)
            for idx, (csv_name, table) in enumerate(table_list, 1)
        }
        for future in as_completed(futures):
            csv_name, table = futures[future]
            try:
                job_id, ok = future.result()
            except Exception as exc:  # noqa: BLE001 - report per table, keep the summary
                progress.detail(SRC, f"{table}: worker raised {type(exc).__name__}: {exc}",
                                "FAIL")
                job_id, ok = "", False
            if job_id:
                submitted.append(job_id)
            if not ok:
                failures += 1
                rejected += 0 if job_id else 1

    rows: list[tuple[str, object]] = [
        ("Submitted", f"{len(submitted)} job(s)"),
        ("Skipped",   f"{skipped} table(s) already current"),
        ("Failed",    failures),
    ]
    rows += [("job_id", jid) for jid in submitted]
    if submitted:
        rows += [
            ("Console",  _ui_url()),
            ("",         "→ Data manager → Ingestion (history)"),
            ("Re-check",
             f"python scripts/ingest/cpdctl_ingest.py --status --batch {batch}"),
        ]
    progress.summary(SRC, rows, ok=failures == 0)
    _record_result("ran")

    if args.wait and submitted:
        # When we wait, the server-side job status is the authoritative answer,
        # not how the `cpdctl ingestion create` call returned.
        #
        # `create` blocks while the job runs, so a table whose Spark job takes
        # longer than its submit timeout (raw_sap_operations: ~12 min run vs a
        # 300s submit timeout) trips TimeoutExpired client-side even though the
        # server accepted the job and runs it to completion. Counting that as a
        # failure made `ingest --wait` return 1 on a run where all four tables
        # loaded correctly, which silently fails any orchestration around it.
        #
        # Every job the server accepted is in `submitted` (a timed-out submit
        # included), so _report_status checks all of them. A table whose every
        # attempt was rejected created no job at all: it is a failure outright.
        rc = _report_status(submitted, instance_id, cpdctl_profile,
                            wait=True, interval=args.interval, timeout=args.timeout)
        if rejected:
            progress.detail(SRC, f"{rejected} table(s) were never submitted", "FAIL")
            return 1
        if failures and not rc:
            progress.detail(
                SRC,
                f"{failures} submit call(s) returned an error or timed out, but "
                f"every job finished successfully — treating the run as successful. "
                f"Expected for large tables whose Spark job outlives the submit "
                f"timeout.",
                "WARN")
        return 1 if rc else 0

    # Without --wait there is no status to consult, so the submit result is all
    # we have to go on.
    return 1 if failures else 0


def main() -> int:
    """Entry point. Times the whole stage and records it once, then exits.

    The record is written in a ``finally`` so a run that dies on a missing
    environment variable or a rejected API key still leaves a row: the failure
    rate that ``bin/demo status`` reports is only honest if failed runs are
    counted.

    The stage total is NOT recorded here. `bin/demo` wraps every script in a
    step of its own, so recording the stage on both sides would write the
    "ingest" bucket twice per run and quietly double its weight in the median.
    The division of labour is: bash records stages, Python records sub-steps.
    The per-table steps here record themselves under ``sub="table"``, which is
    the bucket the per-table estimate reads — and which must stay separate from
    the stage anyway, since the tables run concurrently and their sum is not
    the stage's wall clock.
    """
    return _run(_parse_args())


if __name__ == "__main__":
    sys.exit(main())
