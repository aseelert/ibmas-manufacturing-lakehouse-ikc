#!/usr/bin/env python3
# -----------------------------------------------------------------------------
#  spark_application_status.py — check a watsonx.data Spark application's status
#
#  Location  : scripts/spark/check_status.py
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : Medallion Lakehouse — dbt + IKC demo
#  Author    : Alexander Seelert — IBM Customer Success Engineer
#  Copyright : (c) 2026 Alexander Seelert — demo asset, provided as-is.
#
#  Changelog :
#    v1.0 (2026-06-26) — Initial version. Checks a watsonx.data Spark
#      application's status via the native Spark engine REST API.
# -----------------------------------------------------------------------------
"""Check a watsonx.data Spark application status.

This script GETs a single Spark application from the watsonx.data native Spark
engine REST API (``.../spark_engines/<engine>/applications/<app_id>``) and
prints its current ``state`` (e.g. ``SUBMITTED`` / ``RUNNING`` / ``FINISHED`` /
``FAILED``) together with the full (secret-redacted) response body and handy
deep links to the application and console UIs.

WHAT & WHY
 - It is the "observability" half of the Spark track: after
   ``submit_spark_application.py`` launches ``load_medallion.py``, this
   script lets the presenter confirm the job progressed to ``FINISHED`` before
   showing the resulting bronze/silver/gold Iceberg tables.
 - Auth precedence mirrors the submitter: an explicit bearer token, then an
   explicit ZenApiKey, then a ZenApiKey derived from the CPD username + API key.
 - The response JSON is recursively redacted so ``spark.hadoop.wxd.apiKey`` is
   never echoed to the terminal/log.

WHEN TO RUN (demo flow)
 - Immediately after a real (non dry-run) ``submit_spark_application.py``, using
   the application id it printed. Re-run to poll until the state is terminal.

ENV VARS (read)
 - Endpoint/instance : WXD_SPARK_APPLICATIONS_ENDPOINT, WXD_INSTANCE_ID,
   WXD_SPARK_ENGINE_ID, WXD_CPD_HOST, WXD_CONSOLE_URL, WXD_CONSOLE_VIEW
 - Application id    : WXD_SPARK_APPLICATION_ID (fallback when no CLI arg given)
 - Auth (any one)    : WXD_SPARK_BEARER_TOKEN, WXD_ZEN_API_KEY,
   WXD_CPD_USERNAME/WXD_USER + WXD_CPD_API_KEY/WXD_API_KEY
 - TLS               : WXD_SSL_VERIFY

PREREQUISITES
 - Python deps from ``requirements.txt`` (``requests``; ``python-dotenv``
   optional for ``.env`` load). No ``oc login`` / ``cpdctl`` needed — it talks
   straight to the REST API. A reachable, running Spark engine and valid auth.

USAGE
 - With id arg : ``python scripts/spark/check_status.py <app_id>``
 - From env    : ``WXD_SPARK_APPLICATION_ID=<app_id> python scripts/spark/check_status.py``
 - Quietly     : ``python scripts/spark/check_status.py <app_id> --no-body`` — the
   state line and the deep links only, without the full JSON on stdout.

SIDE EFFECTS / EXIT
 - Read-only against the engine. Prints status + UI links.
 - Application id: the CLI argument, else WXD_SPARK_APPLICATION_ID, else the id recorded by the last
   submit in .state/spark-last.json.
 - Exit code = the application's state (a script can poll on it):
     0  FINISHED
     1  FAILED / KILLED / STOPPED / ERROR / DEAD, or the status call itself failed (HTTP >= 400,
        unreadable body, no state), or missing env/auth/id
     3  still going (ACCEPTED / SUBMITTED / STARTING / RUNNING ...): work pending, check again later
   (3 is the repo-wide "work pending" code, see CLAUDE.md.)
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # -> scripts/

from lib import progress, tls  # noqa: E402

tls.init()   # before requests/urllib3 are imported

try:
    from dotenv import load_dotenv
except ImportError:
    load_dotenv = None


ROOT = Path(__file__).resolve().parents[2]
SRC = "spark"


def _env(name: str, default: str | None = None) -> str:
    """Read a required setting, naming the variable when it is missing.

    The engine answers a request with a missing LhInstanceId as a generic 400,
    so the name of the blank variable is the only thing that actually locates
    the problem.
    """
    value = os.getenv(name, default)
    if value is None or value == "":
        raise SystemExit(f"Missing required environment variable: {name}")
    return value


def _app_id(value: str) -> str:
    """argparse type for an application id: non-empty, no stray whitespace.

    A pasted id with a trailing newline is appended straight into the status
    URL and comes back as a 404 that reads as "the application is gone" rather
    than "the id has a newline in it".
    """
    value = value.strip()
    if not value:
        raise argparse.ArgumentTypeError("application id is empty")
    if any(c.isspace() for c in value):
        raise argparse.ArgumentTypeError(f"application id contains whitespace: {value!r}")
    return value


def _ssl_verify() -> bool | str:
    """What to hand ``requests``/prestodb as ``verify`` — see scripts/lib/tls.py."""
    return tls.verify(label="spark")


def _cpd_username() -> str:
    """The CPD account name, stripped of the ``ibmlhapikey_`` prefix.

    That prefix belongs to the Presto/JDBC identity only. Sending it to the CPD
    REST API produces a 401 that looks like a bad API key rather than a bad
    username, so the strip happens here once for both auth paths.
    """
    if username := os.getenv("WXD_CPD_USERNAME"):
        return username
    user = _env("WXD_USER", "ibmlhapikey_cpadmin")
    if user.startswith("ibmlhapikey_"):
        return user.removeprefix("ibmlhapikey_")
    return user


def _authorization_header() -> str:
    """Build the Authorization header, preferring the credential that lasts.

    Order matters: prefer ZenApiKey forms over the stored bearer token. The
    derived ZenApiKey is durable; the bearer token in .env expires and then
    every call 401s with no other symptom.
    """
    if zen_key := os.getenv("WXD_ZEN_API_KEY"):
        return f"ZenApiKey {zen_key}"
    api_key = os.getenv("WXD_CPD_API_KEY") or os.getenv("WXD_API_KEY")
    if api_key:
        encoded = base64.b64encode(f"{_cpd_username()}:{api_key}".encode("utf-8")).decode("ascii")
        return f"ZenApiKey {encoded}"
    if token := os.getenv("WXD_SPARK_BEARER_TOKEN"):
        return f"Bearer {token}"
    raise SystemExit(
        "Missing Spark REST auth. Set WXD_API_KEY/WXD_CPD_API_KEY, WXD_ZEN_API_KEY, "
        "or WXD_SPARK_BEARER_TOKEN."
    )


_SETUP_HINT = "run bin/demo setup (Spark engine discovery writes it to .env)"


def _spark_target() -> tuple[str, str, str]:
    """(applications endpoint, instance id, engine id) from .env — no defaults.

    The engine id may be omitted: it is the ``/spark_engines/<id>/`` segment of
    the endpoint. Exits naming the missing variable rather than guessing.
    """
    missing = [n for n in ("WXD_SPARK_APPLICATIONS_ENDPOINT", "WXD_INSTANCE_ID")
               if not os.getenv(n, "").strip()]
    if missing:
        raise SystemExit(f"{' / '.join(missing)} not set in .env - {_SETUP_HINT}")
    endpoint = os.environ["WXD_SPARK_APPLICATIONS_ENDPOINT"].strip()
    instance_id = os.environ["WXD_INSTANCE_ID"].strip()
    engine_id = os.getenv("WXD_SPARK_ENGINE_ID", "").strip()
    if not engine_id:
        m = re.search(r"/spark_engines/([^/]+)/", endpoint)
        if not m:
            raise SystemExit(f"WXD_SPARK_ENGINE_ID not set in .env - {_SETUP_HINT}")
        engine_id = m.group(1)
    return endpoint, instance_id, engine_id


def _watsonx_ui_url(endpoint: str, instance_id: str) -> str:
    """Build the watsonx.data console URL dynamically from the environment."""
    from urllib.parse import urlparse

    base = os.getenv("WXD_CONSOLE_URL")
    if not base:
        host = os.getenv("WXD_CPD_HOST") or urlparse(endpoint).netloc
        base = f"https://{host}/watsonx-data/#"
    base = base.rstrip("/")
    view = os.getenv("WXD_CONSOLE_VIEW", "infrastructure-manager")
    return f"{base}/{view}?instanceId={instance_id}"


def _spark_app_ui_url(endpoint: str, instance_id: str, engine_id: str, app_id: str) -> str:
    """Direct deep link to a single Spark application's UI (driver/Spark UI)."""
    from urllib.parse import urlparse

    host = os.getenv("WXD_CPD_HOST") or urlparse(endpoint).netloc
    return (
        f"https://{host}/lakehouse/api/v3/{instance_id}"
        f"/spark_engines/{engine_id}/applications/{app_id}/ui"
    )


def _redact(data):
    """Recursively blank the watsonx.data data-access key in a response body.

    The submitted Spark conf comes back in the status payload, key included.
    Printing it verbatim would put a live credential into the terminal
    scrollback and into whatever log bin/demo tees the run to.
    """
    if isinstance(data, dict):
        return {
            key: "<redacted>"
            if key == "spark.hadoop.wxd.apiKey" or str(key).endswith("auth.apiKey")
            else _redact(value)
            for key, value in data.items()
        }
    if isinstance(data, list):
        return [_redact(value) for value in data]
    return data


def _last_application_id() -> str:
    """The id of the last submit, from .state/spark-last.json ('' when there is none)."""
    try:
        data = json.loads((ROOT / ".state" / "spark-last.json").read_text())
        return str(data.get("application_id") or "").strip()
    except (OSError, ValueError, AttributeError):
        return ""


_FAILED = {"FAILED", "KILLED", "STOPPED", "ERROR", "DEAD"}


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the CLI. The application id may also come from the environment.

    ``bin/demo spark status <id>`` passes it positionally; a presenter polling
    the same job repeatedly exports WXD_SPARK_APPLICATION_ID instead. Both are
    supported, which is why the positional is optional rather than required.
    """
    parser = argparse.ArgumentParser(
        description="Check a watsonx.data Spark application's status.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "app_id",
        nargs="?",
        type=_app_id,
        default=None,
        metavar="APP_ID",
        help="Spark application id (default: $WXD_SPARK_APPLICATION_ID, else the last submit in "
             ".state/spark-last.json).",
    )
    parser.add_argument(
        "--no-body",
        action="store_true",
        help="Do not print the full (redacted) response JSON — state and links only.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Fetch one Spark application's state and print where to look at it.

    Read-only, and non-2xx is raised rather than swallowed: this is what a
    presenter uses to decide whether the medallion tables exist yet, so a status
    call that failed must not read as "not finished".
    """
    args = _parse_args(argv)

    if load_dotenv is not None:
        load_dotenv(ROOT / ".env")

    try:
        import requests
    except ImportError as exc:
        raise SystemExit(
            "Missing dependency 'requests'. Install dependencies with: python -m pip install -r requirements.txt"
        ) from exc

    app_id = args.app_id or os.getenv("WXD_SPARK_APPLICATION_ID", "").strip() or _last_application_id()
    if not app_id:
        raise SystemExit("No application id: pass one, set WXD_SPARK_APPLICATION_ID, or run a submit first "
                         "(.state/spark-last.json has none)")
    # No built-in fallbacks: a cluster's engine ids and instance id drift on
    # re-provision, and a stale default would POST to a deleted engine (404)
    # instead of saying what is missing.
    endpoint, instance_id, engine_id = _spark_target()

    state = None
    step = progress.step(SRC, f"status {app_id}", history_step="spark/status").start()
    response = requests.get(
        f"{endpoint.rstrip('/')}/{app_id}",
        headers={
            "Authorization": _authorization_header(),
            "LhInstanceId": instance_id,
        },
        verify=_ssl_verify(),
        timeout=60,
    )
    try:
        body = response.json()
        state = body.get("state") if isinstance(body, dict) else None
        rendered = json.dumps(_redact(body), indent=2)
    except ValueError:
        rendered = response.text

    if response.status_code >= 400:
        step.fail(f"HTTP {response.status_code}")
    else:
        step.ok(f"HTTP {response.status_code}" + (f" · state {state}" if state else ""))

    # The body stays on stdout: it is the data the caller asked for, and it is
    # routinely piped into jq. Everything else about this run is on stderr.
    if not args.no_body:
        print(rendered)

    progress.summary(SRC, [
        ("Application", app_id),
        ("State", state or "unknown"),
        ("Spark UI", _spark_app_ui_url(endpoint, instance_id, engine_id, app_id)),
        ("Console", _watsonx_ui_url(endpoint, instance_id)),
        ("Where", f"Infrastructure manager → Spark engine '{engine_id}' → Applications"),
    ], ok=response.status_code < 400)
    if response.status_code >= 400:
        progress.detail(SRC, f"status call failed: HTTP {response.status_code}", "FAIL")
        return 1
    st = (state or "").upper()
    if st == "FINISHED":
        return 0
    if st in _FAILED or not st:
        if not st:
            progress.detail(SRC, "the response carried no state", "FAIL")
        return 1
    return 3   # still going: work pending


if __name__ == "__main__":
    # Top-level safety net: known errors raise SystemExit with a clear message and
    # are passed through; anything unexpected is logged with context and exits 1.
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        progress.detail(SRC, "interrupted by user", "FAIL")
        sys.exit(130)
    except SystemExit:
        raise
    except Exception as exc:  # noqa: BLE001 — log the unexpected failure, then exit non-zero
        import traceback
        progress.detail(SRC, f"unexpected failure: {exc}", "FAIL")
        traceback.print_exc()
        sys.exit(1)
