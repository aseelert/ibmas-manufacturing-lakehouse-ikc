#!/usr/bin/env python3
# -----------------------------------------------------------------------------
#  submit_spark_application.py — submit the Spark medallion demo to watsonx.data
#
#  Location  : scripts/spark/submit_job.py
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : Manufacturing Lakehouse — dbt + IKC demo
#  Author    : Alexander Seelert — IBM Customer Success Engineer
#  Copyright : (c) 2026 Alexander Seelert — demo asset, provided as-is.
#
#  Changelog :
#    v1.0 — Initial version. Submits load_medallion.py to the Spark engine.
#    v1.1 (2026-06-26) — Gold materialisation parity with dbt. The Spark app
#      writes all three gold marts as Iceberg/PARQUET tables so they are directly
#      queryable by Presto and Metabase. Real submissions poll to a terminal state
#      by default; disable with WXD_SPARK_WAIT=false.
#    v1.2 (2026-08-20) — OpenLineage / Marquez integration (Option A: per-job).
#      When OPENLINEAGE_URL is set in .env the five openlineage-spark conf keys
#      (spark.jars.packages, spark.extraListeners, transport.type/url/endpoint,
#      namespace, parentJobName) are automatically appended to the submission
#      payload. No-op when OPENLINEAGE_URL is unset. Set
#      OPENLINEAGE_SPARK_ENABLED=false to disable while keeping the URL.
#    v1.3 (2026-10-30) — --mode merge: submits 02-spark/spark/merge_medallion.py (the
#      Kafka-sink-written bronze tables -> MERGE INTO silver/gold in the Kafka schemas).
#      The default mode is unchanged.
# -----------------------------------------------------------------------------
"""Submit the Spark medallion demo to the watsonx.data Spark engine.

This script POSTs a Spark application submission to the watsonx.data native
Spark engine REST API (``.../spark_engines/<engine>/applications``). It is the
"compute" half of the demo's Spark track: it launches ``load_medallion.py``
inside the engine, which builds the bronze/silver/gold Iceberg namespaces from
the raw objects already staged in object storage.

WHAT & WHY
 - Assembles the ``application_details`` payload (application URI + Spark conf),
   propagating the demo's runtime env vars (input base, catalog, schema, batch
   id) to the driver AND executors via every prefix the engine might honor
   (``spark.executorEnv``, ``spark.yarn.appMasterEnv``, ``spark.driverEnv``,
   ``spark.kubernetes.driverEnv``) so the job sees them wherever it runs.
 - Injects the watsonx.data data-access key as ``spark.hadoop.wxd.apiKey`` so
   Spark can read/write the Iceberg catalog's object storage.
 - Best-effort pre-creates the bronze/silver/gold namespaces THROUGH PRESTO so
   they land at the catalog warehouse root with NO Hive ``.db`` suffix (the
   Iceberg catalog ignores ``CREATE NAMESPACE ... LOCATION``, so Presto is the
   only lever for the on-disk layout). A failure here is non-fatal.

WHEN TO RUN (demo flow)
 - After the raw objects have been staged to object storage (the ingest/storage
   steps) and while the Spark engine (``WXD_SPARK_ENGINE_ID``) is running.
 - Defaults to DRY RUN: it prints the redacted payload and exits 0. Pass
   ``--submit`` (or ``WXD_SPARK_DRY_RUN=false`` on the command line) to actually
   submit. After submission, poll with
   ``scripts/spark/check_status.py <app_id>``.

ENV VARS (read)
 - Endpoint/instance : WXD_SPARK_APPLICATIONS_ENDPOINT, WXD_INSTANCE_ID,
    WXD_SPARK_ENGINE_ID, WXD_CPD_HOST, WXD_CONSOLE_URL, WXD_CONSOLE_VIEW
 - Payload           : WXD_SPARK_APPLICATION, WXD_SPARK_INPUT_BASE,
    WXD_SPARK_CATALOG, WXD_SPARK_SCHEMA, WXD_SPARK_INGEST_BATCH_ID
 - Spark sizing      : WXD_SPARK_EXECUTOR_CORES, WXD_SPARK_EXECUTOR_MEMORY,
    WXD_SPARK_DRIVER_CORES, WXD_SPARK_DRIVER_MEMORY
 - Auth (any one)    : WXD_SPARK_BEARER_TOKEN, WXD_ZEN_API_KEY,
    WXD_CPD_USERNAME/WXD_USER + WXD_CPD_API_KEY/WXD_API_KEY,
    WXD_CPD_PASSWORD, WXD_CPD_AUTH_URL, WXD_SPARK_WXD_APIKEY
 - Presto pre-create : WXD_HOST, WXD_PORT, WXD_USER, WXD_API_KEY,
    WXD_SPARK_BRONZE_SCHEMA, WXD_SPARK_SILVER_SCHEMA, WXD_SPARK_GOLD_SCHEMA
 - TLS / control     : WXD_SSL_VERIFY, WXD_SPARK_DRY_RUN, WXD_SPARK_WAIT
 - OpenLineage       : OPENLINEAGE_URL (enables auto-injection when set),
    OPENLINEAGE_SPARK_NAMESPACE (default WXD_SPARK_SCHEMA = spark_lh),
    OPENLINEAGE_SPARK_JAR_VERSION (default "1.55.0"; `latest` asks Maven Central), OPENLINEAGE_SPARK_SCALA (default 2.13),
    OPENLINEAGE_SPARK_ENABLED (set "false" to disable while keeping URL)

PREREQUISITES
 - Python deps from ``requirements.txt`` (``requests``; ``prestodb`` optional
   for the namespace pre-create; ``python-dotenv`` optional for ``.env`` load).
 - A reachable, running watsonx.data Spark engine and valid Spark REST auth.
   No ``oc login`` / ``cpdctl`` needed — this talks straight to the REST API.

MODES
 - ``--mode medallion`` (default): load_medallion.py, full rebuild from the raw tables.
 - ``--mode merge``: merge_medallion.py, incremental MERGE INTO from the Kafka bronze
   tables written by the Iceberg sink (WXD_KAFKA_SCHEMA, default kafka_lh_02_bronze) into
   kafka_lh_03_silver|04_gold. There is no Kafka raw layer. Extra env:
   WXD_SPARK_MERGE_APPLICATION (default: WXD_SPARK_APPLICATION with the file name
   swapped), WXD_KAFKA_SCHEMA, WXD_KAFKA_MERGE_SCHEMA / _SILVER_ / _GOLD_SCHEMA,
   WXD_KAFKA_MERGE_ENTITIES, WXD_KAFKA_MERGE_FULL_REFRESH, WXD_KAFKA_MERGE_GOLD,
   WXD_KAFKA_MERGE_GOLD_MODE. Options: --entities, --full-refresh, --no-gold, --gold-mode.

USAGE
 - Dry run (default) : ``python scripts/spark/submit_job.py``
 - Real submit       : ``python scripts/spark/submit_job.py --submit``
                       (or ``WXD_SPARK_DRY_RUN=false python ...`` — a .env value alone is not enough)

SIDE EFFECTS / EXIT
 - On a real run: creates Iceberg namespaces via Presto (best-effort) and
   launches a Spark application on the engine. Prints the application id and
   deep links and records it in .state/spark-last.json (also when no id came back).
 - Exit 0: dry run, or the application FINISHED, or WXD_SPARK_WAIT=false (submitted, outcome
   NOT known - a loud warning is printed). Exit 1: not FINISHED (failed / killed / poll timeout /
   polling aborted), or a previous app from spark-last.json is still running (--force overrides).
   SystemExit (message): missing env/auth, application object missing in S3, submit rejected.
 - Defaults (canonical, blank = unset): WXD_SPARK_ASSET_BUCKET=iceberg-bucket,
   WXD_SPARK_ASSET_PREFIX=lakehouse_demo, WXD_SPARK_APPLICATION=s3a://<bucket>/<prefix>/app/load_medallion.py,
   WXD_SPARK_INPUT_BASE=s3a://<bucket>/<prefix>/raw.
"""

from __future__ import annotations

import base64
import argparse
import json
import os
import re
import sys
import time
from pathlib import Path
from typing import Any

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
    """Read a required setting, naming the variable when it is blank.

    Several of these are consumed deep inside the submission payload, where a
    missing value comes back from the engine as a generic 400 with no clue which
    of the twenty WXD_SPARK_* settings was empty.
    """
    value = os.getenv(name, default)
    if value is None or value == "":
        raise SystemExit(f"Missing required environment variable: {name}")
    return value


def _positive_int(value: str) -> int:
    """argparse type for a duration in seconds that must be greater than zero.

    A ``--poll-interval 0`` would spin the status endpoint as fast as the engine
    answers and get the caller rate-limited; a negative timeout would skip the
    wait entirely while still reporting that it waited.
    """
    try:
        number = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"not an integer: {value!r}")
    if number <= 0:
        raise argparse.ArgumentTypeError(f"must be greater than 0: {number}")
    return number


def _ssl_verify() -> bool | str:
    """What to hand ``requests``/prestodb as ``verify`` — see scripts/lib/tls.py."""
    return tls.verify(label="spark")


_SETUP_HINT = "run bin/demo setup (Spark engine discovery writes it to .env)"


def _spark_target(required: bool = True) -> tuple[str, str, str]:
    """(applications endpoint, instance id, engine id) from .env — no defaults.

    The engine id may be omitted: it is the ``/spark_engines/<id>/`` segment of
    the endpoint. Exits naming the missing variable rather than guessing — unless
    ``required`` is False (a dry run, which contacts nothing): then the payload is
    still printed, with ``<unset: VAR>`` in place of each missing value and a WARN.
    """
    missing = [n for n in ("WXD_SPARK_APPLICATIONS_ENDPOINT", "WXD_INSTANCE_ID")
               if not os.getenv(n, "").strip()]
    if missing and required:
        raise SystemExit(f"{' / '.join(missing)} not set in .env - {_SETUP_HINT}")
    endpoint = os.getenv("WXD_SPARK_APPLICATIONS_ENDPOINT", "").strip() \
        or "<unset: WXD_SPARK_APPLICATIONS_ENDPOINT>"
    instance_id = os.getenv("WXD_INSTANCE_ID", "").strip() or "<unset: WXD_INSTANCE_ID>"
    engine_id = os.getenv("WXD_SPARK_ENGINE_ID", "").strip()
    if not engine_id:
        m = re.search(r"/spark_engines/([^/]+)/", endpoint)
        if m:
            engine_id = m.group(1)
        elif required:
            raise SystemExit(f"WXD_SPARK_ENGINE_ID not set in .env - {_SETUP_HINT}")
        else:
            engine_id = "<unset: WXD_SPARK_ENGINE_ID>"
            missing.append("WXD_SPARK_ENGINE_ID")
    if missing:
        progress.detail(SRC, f"dry run with {', '.join(missing)} unset — a real submit needs "
                             f"them: {_SETUP_HINT}", "WARN")
    return endpoint, instance_id, engine_id


def _watsonx_ui_url(endpoint: str, instance_id: str) -> str:
    """Build the watsonx.data console URL dynamically from the environment.

    Pattern: https://<cpd-host>/watsonx-data/#/<view>?instanceId=<instance-id>
    """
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


def _authorization_header() -> str:
    if zen_key := os.getenv("WXD_ZEN_API_KEY"):
        return f"ZenApiKey {zen_key}"
    if zen_key := _derived_zen_api_key():
        return f"ZenApiKey {zen_key}"
    if token := os.getenv("WXD_SPARK_BEARER_TOKEN"):
        return f"Bearer {token}"
    token = _cpd_bearer_token()
    if token:
        return f"Bearer {token}"
    raise SystemExit(
        "Missing Spark REST auth. Set WXD_SPARK_BEARER_TOKEN or WXD_ZEN_API_KEY, "
        "or set WXD_CPD_USERNAME and WXD_CPD_PASSWORD so a bearer token can be generated."
    )


def _cpd_username() -> str | None:
    """The CPD account name, without the ``ibmlhapikey_`` Presto prefix.

    That prefix is the JDBC identity. Sent to the CPD auth API it 401s as if the
    credential were wrong, which sends the reader looking at the API key.
    """
    if username := os.getenv("WXD_CPD_USERNAME"):
        return username
    user = os.getenv("WXD_USER", "")
    if user.startswith("ibmlhapikey_"):
        return user.removeprefix("ibmlhapikey_")
    return user or None


def _cpd_api_key() -> str | None:
    """The API key, preferring the CPD-specific name over the shared one.

    WXD_API_KEY is the lakehouse key most of this repo uses; WXD_CPD_API_KEY
    exists for a deployment where the two identities genuinely differ.
    """
    return os.getenv("WXD_CPD_API_KEY") or os.getenv("WXD_API_KEY")


def _derived_zen_api_key() -> str | None:
    """A ZenApiKey built from username + API key, or None if either is missing.

    Preferred over a stored bearer token because the API key does not expire —
    see CLAUDE.md: the key is durable, the token is not.
    """
    username = _cpd_username()
    api_key = _cpd_api_key()
    if not username or not api_key:
        return None
    return base64.b64encode(f"{username}:{api_key}".encode("utf-8")).decode("ascii")


def _cpd_bearer_token() -> str | None:
    """Last-resort auth: exchange key or password for a fresh bearer token.

    Tries the API key first and the password second, because a password login
    is what CPD audits as an interactive sign-in. Returns None only when neither
    credential exists; a credential that is present but rejected raises, since
    silently continuing would submit the job unauthenticated.
    """
    username = _cpd_username()
    api_key = _cpd_api_key()
    password = os.getenv("WXD_CPD_PASSWORD")
    if not username or not (api_key or password):
        return None

    try:
        import requests
    except ImportError as exc:
        raise SystemExit(
            "Missing dependency 'requests'. Install dependencies with: python -m pip install -r requirements.txt"
        ) from exc

    cpd_host = os.getenv(
        "WXD_CPD_HOST",
        "cpd-cpd-instance.apps.cluster.example.com",
    )
    auth_url = os.getenv(
        "WXD_CPD_AUTH_URL",
        f"https://{cpd_host}/icp4d-api/v1/authorize",
    )
    payloads = []
    if api_key:
        payloads.append({"username": username, "api_key": api_key})
    if password:
        payloads.append({"username": username, "password": password})

    response = None
    for payload in payloads:
        response = requests.post(
            auth_url,
            json=payload,
            verify=_ssl_verify(),
            timeout=60,
        )
        if response.status_code < 400:
            break
    assert response is not None
    if response.status_code >= 400:
        raise SystemExit(
            f"Failed to generate CPD bearer token: {response.status_code} {response.text}"
        )
    data = response.json()
    token = data.get("token") or data.get("access_token")
    if not token:
        raise SystemExit(
            f"CPD auth response did not include token/access_token: {json.dumps(data)}"
        )
    return token


_DRY_RUN = False   # set by main(); lets a dry run show a placeholder instead of aborting on a missing key


def _zen_auth_string() -> str:
    """The ``spark.hadoop.wxd.apiKey`` value the Spark job reads object storage with.

    This is the credential the driver itself uses, not the one that submits the
    job — get it wrong and the submission succeeds and the application fails
    minutes later inside the engine with an S3 403.
    """
    if encoded := os.getenv("WXD_SPARK_WXD_APIKEY"):
        return encoded

    user = _cpd_username() or os.getenv("WXD_USER", "").strip() or "ibmlhapikey_cpadmin"
    key = _cpd_api_key()
    if not key:
        if _DRY_RUN:
            return "ZenApiKey <unset: WXD_API_KEY>"
        raise SystemExit("Missing required environment variable: WXD_API_KEY (bin/demo setup / bin/demo token)")
    encoded = base64.b64encode(f"{user}:{key}".encode("utf-8")).decode("ascii")
    return f"ZenApiKey {encoded}"


# One name per use case, so the engine's application list says which path a run belongs to.
# Equal to APP_NAME in 02-spark/spark/load_medallion.py / merge_medallion.py (tested).
MEDALLION_JOB_NAME = "lakehouse-medallion-spark"
MERGE_JOB_NAME = "lakehouse-merge-kafka"
_TRUE = {"1", "true", "yes", "on"}


def _merge_schemas() -> tuple[str, str, str]:
    """(bronze, silver, gold) schemas of the Kafka merge track.

    Resolved here (not left to the job) so the Presto pre-create, the dry-run
    payload and the job agree. Never the dbt or Spark schemas: the prefix is
    ``kafka_lh`` (WXD_KAFKA_MERGE_SCHEMA) -> ``kafka_lh_02_bronze`` (written by the
    Kafka Connect Iceberg sink, WXD_KAFKA_SCHEMA), ``kafka_lh_03_silver``,
    ``kafka_lh_04_gold``. There is no Kafka raw layer.
    """
    base = os.getenv("WXD_KAFKA_MERGE_SCHEMA", "").strip() or "kafka_lh"
    return (
        os.getenv("WXD_KAFKA_SCHEMA", "").strip() or f"{base}_02_bronze",
        os.getenv("WXD_KAFKA_MERGE_SILVER_SCHEMA", "").strip() or f"{base}_03_silver",
        os.getenv("WXD_KAFKA_MERGE_GOLD_SCHEMA", "").strip() or f"{base}_04_gold",
    )


def _merge_application(application: str) -> str:
    """S3 URI of merge_medallion.py: WXD_SPARK_MERGE_APPLICATION, else the
    load_medallion.py URI with the file name swapped (both are staged side by side)."""
    explicit = os.getenv("WXD_SPARK_MERGE_APPLICATION", "").strip()
    if explicit:
        return explicit
    head, _, _name = application.rpartition("/")
    return f"{head}/merge_medallion.py"


def _merge_env(opts: argparse.Namespace | None) -> dict[str, str]:
    """Runtime env for merge_medallion.py. CLI options win over .env values."""
    bronze, silver, gold = _merge_schemas()
    entities = (getattr(opts, "entities", None) or os.getenv("WXD_KAFKA_MERGE_ENTITIES", "")).strip()
    full = bool(getattr(opts, "full_refresh", False)) \
        or os.getenv("WXD_KAFKA_MERGE_FULL_REFRESH", "").strip().lower() in _TRUE
    gold_on = not bool(getattr(opts, "no_gold", False)) \
        and os.getenv("WXD_KAFKA_MERGE_GOLD", "true").strip().lower() in _TRUE
    gold_mode = (getattr(opts, "gold_mode", None)
                 or os.getenv("WXD_KAFKA_MERGE_GOLD_MODE", "merge")).strip().lower()
    return {
        "WXD_SPARK_CATALOG": os.getenv("WXD_SPARK_CATALOG", "iceberg_data"),
        "WXD_SCHEMA": os.environ.get("WXD_SCHEMA", "dbt_lh"),   # dbt prefix: the job's safety guard
        "WXD_SPARK_SCHEMA": os.environ.get("WXD_SPARK_SCHEMA", "spark_lh"),   # Spark prefix: same guard
        "WXD_KAFKA_SCHEMA": bronze,
        "WXD_KAFKA_MERGE_SILVER_SCHEMA": silver,
        "WXD_KAFKA_MERGE_GOLD_SCHEMA": gold,
        "WXD_KAFKA_MERGE_ENTITIES": entities,
        "WXD_KAFKA_MERGE_FULL_REFRESH": "true" if full else "false",
        "WXD_KAFKA_MERGE_GOLD": "true" if gold_on else "false",
        "WXD_KAFKA_MERGE_GOLD_MODE": gold_mode,
        "WXD_KAFKA_MERGE_ALLOW_DBT_SCHEMAS": os.getenv("WXD_KAFKA_MERGE_ALLOW_DBT_SCHEMAS", "false"),
        "WXD_SPARK_INGEST_BATCH_ID": os.getenv("WXD_SPARK_INGEST_BATCH_ID", "").strip()
        or "kafka-merge-" + time.strftime("%Y%m%d%H%M%S", time.gmtime()),
    }


def _asset_base() -> str:
    """Canonical staging location shared with upload_assets.py / prepare_env.py:
    ``s3a://<WXD_SPARK_ASSET_BUCKET|iceberg-bucket>/<WXD_SPARK_ASSET_PREFIX|lakehouse_demo>``.
    Blank values count as unset (never WXD_SCHEMA)."""
    bucket = os.getenv("WXD_SPARK_ASSET_BUCKET", "").strip() or "iceberg-bucket"
    prefix = os.getenv("WXD_SPARK_ASSET_PREFIX", "").strip().strip("/") or "lakehouse_demo"
    return f"s3a://{bucket}/{prefix}"


def _check_application_exists(application: str) -> None:
    """Non-dry-run pre-check: does the application object exist in S3? Only WARNs.

    Uses WXD_OBJECT_STORE_ENDPOINT / _ACCESS_KEY / _SECRET_KEY from .env (no oc, no port-forward);
    when they are not set, or the store is not reachable from here, it warns and goes on - the
    engine reaches the store by another path and the check is advisory."""
    m = re.match(r"s3a?://([^/]+)/(.+)$", application)
    if not m:
        progress.detail(SRC, f"cannot check {application}: not an s3:// URI", "WARN")
        return
    bucket, key = m.groups()
    endpoint = os.getenv("WXD_OBJECT_STORE_ENDPOINT", "").strip()
    access = os.getenv("WXD_OBJECT_STORE_ACCESS_KEY", "").strip()
    secret = os.getenv("WXD_OBJECT_STORE_SECRET_KEY", "").strip()
    if not (endpoint and access and secret):
        progress.detail(SRC, f"cannot check that {application} exists (WXD_OBJECT_STORE_ENDPOINT / "
                             f"_ACCESS_KEY / _SECRET_KEY not set); if the job fails to start, "
                             f"run bin/demo upload", "WARN")
        return
    if "://" not in endpoint:
        endpoint = "https://" + endpoint
    try:
        import boto3
        from botocore.config import Config
        from botocore.exceptions import ClientError
        s3 = boto3.client("s3", endpoint_url=endpoint, aws_access_key_id=access,
                          aws_secret_access_key=secret,
                          region_name=os.getenv("WXD_OBJECT_STORE_REGION", "").strip() or "us-east-1",
                          verify=_ssl_verify(),
                          config=Config(connect_timeout=5, read_timeout=10, retries={"max_attempts": 1}))
        s3.head_object(Bucket=bucket, Key=key)
        progress.detail(SRC, f"application object present: s3://{bucket}/{key}", "OK")
    except ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if code in {"404", "NoSuchKey", "NotFound"}:
            raise SystemExit(f"Spark application object s3://{bucket}/{key} does not exist - "
                             f"run bin/demo upload (then retry)")
        progress.detail(SRC, f"cannot check s3://{bucket}/{key}: {code or exc}", "WARN")
    except Exception as exc:  # noqa: BLE001 - advisory
        progress.detail(SRC, f"cannot check s3://{bucket}/{key} ({type(exc).__name__}); "
                             f"if the job fails to start, run bin/demo upload", "WARN")


def _payload(mode: str = "medallion", opts: argparse.Namespace | None = None) -> dict[str, Any]:
    """Assemble the submission body: application URI plus the whole Spark conf.

    The runtime env vars are written under four different prefixes on purpose.
    Which one the engine honours depends on where the driver lands, and a
    variable that does not arrive does not fail — the job simply reads its
    default and writes the medallion tables into the wrong schema.
    """
    _base = _asset_base()
    application = (os.getenv("WXD_SPARK_APPLICATION", "").strip()
                   or f"{_base}/app/load_medallion.py")
    # Backward-compat: accept stale app names from old .env files
    if application.endswith("/load_medallion_legacy.py"):
        application = application.removesuffix("/load_medallion_legacy.py") + "/load_medallion.py"
        progress.detail(
            SRC,
            "WXD_SPARK_APPLICATION pointed at legacy load_medallion_legacy.py; "
            "using load_medallion.py instead — update WXD_SPARK_APPLICATION in .env",
            "WARN",
        )
    input_base = os.getenv("WXD_SPARK_INPUT_BASE", "").strip() or f"{_base}/raw"
    catalog = os.getenv("WXD_SPARK_CATALOG", "").strip() or "iceberg_data"
    schema = os.getenv("WXD_SPARK_SCHEMA", "").strip() or "spark_lh"

    # Env vars the Spark application reads at runtime. Propagated to driver +
    # executors via every prefix the engine might honor (executorEnv, appMasterEnv,
    # driverEnv, kubernetes.driverEnv) so the job sees them wherever it runs.
    app_env = {
        "WXD_SPARK_INPUT_BASE": input_base,
        "WXD_SPARK_CATALOG": catalog,
        "WXD_SPARK_SCHEMA": schema,
        # The Spark path's own raw schema, loaded by `bin/demo ingest --target spark`.
        "WXD_SPARK_RAW_SCHEMA": os.getenv("WXD_SPARK_RAW_SCHEMA", "").strip()
        or f"{schema}_01_raw",
        "WXD_SPARK_INGEST_BATCH_ID": os.getenv("WXD_SPARK_INGEST_BATCH_ID", "").strip()
        or "spark-" + time.strftime("%Y%m%d%H%M%S", time.gmtime()),
    }
    # The bronze / silver / gold overrides were read here (schema pre-create) but never sent to the
    # job, so setting them in .env split the two. Sent only when set; the job's own defaults apply otherwise.
    for _k in ("WXD_SPARK_BRONZE_SCHEMA", "WXD_SPARK_SILVER_SCHEMA", "WXD_SPARK_GOLD_SCHEMA",
               "WXD_SPARK_ALLOW_OTHER_SCHEMAS", "WXD_SCHEMA", "WXD_KAFKA_MERGE_SCHEMA"):
        if os.getenv(_k, "").strip():
            app_env[_k] = os.environ[_k].strip()
    app_name = MEDALLION_JOB_NAME
    if mode == "merge":
        # The merge job reads the Kafka bronze tables, not the raw CSV objects.
        application = _merge_application(application)
        app_env = _merge_env(opts)
        app_name = MERGE_JOB_NAME

    conf = {
        "spark.app.name": app_name,
        "spark.hadoop.wxd.apiKey": _zen_auth_string(),
        "spark.executor.cores": os.getenv("WXD_SPARK_EXECUTOR_CORES", "1"),
        "spark.executor.memory": os.getenv("WXD_SPARK_EXECUTOR_MEMORY", "2G"),
        "spark.driver.cores": os.getenv("WXD_SPARK_DRIVER_CORES", "1"),
        "spark.driver.memory": os.getenv("WXD_SPARK_DRIVER_MEMORY", "2G"),
        # dbt's try_cast gives NULL for a bad value; Spark 4 (ANSI on by default) would FAIL the job.
        "spark.sql.ansi.enabled": os.getenv("WXD_SPARK_ANSI", "false").strip().lower(),
        # ~76k rows: 200 shuffle partitions (the default) is 200 tiny tasks per stage on 1-core executors.
        "spark.sql.shuffle.partitions": os.getenv("WXD_SPARK_SHUFFLE_PARTITIONS", "8").strip(),
        "spark.sql.adaptive.enabled": "true",
        # no [Stage n:>] progress bars in the driver log (one redraw line each)
        "spark.ui.showConsoleProgress": "false",
        # timestamps and dates must not depend on the engine's default zone (dbt has no zone)
        "spark.sql.session.timeZone": os.getenv("WXD_SPARK_TIMEZONE", "UTC").strip(),
    }
    for prefix in ("spark.executorEnv", "spark.yarn.appMasterEnv",
                   "spark.driverEnv", "spark.kubernetes.driverEnv"):
        for key, value in app_env.items():
            conf[f"{prefix}.{key}"] = value

    # One OpenLineage JOB namespace per use case, so Marquez / Manta list the tracks apart:
    #   dbt -> dbt_lh (emit_openlineage.py)   spark -> spark_lh   kafka -> kafka_lh (this merge job)
    # OPENLINEAGE_SPARK_NAMESPACE / OPENLINEAGE_KAFKA_NAMESPACE rename one track, never both at once.
    if mode == "merge":
        ol_ns = (os.getenv("OPENLINEAGE_KAFKA_NAMESPACE", "").strip()
                 or os.getenv("WXD_KAFKA_MERGE_SCHEMA", "").strip() or "kafka_lh")
    else:
        ol_ns = os.getenv("OPENLINEAGE_SPARK_NAMESPACE", "").strip() or schema
    _inject_openlineage_conf(conf, job_name=app_name, ol_namespace=ol_ns)

    # Arguments are the documented way to hand values to the script; the environment variables above
    # did not reach the job (measured), so the batch id and the schema overrides travel as arguments too.
    arguments: list[str] = []
    batch = app_env.get("WXD_SPARK_INGEST_BATCH_ID", "")
    if batch:
        arguments += ["--batch-id", batch]
    for flag, key in (("--bronze-schema", "WXD_SPARK_BRONZE_SCHEMA"), ("--silver-schema", "WXD_SPARK_SILVER_SCHEMA"),
                      ("--gold-schema", "WXD_SPARK_GOLD_SCHEMA")):
        if app_env.get(key):
            arguments += [flag, app_env[key]]
    details: dict[str, Any] = {"application": application, "conf": conf}
    if arguments:
        details["arguments"] = arguments
    return {"application_details": details}


# Verified live (2026-11-05): the watsonx.data Spark 4.0 engine loads 2.13 and delivers raw -> gold lineage to Marquez.
OPENLINEAGE_JAR_DEFAULT = "1.55.0"
OPENLINEAGE_SCALA_DEFAULT = "2.13"


def _openlineage_scala() -> str:
    """Scala suffix of the openlineage-spark artifact; it must match the engine's Scala build."""
    return os.getenv("OPENLINEAGE_SPARK_SCALA", "").strip() or OPENLINEAGE_SCALA_DEFAULT


def _openlineage_jar_version() -> str:
    """OPENLINEAGE_SPARK_JAR_VERSION, or the newest release on Maven Central when it is `latest`
    (one bounded request; falls back to the pinned default with a warning when Maven is unreachable)."""
    want = os.getenv("OPENLINEAGE_SPARK_JAR_VERSION", "").strip() or OPENLINEAGE_JAR_DEFAULT
    if want.lower() != "latest":
        return want
    try:
        import requests
        r = requests.get("https://repo1.maven.org/maven2/io/openlineage/"
                         f"openlineage-spark_{_openlineage_scala()}/maven-metadata.xml", timeout=6)
        m = re.search(r"<release>([^<]+)</release>", r.text) if r.ok else None
        if m:
            return m.group(1)
    except Exception:  # noqa: BLE001 - a lookup never fails the submit
        pass
    progress.detail(SRC, f"OPENLINEAGE_SPARK_JAR_VERSION=latest: Maven Central not reachable, "
                         f"using {OPENLINEAGE_JAR_DEFAULT}", "WARN")
    return OPENLINEAGE_JAR_DEFAULT


def _merge_jar(conf: dict[str, Any], jar_version: str) -> None:
    """Add the openlineage-spark JAR to spark.jars.packages, merging if already set."""
    existing = conf.get("spark.jars.packages", "")
    ol_jar = f"io.openlineage:openlineage-spark_{_openlineage_scala()}:{jar_version}"
    conf["spark.jars.packages"] = f"{existing},{ol_jar}" if existing else ol_jar


def _merge_listener(conf: dict[str, Any]) -> None:
    """Register OpenLineageSparkListener in spark.extraListeners, merging if already set."""
    existing = conf.get("spark.extraListeners", "")
    ol_listener = "io.openlineage.spark.agent.OpenLineageSparkListener"
    if not existing:
        conf["spark.extraListeners"] = ol_listener
    elif ol_listener not in existing:
        conf["spark.extraListeners"] = f"{existing},{ol_listener}"


def _marquez_ns() -> str:
    """The OpenShift Marquez has its own namespace (lib/names.py), not the CPD one."""
    from lib import names
    return names.marquez_namespace()


def _incluster_marquez_url() -> str:
    return f"http://marquez.{_marquez_ns()}.svc.cluster.local:5000"


_LINEAGE_OFF_REASON = ""   # why _marquez_for_spark found no Marquez (printed as "Spark lineage: OFF (...)")
_LOCAL_HOSTS = {"localhost", "127.0.0.1", "::1", "host.docker.internal"}


def _probe_http(url: str, path: str) -> bool:
    """True when ``url+path`` answers 2xx within 5 s (bounded, read only, verified TLS)."""
    try:
        import requests
        return requests.get(url.rstrip("/") + path, timeout=5,
                            verify=_ssl_verify()).ok
    except Exception:  # noqa: BLE001  - a probe never fails the submit
        return False


def _service_exists(url: str) -> bool | None:
    """Does the ClusterIP service behind ``http://<svc>.<ns>.svc[.cluster.local]:<port>`` exist?

    True/False from ``oc get svc`` on the private kubeconfig (no login, no network beyond the
    one call); None when that cannot be decided (no oc, no usable kubeconfig, API timeout) -
    "unknown" is not "absent"."""
    import shutil
    import subprocess
    from urllib.parse import urlparse
    host = urlparse(url).hostname or ""
    parts = host.split(".")
    if len(parts) < 3 or parts[2] != "svc" or not shutil.which("oc"):
        return None
    try:
        from lib import oc_env
        kubeconfig = oc_env.use_existing()
        if not Path(kubeconfig).is_file():
            return None
        r = subprocess.run(["oc", "--request-timeout=8s", "get", "svc", parts[0], "-n", parts[1],
                            "-o", "name"], capture_output=True, text=True, timeout=15,
                           env={**os.environ, "KUBECONFIG": kubeconfig})
    except Exception:  # noqa: BLE001
        return None
    if r.returncode == 0 and r.stdout.strip():
        return True
    return False if "NotFound" in (r.stderr or "") else None


def _marquez_for_spark() -> str | None:
    """The Marquez base URL a Spark pod can reach, or None. Same idea as dbt (probe, send where it
    answers, skip where it does not), but the question is "reachable FROM THE CLUSTER":

      1. OPENLINEAGE_SPARK_URL       explicit; an http(s) route is probed, a cluster-internal
                                     service is looked up with ``oc get svc`` (unknown = trusted,
                                     with a warning: you set it on purpose)
      2. OPENLINEAGE_URL             only when it is not a workstation address (a route) and answers
      3. the default in-cluster svc  marquez.<MARQUEZ_NAMESPACE>, only when ``oc get svc`` finds it
    A localhost / Docker Marquez is never used: a Spark executor pod cannot reach your laptop.
    """
    from urllib.parse import urlparse

    def clean(u: str) -> str:
        u = u.strip().rstrip("/")
        return u[: -len("/api/v1/lineage")] if u.endswith("/api/v1/lineage") else u

    global _LINEAGE_OFF_REASON
    _LINEAGE_OFF_REASON = ""
    explicit = clean(os.getenv("OPENLINEAGE_SPARK_URL", ""))
    shared = clean(os.getenv("OPENLINEAGE_URL", ""))
    if shared and (urlparse(shared).hostname or "") in _LOCAL_HOSTS and not explicit:
        progress.detail(SRC, f"OpenLineage -> Marquez skipped: {shared} is a workstation address, "
                             f"a Spark pod cannot reach it (OpenShift Marquez: set OPENLINEAGE_SPARK_URL)", "SKIP")
    for url, src in ((explicit, "OPENLINEAGE_SPARK_URL"), (shared, "OPENLINEAGE_URL")):
        if not url or (urlparse(url).hostname or "") in _LOCAL_HOSTS:
            continue
        if ".svc" in (urlparse(url).hostname or ""):
            found = _service_exists(url)
            if found:
                return url
            if found is None and src == "OPENLINEAGE_SPARK_URL":
                progress.detail(SRC, f"cannot check {url} (no oc login) - using it because "
                                     f"OPENLINEAGE_SPARK_URL is set", "WARN")
                return url
            progress.detail(SRC, f"OpenLineage -> Marquez skipped: {src}={url} does not exist", "SKIP")
        elif _probe_http(url, "/api/v1/namespaces"):
            return url
        else:
            progress.detail(SRC, f"OpenLineage -> Marquez skipped: {src}={url} not reachable", "SKIP")
    if not explicit:
        default_url = _incluster_marquez_url()
        found = _service_exists(default_url)
        if found:
            return default_url
        if found is None:
            # unknown (oc missing / not logged in / API timeout) is NOT absent
            if os.getenv("WXD_OPENSHIFT_API", "").strip():
                progress.detail(SRC, f"cannot verify the Marquez service in {_marquez_ns()} (oc timeout or "
                                     f"no kubeconfig) - using {default_url} unverified; if it is absent the "
                                     f"events are lost", "WARN")
                return default_url
            _LINEAGE_OFF_REASON = (f"cannot check for the Marquez service in {_marquez_ns()} (no oc/kubeconfig "
                                   f"- set OPENLINEAGE_SPARK_URL to force one)")
            return None
        _LINEAGE_OFF_REASON = (f"no Marquez service in {_marquez_ns()} "
                               f"(install it: docker/ocp/install-marquez-ocp.sh)")
        if shared:
            progress.detail(SRC, f"OpenLineage -> Marquez skipped: {_LINEAGE_OFF_REASON}", "SKIP")
    else:
        _LINEAGE_OFF_REASON = f"OPENLINEAGE_SPARK_URL={explicit} is not usable"
    return None


def _inject_openlineage_conf(conf: dict[str, Any], job_name: str, ol_namespace: str = "") -> None:
    """Add the OpenLineage conf for every backend the job can reach.

    Backends (each one is used only when it is configured AND answers - like dbt's emitter):
      Manta   OPENLINEAGE_MANTA_URL set -> IBM Manta Data Lineage (CPD scanner-service)
                Endpoint : /gov_lineage/v2/lineage_events/openlineage
                Auth     : ZenApiKey base64(WXD_CPD_USERNAME:WXD_API_KEY)
                Namespace: watsonx.data-spark://<job>/<ol_namespace>
                SSL      : disableSslVerification=true (self-signed CPD cert; the JAR cannot take
                           a CA bundle path in Spark conf)
      Marquez a Marquez a Spark pod can reach (see _marquez_for_spark): OpenShift service or route.
                Endpoint : /api/v1/lineage, no auth

    One backend  -> the flat ``spark.openlineage.transport.*`` keys. PROVEN live: the Marquez-only
                    run delivered the kafka_lh and spark_lh events to the OpenShift Marquez.
    Both answer  -> by default ONE of them, OPENLINEAGE_SPARK_PRIMARY (marquez | manta, default
                    marquez), and the log says which one is left out. Reason: the composite transport
                    (``transport.type=composite``, one named http transport each, continueOnFailure) is
                    NOT proven here - the one composite run put nothing into Marquez. Opt in with
                    OPENLINEAGE_SPARK_COMPOSITE=true to send to both and check both.
    The namespace is the Manta form when Manta is a target, the plain one otherwise.

    ``ol_namespace`` is the job namespace of the use case (spark_lh / kafka_lh), so the tracks are
    listed apart; dbt uses dbt_lh. Dataset namespaces are not affected: they come from the table
    locations, which is what lets the three tracks' lineage meet on the same Iceberg tables.

    No-op when no backend is configured or reachable, or OPENLINEAGE_SPARK_ENABLED=false.
    """
    enabled = os.getenv("OPENLINEAGE_SPARK_ENABLED", "true").lower()
    if enabled in {"0", "false", "no"}:
        progress.detail(SRC, "OpenLineage disabled via OPENLINEAGE_SPARK_ENABLED=false", "SKIP")
        return

    jar_version = _openlineage_jar_version()
    ol_namespace = ol_namespace or os.environ.get("WXD_SPARK_SCHEMA", "spark_lh")

    # name -> (url, endpoint, extra transport keys, label for the log)
    targets: dict[str, tuple[str, str, dict[str, str], str]] = {}

    manta_url = os.getenv("OPENLINEAGE_MANTA_URL", "").strip()
    if manta_url:
        import base64 as _b64
        username = os.getenv("WXD_CPD_USERNAME", "cpadmin").strip()
        api_key = os.getenv("WXD_API_KEY", "").strip()
        if not api_key:
            progress.detail(SRC, "OPENLINEAGE_MANTA_URL is set but WXD_API_KEY is empty - "
                                 "Manta auth will fail. Run: bin/demo token", "WARN")
        zen = _b64.b64encode(f"{username}:{api_key}".encode()).decode()
        endpoint = os.getenv("OPENLINEAGE_MANTA_ENDPOINT", "/gov_lineage/v2/lineage_events/openlineage")
        targets["manta"] = (manta_url.rstrip("/"), endpoint, {
            "auth.type": "api_key",
            "auth.apiKey": f"ZenApiKey {zen}",
            "disableSslVerification": "true",
        }, "Manta")

    marquez = _marquez_for_spark()
    if marquez:
        targets["marquez"] = (marquez, "/api/v1/lineage", {}, "Marquez")

    if not targets:
        progress.detail(SRC, "Spark lineage: OFF ("
                        + (_LINEAGE_OFF_REASON or "no OPENLINEAGE_MANTA_URL and no Marquez configured")
                        + ") - the job runs without lineage events", "SKIP")
        return

    if len(targets) > 1 and os.getenv("OPENLINEAGE_SPARK_COMPOSITE", "").strip().lower() not in {"1", "true", "yes"}:
        primary = os.getenv("OPENLINEAGE_SPARK_PRIMARY", "marquez").strip().lower()
        if primary not in targets:
            primary = "marquez"
        left_out = ", ".join(n for n in targets if n != primary)
        progress.detail(SRC, f"OpenLineage: both answer; sending to {primary} only, {left_out} left out "
                             f"(composite is unproven here: OPENLINEAGE_SPARK_COMPOSITE=true sends to both, "
                             f"OPENLINEAGE_SPARK_PRIMARY=manta|marquez picks the one)", "WARN")
        targets = {primary: targets[primary]}

    if "manta" in targets and "marquez" not in targets:
        progress.detail(SRC, "Spark lineage: only Manta answers - the job sends s3:// dataset names as "
                             "captured and `bin/demo spark relay` cannot repair that (it only rewrites events "
                             "it copies from Marquez); add a Marquez (OPENLINEAGE_SPARK_URL) for presto:// names",
                        "WARN")

    # Manta maps "watsonx.data-spark://" to its Spark/Job template; Marquez takes any string.
    namespace = (f"watsonx.data-spark://{job_name}/{ol_namespace}" if "manta" in targets else ol_namespace)

    _merge_jar(conf, jar_version)
    _merge_listener(conf)
    conf["spark.openlineage.namespace"] = namespace
    conf["spark.openlineage.parentJobName"] = job_name

    if len(targets) == 1:
        (name, (url, endpoint, extra, label)), = targets.items()
        conf["spark.openlineage.transport.type"] = "http"
        conf["spark.openlineage.transport.url"] = url
        conf["spark.openlineage.transport.endpoint"] = endpoint
        for k, v in extra.items():
            conf[f"spark.openlineage.transport.{k}"] = v
    else:
        conf["spark.openlineage.transport.type"] = "composite"
        conf["spark.openlineage.transport.continueOnFailure"] = "true"
        for name, (url, endpoint, extra, label) in targets.items():
            base = f"spark.openlineage.transport.transports.{name}"
            conf[f"{base}.type"] = "http"
            conf[f"{base}.url"] = url
            conf[f"{base}.endpoint"] = endpoint
            for k, v in extra.items():
                conf[f"{base}.{k}"] = v

    where = ", ".join(f"{t[3]} {t[0]}{t[1]}" for t in targets.values())
    progress.detail(SRC, f"OpenLineage -> {where}  (namespace={namespace}, jar={jar_version}"
                         f"{', composite' if len(targets) > 1 else ''})", "OK")


def _redacted_payload(payload: dict[str, Any]) -> dict[str, Any]:
    """A copy of the payload safe to print — the data-access key blanked.

    The dry run prints this in full, and a dry run is exactly what people paste
    into a chat when asking why the submit failed.
    """
    safe = json.loads(json.dumps(payload))
    conf = safe.get("application_details", {}).get("conf", {})
    # Both carry a base64 user:apikey (the OpenLineage one only when Manta is the backend).
    for secret_key in list(conf):
        if secret_key == "spark.hadoop.wxd.apiKey" or secret_key.endswith("auth.apiKey"):
            conf[secret_key] = "<redacted>"
    return safe



def _ensure_spark_schemas_via_presto(schemas: list[str] | None = None) -> None:
    """Pre-create the Spark namespaces through Presto so they land at the catalog
    default warehouse (bucket root, e.g. spark_lh_02_bronze/) with NO Hive `.db`
    suffix. If Spark created them itself they'd become spark_lh_02_bronze.db/ —
    the watsonx.data Iceberg catalog ignores CREATE NAMESPACE ... LOCATION, so
    pre-creating via Presto is the only way to control the on-disk layout.
    Best-effort: a failure here is non-fatal (the job can still create its own).
    """
    try:
        import prestodb
    except ImportError:
        progress.detail(SRC, "prestodb not installed — skipping schema "
                             "pre-create; Spark may add .db", "SKIP")
        return

    # Best-effort: any ordinary error (bad port, connection, SQL) only warns.
    # KeyboardInterrupt / SystemExit are deliberately NOT swallowed.
    try:
        presto_host = os.getenv("WXD_HOST", "").strip()
        if not presto_host:
            progress.detail(SRC, "WXD_HOST not set — skipping Presto schema "
                                 "pre-create", "SKIP")
            return
        if schemas is None:
            def _g(name: str, default: str) -> str:
                return (os.getenv(name) or "").strip() or default
            base = _g("WXD_SPARK_SCHEMA", "spark_lh")
            schemas = [
                _g("WXD_SPARK_RAW_SCHEMA", f"{base}_01_raw"),
                _g("WXD_SPARK_BRONZE_SCHEMA", f"{base}_02_bronze"),
                _g("WXD_SPARK_SILVER_SCHEMA", f"{base}_03_silver"),
                _g("WXD_SPARK_GOLD_SCHEMA", f"{base}_04_gold"),
            ]
        user = os.getenv("WXD_USER", "ibmlhapikey_cpadmin")
        api_key = os.getenv("WXD_API_KEY", "")
        instance_id = os.getenv("WXD_INSTANCE_ID", "")
        catalog = (os.getenv("WXD_SPARK_CATALOG") or "").strip() or "iceberg_data"
        port = int(os.getenv("WXD_PORT", "443"))

        conn = prestodb.dbapi.connect(
            host=presto_host, port=port, user=user,
            catalog=catalog, http_scheme="https",
            http_headers={"LhInstanceId": instance_id},
            auth=prestodb.auth.BasicAuthentication(user, api_key),
        )
        # Cap TCP connect so a slow/unreachable Presto never blocks the submit.
        conn._http_session.verify = _ssl_verify()
        conn._http_session.timeout = 15  # seconds — connect + read

        cur = conn.cursor()
        for schema in schemas:
            cur.execute(f"create schema if not exists {catalog}.{schema}")
            cur.fetchall()
        progress.detail(SRC, f"pre-created Spark namespaces via Presto "
                             f"(no .db): {', '.join(schemas)}", "OK")
    except Exception as exc:  # noqa: BLE001 — best-effort, never block submission (Ctrl-C / SystemExit pass)
        progress.detail(SRC, f"could not pre-create Spark schemas ({exc}); "
                             f"Spark may add .db dirs", "WARN")


POLL_MAX_ERRORS = 5
_ACTIVE_STATES = {"ACCEPTED", "SUBMITTED", "STARTING", "RUNNING", "PENDING", "NEW", "WAITING"}
_SPARK_LAST = ROOT / ".state" / "spark-last.json"


def _mask(text: str) -> str:
    """Blank anything that looks like a key/token in an error body before it is printed."""
    text = re.sub(r'(?i)("?(?:api[_-]?key|token|password|authorization)"?\s*[:=]\s*"?)[^"\s,}]+', r"\1<redacted>", text or "")
    return re.sub(r"(?i)(ZenApiKey|Bearer)\s+\S+", r"\1 <redacted>", text)


def _write_last(data: dict[str, Any]) -> None:
    try:
        _SPARK_LAST.parent.mkdir(parents=True, exist_ok=True)
        _SPARK_LAST.write_text(json.dumps(data, indent=2) + "\n")
    except OSError:
        pass


def _still_active_previous(endpoint: str, instance_id: str) -> tuple[str, str] | None:
    """(app id, state) when the app recorded in .state/spark-last.json is still active on the engine."""
    try:
        last = json.loads(_SPARK_LAST.read_text())
    except (OSError, ValueError):
        return None
    app_id = last.get("application_id")
    if not app_id or last.get("final_state"):
        return None
    try:
        import requests
        r = requests.get(f"{endpoint.rstrip('/')}/{app_id}", timeout=20, verify=_ssl_verify(),
                         headers={"Authorization": _authorization_header(), "LhInstanceId": instance_id})
        if r.status_code >= 400:
            return None
        b = r.json()
        st = str(b.get("state") or (b.get("application_details") or {}).get("state") or "").upper()
    except Exception:  # noqa: BLE001 - advisory
        return None
    return (app_id, st) if st in _ACTIVE_STATES else None


def _poll_until_terminal(endpoint: str, instance_id: str, app_id: str,
                         interval: int = 15, timeout: int = 1800) -> str | None:
    """Wait for the application to reach a terminal state; return the last seen one.

    A network blip or an unparseable body is logged and polled through rather
    than raised: the job is running on the cluster either way, and giving up on
    one bad response would report a still-running application as failed. The
    timeout is what bounds it — a state that never becomes terminal returns the
    last one seen, and the caller decides.
    """
    import requests

    terminal = {"FINISHED", "FAILED", "STOPPED", "KILLED", "ERROR", "DEAD"}
    status_url = f"{endpoint.rstrip('/')}/{app_id}"
    waited: int = 0
    last: str | None = None
    step = progress.step(SRC, f"poll {app_id}", history_step="spark/poll").start()
    progress.detail(SRC, f"polling {status_url} every {interval}s "
                         f"(timeout {timeout}s)")
    errors = 0
    while waited < timeout:
        try:
            resp = requests.get(
                status_url,
                headers={"Authorization": _authorization_header(), "LhInstanceId": instance_id},
                verify=_ssl_verify(),
                timeout=30,
            )
            if resp.status_code in (401, 403, 404):
                step.fail(f"HTTP {resp.status_code}")
                reason = {401: "credential rejected (bin/demo token)", 403: "forbidden for this credential",
                          404: "application or engine not found (re-provisioned? bin/demo setup)"}[resp.status_code]
                progress.detail(SRC, f"polling aborted: HTTP {resp.status_code} - {reason}. The application "
                                     f"{app_id} may still be running: bin/demo spark status {app_id}", "FAIL")
                return "POLL_ERROR"
            if resp.status_code >= 400:
                raise RuntimeError(f"HTTP {resp.status_code} {_mask(resp.text)[:120]}")
            body = resp.json()
            last = body.get("state") or (body.get("application_details") or {}).get("state") or last
            errors = 0
        except Exception as exc:  # transient network/JSON — keep polling, but not forever
            errors += 1
            progress.detail(SRC, f"poll error {errors}/{POLL_MAX_ERRORS}: {exc}", "WARN")
            if errors >= POLL_MAX_ERRORS:
                step.fail(f"{errors} consecutive poll errors")
                progress.detail(SRC, f"polling aborted after {errors} consecutive errors; the application "
                                     f"{app_id} may still be running: bin/demo spark status {app_id}", "FAIL")
                return "POLL_ERROR"
        step.tick(f"state: {last}")
        if last and last.upper() in terminal:
            if last.upper() == "FINISHED":
                step.ok(f"state: {last}")
            else:
                step.fail(f"state: {last}")
            return last
        time.sleep(interval)
        waited += interval
    step.warn(f"timed out after {timeout}s (last={last})")
    progress.detail(SRC, f"timed out waiting for application {app_id} (last state: {last}); it keeps running "
                         f"on the engine. Check: bin/demo spark status {app_id}  (recorded in "
                         f".state/spark-last.json, a re-run will not start a second one without --force)",
                    "WARN")
    return last


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the CLI. Submission is opt-in: the default is a dry run.

    A real submission takes ``--submit`` (or ``WXD_SPARK_DRY_RUN=false`` in the
    caller's environment, the older documented form). A value in .env is not
    enough on its own — setup used to write ``false`` there for everyone, so it
    says nothing about what this run should do. ``--dry-run`` always wins.
    """
    parser = argparse.ArgumentParser(
        description="Submit the Spark medallion application to watsonx.data.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="Dry run by default; pass --submit to actually submit.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the redacted submission payload without contacting watsonx.data.",
    )
    parser.add_argument(
        "--submit",
        action="store_true",
        help="Really submit the application (the default is a dry run).",
    )
    parser.add_argument(
        "--validate-config",
        action="store_true",
        help="Validate the local Spark application path and print the payload without submitting.",
    )
    parser.add_argument(
        "--mode",
        choices=("medallion", "merge"),
        default="medallion",
        help="medallion (default): load_medallion.py, full rebuild from the raw tables. "
             "merge: merge_medallion.py, incremental MERGE INTO from the Kafka bronze "
             "tables (written by the Iceberg sink) into the Kafka silver/gold schemas.",
    )
    merge = parser.add_argument_group("merge mode options (--mode merge)")
    merge.add_argument("--entities", metavar="LIST",
                       help="comma list of entities to merge (default: all four; "
                            "WXD_KAFKA_MERGE_ENTITIES)")
    merge.add_argument("--full-refresh", action="store_true",
                       help="ignore the stored watermark and re-merge the whole bronze "
                            "tables (idempotent; WXD_KAFKA_MERGE_FULL_REFRESH)")
    merge.add_argument("--no-gold", action="store_true",
                       help="merge silver only, skip gold (WXD_KAFKA_MERGE_GOLD=false)")
    merge.add_argument("--gold-mode", choices=("merge", "overwrite"),
                       help="gold marts: merge on the mart grain (default) or atomic overwrite")
    parser.add_argument(
        "--force",
        action="store_true",
        help="Submit even if the application recorded in .state/spark-last.json is still running "
             "(env: WXD_SPARK_FORCE_SUBMIT=true).",
    )
    parser.add_argument(
        "--poll-interval",
        type=_positive_int,
        default=15,
        metavar="SECONDS",
        help="How often to poll for the application state after a real submit "
             "(default: 15).",
    )
    parser.add_argument(
        "--poll-timeout",
        type=_positive_int,
        default=1800,
        metavar="SECONDS",
        help="How long to wait for a terminal state before giving up "
             "(default: 1800).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Build the payload, submit it, and wait for the application to finish.

    Dry run is the default and is the whole point of the flow: the payload
    carries a live data-access key and a real submission occupies the engine, so
    the run has to be asked for explicitly — ``--submit``, or
    ``WXD_SPARK_DRY_RUN=false`` given on the command line.
    """
    args = _parse_args(argv)
    if args.submit and (args.dry_run or args.validate_config):
        raise SystemExit("--submit contradicts --dry-run / --validate-config; pick one.")
    merge_only = [f for f, on in (("--entities", args.entities), ("--full-refresh", args.full_refresh),
                                  ("--no-gold", args.no_gold), ("--gold-mode", args.gold_mode)) if on]
    if merge_only and args.mode != "merge":
        raise SystemExit(f"{', '.join(merge_only)} only apply with --mode merge.")

    # Read before .env is loaded: only the caller's own environment counts as an
    # explicit request. `bin/demo setup` used to write WXD_SPARK_DRY_RUN=false into
    # every .env, so a .env value alone is not a decision anybody took.
    caller_dry_run = os.environ.get("WXD_SPARK_DRY_RUN")

    if load_dotenv is not None:
        load_dotenv(ROOT / ".env")

    try:
        import requests
    except ImportError as exc:
        raise SystemExit(
            "Missing dependency 'requests'. Install dependencies with: python -m pip install -r requirements.txt"
        ) from exc

    explicit_submit = args.submit or (
        caller_dry_run is not None and caller_dry_run.strip().lower() in {"0", "false", "no"})
    dry_run = args.dry_run or args.validate_config or not explicit_submit
    global _DRY_RUN
    _DRY_RUN = dry_run

    # No built-in fallbacks: a cluster's engine ids and instance id drift on
    # re-provision, and a stale default would POST to a deleted engine (404)
    # instead of saying what is missing. A dry run contacts nothing, so it shows
    # the payload anyway (a blank system can look before setup has run).
    endpoint, instance_id, engine_id = _spark_target(required=not dry_run)
    payload = _payload(args.mode, args)

    if args.validate_config:
        application_path = ROOT / "02-spark" / "spark" / (
            "merge_medallion.py" if args.mode == "merge" else "load_medallion.py")
        if not application_path.is_file():
            raise SystemExit(f"Spark application not found: {application_path}")
        progress.detail(SRC, f"local Spark application: {application_path}", "OK")
    if dry_run and not args.dry_run and caller_dry_run is None \
            and os.getenv("WXD_SPARK_DRY_RUN", "").strip().lower() in {"0", "false", "no"}:
        progress.detail(SRC, "WXD_SPARK_DRY_RUN=false in .env no longer submits on its own "
                             "- pass --submit", "WARN")
    banner_rows = [
        ("Endpoint", endpoint),
        ("Instance", instance_id),
        ("Mode", "dry run" if dry_run else "SUBMIT"),
    ]
    if args.mode == "merge":
        bronze, silver, gold = _merge_schemas()
        banner_rows += [("Job", "Kafka bronze -> MERGE INTO (merge_medallion.py)"),
                        ("Source", bronze), ("Targets", f"{silver} / {gold}")]
    progress.banner("Spark Kafka merge submission" if args.mode == "merge"
                    else "Spark medallion submission", banner_rows)

    # The payload stays on stdout: in a dry run it IS the output, and it is
    # routinely redirected to a file or piped into jq.
    print(json.dumps(_redacted_payload(payload), indent=2))
    if dry_run:
        progress.detail(SRC, "dry run only; pass --submit to submit for real",
                        "DRY")
        return 0

    _check_application_exists(payload["application_details"]["application"])

    force = args.force or os.getenv("WXD_SPARK_FORCE_SUBMIT", "").strip().lower() in _TRUE
    prev = _still_active_previous(endpoint, instance_id)
    if prev and not force:
        progress.detail(SRC, f"application {prev[0]} from the previous submit is still {prev[1]} "
                             f"(.state/spark-last.json) - not submitting a second concurrent one. "
                             f"Wait (bin/demo spark status), or pass --force / WXD_SPARK_FORCE_SUBMIT=true", "FAIL")
        return 1
    if prev:
        progress.detail(SRC, f"--force: previous application {prev[0]} is still {prev[1]}", "WARN")

    _ensure_spark_schemas_via_presto(list(_merge_schemas()[1:]) if args.mode == "merge" else None)

    submit = progress.step(SRC, "submit application", history_step="spark/submit").start()
    response = requests.post(
        endpoint,
        headers={
            "Authorization": _authorization_header(),
            "Content-Type": "application/json",
            "LhInstanceId": instance_id,
        },
        json=payload,
        verify=_ssl_verify(),
        timeout=60,
    )
    if response.status_code >= 400:
        submit.fail(f"HTTP {response.status_code}")
        progress.detail(SRC, _mask(response.text.strip())[:2000], "FAIL")
        # A clean message, not a requests traceback (the engine rejected the submit).
        _write_last({"ts": int(time.time()), "mode": args.mode, "application_id": None,
                     "error": f"submit HTTP {response.status_code}"})
        raise SystemExit(f"Spark submit rejected: HTTP {response.status_code} "
                         f"{_mask(response.text.strip())[:300]}")
    else:
        submit.ok(f"HTTP {response.status_code}")

    # Pull the application id out of the response so the next step is obvious.
    app_id = None
    state = None
    try:
        body = response.json()
        app_id = body.get("id") or body.get("application_id") or body.get("application_uuid")
        state = body.get("state")
    except ValueError:
        pass

    ui_url = _watsonx_ui_url(endpoint, instance_id)

    # Remembered for `bin/demo run-all`'s summary (links), `bin/demo status`, `spark status` (default id),
    # the relay (time window) and the duplicate-submit guard. Written even when no id came back, so a
    # stale id/window of an earlier run is never mistaken for this one.
    last_rec: dict[str, Any] = {"ts": int(time.time()), "mode": args.mode, "application_id": app_id or None,
                                "engine_id": engine_id, "console": ui_url}
    if app_id:
        last_rec.update({"ui": _spark_app_ui_url(endpoint, instance_id, engine_id, app_id),
                         "status_api": f"{endpoint.rstrip('/')}/{app_id}"})
    else:
        last_rec["error"] = "submitted, but the response carried no application id"
    _write_last(last_rec)
    if app_id:
        progress.summary(SRC, [
            ("Application", app_id),
            ("Initial state", state or "unknown"),
            ("Check status", f"python scripts/spark/check_status.py {app_id}"),
            ("Status API", f"{endpoint.rstrip('/')}/{app_id}"),
            ("Spark UI", _spark_app_ui_url(endpoint, instance_id, engine_id, app_id)),
            ("Console", ui_url),
            ("Where", f"Infrastructure manager → Spark engine '{engine_id}' → Applications"),
        ], ok=True)
    else:
        progress.detail(SRC, "submitted, but the response carried no application id",
                        "WARN")
        progress.summary(SRC, [("Console", ui_url)], ok=False)

    # The Spark application writes the full bronze/silver/gold table set itself.
    # Poll by default so `bin/demo spark submit` proves the optional path reached
    # a terminal state before the presenter opens Presto or Metabase.
    wait_for_completion = (os.getenv("WXD_SPARK_WAIT", "").strip() or "true").lower() in {"1", "true", "yes"}
    if app_id and not wait_for_completion:
        progress.detail(SRC, f"WXD_SPARK_WAIT=false: returning 0 right after the submit - the outcome of "
                             f"{app_id} is UNKNOWN. Lineage, the relay and any downstream stage will have "
                             f"nothing until it FINISHED: bin/demo spark status", "WARN")
    if app_id and wait_for_completion:
        final_state = _poll_until_terminal(endpoint, instance_id, app_id,
                                           interval=args.poll_interval,
                                           timeout=args.poll_timeout)
        if final_state and final_state.upper() in {"FINISHED", "FAILED", "STOPPED", "KILLED", "ERROR", "DEAD"}:
            last_rec["final_state"] = final_state.upper()
            _write_last(last_rec)
        if not (final_state and final_state.upper() == "FINISHED"):
            progress.detail(SRC, f"Spark medallion app ended in non-success "
                                 f"state: {final_state}", "FAIL")
            return 1
        progress.detail(SRC, "Spark medallion app FINISHED", "OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
