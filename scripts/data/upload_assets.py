#!/usr/bin/env python3
# -----------------------------------------------------------------------------
#  upload_data_assets.py — Upload raw CSV data and PySpark app to MinIO/S3
#
#  Location  : scripts/data/upload_assets.py
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : Manufacturing Lakehouse — dbt + IKC demo
#  Author    : Alexander Seelert
#
#  Changelog :
#    v2.0 (2026-09-02) — Renamed from 03a_upload_spark_assets.py for clarity.
#      PRIMARY PURPOSE: Upload raw CSV files to MinIO for cpdctl ingestion
#      (NOT for Spark processing). Also uploads PySpark app for optional Spark jobs.
#    v1.0 (2026-06-26) — Initial version. Stages the PySpark app and raw CSV
#      seeds into MinIO/S3 object storage.
# -----------------------------------------------------------------------------
"""Upload data assets (CSVs + optional PySpark app) to S3-compatible object storage.

WHAT / WHY
    Stages the PySpark application (``spark/load_medallion.py``) and the raw
    CSV seeds (``seeds/raw_*.csv``) into the object store where the watsonx.data
    Spark engine can read them. The Spark job runs *inside* the cluster and can
    only see data in MinIO/S3, so this uploader is the bridge that makes the local
    repo assets visible to the remote engine. Uploads are overwrite-by-key, so a
    re-run always replaces the prior object and each Spark run reads the freshest
    code/CSVs. Every upload is verified by comparing the local byte size against
    the ``head_object`` ContentLength returned by MinIO.

WHEN TO RUN IT
    Run this BEFORE submitting the Spark medallion job (it produces the
    ``WXD_SPARK_APPLICATION`` and ``WXD_SPARK_INPUT_BASE`` S3A paths printed at the
    end, which the submit step consumes). Its sibling cleanup script
    ``scripts/09_cleanup_minio.py`` re-uses this module's port-forward + credential
    helpers, so keeping them in sync matters.

ENV VARS (read here)
    WXD_OBJECT_STORE_ENDPOINT       — S3 endpoint URL (required).
    WXD_SPARK_ASSET_BUCKET          — target bucket (default ``iceberg-bucket``).
    WXD_SPARK_ASSET_PREFIX          — key prefix for assets (default ``lakehouse_demo``).
    WXD_OBJECT_STORE_REGION         — S3 region (default ``us-east-1``).
    WXD_SSL_VERIFY                  — TLS trust, shared by every script (scripts/lib/tls.py):
                                      CA bundle / certs/watsonxdata-ca.pem / OS store; ``false`` opts out.
    WXD_OBJECT_STORE_ACCESS_KEY /
    WXD_OBJECT_STORE_SECRET_KEY     — explicit creds; if unset they are read from
                                      the OpenShift MinIO secret via ``oc``.
    WXD_OPENSHIFT_NAMESPACE         — namespace for the secret/port-forward
                                      (default ``cpd-instance``).
    WXD_OPENSHIFT_API / WXD_OC_USER / WXD_OC_PASSWORD
                                    — the ``oc`` login (secret read + port-forward).
                                      Every ``oc`` call runs against the private
                                      kubeconfig from scripts/lib/oc_env.py, never the
                                      machine's current context.
    WXD_OBJECT_STORE_SECRET_NAME    — secret holding the creds
                                      (default ``ibm-lh-minio-secret``).
    WXD_OBJECT_STORE_ACCESS_KEY_NAME / _SECRET_KEY_NAME — keys inside that secret.
    WXD_OBJECT_STORE_AUTO_PORT_FORWARD — auto ``oc port-forward`` when the endpoint
                                      is localhost (default ``true``).
    WXD_OBJECT_STORE_SERVICE / _SERVICE_PORT — MinIO service + port to forward.

PREREQUISITES
    Either set the explicit access/secret env vars, OR have the ``oc`` login in .env
    (WXD_OPENSHIFT_API / WXD_OC_PASSWORD) so the script can read ``ibm-lh-minio-secret``. On clusters where MinIO has no
    external Route the endpoint is localhost and an ``oc`` port-forward is started
    automatically (logged to ``minio-port-forward.log`` under the first writable
    runtime log directory). Requires ``boto3``
    (``python -m pip install -r requirements.txt``).

USAGE
    bin/demo upload                              # recommended (skips unchanged files)
    bin/demo upload --force                      # re-upload everything
    bin/demo upload --check                      # plan only: exit 0 current, 3 would upload
    python scripts/data/upload_assets.py         # direct invocation
    python scripts/data/upload_assets.py --bucket other --prefix scratch

SIDE EFFECTS / EXIT
    Writes objects under ``s3://<bucket>/<prefix>/app`` and ``.../raw``; may spawn
    (and always tears down) an ``oc`` port-forward. Exits non-zero with a clear
    message on missing env/creds, a failed upload verification, or a port-forward
    timeout; otherwise returns 0.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import TextIO
from urllib.parse import urlparse

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # -> scripts/

from lib import progress, tls  # noqa: E402

tls.init()   # before boto3/urllib3 are imported

try:
    from dotenv import load_dotenv
except ImportError:
    load_dotenv = None


ROOT = Path(__file__).resolve().parents[2]
SRC = "upload"

#: Runtime state (NOT logs, never credentials): what was uploaded last time.
STATE_FILE = ROOT / ".state" / "upload.json"
#: Exit code of ``--check`` when at least one object would be uploaded.
EXIT_WOULD_UPLOAD = 3


def _truthy(name: str) -> bool:
    return os.getenv(name, "").strip().lower() in {"1", "true", "yes", "on"}


def _sha256(path: Path) -> str:
    """Hex sha256 of a file, streamed so a large CSV is not read into memory."""
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _load_state() -> dict:
    """The manifest, or {} when missing/corrupt — unknown means 'do not skip'."""
    try:
        data = json.loads(STATE_FILE.read_text())
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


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


def _env(name: str, default: str | None = None) -> str:
    """Read a required setting, failing with the variable's name.

    The alternative is a boto3 or urlparse error several frames later that never
    mentions which of the dozen WXD_OBJECT_STORE_* values was blank — and a
    blank one is the normal state of a freshly reset .env.
    """
    value = os.getenv(name, default)
    if value is None or value == "":
        raise SystemExit(f"Missing required environment variable: {name}")
    return value


_OC_UNUSABLE: str | None = None


def _use_oc_env() -> None:
    """Point every ``oc`` call at the .env login, never the ambient context.

    Lazy, and once: most runs read the MinIO credentials from .env and never
    shell out to ``oc``, so they should not pay for (or fail on) a login. When
    .env has no usable login, KUBECONFIG points at a file that does not exist
    and ``oc`` fails with "not logged in" instead of reading another cluster.
    """
    global _OC_UNUSABLE
    if _OC_UNUSABLE is None:
        from lib import oc_env
        _OC_UNUSABLE = oc_env.use()
        if _OC_UNUSABLE:
            progress.detail(SRC, f"oc is not usable with the .env login: {_OC_UNUSABLE}",
                            "WARN")


def _oc_secret_value(secret_name: str, key: str, namespace: str) -> str | None:
    """Read one key out of an OpenShift secret, or None with a stated reason.

    Returning None rather than raising is deliberate: the explicit
    WXD_OBJECT_STORE_* credentials take precedence, and this path only runs when
    they are absent. The reason is printed because every way it fails — not
    logged in, wrong namespace, RBAC, timeout — otherwise looks identical to
    "MinIO has no credentials".
    """
    try:
        _use_oc_env()
        progress.detail(SRC, f"reading secret {namespace}/{secret_name} key '{key}' via oc ...")
        result = subprocess.run(
            [
                "oc",
                "get",
                "secret",
                secret_name,
                "-n",
                namespace,
                "-o",
                f"jsonpath={{.data.{key}}}",
            ],
            check=True,
            capture_output=True,
            text=True,
            timeout=30,
        )
        if not result.stdout:
            return None
        decoded = subprocess.run(
            ["base64", "--decode"],
            input=result.stdout,
            check=True,
            capture_output=True,
            text=True,
            timeout=30,
        )
        return decoded.stdout
    except Exception as exc:
        # Previously swallowed silently; surface it so the user can see WHY the
        # oc-based credential lookup failed (e.g. not logged in, RBAC, timeout).
        progress.detail(
            SRC,
            f"could not read {namespace}/{secret_name} key '{key}': {exc}",
            "WARN",
        )
        return None


def _object_store_credentials() -> tuple[str, str]:
    """The MinIO access/secret pair, from .env if set and from oc if not.

    Two sources because the endpoint has two shapes: a Route (credentials come
    from .env, no cluster access needed) and a port-forwarded in-cluster service
    (credentials live only in ibm-lh-minio-secret). Exits with the fix rather
    than letting boto3 report an opaque SignatureDoesNotMatch.
    """
    access_key = os.getenv("WXD_OBJECT_STORE_ACCESS_KEY")
    secret_key = os.getenv("WXD_OBJECT_STORE_SECRET_KEY")
    if access_key and secret_key:
        return access_key, secret_key

    namespace = os.getenv("WXD_OPENSHIFT_NAMESPACE", "cpd-instance")
    secret_name = os.getenv("WXD_OBJECT_STORE_SECRET_NAME", "ibm-lh-minio-secret")
    access_key_name = os.getenv("WXD_OBJECT_STORE_ACCESS_KEY_NAME", "LH_S3_ACCESS_KEY")
    secret_key_name = os.getenv("WXD_OBJECT_STORE_SECRET_KEY_NAME", "LH_S3_SECRET_KEY")

    access_key = _oc_secret_value(secret_name, access_key_name, namespace)
    secret_key = _oc_secret_value(secret_name, secret_key_name, namespace)
    if access_key and secret_key:
        return access_key, secret_key

    raise SystemExit(
        "Missing MinIO credentials. Set WXD_OBJECT_STORE_ACCESS_KEY and "
        "WXD_OBJECT_STORE_SECRET_KEY, or set the oc login in .env "
        "(WXD_OPENSHIFT_API / WXD_OC_PASSWORD) so the uploader can read "
        "ibm-lh-minio-secret."
    )


_NOT_FOUND_CODES = {"404", "NoSuchKey", "NotFound"}


def _head_object(s3, bucket: str, key: str) -> dict | None:
    """head_object, or None when the object does not exist.

    Only a genuine "not found" answer maps to None. A 403 (stale keys), a 5xx or a
    timeout is re-raised: reporting it as "missing" would make --check say
    "would upload" for a problem an upload cannot fix.
    """
    from botocore.exceptions import ClientError
    try:
        return s3.head_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        if str(exc.response.get("Error", {}).get("Code", "")) in _NOT_FOUND_CODES:
            return None
        raise


def _existing_object_size(s3, bucket: str, key: str) -> int | None:
    """Return the size of an existing object, or None if it does not exist yet."""
    head = _head_object(s3, bucket, key)
    return None if head is None else head["ContentLength"]


def _md5(path: Path) -> str:
    digest = hashlib.md5(usedforsecurity=False)
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _etag_differs(head: dict, source: Path) -> bool:
    """True when the remote single-part ETag proves different bytes of the same size.

    Skipped (False) for multipart ETags (contain '-') and server-side encryption,
    where the ETag is not the md5 of the content.
    """
    etag = str(head.get("ETag", "")).strip('"')
    if not etag or "-" in etag or head.get("ServerSideEncryption") \
            or head.get("SSEKMSKeyId") or len(etag) != 32:
        return False
    return etag.lower() != _md5(source)


def _check_bucket(s3, bucket: str, endpoint: str) -> str:
    """head_bucket. Returns "" when fine, "forbidden" on 403; exits on a missing bucket."""
    from botocore.exceptions import ClientError
    try:
        s3.head_bucket(Bucket=bucket)
        return ""
    except ClientError as exc:
        code = str(exc.response.get("Error", {}).get("Code", ""))
        if code in _NOT_FOUND_CODES or code == "NoSuchBucket":
            raise SystemExit(
                f"  [upload] bucket '{bucket}' does not exist at {endpoint}.\n"
                f"  The default is 'iceberg-bucket'. A custom bucket (WXD_SPARK_ASSET_BUCKET / "
                f"--bucket) must exist AND be registered as watsonx.data storage "
                f"(WXD_INGEST_STORAGE_NAME names it for ingest) so Spark and ingest can read it.")
        if code in {"403", "AccessDenied", "Forbidden"}:
            return "forbidden"
        raise SystemExit(f"  [upload] cannot reach bucket '{bucket}' at {endpoint}: "
                         f"{code or exc} ({exc})")
    except Exception as exc:  # noqa: BLE001 - connection/TLS errors: actionable, no traceback
        raise SystemExit(f"  [upload] cannot reach {endpoint}: {exc}")


def _port_is_open(host: str, port: int) -> bool:
    """Is something already listening there? Half a second, then no.

    Used to decide whether a port-forward is needed at all, so it must be quick
    and must never raise: a refused connection is the expected answer.
    """
    try:
        with socket.create_connection((host, port), timeout=0.5):
            return True
    except OSError:
        return False


def _open_port_forward_log() -> tuple[Path, TextIO]:
    """Open a writable port-forward log, preferring runtime-writable locations."""
    explicit_log = os.getenv("WXD_OBJECT_STORE_PORT_FORWARD_LOG")
    if explicit_log:
        candidates = [Path(explicit_log)]
    else:
        candidate_dirs = [
            os.getenv("WXD_OBJECT_STORE_LOG_DIR"),
            Path(os.getenv("AIRFLOW_HOME", "/opt/airflow")) / "logs",
            ROOT / "logs",
            Path(tempfile.gettempdir()),
        ]
        candidates = [
            Path(candidate_dir) / "minio-port-forward.log"
            for candidate_dir in candidate_dirs
            if candidate_dir
        ]

    errors: list[str] = []
    for log_path in candidates:
        try:
            log_path.parent.mkdir(parents=True, exist_ok=True)
            return log_path, log_path.open("w")
        except OSError as exc:
            errors.append(f"{log_path}: {exc}")

    raise SystemExit(
        "Unable to open a writable MinIO port-forward log. Tried:\n  "
        + "\n  ".join(errors)
    )


def _normalise_endpoint(endpoint: str) -> str:
    """One place for the scheme: the MinIO route is HTTPS-only (plain http answers
    302 to https and loops botocore). Local port-forwards and in-cluster services
    keep their http."""
    endpoint = endpoint.strip()
    p = urlparse(endpoint)
    if not p.scheme:
        endpoint = "https://" + endpoint
        p = urlparse(endpoint)
    host = p.hostname or ""
    if p.scheme == "http" and host not in {"127.0.0.1", "localhost"} and ".svc" not in host:
        endpoint = "https" + endpoint[len("http"):]
    return endpoint.rstrip("/")


def _maybe_start_port_forward(endpoint: str) -> subprocess.Popen[str] | None:
    """Start ``oc port-forward`` when — and only when — the endpoint is local.

    A localhost endpoint means MinIO has no external Route on this cluster, so
    without the forward every upload fails with a connection refused that says
    nothing about the cause. Returns the process so the caller can tear it down;
    None when no forward is needed or the operator disabled it.
    """
    parsed = urlparse(endpoint)
    host = parsed.hostname
    port = parsed.port
    if host not in {"127.0.0.1", "localhost"} or port is None:
        return None
    if _port_is_open(host, port):
        return None
    if os.getenv("WXD_OBJECT_STORE_AUTO_PORT_FORWARD", "true").lower() in {"0", "false", "no"}:
        return None

    namespace = os.getenv("WXD_OPENSHIFT_NAMESPACE", "cpd-instance")
    service = os.getenv("WXD_OBJECT_STORE_SERVICE", "ibm-lh-lakehouse-minio-svc")
    service_port = os.getenv("WXD_OBJECT_STORE_SERVICE_PORT", "9000")
    _use_oc_env()
    log_path, log_file = _open_port_forward_log()

    process = subprocess.Popen(
        [
            "oc",
            "-n",
            namespace,
            "port-forward",
            f"svc/{service}",
            f"{port}:{service_port}",
        ],
        stdout=log_file,
        stderr=subprocess.STDOUT,
        text=True,
    )
    log_file.close()

    for _ in range(30):
        if process.poll() is not None:
            raise SystemExit(
                f"oc port-forward exited early. See {log_path} for details."
            )
        if _port_is_open(host, port):
            progress.detail(SRC, f"started port-forward {host}:{port} -> "
                                 f"{service}:{service_port}", "OK")
            return process
        time.sleep(0.5)

    process.terminate()
    raise SystemExit(
        f"Timed out waiting for {host}:{port}. See {log_path} for port-forward logs."
    )


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the CLI. Every value here also has an environment variable.

    The flags exist so a one-off upload to a scratch bucket does not require
    editing .env — and so a typo'd flag is rejected instead of silently ignored,
    which is what happened before this script parsed anything at all.
    """
    parser = argparse.ArgumentParser(
        description="Upload the raw seed CSVs and the PySpark app to MinIO/S3.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="Every option falls back to its WXD_* environment variable.",
    )
    parser.add_argument(
        "--bucket",
        type=str,
        default=None,
        metavar="NAME",
        help="Target bucket (default: $WXD_SPARK_ASSET_BUCKET, else iceberg-bucket).",
    )
    parser.add_argument(
        "--prefix",
        type=str,
        default=None,
        metavar="PREFIX",
        help="Key prefix for the uploaded objects "
             "(default: $WXD_SPARK_ASSET_PREFIX, else lakehouse_demo).",
    )
    parser.add_argument(
        "--force", "--force-upload",
        dest="force",
        action="store_true",
        help="Re-upload every object even when unchanged (env: WXD_UPLOAD_FORCE=1).",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Plan only, write nothing. Exit 0 = everything current, "
             "3 = something would be uploaded, other = error.",
    )
    parser.add_argument(
        "--print-env",
        action="store_true",
        help="Always print the WXD_SPARK_APPLICATION / WXD_SPARK_INPUT_BASE lines "
             "(default: only when they differ from .env).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Stage the app and every seed CSV into object storage, verifying each write.

    Verification is not paranoia: MinIO accepts a truncated PutObject and reports
    success, and the Spark job then reads a short CSV and produces a silently
    incomplete bronze layer. Comparing the local size against head_object turns
    that into a failure here instead.
    """
    args = _parse_args(argv)

    if load_dotenv is not None:
        load_dotenv(ROOT / ".env")

    # The raw CSVs are what ingest loads. Without them an upload would stage only the Spark
    # app, report success, and leave ingest nothing to read (blank system, or after a reset
    # removed the generated seeds) - say so before contacting anything.
    if not any((ROOT / "01-dbt" / "seeds").glob("raw_*.csv")):
        raise SystemExit("  [upload] no 01-dbt/seeds/raw_*.csv to upload - `bin/demo setup` converts "
                         "data/input/* into them (steps 4-5), then re-run bin/demo upload")

    try:
        import boto3
        import botocore.config
    except ImportError as exc:
        raise SystemExit(
            "Missing dependency 'boto3'. Install dependencies with: python -m pip install -r requirements.txt"
        ) from exc

    endpoint = _normalise_endpoint(_env("WXD_OBJECT_STORE_ENDPOINT"))
    port_forward = _maybe_start_port_forward(endpoint)
    access_key, secret_key = _object_store_credentials()
    bucket = args.bucket or os.getenv("WXD_SPARK_ASSET_BUCKET", "").strip() or "iceberg-bucket"
    prefix = (args.prefix or os.getenv("WXD_SPARK_ASSET_PREFIX", "").strip()
              or "lakehouse_demo").strip("/")
    region = os.getenv("WXD_OBJECT_STORE_REGION", "us-east-1")
    verify = tls.verify(label="upload")   # one trust store: WXD_SSL_VERIFY / certs/ / OS store

    progress.banner("Upload data assets to object storage", [
        ("Endpoint", endpoint),
        ("Target", f"s3://{bucket}/{prefix}"),
        ("TLS verify", tls.describe(verify)),
    ])

    # Cap S3 connect/read so a stalled MinIO can't hang the upload indefinitely.
    s3_config = botocore.config.Config(
        connect_timeout=10,
        read_timeout=60,
        retries={"max_attempts": 2},
    )

    force = args.force or _truthy("WXD_UPLOAD_FORCE")
    uploaded = 0
    skipped = 0
    try:
        progress.detail(SRC, f"creating S3 client for {endpoint} "
                             f"(connect 10s / read 60s) ...")
        def _make_client(ak: str, sk: str):
            return boto3.client(
                "s3",
                endpoint_url=endpoint,
                aws_access_key_id=ak,
                aws_secret_access_key=sk,
                region_name=region,
                verify=verify,
                config=s3_config,
            )

        s3 = _make_client(access_key, secret_key)
        if _check_bucket(s3, bucket, endpoint):
            # 403: the .env keys may be stale after a re-provision. Retry once with
            # the keys freshly read from the MinIO secret, if oc can supply them.
            fresh = None
            if os.getenv("WXD_OBJECT_STORE_ACCESS_KEY"):
                fresh = (_oc_secret_value(
                             os.getenv("WXD_OBJECT_STORE_SECRET_NAME", "ibm-lh-minio-secret"),
                             os.getenv("WXD_OBJECT_STORE_ACCESS_KEY_NAME", "LH_S3_ACCESS_KEY"),
                             os.getenv("WXD_OPENSHIFT_NAMESPACE", "cpd-instance")),
                         _oc_secret_value(
                             os.getenv("WXD_OBJECT_STORE_SECRET_NAME", "ibm-lh-minio-secret"),
                             os.getenv("WXD_OBJECT_STORE_SECRET_KEY_NAME", "LH_S3_SECRET_KEY"),
                             os.getenv("WXD_OPENSHIFT_NAMESPACE", "cpd-instance")))
            if fresh and all(fresh) and fresh != (access_key, secret_key):
                progress.detail(SRC, "403 with the .env keys; retrying with the keys from "
                                     "the MinIO secret", "WARN")
                s3 = _make_client(*fresh)
                if _check_bucket(s3, bucket, endpoint):
                    raise SystemExit(f"  [upload] access to bucket '{bucket}' denied (403) even "
                                     f"with the keys from the MinIO secret")
                progress.detail(SRC, "the WXD_OBJECT_STORE_* keys in .env are stale; "
                                     "run `bin/demo setup` to refresh them", "WARN")
            else:
                raise SystemExit(
                    f"  [upload] access to bucket '{bucket}' at {endpoint} denied (403). The "
                    f"MinIO keys in .env (WXD_OBJECT_STORE_ACCESS_KEY / _SECRET_KEY) may be stale "
                    f"after a re-provision: run `bin/demo setup` to refresh them.")

        # The Spark application is loaded from 02-spark/spark/. No legacy fallback:
        # the legacy shim is a different program and must never be staged under
        # the key load_medallion.py.
        _app_src = ROOT / "02-spark" / "spark" / "load_medallion.py"
        if not _app_src.exists():
            raise SystemExit(f"  [upload] {_app_src} is missing - cannot stage the Spark "
                             f"application (restore it from git; the legacy shim is not "
                             f"uploaded in its place)")
        uploads = [
            (_app_src, f"{prefix}/app/load_medallion.py"),
        ]
        # Kafka bronze -> silver/gold MERGE job (bin/demo spark submit --mode merge).
        _merge_src = ROOT / "02-spark" / "spark" / "merge_medallion.py"
        if _merge_src.exists():
            uploads.append((_merge_src, f"{prefix}/app/merge_medallion.py"))
        uploads.extend(
            (path, f"{prefix}/raw/{path.name}")
            for path in sorted((ROOT / "01-dbt" / "seeds").glob("raw_*.csv"))
        )

        # The manifest only counts for the same endpoint/bucket/prefix: a changed
        # target means nothing recorded here is true of the new location.
        endpoint_host = urlparse(endpoint).netloc
        prior = _load_state()
        same_target = (prior.get("endpoint_host") == endpoint_host
                       and prior.get("bucket") == bucket
                       and prior.get("prefix") == prefix)
        prior_files = prior.get("files", {}) if same_target else {}
        if not isinstance(prior_files, dict):
            prior_files = {}
        files_state: dict[str, dict] = dict(prior_files)

        # Plan: current = manifest sha+size match AND the remote object still has
        # that size (a wiped bucket, or a manual delete, shows up as a mismatch).
        plan: list[tuple[Path, str, str, int, str]] = []   # source,key,sha,size,why
        for source, key in uploads:
            local_size = source.stat().st_size
            sha = _sha256(source)
            rec = prior_files.get(key) or {}
            if force:
                why = "forced"
            elif rec.get("sha256") != sha or rec.get("size") != local_size:
                why = "new" if not rec else "changed"
            else:
                try:
                    head = _head_object(s3, bucket, key)
                except Exception as exc:  # noqa: BLE001 - a real error, not "would upload"
                    raise SystemExit(f"  [upload] cannot check s3://{bucket}/{key}: {exc}")
                if head is None or head["ContentLength"] != local_size:
                    why = "missing remotely"
                elif _etag_differs(head, source):
                    why = "changed remotely"
                else:
                    why = ""
            plan.append((source, key, sha, local_size, why))

        todo = [item for item in plan if item[4]]
        if args.check:
            for source, key, _sha, _size, why in plan:
                progress.detail(SRC, f"{'would upload' if why else 'current':<13} "
                                     f"{source.name}" + (f"  ({why})" if why else ""))
            progress.detail(
                SRC, f"{len(plan) - len(todo)}/{len(plan)} unchanged, "
                     f"{len(todo)} would upload",
                "OK" if not todo else "WARN")
            return EXIT_WOULD_UPLOAD if todo else 0

        progress.detail(SRC, f"{len(todo)} of {len(plan)} file(s) to upload"
                             + (" (--force)" if force else
                                " (unchanged ones are skipped; --force re-uploads all)"))
        total = len(plan)
        for index, (source, key, sha, local_size, why) in enumerate(plan, start=1):
            if not why:
                skipped += 1
                progress.detail(SRC, f"[{index}/{total}] skip {source.name} "
                                     f"(unchanged, {local_size} bytes)", "OK")
                continue
            with progress.step(SRC, source.name, index=index, total=total,
                               history_step="upload/object"):
                prior_size = _existing_object_size(s3, bucket, key)
                # PutObject is overwrite-by-key, so this replaces any prior object.
                s3.upload_file(str(source), bucket, key)
                # Verify the object now in MinIO matches the local file we just sent.
                remote_size = s3.head_object(Bucket=bucket, Key=key)["ContentLength"]
                if remote_size != local_size:
                    raise SystemExit(
                        f"Upload verification failed for s3://{bucket}/{key}: "
                        f"local {local_size} bytes != remote {remote_size} bytes"
                    )
                action = "overwrote" if prior_size is not None else "created"
                uploaded += 1
                files_state[key] = {"sha256": sha, "size": local_size,
                                    "mtime": int(source.stat().st_mtime)}
                # Persist after every object so an interrupted run keeps its progress.
                _save_state({"endpoint_host": endpoint_host, "bucket": bucket,
                             "prefix": prefix, "files": files_state,
                             "last_result": "ran", "ts": int(time.time())})
                progress.detail(SRC, f"{action} s3://{bucket}/{key}  "
                                     f"({remote_size} bytes, verified)", "OK")

        # Entries for files that were skipped are recorded too (first run after
        # the manifest was introduced adopts objects that are already current).
        for source, key, sha, local_size, why in plan:
            if not why:
                files_state[key] = {"sha256": sha, "size": local_size,
                                    "mtime": int(source.stat().st_mtime)}
        _save_state({"endpoint_host": endpoint_host, "bucket": bucket,
                     "prefix": prefix, "files": files_state,
                     "last_result": "ran" if uploaded else "skipped",
                     "ts": int(time.time())})

        app_uri = f"s3a://{bucket}/{prefix}/app/load_medallion.py"
        base_uri = f"s3a://{bucket}/{prefix}/raw"
        progress.summary(SRC, [
            ("Result", f"Uploaded {uploaded}, skipped {skipped} (unchanged)"),
            ("Application", app_uri),
            ("Input base", base_uri),
        ], ok=uploaded + skipped == len(plan))

        # The two lines are meant to be copied into .env and a reader that pipes
        # stdout expects them — but repeating what .env already says on every
        # run is noise, so they appear only when they differ (or --print-env).
        env_app = os.getenv("WXD_SPARK_APPLICATION", "").strip()
        env_base = os.getenv("WXD_SPARK_INPUT_BASE", "").strip()
        for name, val in (("WXD_SPARK_APPLICATION", env_app), ("WXD_SPARK_INPUT_BASE", env_base)):
            if not val:
                progress.detail(SRC, f"{name} is not set in .env; consumers fall back to the same "
                                     f"canonical default (bucket/prefix above), so they agree",
                                "WARN")
        if args.print_env or env_app != app_uri or env_base != base_uri:
            print(f"WXD_SPARK_APPLICATION={app_uri}")
            print(f"WXD_SPARK_INPUT_BASE={base_uri}")
    finally:
        if port_forward is not None:
            port_forward.terminate()
    return 0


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
