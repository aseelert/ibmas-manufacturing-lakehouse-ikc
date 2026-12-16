#!/usr/bin/env python3
# -----------------------------------------------------------------------------
#  prepare_watsonx_env.py — fully automated .env bootstrap for CPD watsonx.data
#
#  Location  : scripts/setup/prepare_env.py
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : Manufacturing Lakehouse — dbt + IKC demo
#  Author    : Alexander Seelert
#  Copyright : (c) 2026 Alexander Seelert — demo asset, provided as-is.
# -----------------------------------------------------------------------------
"""Bootstrap .env for the CPD (on-prem OpenShift) watsonx.data medallion demo.

One command. All 40+ .env variables — no hand-copying.

BARE MINIMUM TO RUN
   Just run:
       python3 scripts/setup/prepare_env.py

   If .env is empty/missing, an interactive wizard asks 5 questions:
       1. OpenShift API URL      e.g. https://api.mycluster.example.org:6443
       2. OpenShift username     (default: kubeadmin)
       3. kubeadmin password     (only secret you must type — never stored in git)
       4. Presto connection JSON (optional — Enter builds it from the cluster)
       5. Spark connection JSON  (optional — Enter builds it from the cluster)

   Everything else — all 40+ .env values — is auto-derived and written for you.
   A blank system needs only WXD_OPENSHIFT_API, WXD_OC_USER, WXD_OC_PASSWORD
   (and WXD_CPD_PASSWORD, else it is read from the platform secret).

   If .env already has WXD_OC_PASSWORD, re-running the script refreshes tokens
   and re-discovers all cluster values automatically.

   Opt-outs (rarely needed):
       --no-oc-login      no login: use .state/kubeconfig as it is (never ~/.kube/config)
       --no-fetch-tokens  keep current WXD_API_KEY / WXD_SPARK_BEARER_TOKEN
       --rotate-api-key   mint a NEW WXD_API_KEY (the old one stops working);
                          without it, an existing working key is kept

HOW IT WORKS
  Step 0: oc login — WXD_OPENSHIFT_API + WXD_OC_USER / WXD_OC_PASSWORD (or
              WXD_OC_TOKEN) from .env, into the PRIVATE kubeconfig
              .state/kubeconfig via scripts/lib/oc_env.py (TLS-verified, no
              password in argv). ~/.kube/config is never read or written.
          (DEFAULT on; disable with --no-oc-login)
  Step 1: Build/sync watsonx_data/instance_details.json + spark_details.json
          from the cluster (scripts/setup/build_presto_json.py --all). On a
          blank system: CPD host from the `cpd` route, a bearer token from
          WXD_CPD_PASSWORD (or the platform-auth-idp-credentials secret) —
          no API key is minted for this. Then parse the Presto JSON for
          host/port/engine-id/instance-id/SSL cert.
  Step 2: Write the embedded CA cert chain to certs/watsonxdata-ca.pem.
  Step 3: Derive every URL that can be computed from the JSON values:
            WXD_CPD_AUTH_URL, WXD_OPENSHIFT_CONSOLE, Spark endpoints, MinIO
            internal endpoint, PostgreSQL service address, S3 paths, etc.
  Step 4: Run oc to discover what cannot be derived:
            - WXD_OPENSHIFT_API (oc whoami --show-server)
            - WXD_SPARK_ENGINE_ID (wxdengine CRD, non-presto entry)
            - WXD_OBJECT_STORE_ACCESS_KEY / SECRET_KEY (ibm-lh-minio-secret)
            - WXD_CPD_PASSWORD (platform-auth-idp-credentials/admin_password)
  Step 5: Reachability checks (informational, non-fatal).
  Step 6: Fetch tokens — reuse WXD_API_KEY if it still authenticates,
            derive WXD_SPARK_BEARER_TOKEN. On a first run (no key yet) the
            connection JSONs are rebuilt with the new key afterwards.
          (DEFAULT on; disable with --no-fetch-tokens)

  Steps 4-6 are non-fatal — the script skips them gracefully with a warning
  when oc is not logged in or a secret is missing.

PREREQUISITES (CPD / on-prem OpenShift only, not SaaS)
  • oc installed, and WXD_OPENSHIFT_API + WXD_OC_PASSWORD in .env.
  • Without oc: watsonx_data/instance_details.json exported from the UI
    (Infrastructure → Engines → Presto → ⋮ → Connection info).
  • For --fetch-tokens: WXD_CPD_PASSWORD in .env (auto-written by Step 4).

USAGE
    python scripts/setup/prepare_env.py                  # normal run
    python scripts/setup/prepare_env.py --oc-login       # oc login first, then run
    python scripts/setup/prepare_env.py --dry-run        # show diff, write nothing
    python scripts/setup/prepare_env.py --overwrite      # replace existing non-secret values
    python scripts/setup/prepare_env.py --fetch-tokens   # also derive API key + bearer token
    python scripts/setup/prepare_env.py --oc-login --fetch-tokens  # fully automated
    python scripts/setup/prepare_env.py --presto-json /other/export.json
    python scripts/setup/prepare_env.py --spark-json watsonx_data/spark_details.json

WHAT IS WRITTEN WITH --fetch-tokens
    WXD_API_KEY            — kept if it still works; only minted when absent,
                             invalid, or --rotate-api-key was given
    WXD_SPARK_BEARER_TOKEN — fresh bearer token from the new API key

WHAT IS NEVER AUTO-WRITTEN (must be set once by hand in .env)
    WXD_OC_PASSWORD        — kubeadmin password (bcrypt hash in OCP, cannot decode)
    WXD_API_KEY            — without --fetch-tokens (generates a live credential)
    WXD_SPARK_BEARER_TOKEN — without --fetch-tokens (short-lived token)

SIDE EFFECTS / EXIT
  Creates / updates certs/watsonxdata-ca.pem and .env (mode 0600) in place.
  Returns 0 on success; 1 on a missing / invalid JSON or a failed oc login;
  4 when token fetching was on but no working WXD_API_KEY was obtained
  (.env is still written with everything else that was derived).
"""

from __future__ import annotations

import argparse
import base64
import json
import logging
import os
import re
import socket
import subprocess
import sys
import time
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # -> scripts/

from lib import names as _names, oc_env, progress, tls  # noqa: E402

tls.init()      # before any `requests` import (those are lazy in this file)

SRC = "env"


# ---------------------------------------------------------------------------
#  Logging — one stream, one vocabulary
# ---------------------------------------------------------------------------
#  This script used to split its output between `logging` (stderr, "INFO  ...")
#  and bare `print` (stdout, the diff and results tables), which meant a single
#  run read as two interleaved programs and neither half matched anything else
#  under scripts/. Rather than rewrite ~150 log calls, the log records are
#  routed through progress.detail(): every line then arrives as
#  "      [env] <message>" on stderr, framed by the step lines below, and the
#  existing call sites keep working unchanged.
# ---------------------------------------------------------------------------
class _ProgressLogHandler(logging.Handler):
    """Render a log record as a progress detail line.

    The level becomes the trailing marker, so a warning is still visibly a
    warning without the "WARNING" prefix that made every line ragged. Only the
    first physical line carries the marker — several of these messages are
    multi-line remediation hints, and repeating [WARN] on each line of one
    message reads as several distinct problems.
    """

    def emit(self, record: logging.LogRecord) -> None:
        marker = {"WARNING": "WARN", "ERROR": "FAIL",
                  "CRITICAL": "FAIL"}.get(record.levelname)
        try:
            message = record.getMessage()
        except Exception:  # pragma: no cover — never let logging kill a run
            message = str(record.msg)
        for line in message.splitlines() or [""]:
            progress.detail(SRC, line.rstrip(), marker)
            marker = None


def _install_log_handler() -> None:
    """Route every log record through progress.detail(). Called by main(), not at
    import: importing this module (tests, other scripts) must not rewire the
    importer's root logger."""
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(_ProgressLogHandler())
    root.setLevel(logging.INFO)


log = logging.getLogger("prepare_watsonx_env")

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_PRESTO_JSON = ROOT / "watsonx_data" / "instance_details.json"
DEFAULT_SPARK_JSON  = ROOT / "watsonx_data" / "spark_details.json"
DEFAULT_ENV_FILE    = ROOT / ".env"
DEFAULT_CERT_FILE   = ROOT / "certs" / "watsonxdata-ca.pem"

# Variables that must NEVER be auto-written without explicit opt-in.
# --fetch-tokens overrides this for WXD_API_KEY + WXD_SPARK_BEARER_TOKEN only.
# WXD_OC_PASSWORD is also never auto-written (kubeadmin hash is bcrypt — unreadable).
_PROTECTED_SECRETS = {
    "WXD_API_KEY",
    "WXD_SPARK_BEARER_TOKEN",
    "WXD_OC_PASSWORD",
    "WXD_CPD_PASSWORD",
}

# Sentinel values that mean "not yet set" in a freshly copied .env.example.
_PLACEHOLDER_PATTERNS = re.compile(
    r"^(replace-with-|<.*>|your-|todo|changeme|placeholder|example)",
    re.IGNORECASE,
)

# ---------------------------------------------------------------------------
#  .env section layout — determines the order and grouping of keys when the
#  file is regenerated.  Keys not listed here are appended in an "Other" block.
# ---------------------------------------------------------------------------
_SECTION_MAP: dict[str, list[str]] = {
    "# -- OpenShift / CPD --------------------------------------------------------": [
        "WXD_OPENSHIFT_API",
        "WXD_OPENSHIFT_CONTEXT",
        "WXD_OPENSHIFT_NAMESPACE",
        "WXD_OPENSHIFT_CONSOLE",
        "WXD_OC_USER",
        "WXD_OC_PASSWORD",
        "WXD_OPENSHIFT_CA",
        "WXD_CPD_HOST",
        "WXD_CPD_AUTH_URL",
        "WXD_CPD_USERNAME",
        "WXD_CPD_PASSWORD",
    ],
    "# -- Presto Engine -----------------------------------------------------------": [
        "WXD_INSTANCE_ID",
        "WXD_HOST",
        "WXD_PORT",
        "WXD_PRESTO_ENGINE_ID",
        "WXD_USER",
        "WXD_API_KEY",
        "WXD_SSL_VERIFY",
        "WXD_DSD_ID",
    ],
    "# -- Spark Engine ------------------------------------------------------------": [
        "WXD_SPARK_ENGINE_ID",
        "WXD_SPARK_ENGINE_IDS",
        "WXD_SPARK_ENGINE_ENDPOINT",
        "WXD_SPARK_APPLICATIONS_ENDPOINT",
        "WXD_SPARK_BEARER_TOKEN",
        "WXD_SPARK_DRY_RUN",
        "WXD_SPARK_CATALOG",
        "WXD_SPARK_SCHEMA",
        "WXD_SPARK_ASSET_BUCKET",
        "WXD_SPARK_ASSET_PREFIX",
        "WXD_SPARK_APPLICATION",
        "WXD_SPARK_INPUT_BASE",
    ],
    "# -- MinIO / Object Store ----------------------------------------------------": [
        "WXD_OBJECT_STORE_ENDPOINT",
        "WXD_OBJECT_STORE_INTERNAL_ENDPOINT",
        "WXD_OBJECT_STORE_ACCESS_KEY",
        "WXD_OBJECT_STORE_SECRET_KEY",
        "WXD_OBJECT_STORE_REGION",
        "WXD_OBJECT_STORE_SSL_VERIFY",
        "WXD_OBJECT_STORE_AUTO_PORT_FORWARD",
        "WXD_OBJECT_STORE_SERVICE",
        "WXD_OBJECT_STORE_SERVICE_PORT",
        "WXD_OBJECT_STORE_SECRET_NAME",
        "WXD_OBJECT_STORE_ACCESS_KEY_NAME",
        "WXD_OBJECT_STORE_SECRET_KEY_NAME",
    ],
    "# -- dbt / Catalog -----------------------------------------------------------": [
        "WXD_CATALOG",
        "WXD_SCHEMA",
        "WXD_INGEST_SCHEMA",
        "WXD_GOLD_MATERIALIZED",
    ],
    "# -- OpenLineage (local Docker / OCP Marquez) --------------------------------": [
        "OPENLINEAGE_URL",
        "OPENLINEAGE_NAMESPACE",
        "OPENLINEAGE_OCP_URL",
        "OPENLINEAGE_SPARK_URL",
    ],
    "# -- Demo identity (drives all CPD artifact names) ---------------------------": [
        "DEMO_NAME",
        "DEMO_GOVERNANCE_CATEGORIES",
        "WXD_DATASTAGE_PROJECT_NAME",
        "WXD_CPD_PROJECT",
        "WXD_CPD_CATALOG",
        "WXD_CPD_CONNECTION",
        "WXD_CPD_DSD",
        "WXD_CPD_MDI",
        "WXD_CPD_MDE",
        "WXD_CPD_PG_CONNECTION",
        "WXD_CPD_PG_DSD",
    ],
    "# -- OpenMetadata (local Docker) ---------------------------------------------": [
        "OM_FERNET_KEY",
    ],
}

# CPD object names an .env from before the WXD_CPD_* keys implicitly used — the
# fallbacks in provision_cpd_catalog.py / provision_reporting_pg.py, and the very
# names the sibling ibmas-watsonxdata-dbt demo uses on the same cluster.
_LEGACY_CPD_NAMES: dict[str, str] = {
    "WXD_CPD_PROJECT":    "ibmas-dlh-medallion-project",
    "WXD_CPD_CATALOG":    "ibmas-dlh-medallion-catalog",
    "WXD_CPD_CONNECTION": "ibmas-watsonx-data-presto-con",
    "WXD_CPD_DSD":        "ibmas-watsonx-data-presto-dsd",
    "WXD_CPD_MDI":        "ibmas-dlh-medallion-mdi",
    "WXD_CPD_MDE":        "ibmas-dlh-medallion-mde",
}


def _cpd_name_defaults(demo_name: str, *, fresh: bool) -> dict[str, str]:
    """Default CPD object names for keys .env does not set yet (an existing value always wins).

    fresh=True (first setup): every name derives from DEMO_NAME, including the reporting
    PostgreSQL connection/DSD, so this deployment shares nothing by name with another demo.
    fresh=False (an .env from an earlier setup without these keys): the legacy literals the
    scripts have been falling back to, so the objects it already created keep being found.
    """
    if not fresh:
        return dict(_LEGACY_CPD_NAMES)
    dn = (demo_name or "ibmas-lakehouse-demo").strip()
    return {
        "WXD_CPD_PROJECT":       f"{dn}-project",
        "WXD_CPD_CATALOG":       f"{dn}-catalog",
        "WXD_CPD_CONNECTION":    f"{dn}-presto-con",
        "WXD_CPD_DSD":           f"{dn}-presto-dsd",
        "WXD_CPD_MDI":           f"{dn}-mdi",
        "WXD_CPD_MDE":           f"{dn}-mde",
        "WXD_CPD_PG_CONNECTION": f"{dn}-reporting-pg-con",
        "WXD_CPD_PG_DSD":        f"{dn}-reporting-pg-dsd",
    }


# Flat ordered list of all known keys (for use by _write_env).
_KNOWN_KEYS: list[str] = [k for keys in _SECTION_MAP.values() for k in keys]

# Inline comments appended after each key=value line in the written .env.
# Keep them brief — they appear on the same line as the value.
_KEY_COMMENTS: dict[str, str] = {
    # OpenShift / CPD
    "WXD_OPENSHIFT_API":               "auto-derived from oc whoami --show-server",
    "WXD_OPENSHIFT_CONTEXT":           "legacy, no longer written or needed: oc runs on .state/kubeconfig (scripts/lib/oc_env.py)",
    "WXD_OPENSHIFT_CA":                "optional CA bundle for the OpenShift API + OAuth route (default: pinned on first contact in .state/)",
    "WXD_OPENSHIFT_NAMESPACE":         "CPD namespace, from the service instance listing / cpd route",
    "WXD_OPENSHIFT_CONSOLE":           "auto-derived from app domain",
    "WXD_OC_USER":                     "default: kubeadmin",
    "WXD_CPD_AUTH_URL":                "auto-derived: https://<cpd_host>/icp4d-api/v1/authorize",
    "WXD_CPD_USERNAME":                "default: cpadmin",
    # Presto Engine
    "WXD_INSTANCE_ID":                 "from Presto connection JSON",
    "WXD_HOST":                        "Presto engine host, from JSON",
    "WXD_PORT":                        "default: 443",
    "WXD_PRESTO_ENGINE_ID":            "from Presto connection JSON (drifts when the engine is re-provisioned)",
    "WXD_USER":                        "ibmlhapikey_<cpd_username> — auto-derived",
    "WXD_API_KEY":                     "durable — kept across runs; rotate only with --rotate-api-key, or CPD UI → Manage access → API key",
    "WXD_SSL_VERIFY":                  "path to CA cert (certs/watsonxdata-ca.pem) or false to skip",
    "WXD_DSD_ID":                      "Manta Data Source Definition id — written by provision_cpd_catalog.py; used by emit_openlineage.py",
    # Spark Engine
    "WXD_SPARK_ENGINE_ID":             "from spark_details.json (scripts/setup/build_presto_json.py)",
    "WXD_SPARK_ENGINE_IDS":            "every Spark engine of the instance (comma list, chosen one first) - read by bin/demo spark monitor",
    "WXD_SPARK_ENGINE_ENDPOINT":       "auto-derived: https://<cpd_host>/lakehouse/api/v3/spark_engines/<id>",
    "WXD_SPARK_APPLICATIONS_ENDPOINT": "auto-derived: <spark_engine_endpoint>/applications",
    "WXD_SPARK_BEARER_TOKEN":          "short-lived; refreshed with --fetch-tokens",
    "WXD_SPARK_DRY_RUN":               "default: true; spark submit is a dry run unless --submit (a .env false alone does not submit)",
    "WXD_SPARK_CATALOG":               "default: iceberg_data",
    "WXD_SPARK_SCHEMA":                "default: <WXD_SCHEMA without _demo>_spark",
    "WXD_SPARK_ASSET_BUCKET":          "default: iceberg-bucket",
    "WXD_SPARK_ASSET_PREFIX":          "default: lakehouse_demo",
    "WXD_SPARK_APPLICATION":           "auto-derived: s3a://<bucket>/<prefix>/app/load_medallion.py",
    "WXD_SPARK_INPUT_BASE":            "auto-derived: s3a://<bucket>/<prefix>/raw",
    # MinIO
    "WXD_OBJECT_STORE_ENDPOINT":       "auto-derived: https://ibm-lh-minio-route-<ns>.<app_domain> (route is HTTPS-only; http 302-redirects and loops botocore)",
    "WXD_OBJECT_STORE_INTERNAL_ENDPOINT": "cluster-internal: http://ibm-lh-lakehouse-minio-svc.<ns>.svc:9000",
    "WXD_OBJECT_STORE_ACCESS_KEY":     "read from ibm-lh-minio-secret/LH_S3_ACCESS_KEY via oc",
    "WXD_OBJECT_STORE_SECRET_KEY":     "read from ibm-lh-minio-secret/LH_S3_SECRET_KEY via oc",
    "WXD_OBJECT_STORE_REGION":         "default: us-east-1; alternatives: us-south, eu-west-1",
    "WXD_OBJECT_STORE_SSL_VERIFY":     "retired - object-store TLS follows WXD_SSL_VERIFY (scripts/lib/tls.py)",
    "WXD_OBJECT_STORE_AUTO_PORT_FORWARD": "default: true — auto port-forward when endpoint unreachable",
    "WXD_OBJECT_STORE_SERVICE":        "k8s service name: ibm-lh-lakehouse-minio-svc",
    "WXD_OBJECT_STORE_SERVICE_PORT":   "default: 9000",
    "WXD_OBJECT_STORE_SECRET_NAME":    "OCP secret holding MinIO credentials",
    "WXD_OBJECT_STORE_ACCESS_KEY_NAME": "key name inside ibm-lh-minio-secret",
    "WXD_OBJECT_STORE_SECRET_KEY_NAME": "key name inside ibm-lh-minio-secret",
    # dbt / Catalog
    "WXD_CATALOG":                     "default: iceberg_data — Iceberg catalog in watsonx.data",
    "WXD_SCHEMA":                      "default: dbt_lh — dbt schema prefix; schemas are <prefix>_01_raw|02_bronze|03_silver|04_gold",
    "WXD_INGEST_SCHEMA":               "default: <WXD_SCHEMA>_01_raw — raw ingestion schema",
    "WXD_GOLD_MATERIALIZED":           "default: view; alternative: table (materialises gold layer)",
    # OpenLineage
    "OPENLINEAGE_URL":                 "default: http://localhost:5020 — local Docker Marquez (5020 avoids conflicts); or OCP in-cluster URL",
    "OPENLINEAGE_OCP_URL":             "written only when the marquez-api route exists (docker/ocp/install-marquez-ocp.sh)",
    "OPENLINEAGE_SPARK_URL":           "in-cluster Marquez URL for Spark; written only with the OpenShift Marquez route",
    "OPENLINEAGE_NAMESPACE":           "default: same as WXD_SCHEMA — namespace shown in Marquez UI",
    # OpenShift / CPD (continued)
    "WXD_CPD_PASSWORD":                "read from platform-auth-idp-credentials/admin_password via oc",
    # Demo identity
    "DEMO_NAME":                       "default: ibmas-lakehouse-demo — prefix for all CPD artifact names",
    "DEMO_GOVERNANCE_CATEGORIES":      "comma-separated IKC categories for term assignment (default: all categories in 01_categories.csv)",
    "WXD_DATASTAGE_PROJECT_NAME":      "DataStage project name — default: the WXD_CPD_PROJECT value",
    "WXD_CPD_PROJECT":                 "CPD project name — a fresh .env derives <DEMO_NAME>-project; an existing value is kept",
    "WXD_CPD_PG_CONNECTION":           "reporting PostgreSQL connection — fresh .env: <DEMO_NAME>-reporting-pg-con",
    "WXD_CPD_PG_DSD":                  "reporting PostgreSQL DSD — fresh .env: <DEMO_NAME>-reporting-pg-dsd",
    # OpenMetadata
    "OM_FERNET_KEY":                   "generated once per machine; encrypts OpenMetadata stored secrets — losing it orphans an existing OM database",
}


# ---------------------------------------------------------------------------
#  .env read / write helpers (extended from the original script)
# ---------------------------------------------------------------------------

def _parse_env_value(raw: str) -> str:
    """The value of one `KEY=<raw>` line, as python-dotenv and `source .env` read it.

    A value wrapped in matching quotes — python-dotenv's set_key() writes
    `KEY='value'` by default, and an older provisioner left WXD_DSD_ID that way —
    is unwrapped, and anything after the closing quote (an inline comment) is
    dropped; a `#` inside the quotes is part of the value. An unquoted value
    loses an inline comment only when the `#` follows whitespace, so passwords
    that contain `#` are preserved.
    """
    v = raw.strip()
    if v[:1] == "'":
        # bash's  'it'\''s'  : single-quoted pieces joined by \' are one value
        out, rest = "", v
        while rest[:1] == "'":
            end = rest.find("'", 1)
            if end < 0:
                break
            out += rest[1:end]
            rest = rest[end + 1:]
            if rest.startswith("\\''"):
                out += "'"
                rest = rest[2:]
        else:
            return out
        if end > 0:
            return out
    elif v[:1] == '"':
        out, i = "", 1
        while i < len(v) and v[i] != '"':
            if v[i] == "\\" and i + 1 < len(v) and v[i + 1] in '"\\$`':
                i += 1
            out += v[i]
            i += 1
        if i < len(v):
            return out
    return re.sub(r'\s+#.*$', '', v).strip()


def _env_line_value(value: str) -> str:
    """How a value is written into .env so `source .env` (bin/demo) and
    python-dotenv read back exactly `value`.

    Plain values stay unquoted — the file's long-standing convention, and what
    every hand-written reader expects. A value bash would expand, split or cut
    ($, backtick, backslash, blanks, `#`, quotes) is single-quoted: literal for
    both readers. A value holding a single quote cannot be single-quoted for
    bash, so it is double-quoted (backslash and `"` escaped) - unless it also holds `$` or a
    backtick, which stays as written (the caller warns about it).
    """
    if not value or not re.search(r"""[$`\\\s#'"&|;<>()*?!~{}\[\]]""", value):
        return value
    if "'" in value:
        # No single-quote form is read identically by bash and python-dotenv. A double-quoted
        # form is, as long as it needs no `$` / backtick (bash would expand them there).
        if re.search(r"[$`]", value):
            return value
        return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'
    return f"'{value}'"


def _read_env(path: Path) -> tuple[list[tuple[str, str | None]], dict[str, str]]:
    """Return (ordered-items-list, key-value-dict) for the .env file."""
    if not path.exists():
        return [], {}
    items: list[tuple[str, str | None]] = []
    values: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line or line.lstrip().startswith("#") or "=" not in line:
            items.append((line, None))
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        if key.startswith("export "):       # `export KEY=value` is valid for both readers
            key = key[len("export "):].strip()
        value = _parse_env_value(value)
        items.append((key, value))
        values[key] = value
    return items, values


def _write_env(
    path: Path,
    items: list[tuple[str, str | None]],
    values: dict[str, str],
    section_comment: str = "# Auto-generated by prepare_watsonx_env.py",
    backup: bool = True,
) -> None:
    """Write values back into the .env file, grouped into labelled sections.

    Layout rules
    ─────────────
    1. A file-header comment block is emitted first (lines that came before the
       first key=value pair in the *original* file, or a default header if the
       file is new).
    2. Each section in _SECTION_MAP is emitted with its header comment.  Only
       keys that are present in *values* are written; keys with no value are
       silently skipped so the file stays clean.
    3. Any key in *values* that is **not** in _KNOWN_KEYS is appended at the
       end under an "Other / unknown keys" comment — this ensures nothing is
       ever lost.
    """
    # ── Collect the preamble (top comments / blanks before first key=value) ──
    preamble: list[str] = []
    for key, val in items:
        if val is not None:
            break
        preamble.append(key)

    lines: list[str] = list(preamble) if preamble else [
        "# Auto-generated by prepare_watsonx_env.py — do not edit by hand.",
        "# Re-run:  python3 scripts/setup/prepare_env.py --oc-login --fetch-tokens",
        "",
    ]

    # Ensure the preamble is separated from the first section by exactly one blank.
    if lines and lines[-1] != "":
        lines.append("")

    # ── Emit each section ─────────────────────────────────────────────────────
    known_written: set[str] = set()
    for section_header, section_keys in _SECTION_MAP.items():
        # Only emit the section if at least one key in it has a value.
        section_lines = []
        for k in section_keys:
            if k not in values:
                continue
            comment = _KEY_COMMENTS.get(k)
            line = f"{k}={_env_line_value(values[k])}"
            if comment:
                line = f"{line}  # {comment}"
            section_lines.append(line)
        if not section_lines:
            continue
        lines.append(section_header)
        lines.extend(section_lines)
        lines.append("")
        known_written.update(k for k in section_keys if k in values)

    # ── Append any keys not in _KNOWN_KEYS ────────────────────────────────────
    extra = [k for k in values if k not in known_written]
    if extra:
        lines.append("# -- Other / unknown keys ---------------------------------------------------")
        for k in extra:
            comment = _KEY_COMMENTS.get(k)
            line = f"{k}={_env_line_value(values[k])}"
            if comment:
                line = f"{line}  # {comment}"
            lines.append(line)
        lines.append("")

    # .env is also `source`d by bin/demo: there a `$`, backtick, backslash or blank in a value is
    # expanded or split. Such values are single-quoted above (_env_line_value) — except one that
    # also holds a single quote, which no quoting makes identical for both readers. Key names only.
    unsafe = sorted(k for k, v in values.items()
                    if v and "'" in v and re.search(r"[$`]", v))
    if unsafe:
        log.warning("  .env value(s) with a single quote plus $, `, \\, # or blanks are mangled "
                    "when bin/demo sources .env — change them: %s", ", ".join(unsafe))

    if backup:
        _backup_env(path)
    _atomic_write_text(path, "\n".join(lines).rstrip() + "\n")


_ENV_BACKUP_KEEP = 5


def _backup_env(path: Path) -> Optional[Path]:
    """Copy ``path`` to ``<name>.backup.YYYYmmdd-HHMMSS`` (mode 0600).

    Skipped when the file is absent, when DEMO_NO_ENV_BACKUP=1, or when the
    content is identical to the newest backup (so repeat runs add nothing).
    Only the newest 5 timestamped backups are kept (`.env.backup.[0-9]*`, the
    same glob as scripts/cli/common.sh::_env_backup — a hand-made
    `.env.backup.manual.*` is never compared or pruned). Same naming as
    bin/demo reset. Never raises; the path (not the
    content) is the only thing reported.
    """
    try:
        if os.environ.get("DEMO_NO_ENV_BACKUP") == "1" or not path.is_file():
            return None
        existing = sorted(path.parent.glob(path.name + ".backup.[0-9]*"))
        data = path.read_bytes()
        if existing and existing[-1].read_bytes() == data:
            return None
        base = f"{path.name}.backup.{time.strftime('%Y%m%d-%H%M%S')}"
        dest = path.parent / base
        n = 0
        while dest.exists():  # same-second collision: never overwrite a backup
            n += 1
            dest = path.parent / f"{base}-{n}"
        fd = os.open(dest, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
        os.chmod(dest, 0o600)
        for old in sorted(path.parent.glob(path.name + ".backup.[0-9]*"))[:-_ENV_BACKUP_KEEP]:
            try:
                old.unlink()
            except OSError:
                pass
        log.info("  .env backup: %s", dest)
        return dest
    except OSError as exc:
        log.warning("  .env backup skipped: %s", exc)
        return None


def _atomic_write_text(path: Path, text: str) -> None:
    """Write via a temp file in the same directory + fsync + os.replace, always mode 0600.

    The mode is never copied from the old file: `cp .env.example .env` leaves a 0644 .env, and
    this file holds the kubeadmin password, the CPD password and a non-expiring API key.
    """
    tmp = path.with_name(f".{path.name}.tmp.{os.getpid()}")
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
        os.chmod(path, 0o600)
    except BaseException:
        try:
            tmp.unlink()
        except OSError:
            pass
        raise


def _ensure_om_secrets(proposed: dict[str, str]) -> bool:
    """Generate a per-machine OM_FERNET_KEY into ``proposed`` if none is set.

    OpenMetadata encrypts stored connection secrets with a Fernet key
    (urlsafe base64 of 32 random bytes). It is never committed: it is created
    once into the git-ignored .env. An existing real value is NEVER replaced —
    a new key could not decrypt what the old one wrote. Returns True when a key
    was generated. [unverified] against a pre-existing OM database created
    before this key existed.
    """
    if _has_real_value(proposed.get("OM_FERNET_KEY")):
        return False
    proposed["OM_FERNET_KEY"] = base64.urlsafe_b64encode(os.urandom(32)).decode()
    return True


def _is_placeholder(value: str) -> bool:
    return bool(_PLACEHOLDER_PATTERNS.match(value.strip()))


def _has_real_value(value: str | None) -> bool:
    return bool(value and not _is_placeholder(value))


def _set(
    values: dict[str, str],
    key: str,
    value: str | None,
    overwrite: bool,
    force: bool = False,
) -> str | None:
    """Set key=value if allowed.  Returns the value actually stored, or None.

    ``force`` bypasses the protected-secrets guard below. It exists for
    exactly one caller: Step 6 (--fetch-tokens), which already authenticated
    over the network and holds a credential it just verified works *right
    now* — that supersedes whatever stale value is sitting in .env. Without
    it, this function silently discards the freshly fetched key/token
    whenever .env already had a non-placeholder value (even an expired one),
    which defeats the whole point of --fetch-tokens: it would report success
    while leaving the broken credential in place.
    """
    if not value:
        return None
    existing = values.get(key, "")
    if key in _PROTECTED_SECRETS and not force:
        # Protected secrets are never clobbered once a REAL value already
        # exists — that's the whole point of the guard, so --overwrite / manual
        # edits can't accidentally blow away a working credential. But an
        # empty/placeholder field is fair game.
        if existing and not _is_placeholder(existing):
            return None
        values[key] = value
        return value
    if force or overwrite or not existing or _is_placeholder(existing):
        values[key] = value
        return value
    return None


def _read_password_stdin(prompt: str) -> str:
    """One password for --cpd-password-stdin: getpass on a terminal (no echo), else the
    first line of stdin. Only the trailing newline is removed - a password may end in blanks."""
    if sys.stdin.isatty():
        import getpass
        return getpass.getpass(prompt)
    return sys.stdin.readline().rstrip("\r\n")


def _relative(path: Path) -> str:
    try:
        return str(path.resolve().relative_to(ROOT))
    except ValueError:
        return str(path)


#: Keys whose value is a secret by name — masked on the terminal and in the log
#: whatever their value. `*_KEY_NAME` / `*_SECRET_NAME` (names of keys inside an
#: OpenShift secret) are not secrets and stay visible.
_SECRET_KEY_RE = re.compile(r"(_KEY|_TOKEN|_PASSWORD|_PASSWD|_SECRET|_APIKEY|FERNET_KEY)$", re.I)


def _is_secret_key(key: str) -> bool:
    return key in _PROTECTED_SECRETS or bool(_SECRET_KEY_RE.search(key))


def _display_env_value(key: str, value: str) -> str:
    """What the diff / summary may show for `key`: never a secret's value."""
    if _is_secret_key(key) and _has_real_value(value):
        return "<set>"
    return value


# ---------------------------------------------------------------------------
#  Presto / connection JSON loading
# ---------------------------------------------------------------------------

def _parse_connection_json(raw: str, label: str = "connection") -> dict[str, str] | None:
    """Parse a watsonx.data connection JSON string → flat key/value dict.

    Returns None (and logs an error) instead of raising on bad input.
    """
    try:
        payload = json.loads(raw)
    except json.JSONDecodeError as exc:
        log.error("Invalid JSON for %s: %s", label, exc)
        return None

    connection = payload.get("properties", {}).get("connection", [])
    values = {
        str(item["name"]): str(item["value"])
        for item in connection
        if item.get("name") and item.get("value") is not None
    }
    if not values:
        log.error(
            "%s JSON does not look like a watsonx.data connection export. "
            "Expected properties.connection entries with name/value pairs.",
            label,
        )
        return None
    return values


def _load_connection_json(path: Path, label: str = "connection") -> dict[str, str] | None:
    """Load a watsonx.data connection JSON file → flat key/value dict.

    Returns None (and logs an error) instead of raising on bad input.
    """
    try:
        raw = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        log.error(
            "%s JSON not found: %s\n"
            "  Export it from the watsonx.data UI → "
            "Infrastructure → Engines → ⋮ → Connection info.",
            label, path,
        )
        return None
    return _parse_connection_json(raw, label)


# Keep backward-compatible alias used internally.
_load_presto_json = _load_connection_json


def _extract_cert(ssl_value: str) -> str | None:
    """Extract PEM certificate block(s) from an ssl_certificate field.

    Returns None (and logs an error) if no PEM block is found.
    """
    certs = re.findall(
        r"-----BEGIN CERTIFICATE-----.*?-----END CERTIFICATE-----",
        ssl_value,
        flags=re.DOTALL,
    )
    if not certs:
        log.error(
            "ssl_certificate field contains no PEM block — "
            "cert file will not be written."
        )
        return None
    return "\n".join(c.strip() for c in certs) + "\n"


# ---------------------------------------------------------------------------
#  Namespace / domain derivation from cpd_host
#
#  cpd_host = cpd-cpd-instance.apps.cluster.example.com
#   → strip "cpd-" prefix  → "cpd-instance.apps.cluster.example.com"
#   → take the part before ".apps"  → "cpd-instance"
#   → app_domain = everything from "apps." onwards
# ---------------------------------------------------------------------------

def _derive_namespace_and_domain(cpd_host: str) -> tuple[str, str]:
    """Return (namespace, app_domain) from the CPD route hostname."""
    # Normalise: strip "cpd-" prefix from the short hostname segment only.
    short = cpd_host.split(".")[0]          # e.g. "cpd-cpd-instance"
    if short.startswith("cpd-"):
        short = short[len("cpd-"):]         # e.g. "cpd-instance"

    apps_idx = cpd_host.find(".apps.")
    if apps_idx == -1:
        # Unexpected format — best-effort fallback.
        log.warning("Could not locate '.apps.' in CPD host '%s'; namespace may be wrong.", cpd_host)
        return short, ""

    app_domain = cpd_host[apps_idx + 1:]    # e.g. "apps.cluster.example.com"
    return short, app_domain


# ---------------------------------------------------------------------------
#  oc helper functions (copied verbatim from upload_spark_assets.py L103-151,
#  then adapted to use module-level logger instead of print)
# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
#  Every oc call below runs on the PRIVATE kubeconfig that main() points
#  KUBECONFIG at (scripts/lib/oc_env.py) — never the machine's current context,
#  so no --context pin is needed and an OrbStack/other-site context is never read.
# ---------------------------------------------------------------------------

def _oc_secret_value(secret_name: str, key: str, namespace: str) -> str | None:
    """Read a base64-encoded value from an OpenShift secret.  Non-fatal."""
    try:
        log.debug("  Reading oc secret %s/%s key '%s' ...", namespace, secret_name, key)
        result = subprocess.run(
            [
                "oc", "--request-timeout=20s",
                "get", "secret", secret_name,
                "-n", namespace,
                "-o", f"jsonpath={{.data.{key}}}",
            ],
            capture_output=True,
            text=True,
            timeout=30,
        )
        # Secret does not exist — expected before provisioning; suppress noise.
        if result.returncode != 0:
            stderr = result.stderr.lower()
            if "not found" in stderr or "notfound" in stderr:
                log.debug("  [skip] secret %s/%s not found (pre-provisioning)", namespace, secret_name)
            else:
                log.warning("  [skip] could not read %s/%s key '%s': %s",
                            namespace, secret_name, key, result.stderr.strip())
            return None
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
        return decoded.stdout.strip() or None
    except Exception as exc:
        log.warning("  [skip] could not read %s/%s key '%s': %s", namespace, secret_name, key, exc)
        return None


def _oc_run(args: list[str], timeout: int = 20) -> str | None:
    """Run an oc command; return stdout on success, None on any failure."""
    try:
        r = subprocess.run(
            ["oc", f"--request-timeout={max(5, timeout - 5)}s", *args],
            check=True,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        return r.stdout.strip() or None
    except Exception as exc:
        log.warning("  [skip] oc %s: %s", " ".join(args), exc)
        return None


def _oc_logged_in() -> bool:
    return _oc_run(["whoami"], timeout=10) is not None


def _discover_cp_console_host() -> str | None:
    """Return the Cloud Pak console route host when it is visible via oc."""
    routes_json = _oc_run(["get", "route", "-A", "-o", "json"], timeout=30)
    if not routes_json:
        return None
    try:
        routes = json.loads(routes_json).get("items", [])
    except json.JSONDecodeError:
        return None

    for route in routes:
        metadata = route.get("metadata", {})
        spec = route.get("spec", {})
        host = spec.get("host", "")
        if metadata.get("name") == "cp-console" and host:
            return host
    for route in routes:
        host = route.get("spec", {}).get("host", "")
        if host.startswith("cp-console."):
            return host
    return None


def _discover_minio_route(namespace: str) -> str:
    """Host of the route in ``namespace`` whose service is the lakehouse MinIO, or ''."""
    out = _oc_run(["get", "route", "-n", namespace, "-o", "json"], timeout=30)
    if not out:
        return ""
    try:
        routes = json.loads(out).get("items", [])
    except json.JSONDecodeError:
        return ""
    for r in routes:
        spec = r.get("spec", {})
        if spec.get("to", {}).get("name") == "ibm-lh-lakehouse-minio-svc" and spec.get("host"):
            return spec["host"]
    return ""


def _discover_openshift_marquez_route(namespace: str) -> str:
    """Host of the `marquez-api` route in ``namespace`` (installed by docker/ocp/install-marquez-ocp.sh), or ''."""
    out = _oc_run(["get", "route", "marquez-api", "-n", namespace, "-o", "json"], timeout=20)
    if not out:
        return ""
    try:
        return json.loads(out).get("spec", {}).get("host", "") or ""
    except json.JSONDecodeError:
        return ""


def _discover_cpd_route(namespace: str = "") -> tuple[str, str] | None:
    """(host, namespace) of the CPD (zen) route — the `cpd` route — or None.

    The first-run anchor: everything else (instance, engines, auth URL) hangs off this host.
    Several CPD instances: the one in ``namespace`` (WXD_OPENSHIFT_NAMESPACE) wins, else the
    lowest namespace, with a warning.
    """
    routes_json = _oc_run(["get", "route", "-A", "-o", "json"], timeout=30)
    if not routes_json:
        return None
    try:
        routes = json.loads(routes_json).get("items", [])
    except json.JSONDecodeError:
        return None
    found = sorted(
        ((r.get("spec", {}).get("host", ""), r.get("metadata", {}).get("namespace", ""))
         for r in routes if r.get("metadata", {}).get("name") == "cpd"),
        key=lambda hn: hn[1],
    )
    found = [hn for hn in found if hn[0]]
    if not found:
        return None
    pick = next((hn for hn in found if namespace and hn[1] == namespace), found[0])
    if len(found) > 1 and pick[1] != namespace:
        log.warning("          %d CPD routes (%s) — using %s; pin one with WXD_OPENSHIFT_NAMESPACE",
                    len(found), ", ".join(n for _, n in found), pick[1])
    return pick


def _ssl_verify_for_requests(cert_path: Path | None = None, *, authenticated: bool = True) -> bool | str:
    """The `verify` argument for a requests call, with scripts/lib/tls.py semantics: the CA file
    just written, WXD_SSL_VERIFY (file), certs/watsonxdata-ca.pem, the OS store. Verification is
    off only on an explicit WXD_SSL_VERIFY=false. A call that carries a password / API key never
    silently falls to verify=False: it stops with the TLS hint instead."""
    if cert_path and cert_path.exists():
        return str(cert_path)
    v = tls.verify(label="env")
    if v is False and authenticated:
        if os.getenv("WXD_SSL_VERIFY", "").strip().lower() not in {"0", "false", "no"}:
            raise SystemExit(
                "  [env] no trusted CA for the CPD routes (no certs/watsonxdata-ca.pem, no OS store): "
                "refusing to send a password / API key unverified. Run `bin/demo setup` once the "
                "routes answer (it writes certs/watsonxdata-ca.pem), pip install truststore, or set "
                "WXD_SSL_VERIFY=false in .env to opt out explicitly.")
    return v


def _cpd_bearer_from_existing_credentials(
    auth_url: str,
    username: str,
    api_key: str | None,
    password: str | None,
    verify: bool | str,
) -> str | None:
    """Return a CPD bearer token from existing non-destructive credentials."""
    try:
        import requests as _req
        from requests.packages.urllib3.exceptions import InsecureRequestWarning as _IW
        _req.packages.urllib3.disable_warnings(_IW)
    except ImportError:
        return None

    candidates: list[tuple[str, dict[str, str]]] = []
    if _has_real_value(api_key):
        candidates.append(("api key", {"username": username, "api_key": api_key or ""}))
    if _has_real_value(password):
        candidates.append(("password", {"username": username, "password": password or ""}))

    for label, payload in candidates:
        try:
            response = _req.post(auth_url, json=payload, verify=verify, timeout=20)
            if response.status_code == 200 and response.json().get("token"):
                log.info("          CPD identity probe authenticated with existing %s.", label)
                return response.json()["token"]
        except Exception as exc:
            log.debug("          CPD identity probe could not use %s: %s", label, exc)
    return None


def _cpd_external_identity_summary(
    cpd_host: str,
    auth_url: str,
    username: str,
    cert_path: Path,
    bearer_token: str | None = None,
    api_key: str | None = None,
    password: str | None = None,
) -> tuple[bool | None, str]:
    """Detect whether CPD has a federated IdP configured.

    Returns (external_identity_configured, summary).  None means the probe
    could not determine the auth mode and callers should keep legacy behavior.
    """
    if not cpd_host or not auth_url:
        return None, "CPD host/auth URL not set"

    try:
        import requests as _req
        from requests.packages.urllib3.exceptions import InsecureRequestWarning as _IW
        _req.packages.urllib3.disable_warnings(_IW)
    except ImportError:
        return None, "requests is not installed"

    verify = _ssl_verify_for_requests(cert_path)
    token = bearer_token if _has_real_value(bearer_token) else None
    if not token:
        token = _cpd_bearer_from_existing_credentials(
            auth_url, username, api_key, password, verify
        )
    if not token:
        return None, "no bearer token or existing API key/password available for identity-provider probe"

    hosts = [cpd_host]
    cp_console_host = _discover_cp_console_host()
    if cp_console_host and cp_console_host not in hosts:
        hosts.append(cp_console_host)

    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    unknown: list[str] = []
    saw_empty_ldap = False

    for host in hosts:
        ldap_url = f"https://{host}/idmgmt/identity/api/v1/directory/ldap/list"
        try:
            response = _req.get(ldap_url, headers=headers, verify=verify, timeout=20)
            if response.status_code == 200:
                payload = response.json()
                if isinstance(payload, list) and payload:
                    names = [
                        str(item.get("LDAP_ID") or item.get("LDAP_REALM") or item.get("id"))
                        for item in payload
                        if isinstance(item, dict)
                    ]
                    return True, "LDAP: " + ", ".join(n for n in names if n)
                if isinstance(payload, list):
                    saw_empty_ldap = True
            elif response.status_code not in {401, 403, 404}:
                unknown.append(f"{host} LDAP probe HTTP {response.status_code}")
        except Exception as exc:
            unknown.append(f"{host} LDAP probe failed: {exc}")

        for path in (
            "/idmgmt/identity/api/v3/identityproviders",
            "/idmgmt/identity/api/v3/idps",
        ):
            try:
                response = _req.get(
                    f"https://{host}{path}",
                    headers=headers,
                    verify=verify,
                    timeout=20,
                )
                if response.status_code != 200:
                    continue
                payload = response.json()
                providers = payload.get("items") if isinstance(payload, dict) else payload
                if not isinstance(providers, list):
                    continue
                external = []
                for item in providers:
                    if not isinstance(item, dict):
                        continue
                    text = json.dumps(item, sort_keys=True).lower()
                    if any(kind in text for kind in ("ldap", "oidc", "saml", "openid")):
                        external.append(
                            str(item.get("name") or item.get("id") or item.get("displayName") or "provider")
                        )
                if external:
                    return True, "federated IdP: " + ", ".join(external)
            except Exception as exc:
                unknown.append(f"{host} IdP v3 probe failed: {exc}")

    if saw_empty_ldap:
        return False, "no LDAP/OIDC/SAML providers returned by identity API"
    if unknown:
        return None, "; ".join(unknown[:2])
    return None, "identity-provider endpoints were not available or not authorized"


def _private_kubeconfig(values: dict[str, str], login: bool) -> tuple[bool, str]:
    """Point oc (this process and its children) at .state/kubeconfig — never ~/.kube/config.

    ``values`` is the .env being prepared (inline comments already stripped by _read_env); its
    login keys are exported so scripts/lib/oc_env.py and the builder subprocess use exactly this
    file (--env-file), not a value the shell sourced earlier. With ``login`` the .env credentials
    log in when the private kubeconfig is not logged in already (OAuth token over verified TLS,
    no password in argv — see oc_env). Without it the existing private kubeconfig is used as it
    is, and a missing one leaves oc "not logged in". Returns (fatal, reason): fatal only when
    credentials were there and the login itself failed.
    """
    for key in ("WXD_OPENSHIFT_API", "WXD_OC_USER", "WXD_OC_PASSWORD", "WXD_OC_TOKEN", "WXD_OPENSHIFT_CA"):
        if values.get(key):
            os.environ[key] = values[key]
    if not login:
        kc = Path(oc_env.use_existing())
        log.info("  [oc] --no-oc-login: %s", f"using {_relative(kc)} as it is" if kc == oc_env.KUBECONFIG
                 else "no .state/kubeconfig yet — oc stays logged out (never ~/.kube/config)")
        return False, ""
    have_creds = bool(values.get("WXD_OPENSHIFT_API")) and (
        bool(values.get("WXD_OC_TOKEN")) or _has_real_value(values.get("WXD_OC_PASSWORD")))
    why = oc_env.use()
    if not why:
        log.info("  [oc] logged in with the .env credentials (private %s)", _relative(oc_env.KUBECONFIG))
        return False, ""
    return have_creds and why != "oc is not installed", why


def _discover_openshift_api() -> str | None:
    return _oc_run(["whoami", "--show-server"])


def _live_drift_check(presto: dict, namespace: str, apply: bool = False) -> bool:
    """Compare the connection JSON with the live cluster. Never fails.

    After a cluster/instance rebuild an old export still parses fine but points
    at a Presto engine and instance ID that no longer exist, which surfaces much
    later as a confusing 503/401 in dbt.  The cluster is the source of truth:
    with ``apply`` (no --overwrite required) the live values replace the stale ones in
    ``presto`` (in place); otherwise we warn, wait 5 s and print the exact fix.
    Returns True when drift was found.
    """
    # The connection JSONs are rebuilt from the API by scripts/setup/build_presto_json.py
    # (source of truth). This oc probe guesses the engine from a route-name pattern, and
    # engine names change, so it only WARNS now and never rewrites values.
    apply = False
    live: dict[str, str] = {}
    try:
        r = subprocess.run(
            ["oc", "--request-timeout=20s", "get", "route", "-n", namespace, "-o",
             "jsonpath={range .items[*]}{.spec.host}{\"\\n\"}{end}"],
            capture_output=True, text=True, timeout=30,
        )
        hosts = [h for h in r.stdout.split() if "-presto-svc" in h]
        json_host = presto.get("engine_host", "")
        if hosts and json_host and json_host not in hosts:
            live["engine_host"] = hosts[0]
            m = re.search(r"-(presto[\w-]*?)-presto-svc", hosts[0])
            if m:
                live["engine_id"] = m.group(1)
        w = subprocess.run(["oc", "--request-timeout=20s", "get", "wxd", "-n", namespace, "-o", "yaml"],
                           capture_output=True, text=True, timeout=30)
        m = re.search(r'lhServiceInstanceId:\s*"?(\d+)"?', w.stdout)
        json_id = presto.get("instance_id", "")
        if m and json_id and m.group(1) != json_id:
            live["instance_id"] = m.group(1)
    except (subprocess.TimeoutExpired, OSError):
        return False
    if not live:
        log.info("          Connection JSON matches the live cluster.")
        return False
    log.warning("")
    log.warning("  ⚠  watsonx_data/instance_details.json IS STALE (cluster or Presto engine was re-provisioned):")
    for k, v in live.items():
        log.warning("       - %-12s JSON: %-45s live cluster: %s", k, presto.get(k, "?"), v)
    if apply:
        presto.update(live)
        log.warning("     Using the LIVE cluster values above instead of the stale JSON (cluster = source of truth).")
        log.warning("     (Re-export the JSON later to silence this: UI → Infrastructure → Engines → Presto → ⋮ → Connection info.)")
        return True
    log.warning("     FIX (pick one):")
    log.warning("       a) bin/demo setup     ← uses the live cluster values, no re-export needed")
    log.warning("       b) re-export the JSON from the watsonx.data UI into watsonx_data/instance_details.json")
    log.warning("     Continuing in 5 s -- without the fix dbt fails later with 503/401.")
    time.sleep(5)
    return True


# ---------------------------------------------------------------------------
#  Network reachability helpers (non-fatal checks, purely informational)
# ---------------------------------------------------------------------------

def _tcp_ok(host: str, port: int, timeout: float = 3.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _in_hosts_file(host: str) -> bool:
    hosts = (
        Path("/etc/hosts") if sys.platform != "win32"
        else Path(r"C:\Windows\System32\drivers\etc\hosts")
    )
    try:
        text = hosts.read_text(encoding="utf-8", errors="replace")
        return any(
            host in line and not line.strip().startswith("#")
            for line in text.splitlines()
        )
    except OSError:
        return False


def _manta_installed(cpd_host: str) -> bool:
    """Return True when IBM Manta Data Lineage is reachable on this CPD host.

    The swagger docs URL for the gov_lineage scanner-service is always HTTP 200
    when the service is installed, regardless of authentication.  It is the same
    URL that ``dbt_env.sh`` probes at runtime before emitting events.

    Verifies against the CA bundle / OS store (scripts/lib/tls.py); only this credential-free probe
    retries unverified after a certificate failure (CPD ships a self-signed ingress cert).
    """
    probe_url = (
        f"https://{cpd_host}"
        "/gov_lineage/v2/scanner-service/api/docs/static/index.html"
    )
    # Public, unauthenticated swagger page: no secret travels, so an unverified fallback is fine,
    # but a verified probe is tried first whenever a CA / OS store exists.
    verify = _ssl_verify_for_requests(authenticated=False)
    try:
        import requests as _req
        from requests.packages.urllib3.exceptions import InsecureRequestWarning as _IW
        _req.packages.urllib3.disable_warnings(_IW)
        try:
            resp = _req.get(probe_url, verify=verify, timeout=8, allow_redirects=True)
        except _req.exceptions.SSLError:
            if verify is False:
                raise
            # CA not (yet) matching: retry once unverified - this URL carries no credentials
            resp = _req.get(probe_url, verify=False, timeout=8, allow_redirects=True)
        return resp.status_code == 200
    except Exception:
        return False


def _reachability_check(cpd_host: str, engine_host: str) -> None:
    log.info("Reachability checks (non-fatal):")
    for host in [cpd_host, engine_host]:
        in_hosts = _in_hosts_file(host)
        reachable = _tcp_ok(host, 443)
        status = "OK" if reachable else ("in hosts" if in_hosts else "not in /etc/hosts")
        icon = "✓" if reachable else "✗"
        log.info("  %s  %s:443  [%s]", icon, host, status)


# ---------------------------------------------------------------------------
#  Dry-run diff printer
# ---------------------------------------------------------------------------

def _print_diff(
    current: dict[str, str],
    proposed: dict[str, str],
) -> None:
    """Show what --dry-run would have written, key by key.

    Values are truncated because several of them are certificates and tokens
    hundreds of characters long; the point of the table is which keys change,
    not to be a diffable record of their contents.
    """
    all_keys = list(dict.fromkeys(list(current) + list(proposed)))
    changed = [k for k in all_keys if proposed.get(k) != current.get(k)]
    if not changed:
        progress.detail(SRC, "nothing to change — .env is already up to date", "OK")
        return

    col = max(len(k) for k in changed) + 2
    progress.detail(SRC, f"{'Key':<{col}}  {'Current':^40}  {'→':^3}  {'Proposed'}")
    progress.detail(SRC, "-" * (col + 90))
    for key in changed:
        old = _display_env_value(key, current.get(key, "<missing>"))
        new = _display_env_value(key, proposed.get(key, "<removed>"))
        # Truncate long values for readability
        old_disp = (old[:38] + "…") if len(old) > 40 else old
        new_disp = (new[:48] + "…") if len(new) > 50 else new
        progress.detail(SRC, f"{key:<{col}}  {old_disp:^40}  →    {new_disp}")


# ---------------------------------------------------------------------------
#  Results table printer
# ---------------------------------------------------------------------------

def _print_summary(
    written: dict[str, str],
    skipped: list[str],
    missing_secrets: list[str],
) -> None:
    """Close the run with what changed, what was kept, and what is still missing.

    The missing-secret list is the part that matters: those three values cannot
    be discovered, and without them the next step fails with an authentication
    error that says nothing about .env. Each one is printed with the exact
    command or UI path that produces it.
    """
    if written:
        col = max(len(k) for k in written) + 2
        progress.detail(SRC, "values written to .env:", "OK")
        progress.detail(SRC, f"   {'Key':<{col}}  Value")
        progress.detail(SRC, "   " + "-" * (col + 60))
        for key, value in written.items():
            value = _display_env_value(key, value)
            display = (value[:58] + "…") if len(value) > 60 else value
            progress.detail(SRC, f"   {key:<{col}}  {display}")

    if skipped:
        progress.detail(SRC, f"kept existing values ({len(skipped)} keys already "
                             f"set — use --overwrite to replace)", "SKIP")
        for key in skipped:
            progress.detail(SRC, f"   {key}")

    if missing_secrets:
        progress.detail(SRC, "secret(s) not yet set — add manually to .env:", "WARN")
        for key in missing_secrets:
            if key == "WXD_API_KEY":
                progress.detail(SRC, f"   {key}  ← generate in Software Hub UI: "
                                     f"Profile → API key")
            elif key == "WXD_SPARK_BEARER_TOKEN":
                progress.detail(SRC, f"   {key}  ← run:  "
                                     f"python scripts/setup/get_token.py --export")
            else:
                progress.detail(SRC, f"   {key}")


# ---------------------------------------------------------------------------
#  Token bootstrap helper (--fetch-tokens)
# ---------------------------------------------------------------------------

_SECRET_FIELD = re.compile(r'("[^"]*(?:api_?key|token|password|secret)[^"]*"\s*:\s*")[^"]*(")', re.I)


def _redact(text: str) -> str:
    """A response body fit for the log: the values of key/token/password/secret fields masked.
    The terminal copy of stderr is never filtered, so this is the only line of defence."""
    return _SECRET_FIELD.sub(r"\1***\2", text or "")


def _fields(r) -> str:
    """What a 200 answer carried — field NAMES only, never values (a minted key is in there)."""
    try:
        body = r.json()
    except ValueError:
        return "non-JSON body"
    if isinstance(body, list):
        body = body[0] if body and isinstance(body[0], dict) else {}
    return "fields=" + ",".join(sorted(body)) if isinstance(body, dict) else type(body).__name__

def _cpd_fetch_tokens(
    cpd_host: str,
    auth_url: str,
    username: str,
    password: str,
    cert_path: Path,
    dry_run: bool,
    existing_api_key: str | None = None,
    rotate_api_key: bool = False,
) -> tuple[str | None, str | None]:
    """Reuse a working API key, or obtain one → get a fresh bearer token.

    An API key is durable: created once, it stays valid until something
    deliberately rotates it. A bearer token expires. So the default path is
    to KEEP ``existing_api_key`` when it still authenticates, and only mint a
    key when there is none or it no longer works.

    Pass ``rotate_api_key=True`` to force a new key. That INVALIDATES the old
    one, and anything still holding it (Metabase, OpenMetadata, a colleague's
    checkout, a running MCP server) starts failing 401 — which is why it is
    opt-in rather than the default.

    Returns (api_key, bearer_token).  The caller mirrors both values into
    ``proposed`` and writes them via ``_write_env`` in a single pass.
    """
    if dry_run:
        log.info("  [fetch-tokens] dry-run — skipping HTTP calls, no tokens will be fetched.")
        return None, None

    try:
        import requests
        from requests.packages.urllib3.exceptions import InsecureRequestWarning
        requests.packages.urllib3.disable_warnings(InsecureRequestWarning)
    except ImportError:
        log.error(
            "[fetch-tokens] Missing dependency 'requests'. "
            "Run: pip install requests"
        )
        return None, None

    # Resolve SSL verify (tls.py semantics; never silently unverified: these calls carry secrets).
    verify = _ssl_verify_for_requests(cert_path)

    # ── Step 0: an existing API key that still works is kept, not replaced ──
    existing_api_key = (existing_api_key or "").strip()
    if existing_api_key and not rotate_api_key:
        log.info("  [fetch-tokens] WXD_API_KEY already set — validating before doing anything ...")
        try:
            probe = requests.post(
                auth_url,
                json={"username": username, "api_key": existing_api_key},
                verify=verify,
                timeout=30,
            )
            if probe.status_code == 200 and probe.json().get("token"):
                log.info(
                    "  [fetch-tokens] Existing API key authenticates — KEEPING it. "
                    "Only the bearer token is refreshed. "
                    "(Use --rotate-api-key to mint a new key instead.)"
                )
                return existing_api_key, probe.json()["token"]
            log.warning(
                "  [fetch-tokens] Existing WXD_API_KEY no longer authenticates (%s) — "
                "obtaining a replacement.", probe.status_code,
            )
        except Exception as exc:
            log.warning(
                "  [fetch-tokens] Could not validate the existing WXD_API_KEY (%s) — "
                "obtaining a replacement.", exc,
            )
    elif existing_api_key and rotate_api_key:
        log.warning(
            "  [fetch-tokens] --rotate-api-key: the current WXD_API_KEY will be "
            "REPLACED and immediately stops working everywhere it is still stored."
        )

    # ── Step A: password → bearer token ─────────────────────────────────────
    log.info("  [fetch-tokens] POST %s (password auth) ...", auth_url)
    resp = requests.post(
        auth_url,
        json={"username": username, "password": password},
        verify=verify,
        timeout=30,
    )
    if resp.status_code != 200:
        log.error(
            "[fetch-tokens] Password login failed (%s): %s\n"
            "  Check WXD_CPD_USERNAME and WXD_CPD_PASSWORD in .env.",
            resp.status_code, _redact(resp.text[:300]),
        )
        return None, None
    token = resp.json().get("token")
    if not token:
        log.error(
            "[fetch-tokens] CPD returned no token in response body. "
            "Response: %s", _redact(resp.text[:300]),
        )
        return None, None
    log.info("  [fetch-tokens] Password auth OK — bearer token obtained.")

    # ── Step B: obtain / rotate API key ─────────────────────────────────────
    # CPD versions differ on which endpoint exposes / creates the API key.
    # We try candidates in priority order and stop at the first success.
    #
    #  1. GET  /usermgmt/v1/user/apikey              → CPD 5.x dedicated key endpoint
    #                                                    (mints + invalidates — see below)
    #  2. POST /usermgmt/v1/user/apikey/generate     → CPD 5.x generate (no existing key)
    #  3. GET  /usermgmt/v1/user/<username>          → body may include ApiKey (all versions)
    #  4. POST /usermgmt/v1/user/apikey/regenerate   → CPD 4.5–4.7 (classic)
    #  5. POST /usermgmt/v1/apikey                   → some CPD 4.x variants
    #  6. POST /usermgmt/v1/user/apikey              → CPD 4.8+
    #
    # If all candidates fail we fall back to the password-derived bearer token,
    # which works for authenticated calls but cannot be used as a long-lived API key.
    #
    # Reaching this point always costs the caller their current API key, so it
    # is only reached when there is no key to lose (none set, or the one set no
    # longer authenticates) or when --rotate-api-key asked for it explicitly.
    api_key: str | None = None
    # CPD 5.3.0 spec: GET /usermgmt/v1/user/apiKey requires "ZenApiKey <bearer_token>"
    # (not "Bearer") — ZenApiKey here means: prefix the password-derived JWT with "ZenApiKey ".
    # All other endpoints also accept either ZenApiKey or Bearer per the spec.
    headers_zen  = {"Authorization": f"ZenApiKey {token}"}
    headers_auth = {"Authorization": f"Bearer {token}"}

    # Candidate 1 (CPD 5.3.0 official): GET /usermgmt/v1/user/apiKey
    # Path is case-sensitive on CPD — must be apiKey (capital K), not apikey.
    # Auth: ZenApiKey <bearer_token>  (per IBM docs curl sample)
    #
    # WARNING — verified on CPD 5.3 on 4 September 2026: despite being a GET,
    # this endpoint is NOT a read. It MINTS a new key and INVALIDATES the
    # previous one; the key it returns is never the key you already had.
    # There is no read-only "show me my current API key" endpoint on this
    # release, which is precisely why Step 0 above returns before reaching any
    # of these candidates whenever the existing key still authenticates.
    # Everything below this line is destructive to the current API key.
    log.info("  [fetch-tokens] GET /usermgmt/v1/user/apiKey (CPD 5.3.0 official) ...")
    apikey_url = f"https://{cpd_host}/usermgmt/v1/user/apiKey"
    try:
        r = requests.get(apikey_url, headers=headers_zen, verify=verify, timeout=20)
        if r.status_code == 200:
            log.info("  [fetch-tokens] GET user/apiKey (ZenApiKey) → %s  %s", r.status_code, _fields(r))
            body = r.json()
            if isinstance(body, list):
                body = body[0] if body else {}
            api_key = body.get("apiKey") or body.get("api_key") or body.get("ApiKey")
            if api_key:
                log.info("  [fetch-tokens] API key obtained via GET /usermgmt/v1/user/apiKey.")
        else:
            log.debug(
                "  [fetch-tokens] GET user/apiKey (ZenApiKey) → %s (will try Bearer fallback)",
                r.status_code,
            )
    except Exception as exc:
        log.debug("  [fetch-tokens] GET user/apiKey (ZenApiKey) error: %s", exc)

    # Candidate 1b: same URL with Bearer auth (openresty on some CPD installs rejects ZenApiKey)
    if not api_key:
        try:
            r = requests.get(apikey_url, headers=headers_auth, verify=verify, timeout=20)
            if r.status_code == 200:
                body = r.json()
                if isinstance(body, list):
                    body = body[0] if body else {}
                api_key = body.get("apiKey") or body.get("api_key") or body.get("ApiKey")
                if api_key:
                    log.info("  [fetch-tokens] API key obtained.")
            else:
                log.debug(
                    "  [fetch-tokens] GET user/apiKey (Bearer) → %s  body=%s",
                    r.status_code, _redact(r.text[:300]),
                )
        except Exception as exc:
            log.info("  [fetch-tokens] GET user/apiKey Bearer error: %s", exc)

    # Candidate 2 (legacy / non-standard): POST /usermgmt/v1/user/apikey/generate
    # Not present in CPD 5.3.0 spec but was seen on some installs — kept as fallback.
    if not api_key:
        log.info("  [fetch-tokens] POST /usermgmt/v1/user/apikey/generate (legacy fallback) ...")
        try:
            r = requests.post(
                f"https://{cpd_host}/usermgmt/v1/user/apikey/generate",
                headers=headers_zen,
                verify=verify,
                timeout=20,
            )
            log.info(
                "  [fetch-tokens] POST user/apikey/generate → %s  %s", r.status_code,
                _fields(r) if r.status_code == 200 else "body=" + _redact(r.text[:300]),
            )
            if r.status_code == 200:
                body = r.json()
                api_key = body.get("apiKey") or body.get("api_key") or body.get("token")
                if api_key:
                    log.info("  [fetch-tokens] API key obtained via POST user/apikey/generate.")
        except Exception as exc:
            log.info("  [fetch-tokens] POST user/apikey/generate error: %s", exc)

    # Candidate 3: GET user profile — body may include ApiKey field.
    # The field NAMES are logged so the right one is visible even when no key is
    # found (CPD versions differ); never the values (key, PII).
    if not api_key:
        log.info("  [fetch-tokens] GET user profile to check for embedded API key ...")
        user_url = f"https://{cpd_host}/usermgmt/v1/user/{username}"
        try:
            r = requests.get(user_url, headers=headers_zen, verify=verify, timeout=20)
            log.info(
                "  [fetch-tokens] user profile GET → %s  %s", r.status_code,
                _fields(r) if r.status_code == 200 else "body=" + _redact(r.text[:300]),
            )
            if r.status_code == 200:
                body = r.json()
                # CPD 5.x wraps the user object in a list; unwrap if needed.
                if isinstance(body, list):
                    body = body[0] if body else {}
                # Field names differ across CPD versions.
                # Note: body["permissions"] is a list of strings on CPD 5.x —
                # guard against calling .get() on a list.
                perms = body.get("permissions")
                api_key = (
                    body.get("ApiKey")
                    or body.get("api_key")
                    or body.get("apiKey")
                    or (perms.get("api_key") if isinstance(perms, dict) else None)
                )
                if api_key:
                    log.info("  [fetch-tokens] Existing API key found in user profile.")
        except Exception as exc:
            log.info("  [fetch-tokens] User profile GET error: %s", exc)

    # Candidates 4–9: additional POST endpoints (CPD 5.x v2 and zen-data, then CPD 4.x legacy)
    # Tuples: (url, label, json_body_or_None)
    if not api_key:
        post_candidates = [
            # CPD 5.x v2 path
            (f"https://{cpd_host}/usermgmt/v2/user/apikey",             "v2/user/apikey",               None),
            # zen-data variants (CPD 5.x) — require a JSON body with the key name
            (f"https://{cpd_host}/zen-data/v3/users/apikey",            "zen-data/v3/users/apikey",     {"api_key_name": "default"}),
            (f"https://{cpd_host}/zen-data/v1/users/apikey",            "zen-data/v1/users/apikey",     {"api_key_name": "default"}),
            # CPD 4.x legacy (no body needed)
            (f"https://{cpd_host}/usermgmt/v1/apikey",                  "v1/apikey",                    None),
            (f"https://{cpd_host}/usermgmt/v1/user/apikey",             "user/apikey",                  None),
        ]
        # /apikey/regenerate INVALIDATES the current key rather than returning
        # it. Reaching it by fallback would silently break every other holder
        # of that key, so it is only in the list when rotation was asked for.
        if rotate_api_key:
            post_candidates.insert(
                3,
                (f"https://{cpd_host}/usermgmt/v1/user/apikey/regenerate", "regenerate", None),
            )
        for url, label, req_body in post_candidates:
            log.info("  [fetch-tokens] POST %s (%s) ...", url, label)
            try:
                r = requests.post(
                    url,
                    headers=headers_zen,
                    json=req_body,   # None → no body; dict → application/json body
                    verify=verify,
                    timeout=20,
                )
                log.info(
                    "  [fetch-tokens] %s → %s  %s", label, r.status_code,
                    _fields(r) if r.status_code == 200 else "body=" + _redact(r.text[:300]),
                )
                if r.status_code == 200:
                    body = r.json()
                    api_key = (
                        body.get("apiKey")
                        or body.get("api_key")
                        or body.get("ApiKey")
                        or body.get("token")  # some variants return "token"
                    )
                    if api_key:
                        log.info("  [fetch-tokens] API key obtained via %s.", label)
                        break
                    # 200 but no key field — already logged above, try next
            except Exception as exc:
                log.info("  [fetch-tokens] %s error: %s", label, exc)

    if not api_key:
        log.warning(
            "  [fetch-tokens] Could not obtain API key from any CPD endpoint "
            "(tried GET user/apikey, POST user/apikey/generate, user profile GET, "
            "POST v2/user/apikey, POST zen-data/v3/users/apikey, POST zen-data/v1/users/apikey, "
            "and 3 legacy POST variants). "
            "WXD_API_KEY will NOT be updated — current value in .env is kept. "
            "To set manually: CPD UI → Profile → API key, then paste into .env as WXD_API_KEY."
        )

    # ── Step C: get fresh bearer using the new key (or fall back to existing) ─
    bearer_token: str | None = None
    if api_key:
        log.info("  [fetch-tokens] Exchanging new API key for bearer token ...")
        resp3 = requests.post(
            auth_url,
            json={"username": username, "api_key": api_key},
            verify=verify,
            timeout=30,
        )
        if resp3.status_code == 200:
            bearer_token = resp3.json().get("token")
            log.info("  [fetch-tokens] Bearer token obtained from new API key.")
        else:
            log.warning(
                "  [fetch-tokens] API-key bearer exchange failed (%s) — "
                "using password-derived token as fallback.",
                resp3.status_code,
            )
            bearer_token = token
    else:
        bearer_token = token  # use the password-derived token as fallback

    # ── Step D: return values to caller ─────────────────────────────────────
    # The caller (main) mirrors these into `proposed` and then writes the whole
    # .env in one pass via _write_env().  We do NOT write here directly to avoid
    # a double-write race where _write_env() would later overwrite our _set_key().
    return api_key, bearer_token


# ---------------------------------------------------------------------------
#  Interactive bootstrap wizard (runs when .env is empty or missing)
# ---------------------------------------------------------------------------

def _say(text: str = "") -> None:
    """One line of the interactive wizard, on stderr like everything else.

    The wizard is a dialogue rather than progress reporting, so it keeps its own
    box-drawn layout instead of the step vocabulary — but it shares the stream,
    so a redirected or tee'd run reads in the order it actually happened.
    """
    print(text, file=sys.stderr)


def _read_multiline_json(prompt: str) -> str | None:
    """Read a multiline JSON paste from stdin.

    The user pastes JSON (possibly multi-line) and signals end-of-input with
    either a blank line after the closing brace/bracket, or Ctrl-D / Ctrl-Z.
    Returns the raw string, or None if the user pressed Enter on the very first
    line (meaning they want to skip this optional step).
    """
    _say(prompt)
    lines: list[str] = []
    try:
        while True:
            line = input()
            # Empty line after we already have content ending with } or ] → done.
            if not line.strip() and lines:
                combined = "\n".join(lines).strip()
                if combined.endswith(("}","]")):
                    return combined if combined else None
                # Otherwise keep reading (the user might be pasting something
                # that has blank lines in the middle, unlikely but safe).
                lines.append(line)
                continue
            # Very first line is blank → user is skipping.
            if not line.strip() and not lines:
                return None
            lines.append(line)
    except EOFError:
        # Ctrl-D / Ctrl-Z
        combined = "\n".join(lines).strip()
        return combined if combined else None


def _bootstrap_wizard(env_path: Path) -> None:
    """Ask the user for the bare-minimum values when .env is empty/missing.

    5-question flow:
      Q1  OpenShift API URL      (WXD_OPENSHIFT_API)
      Q2  OpenShift username     (WXD_OC_USER, default: kubeadmin)
      Q3  kubeadmin password     (WXD_OC_PASSWORD — never auto-discoverable)
      Q4  Presto connection JSON (optional paste — saved to
                                  watsonx_data/instance_details.json;
                                  Enter = build it from the cluster)
      Q5  Spark connection JSON  (optional paste — saved to
                                  watsonx_data/spark_details.json)

    After writing, the caller re-runs with --oc-login so all remaining values
    are auto-derived.
    """
    import getpass as _gp

    BOX  = "─" * 64
    TICK = "✓"
    _say(f"\n┌{BOX}┐")
    _say(f"│  🚀  watsonx.data .env bootstrap wizard                       │")
    _say(f"│                                                                │")
    _say(f"│  Answer 5 questions — the rest will be auto-filled.           │")
    _say(f"│  JSON values are saved so you never have to paste them again. │")
    _say(f"└{BOX}┘\n")

    # ── Q1  OpenShift API URL ─────────────────────────────────────────────
    _say("── Q1 / 5 ─────────────────────────────────────────────────────────")
    _say("  OpenShift API URL")
    _say("  (shown in: oc whoami --show-server, or OCP console → ? → About)")
    _say("  Example:  https://api.cluster.example.com:6443")
    oc_api = input("  OpenShift API URL: ").strip()
    while not oc_api.startswith("https://"):
        _say("  ✗  Must start with https://  — try again.")
        oc_api = input("  OpenShift API URL: ").strip()

    # ── Q2  OpenShift username ────────────────────────────────────────────
    _say()
    _say("── Q2 / 5 ─────────────────────────────────────────────────────────")
    _say("  OpenShift username  (press Enter for default: kubeadmin)")
    oc_user = input("  OpenShift username [kubeadmin]: ").strip() or "kubeadmin"

    # ── Q3  kubeadmin password ────────────────────────────────────────────
    _say()
    _say("── Q3 / 5 ─────────────────────────────────────────────────────────")
    _say("  kubeadmin password")
    _say("  (NOT auto-discoverable — bcrypt-hashed in OCP secret kube-system/kubeadmin)")
    oc_pass = _gp.getpass("  Password: ").strip()
    while not oc_pass:
        _say("  ✗  Password cannot be empty.")
        oc_pass = _gp.getpass("  Password: ").strip()

    # ── Q4  Presto connection JSON ────────────────────────────────────────
    _say()
    _say("── Q4 / 5 ─────────────────────────────────────────────────────────")
    _say("  Presto connection JSON  (optional — Enter: setup builds it from the cluster")
    _say("  after the oc login; paste only when this machine has no oc)")
    _say("  How to export:  watsonx.data UI → Infrastructure → Engines")
    _say("                  → Presto engine → ⋮ → Connection info → Copy JSON")
    _say(f"  Paste JSON below (end with a blank line), or press Enter to skip")
    _say(f"  (file path: {_relative(DEFAULT_PRESTO_JSON)})")
    _say()
    presto_raw: str | None = None
    if DEFAULT_PRESTO_JSON.exists():
        _say(f"  {TICK}  Found existing file — press Enter to keep it, or paste to replace.")
    while True:
        raw = _read_multiline_json("  → Paste Presto JSON (or Enter to skip):")
        if raw is None:
            if DEFAULT_PRESTO_JSON.exists():
                _say(f"  {TICK}  Keeping existing {_relative(DEFAULT_PRESTO_JSON)}")
                presto_raw = DEFAULT_PRESTO_JSON.read_text(encoding="utf-8")
            else:
                _say("  ℹ  No paste — the JSON will be built from the cluster after the oc login.")
        else:
            # Validate the paste before saving.
            result = _parse_connection_json(raw, "Presto")
            if result is None:
                _say("  ✗  JSON is not valid — see error above.  Try again.")
                continue
            presto_raw = raw
            _say(f"  {TICK}  JSON looks valid.")
        # Save to the default file path.
        if presto_raw and raw is not None:
            DEFAULT_PRESTO_JSON.parent.mkdir(parents=True, exist_ok=True)
            DEFAULT_PRESTO_JSON.write_text(presto_raw, encoding="utf-8")
            _say(f"  {TICK}  Saved to {_relative(DEFAULT_PRESTO_JSON)}")
        break

    # ── Q5  Spark connection JSON (optional) ─────────────────────────────
    _say()
    _say("── Q5 / 5 ─────────────────────────────────────────────────────────")
    _say("  Spark connection JSON  (optional — press Enter to skip)")
    _say("  How to export:  watsonx.data UI → Infrastructure → Engines")
    _say("                  → Spark engine → ⋮ → Connection info → Copy JSON")
    _say(f"  (file path: {_relative(DEFAULT_SPARK_JSON)})")
    _say()
    if DEFAULT_SPARK_JSON.exists():
        _say(f"  {TICK}  Found existing file — press Enter to keep it, or paste to replace.")
    while True:
        raw = _read_multiline_json("  → Paste Spark JSON (or Enter to skip):")
        if raw is None:
            if DEFAULT_SPARK_JSON.exists():
                _say(f"  {TICK}  Keeping existing {_relative(DEFAULT_SPARK_JSON)}")
            else:
                _say("  ℹ  No paste — spark_details.json is built from the cluster with the Presto one.")
            break
        result = _parse_connection_json(raw, "Spark")
        if result is None:
            _say("  ✗  JSON is not valid — see error above.  Try again, or press Enter to skip.")
            continue
        DEFAULT_SPARK_JSON.parent.mkdir(parents=True, exist_ok=True)
        DEFAULT_SPARK_JSON.write_text(raw, encoding="utf-8")
        _say(f"  {TICK}  Saved to {_relative(DEFAULT_SPARK_JSON)}")
        break

    # ── Write minimal .env (0600: it holds the kubeadmin password) ────────
    _atomic_write_text(
        env_path,
        "# Auto-generated by prepare_watsonx_env.py bootstrap wizard.\n"
        "# Run:  python3 scripts/setup/prepare_env.py --oc-login --fetch-tokens\n"
        "#       to fill in all remaining values.\n\n"
        f"WXD_OPENSHIFT_API={_env_line_value(oc_api)}\n"
        f"WXD_OC_USER={_env_line_value(oc_user)}\n"
        f"WXD_OC_PASSWORD={_env_line_value(oc_pass)}\n"
        "\n"
        "# CPD admin username — defaults to cpadmin if not set.\n"
        "# Only change this if your CPD instance uses a different admin account.\n"
        "# WXD_CPD_USERNAME=cpadmin\n",
    )
    _say(f"\n  {TICK}  Wrote {_relative(env_path)}  (3 values — all others will be auto-filled)")
    _say()
    _say("  ℹ  CPD admin username defaults to  cpadmin.")
    _say("     If your instance uses a different admin account, set  WXD_CPD_USERNAME=<name>")
    _say("     in .env before running the next step.")
    _say()
    _say("  Next step: re-run with  --oc-login  to log in and discover everything:\n")
    _say(f"      python3 scripts/setup/prepare_env.py --oc-login --fetch-tokens\n")


def _run_builder(extra_env: dict[str, str]) -> bool:
    """Run build_presto_json.py --all; True when both connection JSONs were built.

    Never raises: a sync problem (slow or restarting CPD, a silent route) must not stop the
    setup — the files on disk are then used as they are. ``extra_env`` carries the host and the
    credential (never argv); python-dotenv in the builder does not override what is set here.
    """
    builder = ROOT / "scripts" / "setup" / "build_presto_json.py"
    if not builder.is_file():
        return False
    _say("  Syncing the connection JSONs with the live cluster (scripts/setup/build_presto_json.py) ...")
    try:
        r = subprocess.run([sys.executable, str(builder), "--all"], capture_output=True, text=True,
                           timeout=240, env={**os.environ, **extra_env})
    except (subprocess.TimeoutExpired, OSError) as exc:
        what = "timed out after 240 s" if isinstance(exc, subprocess.TimeoutExpired) else "could not start"
        _say(f"  (sync {what} - continuing with the files as they are)")
        return False
    for line in (r.stdout + r.stderr).strip().splitlines():
        _say("  " + line.strip())
    if r.returncode != 0:
        _say("  (sync failed - continuing with the files as they are)")
    return r.returncode == 0


def _builder_env(env0: dict[str, str], cpd_password: str | None, use_oc: bool) -> dict[str, str] | None:
    """Host + credential for the builder, or None when there is nothing to authenticate with.

    The API key in .env when there is one. Otherwise (first run) the CPD password — from
    --cpd-password, .env, or the platform-auth-idp-credentials secret read with the .env oc
    login — and the CPD host from .env or the cluster's `cpd` route. The builder turns the
    password into a short-lived bearer token; no API key is minted here (on CPD 5.3 that
    invalidates the old one — step 6 owns that decision).
    """
    host = env0.get("WXD_CPD_HOST", "")
    if host and _has_real_value(env0.get("WXD_API_KEY")):
        return {"WXD_CPD_HOST": host, "WXD_API_KEY": env0["WXD_API_KEY"]}
    ns = env0.get("WXD_OPENSHIFT_NAMESPACE", "")
    if not host and use_oc and _oc_logged_in():
        found = _discover_cpd_route(ns)
        if found:
            host, ns = found[0], ns or found[1]
            log.info("          CPD host from the cluster's `cpd` route: %s (namespace %s)", host, found[1])
    if not host:
        return None
    ns = ns or _derive_namespace_and_domain(host)[0]
    pw = next((v for v in (cpd_password, env0.get("WXD_CPD_PASSWORD")) if _has_real_value(v)), "")
    if not pw and use_oc and _oc_logged_in():
        # The external-IdP guard of step 4 needs a token this run does not have yet; a federated
        # admin simply fails the login below and the run falls back to the existing files.
        pw = (_oc_secret_value("platform-auth-idp-credentials", "admin_password", ns)
              or _oc_secret_value("admin-user-details", "initial_admin_password", ns) or "")
        if pw:
            log.info("          CPD admin password read from the platform secret (namespace %s)", ns)
    if not pw:
        return None
    user = env0.get("WXD_CPD_USERNAME") or "cpadmin"
    return {"WXD_CPD_HOST": host, "WXD_CPD_USERNAME": user, "WXD_CPD_PASSWORD": pw,
            "WXD_API_KEY": "", "WXD_SPARK_BEARER_TOKEN": ""}


def _apply_connection_files(proposed: dict[str, str], cert_path: Path) -> None:
    """Take instance, engine and certificate values from freshly built connection JSONs.

    The engine was chosen once, by build_presto_json.select_engine (pinned engine first,
    lowest id with a warning) — .env repeats that choice, it never makes a second one.
    """
    presto = _load_presto_json(DEFAULT_PRESTO_JSON) or {}
    _set(proposed, "WXD_INSTANCE_ID",      presto.get("instance_id"),                       True)
    _set(proposed, "WXD_HOST",             presto.get("engine_host"),                        True)
    _set(proposed, "WXD_PORT",             presto.get("engine_port") or presto.get("port"),  True)
    _set(proposed, "WXD_PRESTO_ENGINE_ID", presto.get("engine_id"),                          True)
    pem = _extract_cert(presto["ssl_certificate"]) if presto.get("ssl_certificate") else None
    if pem:
        cert_path.parent.mkdir(parents=True, exist_ok=True)
        cert_path.write_text(pem, encoding="utf-8")
    spark = (_load_presto_json(DEFAULT_SPARK_JSON) if DEFAULT_SPARK_JSON.exists() else None) or {}
    sid, host = spark.get("spark_engine_id") or spark.get("engine_id"), proposed.get("WXD_CPD_HOST")
    if sid and host:
        base = f"https://{host}/lakehouse/api/v3/spark_engines/{sid}"
        _set(proposed, "WXD_SPARK_ENGINE_ID",             sid,                    True)
        _set(proposed, "WXD_SPARK_ENGINE_IDS",            spark.get("spark_engine_ids") or sid, True)
        _set(proposed, "WXD_SPARK_ENGINE_ENDPOINT",       base,                   True)
        _set(proposed, "WXD_SPARK_APPLICATIONS_ENDPOINT", f"{base}/applications", True)
    log.info("          engine values taken from the rebuilt connection JSONs (%s / %s)",
             presto.get("engine_id") or "?", sid or "no Spark engine")


def _env_is_empty(env_path: Path) -> bool:
    """True when .env does not exist or contains no key=value pairs."""
    if not env_path.exists():
        return True
    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            return False
    return True


# ---------------------------------------------------------------------------
#  Main
# ---------------------------------------------------------------------------

def main(argv: list[str] | None = None) -> int:
    """Discover, derive and write every .env value this demo needs.

    Steps 4 to 6 are deliberately non-fatal. A run without oc, or against a
    cluster whose secrets are not readable, still produces a usable .env with
    the values it could derive — because the alternative, aborting, leaves the
    file half-written and the operator with nothing to work from.
    """
    parser = argparse.ArgumentParser(
        description="Bootstrap .env for the CPD watsonx.data medallion demo.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--presto-json",
        type=Path,
        default=Path(DEFAULT_PRESTO_JSON),
        metavar="PATH",
        help="Presto connection JSON export (default: watsonx_data/instance_details.json).",
    )
    parser.add_argument(
        "--spark-json",
        type=Path,
        default=None,
        metavar="PATH",
        help="Optional Spark engine connection JSON export.",
    )
    parser.add_argument(
        "--env-file",
        type=Path,
        default=Path(DEFAULT_ENV_FILE),
        metavar="PATH",
        help="Target .env file, created when absent (default: .env).",
    )
    parser.add_argument(
        "--cert-file",
        type=Path,
        default=Path(DEFAULT_CERT_FILE),
        metavar="PATH",
        help="Where to write the CA cert PEM (default: certs/watsonxdata-ca.pem).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Show what would change without writing anything.",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Replace existing non-secret values (default: only fill missing/placeholder values).",
    )
    parser.add_argument(
        "--no-oc",
        action="store_true",
        help="Skip all oc-based discovery (Spark engine ID, MinIO creds, PG password).",
    )
    parser.add_argument(
        "--cpd-password",
        metavar="PASSWORD",
        help=(
            "Explicit CPD login password for WXD_CPD_USERNAME. "
            "Overrides .env and OpenShift secret discovery for this run. "
            "Visible in `ps` and shell history - prefer --cpd-password-stdin."
        ),
    )
    parser.add_argument(
        "--cpd-password-stdin",
        action="store_true",
        help=(
            "Read the CPD login password from stdin (first line), or prompt for it "
            "without echo on a terminal - same effect as --cpd-password, never in argv. "
            "Example: printf '%%s\\n' \"$PW\" | bin/demo setup --cpd-password-stdin"
        ),
    )
    parser.add_argument(
        "--oc-login",
        action="store_true",
        default=True,
        help=(
            "Log in to WXD_OPENSHIFT_API as WXD_OC_USER / WXD_OC_PASSWORD (or WXD_OC_TOKEN) "
            "before discovery (DEFAULT: on), into the private .state/kubeconfig only "
            "(scripts/lib/oc_env.py; ~/.kube/config is never touched). WXD_OC_USER defaults "
            "to 'kubeadmin'. WXD_OC_PASSWORD must be set in .env (never auto-discovered)."
        ),
    )
    parser.add_argument(
        "--no-oc-login",
        dest="oc_login",
        action="store_false",
        help="Skip the oc login: use .state/kubeconfig as it is (never ~/.kube/config).",
    )
    parser.add_argument(
        "--fetch-tokens",
        action="store_true",
        default=True,
        help=(
            "Derive WXD_API_KEY and WXD_SPARK_BEARER_TOKEN automatically (DEFAULT: on). "
            "Logs in with WXD_CPD_PASSWORD via the CPD auth API."
        ),
    )
    parser.add_argument(
        "--no-fetch-tokens",
        dest="fetch_tokens",
        action="store_false",
        help="Skip token derivation (keep existing WXD_API_KEY / WXD_SPARK_BEARER_TOKEN).",
    )
    parser.add_argument(
        "--rotate-api-key",
        action="store_true",
        help=(
            "Mint a NEW WXD_API_KEY instead of keeping the existing one. "
            "The old key stops working immediately, everywhere it is still "
            "stored. Without this flag an existing key that still "
            "authenticates is kept and only the bearer token is refreshed."
        ),
    )
    parser.add_argument(
        "--yes", "-y",
        action="store_true",
        help="Do not prompt for confirmation (for --rotate-api-key in scripts/CI).",
    )
    parser.add_argument(
        "--no-backup",
        action="store_true",
        help="Do not write a timestamped .env.backup.<ts> before updating .env "
             "(also: DEMO_NO_ENV_BACKUP=1).",
    )
    parser.add_argument(
        "--verbose", "-v",
        action="store_true",
        help="Enable DEBUG logging.",
    )
    args = parser.parse_args(argv)

    _install_log_handler()
    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    if args.cpd_password_stdin:
        if args.cpd_password:
            parser.error("--cpd-password and --cpd-password-stdin are mutually exclusive")
        args.cpd_password = _read_password_stdin(
            "  CPD password for the .env WXD_CPD_USERNAME (not echoed): ")
        if not args.cpd_password:
            parser.error("--cpd-password-stdin: no password on stdin")
    elif args.cpd_password:
        log.warning("  --cpd-password puts the password in argv (visible in `ps` and shell "
                    "history) - prefer --cpd-password-stdin")

    def _resolve_path(p: str | Path) -> Path:
        """Anchor a relative path at the repo root, not at the caller's cwd.

        bin/demo runs this from wherever the operator happens to be standing,
        and a default like ``certs/watsonxdata-ca.pem`` resolved against that
        would write the cluster CA into a random directory and leave .env
        pointing at a file that is not there.
        """
        path = Path(p).expanduser()
        return path if path.is_absolute() else ROOT / path

    presto_path = _resolve_path(args.presto_json)
    env_path    = _resolve_path(args.env_file)
    cert_path   = _resolve_path(args.cert_file)

    # ------------------------------------------------------------------
    #  Step 0.A — Bootstrap wizard: prompt if .env is empty or missing
    # ------------------------------------------------------------------
    if _env_is_empty(env_path) and sys.stdin.isatty():
        _bootstrap_wizard(env_path)
        # Ask whether to continue immediately or let the user review first.
        cont = input(
            "  Continue with full bootstrap now? [Y/n]: "
        ).strip().lower()
        if cont in ("n", "no"):
            _say("  Run the script again when ready.")
            return 0
        # Both flags are now default-True; make sure they're set explicitly
        # even if the user had passed --no-oc-login before the wizard ran.
        args.oc_login = True
        args.fetch_tokens = True

    progress.banner("Bootstrap .env", [
        ("Env file", _relative(env_path)),
        ("Presto JSON", _relative(presto_path)),
        ("Cert file", _relative(cert_path)),
        ("Mode", "dry run" if args.dry_run else "write"),
    ])

    # ------------------------------------------------------------------
    #  Step 1 — oc login (private kubeconfig), build/sync + load the connection JSONs
    # ------------------------------------------------------------------
    st = progress.step(SRC, "presto connection json", index=1, total=6,
                       history_step="env/presto-json").start()
    env0 = _read_env(env_path)[1]
    # From here on oc only ever sees .state/kubeconfig (this process and every child: the
    # builder, discovery) — never ~/.kube/config or whatever context the machine is on.
    if args.no_oc:
        oc_env.use_existing()
    else:
        fatal, why = _private_kubeconfig(env0, login=args.oc_login)
        if fatal:
            st.fail("oc login failed")
            log.error("  [oc] %s\n  Aborting. Check WXD_OPENSHIFT_API and WXD_OC_TOKEN or "
                      "WXD_OC_USER / WXD_OC_PASSWORD in .env.", why)
            return 1
        if why:
            log.warning("  [oc] not logged in: %s — oc-based discovery is skipped", why)

    _build_attempted = False
    if not args.dry_run and presto_path == DEFAULT_PRESTO_JSON and not args.spark_json:
        # Every run: rebuild both connection JSONs from the cluster (zen-data + lakehouse API,
        # cross-checked with oc, served certificate chains) and rewrite them only when they
        # differ - an engine can be re-created under the same instance, or the instance itself.
        # A blank system has neither the files nor an API key: the builder then authenticates
        # with the CPD password (see _builder_env), so no UI export is needed.
        _sub_env = _builder_env(env0, args.cpd_password, use_oc=not args.no_oc)
        if _sub_env is not None:
            _build_attempted = True
            _run_builder(_sub_env)
    if args.dry_run and not presto_path.is_file() and presto_path == DEFAULT_PRESTO_JSON and not args.spark_json:
        # A blank system under --dry-run: the real run builds the JSON from the cluster (above),
        # a dry run writes nothing - and every later step reads that file. Stop here, honestly,
        # instead of the "cannot continue" error that a real run without a cluster would give.
        st.skip(f"--dry-run: {_relative(presto_path)} does not exist yet")
        log.info("          --dry-run: a real run builds %s (and spark_details.json) from the cluster\n"
                 "          (build_presto_json.py --all, with the .env oc login). The remaining steps\n"
                 "          read that file, so the dry run stops here. Nothing was written.",
                 _relative(presto_path))
        return 0
    presto = _load_presto_json(presto_path)
    if presto is None:
        st.fail(f"no valid Presto JSON at {_relative(presto_path)}")
        log.error(
            "Cannot continue without a valid Presto JSON (%s). Two ways out:\n"
            "  a) let setup build it from the cluster: install oc, set WXD_OPENSHIFT_API,\n"
            "     WXD_OC_PASSWORD (and WXD_CPD_PASSWORD, else read from the platform secret)\n"
            "     in .env, then re-run  bin/demo setup\n"
            "  b) export it from the watsonx.data UI (Infrastructure → Engines → Presto → ⋮ →\n"
            "     Connection info) into %s and re-run.",
            _relative(presto_path), _relative(presto_path),
        )
        return 1
    st.ok(f"{len(presto)} connection field(s)")
    # Cluster = source of truth: a re-provisioned Presto engine (the id drifts
    # on restart) makes the exported JSON stale. Live values are applied without
    # --overwrite. [unverified] against a live cluster in this repo's port.
    _drift_checked = False
    if not args.no_oc and _oc_logged_in():
        _ns0 = _read_env(env_path)[1].get("WXD_OPENSHIFT_NAMESPACE") or "cpd-instance"
        _live_drift_check(presto, _ns0, apply=True)
        _drift_checked = True

    # Optional Spark JSON (same properties.connection structure).
    # Auto-detect the default path when --spark-json is not given.
    spark_json: dict[str, str] = {}
    spark_path_used: Path | None = None
    if args.spark_json:
        spark_path_used = _resolve_path(args.spark_json)
    elif DEFAULT_SPARK_JSON.exists():
        spark_path_used = DEFAULT_SPARK_JSON
    if spark_path_used:
        log.info("          Reading Spark JSON: %s", _relative(spark_path_used))
        spark_result = _load_presto_json(spark_path_used)
        if spark_result is not None:
            spark_json = spark_result
            # Spark JSON uses spark_engine_id; fall back to engine_id for older exports.
            _sid = spark_json.get("spark_engine_id") or spark_json.get("engine_id")
            if _sid:
                log.info("          Spark engine ID from JSON: %s", _sid)
        else:
            log.warning(
                "          Spark JSON could not be parsed — Spark fields will be skipped."
            )

    # ------------------------------------------------------------------
    #  Step 2 — Write CA cert
    # ------------------------------------------------------------------
    st = progress.step(SRC, "ca certificate", index=2, total=6,
                       history_step="env/cert").start()
    ssl_cert = presto.get("ssl_certificate")
    if ssl_cert:
        pem = _extract_cert(ssl_cert)
        if pem:
            cert_path.parent.mkdir(parents=True, exist_ok=True)
            cert_path.write_text(pem, encoding="utf-8")
            st.ok(f"wrote {_relative(cert_path)}")
        else:
            # _extract_cert already logged what was wrong with it
            st.fail("certificate chain could not be extracted")
    else:
        st.warn("no ssl_certificate in JSON — cert not written")

    # ------------------------------------------------------------------
    #  Step 3 — Derive all computed values
    # ------------------------------------------------------------------
    step3 = progress.step(SRC, "derive urls and defaults", index=3, total=6,
                          history_step="env/derive").start()

    # Read existing .env so we can merge safely.
    items, env = _read_env(env_path)

    # We build a separate dict of proposed changes; this lets us do dry-run.
    proposed: dict[str, str] = dict(env)
    ow = args.overwrite

    def S(key: str, value: Optional[str]) -> None:
        _set(proposed, key, value, ow)

    # ── Direct fields from Presto JSON ──────────────────────────────────
    # These are always sourced from the JSON — use _set with overwrite=True
    # so that a cluster reprovision (new instance_id / engine host) is picked
    # up immediately without requiring --overwrite on the command line.
    _set(proposed, "WXD_INSTANCE_ID",      presto.get("instance_id"),                          True)
    _set(proposed, "WXD_HOST",             presto.get("engine_host"),                           True)
    _set(proposed, "WXD_PORT",             presto.get("engine_port") or presto.get("port"),     True)
    _set(proposed, "WXD_PRESTO_ENGINE_ID", presto.get("engine_id"),                             True)

    cpd_host = presto.get("host", "")
    _set(proposed, "WXD_CPD_HOST", cpd_host, True)

    # ── Namespace + app domain ───────────────────────────────────────────
    namespace, app_domain = ("", "")
    if cpd_host:
        namespace, app_domain = _derive_namespace_and_domain(cpd_host)
        # The cluster's own answer beats the hostname guess (cpd-<ns>.apps...): 1. the namespace of
        # the watsonx.data instance listing (build_presto_json.py writes it into the JSON),
        # 2. the namespace of the `cpd` route that serves this host.
        _ns_src = "derived from the CPD host"
        if presto.get("namespace"):
            namespace, _ns_src = presto["namespace"], "service instance listing"
        elif not args.no_oc and _oc_logged_in():
            _route = _discover_cpd_route(env.get("WXD_OPENSHIFT_NAMESPACE", ""))
            if _route and _route[0] == cpd_host and _route[1]:
                namespace, _ns_src = _route[1], "the `cpd` route"
        log.info("          Namespace:  %s  (%s)", namespace, _ns_src)
        log.info("          App domain: %s", app_domain)

    # ── CA cert path ─────────────────────────────────────────────────────
    # Use absolute path: dbt resolves WXD_SSL_VERIFY from its project dir
    # (01-dbt/), not from the repo root, so a relative path would break.
    if ssl_cert:
        _set(proposed, "WXD_SSL_VERIFY", str(cert_path.resolve()), True)

    # ── CPD / OpenShift URLs ─────────────────────────────────────────────
    if cpd_host:
        S("WXD_CPD_AUTH_URL",
          f"https://{cpd_host}/icp4d-api/v1/authorize")
        # IBM Manta Data Lineage — only set when the gov_lineage service is
        # actually installed.  Probe the swagger docs URL (always HTTP 200 when
        # present, no auth required) so we don't blindly set a URL that will
        # silently hang or fail at emit time.
        log.info("  Probing Manta Data Lineage at %s ...", cpd_host)
        if _manta_installed(cpd_host):
            S("OPENLINEAGE_MANTA_URL", f"https://{cpd_host}")
            log.info("  ✓  Manta Data Lineage detected — OPENLINEAGE_MANTA_URL set")
        else:
            log.warning("  ✗  GAP: Manta Data Lineage not detected at https://%s — OPENLINEAGE_MANTA_URL "
                        "stays unset, so dbt/Kafka lineage goes only to Marquez. If Manta is installed "
                        "(network/VPN, TLS?), re-run `bin/demo setup`, or set "
                        "OPENLINEAGE_MANTA_URL=https://%s in .env.", cpd_host, cpd_host)
    if namespace:
        # the cluster-confirmed namespace wins over a stale guess from an earlier run
        _set(proposed, "WXD_OPENSHIFT_NAMESPACE", namespace, True)
    if app_domain:
        S("WXD_OPENSHIFT_CONSOLE",
          f"https://console-openshift-console.{app_domain}/")
        S("WXD_OBJECT_STORE_INTERNAL_ENDPOINT",
          f"http://ibm-lh-lakehouse-minio-svc.{namespace}.svc.cluster.local:9000")

    # ── Spark endpoints (derived from CPD host + engine id) ──────────────
    # Engine ID: prefer spark_engine_id field (Spark JSON), fall back to engine_id
    # (older exports), then existing .env value.
    spark_engine_id = (
        spark_json.get("spark_engine_id")
        or spark_json.get("engine_id")
        or env.get("WXD_SPARK_ENGINE_ID")
        or proposed.get("WXD_SPARK_ENGINE_ID")
        or ""
    )
    # Defer final write until after oc discovery (Step 4).

    # ── Object store defaults ────────────────────────────────────────────
    # The MinIO route is DISCOVERED (oc get route -n <ns> -o json: the route whose service is
    # ibm-lh-lakehouse-minio-svc), never constructed from a name. No such route: fall back to the
    # localhost port-forward endpoint (WXD_OBJECT_STORE_AUTO_PORT_FORWARD) and say how to create one.
    # No route is ever created from here.
    minio_host = ""
    if namespace and not args.no_oc and _oc_logged_in():
        minio_host = _discover_minio_route(namespace)
    if minio_host:
        S("WXD_OBJECT_STORE_ENDPOINT", f"https://{minio_host}")
        log.info("          MinIO route: %s", minio_host)
    else:
        S("WXD_OBJECT_STORE_ENDPOINT", "http://127.0.0.1:19000")
        _ns = namespace or "<namespace>"
        log.warning(
            "  ✗  GAP: no MinIO route found in namespace %s (service ibm-lh-lakehouse-minio-svc) - "
            "WXD_OBJECT_STORE_ENDPOINT=http://127.0.0.1:19000 with an automatic oc port-forward is used.\n"
            "          For a direct HTTPS endpoint create a route yourself (this script never does):\n"
            "            oc create route reencrypt ibm-lh-minio-route -n %s --service=ibm-lh-lakehouse-minio-svc "
            "--port=9000 --dest-ca-cert=<minio-ca.pem>      (or: oc create route passthrough ibm-lh-minio-route "
            "-n %s --service=ibm-lh-lakehouse-minio-svc --port=9000)\n"
            "          then re-run `bin/demo setup`.", _ns, _ns, _ns)
    S("WXD_OBJECT_STORE_REGION",                "us-east-1")
    # TLS for the object store follows WXD_SSL_VERIFY like everything else (scripts/lib/tls.py);
    # the old per-store WXD_OBJECT_STORE_SSL_VERIFY switch is no longer written or read.
    S("WXD_OBJECT_STORE_AUTO_PORT_FORWARD",     "true")      # used only while the endpoint is localhost
    S("WXD_OBJECT_STORE_SERVICE",               "ibm-lh-lakehouse-minio-svc")
    S("WXD_OBJECT_STORE_SERVICE_PORT",          "9000")
    S("WXD_OBJECT_STORE_SECRET_NAME",           "ibm-lh-minio-secret")
    S("WXD_OBJECT_STORE_ACCESS_KEY_NAME",       "LH_S3_ACCESS_KEY")
    S("WXD_OBJECT_STORE_SECRET_KEY_NAME",       "LH_S3_SECRET_KEY")

    # ── Demo identity — drives all human-visible CPD artifact names ───────
    # DEMO_NAME is the single knob that makes the entire deployment unique on
    # a shared cluster. It appears as the prefix of every CPD artifact name:
    #   project, catalog, connection, MDI, MDE, DSD, DataStage flow/job.
    # Default: ibmas-lakehouse-demo.  Override by setting DEMO_NAME in .env.
    _demo_name_default = "ibmas-lakehouse-demo"
    S("DEMO_NAME", proposed.get("DEMO_NAME") or env.get("DEMO_NAME") or _demo_name_default)
    demo_name = proposed.get("DEMO_NAME", _demo_name_default)

    # ── Spark asset paths (need bucket + prefix defaults first) ──────────
    _schema_default = "dbt_lh"
    S("WXD_SCHEMA",               _schema_default)
    wxd_schema = proposed.get("WXD_SCHEMA", _schema_default)

    S("WXD_SPARK_ASSET_BUCKET",   "iceberg-bucket")
    # Canonical rule (also upload_assets.py / submit_job.py): bucket iceberg-bucket, prefix
    # lakehouse_demo - the prefix is NOT derived from WXD_SCHEMA.
    S("WXD_SPARK_ASSET_PREFIX",   "lakehouse_demo")
    bucket  = proposed.get("WXD_SPARK_ASSET_BUCKET") or "iceberg-bucket"
    prefix  = proposed.get("WXD_SPARK_ASSET_PREFIX") or "lakehouse_demo"
    S("WXD_SPARK_APPLICATION",
      f"s3a://{bucket}/{prefix}/app/load_medallion.py")
    S("WXD_SPARK_INPUT_BASE",
      f"s3a://{bucket}/{prefix}/raw")
    for _k, _tail in (("WXD_SPARK_APPLICATION", "app/"), ("WXD_SPARK_INPUT_BASE", "raw")):
        _cur = proposed.get(_k, "")
        if _cur and f"/{prefix}/{_tail}" not in _cur:
            log.warning("          %s=%s does not use the canonical prefix '%s' (WXD_SPARK_ASSET_PREFIX) - "
                        "fix it in .env or run setup with --overwrite", _k, _cur, prefix)
    S("WXD_SPARK_DRY_RUN",        "true")
    if (proposed.get("WXD_SPARK_DRY_RUN") or "").strip().lower() in {"false", "0", "no"}:
        log.info("          WXD_SPARK_DRY_RUN=false in .env is ignored by `bin/demo spark submit` "
                 "(a dry run unless --submit); it can be set back to true")

    # ── dbt / catalog defaults ────────────────────────────────────────────
    S("WXD_CATALOG",              "iceberg_data")
    S("WXD_INGEST_SCHEMA",        f"{wxd_schema}_01_raw")
    S("WXD_GOLD_MATERIALIZED",    "view")
    S("OPENLINEAGE_URL",          "http://localhost:5020")
    S("OPENLINEAGE_NAMESPACE",    wxd_schema)
    # OpenShift Marquez: written only when its route really exists (installed by
    # docker/ocp/install-marquez-ocp.sh); a constructed URL that answers nothing is worse than none.
    # It lives in its OWN namespace (names.marquez_namespace()), never the CPD one.
    _mq_ns = _names.marquez_namespace()
    _mq_host = (_discover_openshift_marquez_route(_mq_ns)
                if not args.no_oc and _oc_logged_in() else "")
    if _mq_host:
        S("OPENLINEAGE_OCP_URL", f"https://{_mq_host}")
        S("OPENLINEAGE_SPARK_URL", _names.marquez_incluster_url())
        log.info("          OpenShift Marquez route found: https://%s", _mq_host)
    else:
        log.warning("  ✗  GAP: no OpenShift Marquez route (marquez-api in %s) - OPENLINEAGE_OCP_URL / "
                    "OPENLINEAGE_SPARK_URL not set; Spark lineage reaches Manta only via the relay of "
                    "a Marquez run. Install it: docker/ocp/install-marquez-ocp.sh (cluster-admin, helm), "
                    "then re-run `bin/demo setup`.", _mq_ns)
    S("WXD_SPARK_CATALOG",        "iceberg_data")
    # One prefix per use case; the layer suffixes (_01_raw ... _04_gold) are derived by each path.
    S("WXD_SPARK_SCHEMA",         "spark_lh")
    # Kafka (kafka_lh_*) is deliberately NOT written here: a WXD_KAFKA_SCHEMA key in .env marks the
    # optional add-on as "in use" (scripts/lib/kafka_probe.py). Its defaults live in the Kafka scripts.

    # ── Misc defaults — derived from DEMO_NAME ───────────────────────────
    # CPD object names: a value already in .env is always kept. Otherwise:
    #   - a fresh .env (setup never completed: no WXD_INSTANCE_ID yet) gets names derived
    #     from DEMO_NAME, so two demos on one cluster never share — and never drop — each
    #     other's objects (the old literals below are also the sibling dbt demo's names);
    #   - an .env from an earlier setup that predates these keys gets the old shared
    #     literals: they are what provision_cpd_catalog.py has been falling back to, i.e.
    #     the objects that exist on the cluster for it right now.
    _fresh_env = not _has_real_value(env.get("WXD_INSTANCE_ID"))
    _cpd_defaults = _cpd_name_defaults(demo_name, fresh=_fresh_env)
    for _k, _v in _cpd_defaults.items():
        S(_k, proposed.get(_k) or env.get(_k) or _v)
    # One DataStage project name for every consumer (datastage.sh and the DataStage scripts read
    # this key): the user's WXD_DATASTAGE_PROJECT_NAME, else WXD_CPD_PROJECT. Older setups
    # stamped the literal default here; that is healed once WXD_CPD_PROJECT differs from it.
    _cpd_project = proposed.get("WXD_CPD_PROJECT") or _cpd_defaults["WXD_CPD_PROJECT"]
    _ds_project = proposed.get("WXD_DATASTAGE_PROJECT_NAME", "")
    if _ds_project == _LEGACY_CPD_NAMES["WXD_CPD_PROJECT"] and _cpd_project != _ds_project:
        log.warning("          WXD_DATASTAGE_PROJECT_NAME=%s was the stamped default — now %s "
                    "(WXD_CPD_PROJECT)", _ds_project, _cpd_project)
        _set(proposed, "WXD_DATASTAGE_PROJECT_NAME", _cpd_project, True)
    else:
        S("WXD_DATASTAGE_PROJECT_NAME", _ds_project or _cpd_project)

    # ── OC login defaults ────────────────────────────────────────────────
    S("WXD_OC_USER", "kubeadmin")

    # ── Username derivation (ibmlhapikey_<user> ↔ WXD_CPD_USERNAME) ──────
    # Default WXD_CPD_USERNAME to cpadmin when nothing is set.
    S("WXD_CPD_USERNAME", "cpadmin")
    cpd_username = proposed.get("WXD_CPD_USERNAME", "cpadmin")
    wxd_user     = proposed.get("WXD_USER", "")
    if not cpd_username and wxd_user.startswith("ibmlhapikey_"):
        cpd_username = wxd_user[len("ibmlhapikey_"):]
        S("WXD_CPD_USERNAME", cpd_username)
    if cpd_username and not wxd_user:
        S("WXD_USER", f"ibmlhapikey_{cpd_username}")

    if args.cpd_password:
        _set(proposed, "WXD_CPD_PASSWORD", args.cpd_password, ow, force=True)
        log.info("          WXD_CPD_PASSWORD  [from --cpd-password%s]",
                 "-stdin" if args.cpd_password_stdin else "")

    # ------------------------------------------------------------------
    #  Step 4 — oc-based discovery (non-fatal)
    # ------------------------------------------------------------------
    step3.ok()
    step4 = progress.step(SRC, "openshift discovery", index=4, total=6,
                          history_step="env/oc").start()
    if args.no_oc:
        step4.skip("--no-oc set")
    else:
        if not _oc_logged_in():
            log.warning(
                "          oc is not logged in with the .env credentials (.state/kubeconfig) — "
                "skipping MinIO creds and CPD password discovery.\n"
                "          Fix: set WXD_OPENSHIFT_API / WXD_OC_PASSWORD in .env and re-run "
                "without --no-oc-login."
            )
        else:
            log.info("          oc session active")

            # WXD_OPENSHIFT_API
            api_url = _discover_openshift_api()
            if api_url:
                S("WXD_OPENSHIFT_API", api_url)
                log.info("          WXD_OPENSHIFT_API = %s", api_url)

            # WXD_SPARK_ENGINE_ID comes from spark_details.json (build_presto_json.py), the
            # same single engine rule as Presto — no second discovery here.
            if not spark_engine_id:
                log.warning("          WXD_SPARK_ENGINE_ID unknown — no spark_details.json "
                            "(python scripts/setup/build_presto_json.py --spark)")

            # MinIO credentials
            if namespace:
                access_key = _oc_secret_value("ibm-lh-minio-secret", "LH_S3_ACCESS_KEY", namespace)
                secret_key = _oc_secret_value("ibm-lh-minio-secret", "LH_S3_SECRET_KEY", namespace)
                if access_key:
                    S("WXD_OBJECT_STORE_ACCESS_KEY", access_key)
                    log.info("          WXD_OBJECT_STORE_ACCESS_KEY  [read from secret]")
                if secret_key:
                    S("WXD_OBJECT_STORE_SECRET_KEY", secret_key)
                    log.info("          WXD_OBJECT_STORE_SECRET_KEY  [read from secret]")

                # CPD password — only populate when no real value is present.
                # Local Software Hub admin passwords can be read from
                # platform-auth-idp-credentials/admin_password. Federated
                # LDAP/OIDC/SAML users are managed by the external IdP, so that
                # local secret is misleading even though it still exists.
                if not _has_real_value(proposed.get("WXD_CPD_PASSWORD")):
                    external_idp, idp_summary = _cpd_external_identity_summary(
                        cpd_host=cpd_host,
                        auth_url=proposed.get("WXD_CPD_AUTH_URL", ""),
                        username=proposed.get("WXD_CPD_USERNAME", "cpadmin"),
                        cert_path=cert_path,
                        bearer_token=(
                            env.get("WXD_SPARK_BEARER_TOKEN")
                            or proposed.get("WXD_SPARK_BEARER_TOKEN")
                        ),
                        api_key=proposed.get("WXD_API_KEY") or env.get("WXD_API_KEY"),
                        password=env.get("WXD_CPD_PASSWORD"),
                    )
                    if external_idp is True:
                        log.warning(
                            "          CPD federated identity detected (%s) — "
                            "not using platform-auth-idp-credentials/admin_password.\n"
                            "          Set WXD_CPD_PASSWORD to the real login password for %s, "
                            "or pass --cpd-password-stdin.\n"
                            "          Manual check: Administration → Identity providers, or:\n"
                            "          curl -k -H 'Authorization: Bearer <token>' "
                            "https://<cp-console>/idmgmt/identity/api/v1/directory/ldap/list",
                            idp_summary,
                            proposed.get("WXD_CPD_USERNAME", "cpadmin"),
                        )
                    else:
                        if external_idp is False:
                            log.info("          CPD identity mode: local (%s)", idp_summary)
                        else:
                            log.warning(
                                "          CPD identity mode could not be detected (%s); "
                                "falling back to local admin secret discovery.\n"
                                "          If this cluster uses LDAP/OIDC/SAML, pass "
                                "--cpd-password-stdin or set WXD_CPD_PASSWORD manually.",
                                idp_summary,
                            )
                        cpd_pw = _oc_secret_value(
                            "platform-auth-idp-credentials", "admin_password", namespace
                        )
                        secret_source = "platform-auth-idp-credentials"
                        if not cpd_pw:
                            # last resort: initial install password (may be stale)
                            cpd_pw = _oc_secret_value(
                                "admin-user-details", "initial_admin_password", namespace
                            )
                            secret_source = "admin-user-details"
                        if cpd_pw:
                            S("WXD_CPD_PASSWORD", cpd_pw)
                            log.info("          WXD_CPD_PASSWORD  [read from %s]", secret_source)
                        else:
                            log.warning("          WXD_CPD_PASSWORD not found in OCP secrets — set manually")

    # ── Spark engine ID is now finalised — write dependent values ─────────
    if spark_engine_id:
        S("WXD_SPARK_ENGINE_ID", spark_engine_id)
        # All engines of the instance (build_presto_json.py writes the list); the monitor watches each.
        S("WXD_SPARK_ENGINE_IDS", spark_json.get("spark_engine_ids") or spark_engine_id)
    # Reread so derived URLs use the latest value.
    spark_engine_id = proposed.get("WXD_SPARK_ENGINE_ID", spark_engine_id)
    if spark_engine_id and cpd_host:
        base = f"https://{cpd_host}/lakehouse/api/v3/spark_engines/{spark_engine_id}"
        S("WXD_SPARK_ENGINE_ENDPOINT",       base)
        S("WXD_SPARK_APPLICATIONS_ENDPOINT", f"{base}/applications")

    # ------------------------------------------------------------------
    #  Step 5 — Reachability (purely informational, non-fatal)
    # ------------------------------------------------------------------
    # ok() on an already-closed step is a no-op (see progress.Step._close), so
    # this closes the discovery step without having to know whether the --no-oc
    # branch above already skipped it.
    if not _drift_checked and not args.no_oc and _oc_logged_in():
        # oc login only happened during Step 3/4, too late to patch the values
        # derived from the JSON; the log message says so and the fix is a re-run.
        _live_drift_check(presto, proposed.get("WXD_OPENSHIFT_NAMESPACE") or "cpd-instance", apply=True)

    step4.ok()
    st = progress.step(SRC, "reachability checks", index=5, total=6,
                       history_step="env/reachability").start()
    engine_host = proposed.get("WXD_HOST", "")
    if cpd_host and engine_host:
        _reachability_check(cpd_host, engine_host)
        st.ok()
    else:
        st.skip("WXD_HOST or WXD_CPD_HOST not known yet")

    # ------------------------------------------------------------------
    #  Step 6 (optional) — Fetch WXD_API_KEY + WXD_SPARK_BEARER_TOKEN
    # ------------------------------------------------------------------
    tokens_fetched = False
    token_step = None
    _ft_api_key: str | None = None
    if args.fetch_tokens:
        token_step = progress.step(SRC, "fetch tokens", index=6, total=6,
                                   history_step="env/tokens").start()

        # Resolve password: prefer value just discovered in proposed (OC secret),
        # then existing .env file, then interactive prompt (skipped in dry-run).
        from dotenv import load_dotenv as _load_dotenv
        _load_dotenv(env_path, override=False)
        ft_password = next(
            (
                value for value in (
                    proposed.get("WXD_CPD_PASSWORD"),
                    os.getenv("WXD_CPD_PASSWORD"),
                )
                if _has_real_value(value)
            ),
            "",
        )
        if not ft_password:
            if args.dry_run:
                log.warning("  [dry-run] WXD_CPD_PASSWORD not set — skipping token fetch in dry-run mode")
                ft_password = "__dry_run_placeholder__"
            else:
                import getpass as _getpass
                ft_password = _getpass.getpass(
                    "  WXD_CPD_PASSWORD not found in .env.\n"
                    f"  Enter password for {proposed.get('WXD_CPD_USERNAME', 'cpadmin')}: "
                )

        ft_host     = proposed.get("WXD_CPD_HOST", "")
        ft_auth_url = proposed.get("WXD_CPD_AUTH_URL", "")
        ft_username = proposed.get("WXD_CPD_USERNAME", "cpadmin")

        # An API key already in .env is durable and is reused by default; only
        # the bearer token derived from it is short-lived. See _cpd_fetch_tokens.
        ft_existing_key = (
            proposed.get("WXD_API_KEY")
            if _has_real_value(proposed.get("WXD_API_KEY"))
            else os.getenv("WXD_API_KEY", "")
        ).strip()
        if not _has_real_value(ft_existing_key):
            ft_existing_key = ""

        ft_rotate = args.rotate_api_key
        if ft_rotate and ft_existing_key and not args.yes and not args.dry_run:
            if sys.stdin.isatty():
                log.warning(
                    "  --rotate-api-key will REPLACE the WXD_API_KEY currently in .env.\n"
                    "  The old key stops working immediately for every holder: "
                    "Metabase, OpenMetadata, the MCP servers, other checkouts."
                )
                answer = input("  Replace the existing API key? [y/N]: ").strip().lower()
                if answer not in {"y", "yes"}:
                    log.info("  Keeping the existing API key.")
                    ft_rotate = False
            else:
                log.error(
                    "  --rotate-api-key needs confirmation but stdin is not a "
                    "terminal. Re-run with --yes to rotate non-interactively."
                )
                ft_rotate = False

        if not ft_host or not ft_auth_url:
            log.error(
                "  [fetch-tokens] WXD_CPD_HOST or WXD_CPD_AUTH_URL is not set — "
                "run without --fetch-tokens first to populate these values."
            )
        else:
            _ft_api_key, _ft_bearer = _cpd_fetch_tokens(
                cpd_host=ft_host,
                auth_url=ft_auth_url,
                username=ft_username,
                password=ft_password,
                cert_path=cert_path,
                dry_run=args.dry_run,
                existing_api_key=ft_existing_key,
                rotate_api_key=ft_rotate,
            )
            # Only count as "fetched" when we actually obtained at least one token.
            # A full failure (both None) should still show the missing-secrets warning.
            if _ft_api_key or _ft_bearer:
                tokens_fetched = True
                # force=True: these are freshly authenticated, verified-live
                # values — write them even if .env already has a (possibly
                # stale/expired) value. S() can't be used here: it calls
                # _set() without force, which would silently no-op exactly
                # this write (see _set()'s docstring).
                if _ft_api_key:
                    _set(proposed, "WXD_API_KEY", _ft_api_key, ow, force=True)
                if _ft_bearer:
                    _set(proposed, "WXD_SPARK_BEARER_TOKEN", _ft_bearer, ow, force=True)

            # Engines: one rule, one writer (build_presto_json.select_engine). When step 1 had
            # no credential to run the builder with, run it now with the key just obtained and
            # take the engine values from the files it writes — never a second, different pick.
            if (_ft_api_key and not _build_attempted and not args.dry_run
                    and presto_path == DEFAULT_PRESTO_JSON and not args.spark_json):
                if _run_builder({"WXD_CPD_HOST": ft_host, "WXD_API_KEY": _ft_api_key}):
                    _apply_connection_files(proposed, cert_path)

    # ------------------------------------------------------------------
    #  Dry-run: show diff and exit without writing.
    # ------------------------------------------------------------------
    # A run that was asked to fetch tokens and ends without a working API key has failed:
    # upload / ingest / dbt would only fail later, far from the cause (exit 4 below).
    no_key = bool(args.fetch_tokens and not args.dry_run and not _ft_api_key)
    if token_step is not None:
        if not no_key:
            token_step.ok()
        else:
            token_step.fail("no working WXD_API_KEY obtained")

    if _ensure_om_secrets(proposed):
        progress.detail(SRC, "generated OM_FERNET_KEY (OpenMetadata secret-encryption key)", "OK")

    if args.dry_run:
        progress.detail(SRC, "dry run — no files will be written", "DRY")
        _print_diff(env, proposed)
        return 0

    # ------------------------------------------------------------------
    #  Write .env
    # ------------------------------------------------------------------
    written: dict[str, str] = {
        k: v for k, v in proposed.items()
        if env.get(k) != v
    }
    _write_env(env_path, items, proposed, backup=not args.no_backup)
    progress.detail(SRC, f"wrote {_relative(env_path)}", "OK")

    # ------------------------------------------------------------------
    #  Report missing secrets (suppressed when --fetch-tokens succeeded)
    # ------------------------------------------------------------------
    if tokens_fetched and not no_key:
        missing_secrets: list[str] = []
    else:
        missing_secrets = [
            k for k in _PROTECTED_SECRETS
            if not proposed.get(k) or _is_placeholder(proposed.get(k, ""))
        ]

    _print_summary(
        written,
        skipped=[k for k in env if env[k] == proposed.get(k, "") and k not in written],
        missing_secrets=missing_secrets,
    )
    progress.summary(SRC, [
        ("Env file", _relative(env_path)),
        ("Written", f"{len(written)} value(s)"),
        ("Missing", ", ".join(missing_secrets) if missing_secrets
                    else ("WXD_API_KEY (does not authenticate)" if no_key else "(none)")),
    ], ok=not missing_secrets and not no_key)

    if no_key:
        log.error(
            "no working WXD_API_KEY: the CPD login as %s on %s failed or returned no key — check "
            "WXD_CPD_PASSWORD and WXD_CPD_HOST / WXD_CPD_AUTH_URL in .env.\n"
            "  Re-run: bin/demo setup --skip-pip   ·   keep .env without the cluster: "
            "bin/demo setup --no-fetch-tokens",
            proposed.get("WXD_CPD_USERNAME", "cpadmin"), proposed.get("WXD_CPD_HOST") or "(no host)",
        )
        return 4
    return 0


if __name__ == "__main__":
    sys.exit(main())
