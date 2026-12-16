#!/usr/bin/env python3
# -----------------------------------------------------------------------------
#  manta_data_lineage_scan.py — DataStage native Manta lineage scan
#
#  IMPLEMENTATION BASIS
#  --------------------
#  Follows the IBM CPD 5.3 docs exactly:
#  https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x?topic=import-datastage-cloud-pak-data-lineage-configuration
#
#  TWO MDI RUNS — DIFFERENT SOURCES, DIFFERENT SCOPES
#  ---------------------------------------------------
#  This project uses TWO metadata import paths that are COMPLETELY INDEPENDENT:
#
#   1. Presto / dbt lineage  (scripts/governance/provision_cpd_catalog.py)
#      import_type : "metadata"
#      scope       : /iceberg_data/dbt_lh_03_silver  +  /iceberg_data/dbt_lh_04_gold
#      Lineage     : OpenLineage events emitted by emit_openlineage.py after
#                    each dbt run.  The MDI only creates catalog Table assets;
#                    lineage edges come from the OpenLineage push.
#
#   2. DataStage native lineage  (THIS file)
#      import_type : "lineage"
#      unified_lineage: true
#      scope.paths : ["Manufacturing Lakehouse/<flow-name>"]
#                    — project/flow regex format, NOT a Presto catalog path.
#      source      : IBM DataStage for Cloud Pak for Data connector
#                    (datasource_type 0c03e1d5-…)
#      Lineage     : pulled from DataStage flow definitions + job-run logs
#                    by Manta's native DataStage scanner.  No OpenLineage
#                    events are involved.
#
#  DO NOT mix these up: a Presto-style path (/iceberg_data/...) in a lineage
#  MDI produces no output; a DataStage-style path in a metadata MDI 400s with
#  "paths is required".  The scope format is connector-specific.
#
#  The doc prescribes three artefacts, then a job run:
#
#    Step 1 — Connection (IBM DataStage for Cloud Pak for Data)
#             datasource_type: "0c03e1d5-e626-4df0-588a-9e845a1ec8a2"
#             Required fields per doc:
#               host            — CPD API gateway hostname (NOT the PX-runtime)
#               port            — 443 (HTTPS)
#               deployment_type — "on_prem"  (CPD Software)
#               username        — CPD username
#               password        — CPD LOGIN PASSWORD (not API key!)
#               ssl_certificate — CA cert PEM (required by doc when DataStage
#                                 is on the same cluster)
#
#  ⚠  CRITICAL: password MUST be the CPD user's login password (WXD_CPD_PASSWORD),
#               NOT the API key (WXD_API_KEY).
#
#  The Manta DataStage extractor (NextGenExtractor) authenticates against the
#  CPD DataStage API by calling:
#    POST /icp4d-api/v1/authorize  {"username": <user>, "password": <password>}
#  This endpoint accepts ONLY actual login passwords in the "password" field.
#  Passing an API key there returns HTTP 401 → empty token →
#    DATA_STAGE_EXTRACTION_ERRORS DATA_STAGE_EXTRACTION_FAILED_EMPTY_TOKEN
#
#  This cluster runs LDAP (389ds) + OIDC (authentik) as identity providers.
#  The cpadmin account is managed via LDAP.  Its CPD login password is stored
#  in .env as WXD_CPD_PASSWORD.  The API key (WXD_API_KEY) is a separate
#  ZenApiKey credential used for REST calls — not for CPD native password auth.
#
#  Verified 2026-09-30:
#    POST /icp4d-api/v1/authorize {"username":"cpadmin","api_key":"..."}  → 200 ✓
#    POST /icp4d-api/v1/authorize {"username":"cpadmin","password":"...api_key..."} → 401 ✗
#    POST /icp4d-api/v1/authorize {"username":"cpadmin","password":"<password>"}  → 200 ✓
#
#    Step 2 — Data Source Definition (DSD)
#             type: IBM DataStage for Cloud Pak for Data
#             endpoint: { host, port=443 }  — must match the connection host:port
#             The DSD already exists as "Manufacturing Lakehouse - DataStage Native
#             Lineage (probe)" (915d76b4).  We re-use it.
#
#    Step 3 — Metadata import  (import_type="lineage", unified_lineage=true)
#             connection_id → the connection from Step 1
#             dsd_id        → the DSD from Step 2          ← KEY DIFFERENCE
#             scope         → project/flow regex (or "/" for all)
#             advanced options per doc:
#               analyze_job_runs:          true   (include job-run lineage)
#               analyze_jobs_separately:   true   (one result per job)
#               analyze_flows_without_jobs: true  (also analyse design-time)
#               job_run_since:            "1970-01-01T00:00:00Z"  (all runs)
#
#    Step 4 — Run the MDI job via POST /v2/jobs/{job_id}/runs and poll
#             (NOT via POST /gov_lineage/v2/scan_executions — that route
#             is the internal scanner-service trigger and suffers the
#             getDatasourceDefinitionInfo() null bug on this CPD build)
#
#  WHY WE SWITCHED FROM scan_executions TO /v2/jobs/{id}/runs
#  -----------------------------------------------------------
#  Previous attempts used POST /gov_lineage/v2/scan_executions with
#  import_type="lineage" + unified_lineage=true.  That fails HTTP 500 on
#  this cluster for ALL lineage paths (Presto and DataStage alike) with:
#
#    "Cannot invoke DatasourceDefinitionInfoHolder.dataSourceAssetId()
#     because getDatasourceDefinitionInfo() is null"
#
#  The IBM docs page for DataStage lineage configuration never mentions
#  scan_executions.  It shows:
#    1. Create connection + DSD
#    2. Create metadata import with import_type="lineage"
#    3. Run via the MDI's own job  (POST /v2/jobs/{job_id}/runs)
#
#  The MDI job path goes through a different WKC code path that does NOT
#  need getDatasourceDefinitionInfo() to be populated at trigger time —
#  it resolves the DSD through the connection_id in the MDI body instead.
#  This is why we explicitly pass dsd_id in the MDI body.
#
#  KEY ADDITION: dsd_id in MDI body
#  ---------------------------------
#  The old MDI did NOT include dsd_id.  The IBM docs page says:
#    "Data source definition is required when you import lineage metadata."
#  Passing the existing DSD (915d76b4) directly in the MDI body (field
#  data_source_definition_id) means WKC can resolve DSD without the
#  scan_executions internal lookup that was null-pointering.
#
#  Usage
#  -----
#    python3 scripts/datastage/manta_data_lineage_scan.py
#    python3 scripts/datastage/manta_data_lineage_scan.py --dry-run
#    python3 scripts/datastage/manta_data_lineage_scan.py --status
#    python3 scripts/datastage/manta_data_lineage_scan.py --force-recreate
#
#  Called by: bin/demo datastage-native-scan
# -----------------------------------------------------------------------------
from __future__ import annotations

import argparse
import base64
import json
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))

from lib import tls  # noqa: E402

tls.init()   # one trust store; must run before requests/urllib3 are imported

import requests  # noqa: E402
from dotenv import load_dotenv  # noqa: E402

load_dotenv(ROOT / ".env")

# ── Constants ─────────────────────────────────────────────────────────────────
# DEMO_NAME drives ALL human-visible names. Read from env; default matches
# prepare_env.py's default for a fresh deployment.
def _demo_name() -> str:
    return os.getenv("DEMO_NAME", "").strip() or "ibmas-lakehouse-demo"

# IDs that MUST be looked up at runtime via the API — never hardcoded here.
# The functions below are called once per run inside _resolve_ids().
PROJECT_ID      = None   # set by _resolve_ids() — looked up by name via API
PLATFORM_CAT_ID = None   # set by _resolve_ids() — from GET /v2/catalogs (ibm-global-catalog uid)
EXISTING_DSD_ID = None   # set by _resolve_ids() — found by DSD name, or None to create

# DataStage connector type id is a stable IBM constant (not a per-instance GUID)
# confirmed live 2026-09-18. If this ever changes the find_dsd() lookup by name
# will detect the mismatch and report it clearly.
DATASTAGE_DS_TYPE_ID = "0c03e1d5-e626-4df0-588a-9e845a1ec8a2"   # IBM DataStage for Cloud Pak for Data

# The DataStage project and flow we scan, derived from env vars so this script
# works on any DEMO_NAME without editing source.
# Format per IBM docs: "project_name_regex/flow_name_regex"
def _ds_project_name() -> str:
    return (os.getenv("WXD_DATASTAGE_PROJECT_NAME", "").strip()
            or os.getenv("WXD_CPD_PROJECT", "").strip()
            or "ibmas-dlh-medallion-project")

def _ds_flow_name() -> str:
    return f"{_demo_name()} - Silver Complaints Status Summary (DataStage flow)"

def _scope_include() -> str:
    return f"{_ds_project_name()}/{_ds_flow_name()}"

# All MDI / connection names derive from DEMO_NAME.
def _mdi_name() -> str:
    return f"{_demo_name()} - DataStage Lineage Import"

def _mdi_name_old() -> str:
    # Legacy name used before the DEMO_NAME refactor; cleaned on --force-recreate.
    return f"{_demo_name()} - DataStage Native Lineage (lineage scan)"

def _conn_name() -> str:
    return f"{_demo_name()} - DataStage Lineage Connection"

# String constants rebuilt once at script start and again in _resolve_ids()
# after dotenv loads the full .env values.
DS_PROJECT_NAME: str = ""
DS_FLOW_NAME:    str = ""
SCOPE_INCLUDE:   str = ""
MDI_NAME:        str = ""
MDI_NAME_OLD:    str = ""
CONN_NAME:       str = ""

def _build_lineage_names() -> None:
    global DS_PROJECT_NAME, DS_FLOW_NAME, SCOPE_INCLUDE, MDI_NAME, MDI_NAME_OLD, CONN_NAME
    DS_PROJECT_NAME = _ds_project_name()
    DS_FLOW_NAME    = _ds_flow_name()
    SCOPE_INCLUDE   = _scope_include()
    MDI_NAME        = _mdi_name()
    MDI_NAME_OLD    = _mdi_name_old()
    CONN_NAME       = _conn_name()

_build_lineage_names()

# CA cert path — doc requires SSL cert for CPD DataStage connection. The same
# bundle every other script trusts (scripts/lib/tls.py: WXD_SSL_VERIFY or certs/).
CA_CERT_PATH = tls.ca_file() or str(ROOT / "certs" / "watsonxdata-ca.pem")

POLL_SECS  = 8
POLL_MAX   = 75    # 10 min maximum

# Known failure fingerprint from the OLD scan_executions path — still report
# it clearly if somehow encountered via the new path.
_NULL_PTR_MSG  = "getDatasourceDefinitionInfo()"
_TERMINAL_STATES = {"completed", "failed", "canceled", "error", "completedwitherrors"}


# ── Auth ──────────────────────────────────────────────────────────────────────

def _env(key: str, default: str = "") -> str:
    return os.environ.get(key, default).strip()


def _zen_token() -> str:
    username = _env("WXD_CPD_USERNAME", "cpadmin")
    api_key  = _env("WXD_API_KEY")
    if not api_key:
        raise RuntimeError("WXD_API_KEY is not set in .env")
    return base64.b64encode(f"{username}:{api_key}".encode()).decode()


def _session() -> tuple[requests.Session, str]:
    """Return (session_with_auth_header, cpd_host)."""
    host  = _env("WXD_CPD_HOST")
    if not host:
        raise RuntimeError("WXD_CPD_HOST is not set in .env")
    token = _zen_token()
    s = requests.Session()
    # The session carries the durable API key, so it is verified like every other
    # call here (scripts/lib/tls.py); off only on an explicit WXD_SSL_VERIFY=false.
    s.verify = tls.verify(label="manta-scan")
    s.headers.update({
        "Authorization": f"ZenApiKey {token}",
        "Content-Type":  "application/json",
    })
    return s, host


def _ca_cert_pem() -> str:
    """Read the CA cert PEM.  Returns empty string if the file does not exist."""
    p = Path(CA_CERT_PATH)
    if p.exists():
        return p.read_text()
    return ""


# ── Step 1: ensure DataStage connection ──────────────────────────────────────

def _find_connection(s: requests.Session, host: str) -> str | None:
    """Return asset_id of existing DataStage lineage connection in project."""
    r = s.get(
        f"https://{host}/v2/connections",
        params={"project_id": PROJECT_ID, "limit": 50},
        timeout=20,
    )
    r.raise_for_status()
    for res in r.json().get("resources", []):
        name = (res.get("entity", {}).get("name")
                or res.get("metadata", {}).get("name", ""))
        if name == CONN_NAME:
            return res["metadata"]["asset_id"]
    return None


def _create_datastage_connection(
    s: requests.Session, host: str, dry_run: bool, force_recreate: bool
) -> str:
    """
    Create (or return existing) DataStage connection per IBM docs:
    - deployment_type: on_prem          (CPD Software)
    - host: CPD API gateway             (NOT the PX-runtime)
    - port: 443
    - username + password (API key)
    - ssl_certificate: CA PEM           (required by doc)
    """
    existing = _find_connection(s, host)
    if existing and not force_recreate:
        print(f"  ✓ DataStage connection already exists: {existing}")
        return existing
    if existing and force_recreate:
        print(f"  ↺ --force-recreate: deleting existing connection {existing}")
        if not dry_run:
            s.delete(
                f"https://{host}/v2/connections/{existing}",
                params={"project_id": PROJECT_ID},
                timeout=20,
            )

    ca_pem = _ca_cert_pem()
    if not ca_pem:
        print(f"  ⚠  CA cert not found at {CA_CERT_PATH} — proceeding without it")
        print(f"     (IBM docs require SSL cert for DataStage lineage connection)")

    # Per IBM docs: "IBM DataStage for Cloud Pak for Data connection" properties:
    #   host, port, deployment_type, username, password, ssl_certificate
    # deployment_type must be "on_prem" for CPD Software
    #
    # password MUST be WXD_CPD_PASSWORD (the real CPD login password), NOT the
    # API key.  The Manta extractor calls POST /icp4d-api/v1/authorize with
    # {"username":..., "password":...} — the CPD native-password path, which
    # rejects API keys with HTTP 401.  This cluster uses LDAP (389ds) + OIDC
    # (authentik) as identity providers; the API key (WXD_API_KEY) is a
    # ZenApiKey credential that only works via the "api_key" body field, not
    # the "password" field.  Verified 2026-09-30.
    cpd_password = _env("WXD_CPD_PASSWORD")
    if not cpd_password:
        raise RuntimeError(
            "WXD_CPD_PASSWORD is not set in .env — required for the DataStage "
            "lineage connection.  The Manta extractor authenticates via "
            "POST /icp4d-api/v1/authorize {username, password}, which requires "
            "the actual CPD login password, not the API key."
        )
    payload = {
        "name":            CONN_NAME,
        "description":     (
            "DataStage connection for native Manta lineage scan (IBM docs conformant). "
            "Uses username+password auth — required by the Manta NextGenExtractor "
            "which calls /icp4d-api/v1/authorize with the CPD login password, not the API key."
        ),
        "datasource_type": DATASTAGE_DS_TYPE_ID,
        "origin_country":  "de",
        "properties": {
            "host":             host,
            "port":             "443",
            "deployment_type":  "on_prem",
            "username":         _env("WXD_CPD_USERNAME", "cpadmin"),
            "password":         cpd_password,   # WXD_CPD_PASSWORD — NOT WXD_API_KEY
            **({"ssl_certificate": ca_pem} if ca_pem else {}),
        },
        "tags": ["datastage", "lineage", "native-scan"],
    }

    if dry_run:
        print(f"  [dry-run] would POST /v2/connections?project_id={PROJECT_ID}")
        print(f"            name={CONN_NAME}  host={host}  deployment_type=on_prem")
        print(f"            password=WXD_CPD_PASSWORD ({'set' if cpd_password else 'MISSING'})")
        print(f"            ssl_certificate={'present' if ca_pem else 'MISSING'}")
        return "dry-run-connection-id"

    r = s.post(
        f"https://{host}/v2/connections",
        params={"project_id": PROJECT_ID},
        json=payload,
        timeout=30,
    )
    if r.status_code in (200, 201):
        conn_id = r.json().get("metadata", {}).get("asset_id", "")
        print(f"  ✓ DataStage connection created: {conn_id}")
        return conn_id

    print(f"  ✗ Connection creation failed HTTP {r.status_code}: {r.text[:400]}")
    raise RuntimeError(f"DataStage connection create failed: HTTP {r.status_code}")


# ── Step 2: verify DSD ────────────────────────────────────────────────────────

def _verify_dsd(s: requests.Session, host: str) -> None:
    """
    Confirm the existing DataStage DSD is still present and has endpoints.

    DSDs are generic CAMS assets of type ibm_data_source stored in the Platform
    assets catalog.  /v2/data_source_definitions/{id} does NOT exist on this CPD
    build (404).  The correct read path is /v2/assets/{id}?catalog_id=<platform>.
    """
    r = s.get(
        f"https://{host}/v2/assets/{EXISTING_DSD_ID}",
        params={"catalog_id": PLATFORM_CAT_ID},
        timeout=20,
    )
    if r.status_code == 200:
        entity = r.json().get("entity", {})
        name   = r.json().get("metadata", {}).get("name", "?")
        eps    = entity.get("ibm_data_source", {}).get("data_source_endpoints", {}).get("values", [])
        print(f"  ✓ DataStage DSD confirmed: {name!r} ({EXISTING_DSD_ID})")
        print(f"    Endpoints: {[e.get('host','?') + ':' + str(e.get('port','?')) for e in eps]}")
    elif r.status_code == 404:
        print(f"  ✗ DSD {EXISTING_DSD_ID} not found in Platform assets catalog")
        print(f"    (this scan creates it when missing — re-run: bin/demo datastage-native-scan)")
        raise RuntimeError("DataStage DSD is missing")
    else:
        print(f"  ⚠  DSD check returned HTTP {r.status_code} — continuing anyway")


def _dsd_name() -> str:
    # One definition for this scan, the DataStage demo, `catalog --drop` and reset.
    from lib.names import datastage_probe_dsd_name
    return datastage_probe_dsd_name()


def _datastage_internal_host() -> str:
    """The project's DataStage px-runtime service, in-cluster (no discovery API)."""
    ds = (os.getenv("WXD_DATASTAGE_PROJECT_NAME", "").strip()
          or os.getenv("WXD_CPD_PROJECT", "").strip() or "ibmas-dlh-medallion-project")
    ns = os.getenv("WXD_OPENSHIFT_NAMESPACE", "cpd-instance").strip()
    return f"{ds}-ibm-datastage-px-runtime.{ns}.svc.cluster.local"


def _ensure_dsd(s: requests.Session, host: str, dry_run: bool) -> str | None:
    """Adopt the DataStage DSD by name, or create it — nothing else does.

    `bin/demo catalog` only creates the Presto DSD, so on a fresh cluster this
    one never existed and the scan failed with a remedy that did not help.
    Same shape as provision_cpd_catalog.ensure_data_source_definition(): a
    generic `ibm_data_source` asset in the Platform assets catalog, the CPD
    gateway (what the doc-conformant lineage import dials) plus the internal
    px-runtime endpoint. A create that answers 2xx is read back by name, since
    the asset id is what the MDI needs.
    """
    global EXISTING_DSD_ID
    if EXISTING_DSD_ID:
        return EXISTING_DSD_ID
    name = _dsd_name()
    if dry_run:
        print(f"  [dry-run] would create DSD {name!r} in catalog {PLATFORM_CAT_ID}")
        return None
    payload = {
        "metadata": {
            "name": name,
            # [owner:<DEMO_NAME>] — provision_cpd_catalog.owner_marker(): `catalog --drop`
            # deletes this DSD only when it carries the marker (or the text before it).
            "description": "DataStage endpoints for the native Manta lineage scan "
                           "(created by manta_data_lineage_scan.py). "
                           f"[owner:{_demo_name()}]",
            "asset_type": "ibm_data_source",
            "origin_country": "us",
            "rov": {"mode": 0},
        },
        "entity": {"ibm_data_source": {
            "data_source_state": "ACTIVE",
            "data_source_type_id": DATASTAGE_DS_TYPE_ID,
            "data_source_endpoints": {"values": [
                {"host": host, "port": 443, "physical_collection": "ibm-datastage-cpd"},
                {"host": _datastage_internal_host(), "port": 443,
                 "physical_collection": "ibm-datastage-cpd"},
            ]},
        }},
    }
    r = s.post(f"https://{host}/v2/assets", params={"catalog_id": PLATFORM_CAT_ID},
               json=payload, timeout=30)
    if r.status_code not in (200, 201):
        print(f"  ✗ DSD create failed HTTP {r.status_code}: {r.text[:300]}")
        raise RuntimeError("DataStage DSD could not be created")
    EXISTING_DSD_ID = (r.json().get("metadata") or {}).get("asset_id")
    print(f"  ✓ DataStage DSD created: {name!r} ({EXISTING_DSD_ID})")
    return EXISTING_DSD_ID


# ── Step 3: ensure lineage MDI with dsd_id ────────────────────────────────────

def _find_mdi(s: requests.Session, host: str, name: str = MDI_NAME) -> str | None:
    """Return asset_id of an existing MDI matching *name* in the project."""
    r = s.post(
        f"https://{host}/v2/asset_types/metadata_import/search",
        params={"project_id": PROJECT_ID},
        json={"query": "*:*", "limit": 50},
        timeout=20,
    )
    for a in r.json().get("results", []):
        meta = a.get("metadata", {})
        if meta.get("name") == name:
            return meta["asset_id"]
    return None


def _delete_mdi_if_exists(s: requests.Session, host: str, name: str) -> None:
    """Delete an MDI by name if it exists — used for cleanup on --force-recreate."""
    aid = _find_mdi(s, host, name)
    if aid:
        r = s.delete(
            f"https://{host}/v2/assets/{aid}",
            params={"project_id": PROJECT_ID},
            timeout=20,
        )
        if r.status_code in (200, 204):
            print(f"  ↺ deleted stale MDI {name!r}  ({aid})")
        else:
            print(f"  ⚠  could not delete MDI {name!r} ({aid}) — HTTP {r.status_code}: {r.text[:150]}")


def _create_lineage_mdi(
    s: requests.Session,
    host: str,
    conn_id: str,
    dry_run: bool,
    force_recreate: bool,
) -> tuple[str, str]:
    """
    Create (or return existing) lineage-type MDI, returning (mdi_id, job_id).

    Payload shape is taken verbatim from a manually-created MDI that reached
    the datastagecpdExtractorStep (verified 2026-09-30): 'test metadata import
    datastage lineage' (asset 056ff396-8053-4755-8c40-23c40ee256e4).  The
    previous guessed payload was missing many fields that the UI sends; this
    one mirrors the stored entity exactly.

    Key differences vs. the old payload:
    - scanner / datasource_definition_info  — tells WKC which Manta plugin to use
    - data_source_asset_id  — the REAL field name (data_source_definition_id
      was silently dropped; this field IS persisted, confirmed by readback)
    - scope_lineage   — second scope block required by the DataStage scanner
    - import_options.imported_asset_types = ["data_integration_job"]
    - extraction_info, reimport_options, file_configuration
    - advanced_lineage_option  (different key names than old 'advanced_options')
    - lineage_scanning_phases
    """
    existing = _find_mdi(s, host)
    if existing and not force_recreate:
        # Read back the job_id for the existing MDI
        r = s.get(
            f"https://{host}/v2/assets/{existing}",
            params={"project_id": PROJECT_ID},
            timeout=20,
        )
        job_id = ""
        if r.status_code == 200:
            job_id = (r.json()
                      .get("entity", {})
                      .get("metadata_import", {})
                      .get("job_id", ""))
        print(f"  ✓ Lineage MDI already exists: {existing}  job_id={job_id or '?'}")
        return existing, job_id

    if force_recreate:
        # Clean up current canonical name AND the legacy MDI from the old attempt
        for stale_name in (MDI_NAME, MDI_NAME_OLD):
            _delete_mdi_if_exists(s, host, stale_name)

    # Payload mirrors the manually-created MDI 'test metadata import datastage
    # lineage' (056ff396) exactly — every field the UI sends, in order.
    # The old guessed payload used 'data_source_definition_id' (silently dropped)
    # and 'advanced_options' (wrong key); this uses the real stored field names.
    payload = {
        "name":        MDI_NAME,
        "description": (
            "Native DataStage lineage import per IBM CPD 5.3 docs. "
            "Payload mirrors manually-created MDI 056ff396 (2026-09-30). "
            f"scope={SCOPE_INCLUDE!r}"
        ),
        "import_type":    "lineage",
        "unified_lineage": True,
        "connection_id":  conn_id,
        # scanner — which Manta plugin handles this MDI
        "scanner": "IBM DataStage for Cloud Pak for Data",
        # data_source_asset_id — the field the UI actually stores (NOT
        # data_source_definition_id, which is silently dropped on this build)
        "data_source_asset_id": EXISTING_DSD_ID,
        # datasource_definition_info — redundant with the above, but both
        # are present in the manually-created MDI; send both to be safe
        "datasource_definition_info": {
            "scanner":              "IBM DataStage for Cloud Pak for Data",
            "technology":           "IBM DataStage for Cloud Pak for Data",
            "data_source_asset_id": EXISTING_DSD_ID,
        },
        # scope: project/flow regex (NOT Presto catalog path /iceberg_data/…)
        # IBM docs call this 'scope.include' but the API field is 'paths'.
        "scope": {
            "paths": [SCOPE_INCLUDE],
        },
        # scope_lineage — second scope block; present in UI-created MDI
        "scope_lineage": {
            "paths": [SCOPE_INCLUDE],
        },
        # import_options — must include imported_asset_types=["data_integration_job"]
        # so the scanner knows to look for DataStage flows
        "import_options": {
            "exclude_views":                        False,
            "exclude_tables":                       False,
            "include_foreign_key":                  False,
            "include_primary_key":                  False,
            "imported_asset_types":                 ["data_integration_job"],
            "import_incremental_changes_only":      False,
            "metadata_from_catalog_table_only":     False,
            "include_asset_lifecycle_timestamps":   False,
        },
        # extraction_info — direct connection (no external agent / Manta agent)
        "extraction_info": {
            "external_agent":  "",
            "connection_type": "direct",
        },
        # reimport_options — what to do when re-running against existing assets
        "reimport_options": {
            "update_name":                    True,
            "update_description":             True,
            "update_column_descriptions":     True,
            "delete_when_deleted_at_source":  False,
            "delete_when_removed_from_scope": False,
        },
        # file_configuration — required by the DataStage scanner even for DB imports
        "file_configuration": {
            "encoding":                    "UTF-8",
            "replacements":                [],
            "enable_replacement":          "false",
            "placeholders_are_expressions": "false",
        },
        # advanced_lineage_option — NOTE: different key names than 'advanced_options'
        # (the old payload used 'advanced_options' which was ignored)
        # https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x?topic=import-datastage-cloud-pak-data-lineage-configuration
        "advanced_lineage_option": {
            "value_files":              "",
            "analysis_timeout":         60,
            "analyze_job_runs":         True,
            "analysis_edge_limit":      2500,
            "enable_oracle_proxy":      True,
            "performance_profile":      "Complete",
            "analyze_job_runs_since":   "",
            "analyze_jobs_separately":  True,
            "analyze_flows_without_jobs": True,
        },
        # lineage_scanning_phases — controls which Manta scan phases run
        "lineage_scanning_phases": [
            "extraction_of_transformations",
            "processing_of_all_inputs",
        ],
        "tags": ["datastage", "lineage", "native-scan"],
    }

    if dry_run:
        print(f"  [dry-run] would POST /v2/metadata_imports?project_id={PROJECT_ID}&create_job=true")
        print(f"            name={MDI_NAME}")
        print(f"            connection_id={conn_id}")
        print(f"            scanner=IBM DataStage for Cloud Pak for Data")
        print(f"            data_source_asset_id={EXISTING_DSD_ID}")
        print(f"            scope.paths={[SCOPE_INCLUDE]}")
        return "dry-run-mdi-id", "dry-run-job-id"

    r = s.post(
        f"https://{host}/v2/metadata_imports",
        params={"project_id": PROJECT_ID, "create_job": "true"},
        json=payload,
        timeout=30,
    )
    if r.status_code in (200, 201):
        body   = r.json()
        mdi_id = body.get("metadata", {}).get("asset_id", "")
        job_id = body.get("entity", {}).get("metadata_import", {}).get("job_id", "")
        print(f"  ✓ Lineage MDI created: {mdi_id}  job_id={job_id or '(reading back)'}")
        if not job_id:
            # Read back asset to get job_id
            rb = s.get(
                f"https://{host}/v2/assets/{mdi_id}",
                params={"project_id": PROJECT_ID},
                timeout=20,
            )
            if rb.status_code == 200:
                job_id = (rb.json()
                          .get("entity", {})
                          .get("metadata_import", {})
                          .get("job_id", ""))
                if job_id:
                    print(f"    job_id (readback): {job_id}")
        return mdi_id, job_id

    print(f"  ✗ Lineage MDI creation failed HTTP {r.status_code}: {r.text[:400]}")
    raise RuntimeError(f"Lineage MDI create failed: HTTP {r.status_code}")


# ── Step 4: run the MDI job ───────────────────────────────────────────────────

def _latest_run_id(s: requests.Session, host: str, job_id: str) -> str | None:
    """Return the run_id of the most recent run for job_id, or None."""
    r = s.get(
        f"https://{host}/v2/jobs/{job_id}/runs",
        params={"project_id": PROJECT_ID, "limit": 1},
        timeout=20,
    )
    runs = r.json().get("results", [])
    if runs:
        return runs[0].get("metadata", {}).get("asset_id")
    return None


def _run_mdi_job(
    s: requests.Session, host: str, job_id: str, dry_run: bool
) -> str | None:
    """
    Trigger POST /v2/jobs/{job_id}/runs to start the lineage import.
    Returns the run_id, or None on failure / dry-run.

    NOTE: A freshly-created MDI auto-starts one run immediately.  If that
    auto-run is still in a terminal state when we POST here, the API returns
    HTTP 403 "already in one of the finished states".  In that case we read
    the latest run back and proceed directly to polling — the result IS the
    auto-run that completed at MDI creation time, and it already holds the
    final state we need to report.
    """
    if dry_run:
        print(f"  [dry-run] would POST /v2/jobs/{job_id}/runs?project_id={PROJECT_ID}")
        return None

    if not job_id:
        print("  ✗ No job_id — cannot start MDI run.  Check MDI creation succeeded.")
        return None

    r = s.post(
        f"https://{host}/v2/jobs/{job_id}/runs",
        params={"project_id": PROJECT_ID},
        json={"job_run": {}},
        timeout=30,
    )
    print(f"  POST /v2/jobs/{job_id}/runs → HTTP {r.status_code}")

    if r.status_code in (200, 201, 202):
        body = r.json()
        # run_id lives in href: .../runs/<run_id>
        href   = body.get("href", "")
        run_id = href.rstrip("/").split("/")[-1] if href else body.get("metadata", {}).get("asset_id", "")
        if not run_id:
            run_id = body.get("entity", {}).get("job_run", {}).get("run_id", "")
        print(f"  ✓ MDI job run started: {run_id}")
        return run_id

    if r.status_code == 403 and "finished states" in r.text:
        # MDI auto-started at creation time; read back the existing run.
        run_id = _latest_run_id(s, host, job_id)
        if run_id:
            print(f"  ↩  auto-run already present: {run_id} — reading its state")
            return run_id
        print("  ✗ 403 finished-state and no existing run found")
        return None

    body = r.text
    print(f"  ✗ MDI job run trigger failed: {body[:600]}")

    if _NULL_PTR_MSG in body:
        _print_null_ptr_diagnosis()
    return None


# ── Step 5: poll run state ────────────────────────────────────────────────────

def _poll_run(
    s: requests.Session, host: str, job_id: str, run_id: str
) -> str:
    """Poll GET /v2/jobs/{job_id}/runs/{run_id} until terminal state."""
    for _ in range(POLL_MAX):
        r = s.get(
            f"https://{host}/v2/jobs/{job_id}/runs/{run_id}",
            params={"project_id": PROJECT_ID},
            timeout=20,
        )
        if r.status_code != 200:
            print(f"  poll error HTTP {r.status_code}: {r.text[:200]}")
            return "poll_error"

        d    = r.json()
        # State lives at entity.job_run.state per IKC API
        state = (d.get("entity", {})
                  .get("job_run", {})
                  .get("state", d.get("state", "unknown"))).lower()
        print(f"  run {run_id[:8]}… state={state}")

        if state in _TERMINAL_STATES:
            if state == "completed":
                print(f"  ✓ MDI run COMPLETED — DataStage native lineage is in the graph")
                print(f"    View: https://{_env('WXD_CPD_HOST')}/lineage?context=cpd")
            elif state == "completedwitherrors":
                print(f"  ⚠  MDI run CompletedWithErrors — lineage partial, check logs")
                _print_run_log_hint(host, job_id, run_id)
            else:
                print(f"  ✗ MDI run ended with state={state}")
                # Check whether the run's own error payload contains the known null-ptr
                err_json = d.get("entity", {}).get("job_run", {}).get("configuration", {})
                err_text = str(err_json)
                if _NULL_PTR_MSG in err_text:
                    _print_null_ptr_diagnosis()
                else:
                    _print_run_log_hint(host, job_id, run_id)
            return state

        time.sleep(POLL_SECS)

    print(f"  timed out after {POLL_MAX * POLL_SECS}s — run still in progress")
    return "timeout"


def _print_run_log_hint(host: str, job_id: str, run_id: str) -> None:
    print(f"    Log: GET https://{host}/v2/jobs/{job_id}/runs/{run_id}/logs"
          f"?project_id={PROJECT_ID}")


def _print_null_ptr_diagnosis() -> None:
    print()
    print("  ╔══════════════════════════════════════════════════════════════╗")
    print("  ║  WKC error: getDatasourceDefinitionInfo() null               ║")
    print("  ║                                                              ║")
    print("  ║  This means the new payload (which now includes scanner,    ║")
    print("  ║  data_source_asset_id, datasource_definition_info) was      ║")
    print("  ║  still not enough for WKC to resolve the DSD at run time.   ║")
    print("  ║                                                              ║")
    print("  ║  If you are seeing this with the new payload, the MDI's    ║")
    print("  ║  stored asset no longer has data_source_asset_id — confirm  ║")
    print("  ║  by reading GET /v2/assets/{mdi_id}?project_id=...          ║")
    print("  ║  and checking entity.metadata_import.data_source_asset_id. ║")
    print("  ║                                                              ║")
    print("  ║  Ref: https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x ║")
    print("  ║   ?topic=import-datastage-cloud-pak-data-lineage-configuration║")
    print("  ║                                                              ║")
    print("  ║  Workaround (active): bin/demo datastage-demo produces      ║")
    print("  ║    bronze_babtec_complaints → [OL Job] → silver_babtec_complaints… ║")
    print("  ║  via emit_datastage_lineage.py (OpenLineage push path).     ║")
    print("  ╚══════════════════════════════════════════════════════════════╝")


# ── Status-only path ──────────────────────────────────────────────────────────

def _show_status(s: requests.Session, host: str) -> None:
    print("=== Existing MDI jobs in project ===")
    r = s.get(
        f"https://{host}/v2/jobs",
        params={"project_id": PROJECT_ID, "limit": 50},
        timeout=20,
    )
    jobs = r.json().get("results", [])
    # Job name lives in metadata.name, not entity.job.name (entity.job has no name key)
    ds_jobs = [j for j in jobs
               if any(kw in j.get("metadata", {}).get("name", "").lower()
                      for kw in ("lineage", "datastage", "native scan", "manta"))]
    if not ds_jobs:
        print("  (no lineage/datastage jobs found)")
    for j in ds_jobs:
        name  = j.get("metadata", {}).get("name", "?")
        jid   = j.get("metadata", {}).get("asset_id", "?")
        print(f"  {jid[:8]}…  {name}")

        # Fetch latest run
        rr = s.get(
            f"https://{host}/v2/jobs/{jid}/runs",
            params={"project_id": PROJECT_ID, "limit": 1},
            timeout=20,
        )
        runs = rr.json().get("results", [])
        if runs:
            run    = runs[0]
            state  = (run.get("entity", {})
                         .get("job_run", {})
                         .get("state", "?"))
            run_id = run.get("metadata", {}).get("asset_id", "?")
            ts     = run.get("metadata", {}).get("created_at", "?")[:19]
            print(f"    latest run: {run_id[:8]}…  state={state}  created={ts}")
        else:
            print(f"    (no runs yet)")


# ── Main ──────────────────────────────────────────────────────────────────────

def _resolve_runtime_ids(s: requests.Session, host: str) -> None:
    """Look up PROJECT_ID, PLATFORM_CAT_ID and EXISTING_DSD_ID via API.

    Called once at the start of run() after authentication so that no static
    GUIDs need to be stored in this file.

    PROJECT_ID      — found by name (WXD_DATASTAGE_PROJECT_NAME / WXD_CPD_PROJECT) via GET /v2/projects
    PLATFORM_CAT_ID — always ibm-global-catalog; found by uid via GET /v2/catalogs
    EXISTING_DSD_ID — found by DSD_NAME if it already exists; None triggers a create
    """
    global PROJECT_ID, PLATFORM_CAT_ID, EXISTING_DSD_ID

    _build_lineage_names()

    # ── Project ID ────────────────────────────────────────────────────────────
    # Optional override; otherwise resolved by name below.
    PROJECT_ID = os.getenv("WXD_DATASTAGE_PROJECT_ID", "").strip() or PROJECT_ID
    r = s.get(f"https://{host}/v2/projects", params={"limit": 100}, timeout=30)
    r.raise_for_status()
    for p in ([] if PROJECT_ID else r.json().get("resources", [])):
        if p.get("entity", {}).get("name") == DS_PROJECT_NAME:
            PROJECT_ID = p["metadata"]["guid"]
            break
    if not PROJECT_ID:
        raise RuntimeError(
            f"Project '{DS_PROJECT_NAME}' not found — run 'bin/demo catalog' first."
        )
    print(f"  project:  {PROJECT_ID}  ({DS_PROJECT_NAME})")

    # ── Platform catalog ID ───────────────────────────────────────────────────
    rc = s.get(f"https://{host}/v2/catalogs", params={"limit": 100}, timeout=30)
    rc.raise_for_status()
    for c in (rc.json().get("catalogs") or rc.json().get("resources") or []):
        if c.get("entity", {}).get("uid") == "ibm-global-catalog":
            PLATFORM_CAT_ID = c["metadata"]["guid"]
            break
    if not PLATFORM_CAT_ID:
        raise RuntimeError("Platform assets catalog not found — IKC may not be initialised.")
    print(f"  platform: {PLATFORM_CAT_ID}  (Platform assets catalog)")

    # ── Existing DSD (optional — will be created if missing) ──────────────────
    dsd_name = _dsd_name()
    rd = s.post(
        f"https://{host}/v2/asset_types/ibm_data_source/search",
        params={"catalog_id": PLATFORM_CAT_ID},
        json={"query": "*:*"}, timeout=30,
    )
    if rd.status_code == 200:
        for a in rd.json().get("results", []):
            if a.get("metadata", {}).get("name") == dsd_name:
                EXISTING_DSD_ID = a["metadata"]["asset_id"]
                print(f"  dsd:      {EXISTING_DSD_ID}  ({dsd_name})")
                break
    if not EXISTING_DSD_ID:
        print(f"  dsd:      (not found — will be created as '{dsd_name}')")


def run(dry_run: bool = False, status_only: bool = False,
        force_recreate: bool = False) -> int:
    s, host = _session()
    _resolve_runtime_ids(s, host)

    if status_only:
        _show_status(s, host)
        return 0

    print("=== Native DataStage lineage scan (IBM CPD 5.3 docs conformant) ===")
    print(f"  project:  {PROJECT_ID}  ({DS_PROJECT_NAME})")
    print(f"  host:     {host}")
    print(f"  dsd:      {EXISTING_DSD_ID}  (IBM DataStage for Cloud Pak for Data)")
    print(f"  scope:    {SCOPE_INCLUDE!r}")
    print()

    # ── Step 1 ─────────────────────────────────────────────────────────────────
    print("── Step 1: DataStage connection (username+password+cert+deployment_type) ─")
    conn_id = _create_datastage_connection(s, host, dry_run, force_recreate)

    # ── Step 2 ─────────────────────────────────────────────────────────────────
    print("\n── Step 2: DataStage DSD (adopted by name, created if missing) ─────────")
    if not dry_run:
        _ensure_dsd(s, host, dry_run)
        _verify_dsd(s, host)
    elif EXISTING_DSD_ID:
        print(f"  [dry-run] would verify DSD {EXISTING_DSD_ID}")
    else:
        _ensure_dsd(s, host, dry_run)

    # ── Step 3 ─────────────────────────────────────────────────────────────────
    print("\n── Step 3: Lineage MDI (with explicit dsd_id + advanced_options) ───────")
    mdi_id, job_id = _create_lineage_mdi(s, host, conn_id, dry_run, force_recreate)

    # ── Step 4 ─────────────────────────────────────────────────────────────────
    print("\n── Step 4: Run MDI job via POST /v2/jobs/{id}/runs ─────────────────────")
    run_id = _run_mdi_job(s, host, job_id, dry_run)
    if run_id is None:
        return 0 if dry_run else 1

    # ── Step 5 ─────────────────────────────────────────────────────────────────
    print("\n── Step 5: Poll run state ───────────────────────────────────────────────")
    state = _poll_run(s, host, job_id, run_id)
    return 0 if state in {"completed", "completedwitherrors"} else 1


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "DataStage native Manta lineage scan — IBM CPD 5.3 docs conformant.\n"
            "Ref: https://www.ibm.com/docs/en/cloud-paks/cp-data/5.3.x"
            "?topic=import-datastage-cloud-pak-data-lineage-configuration\n\n"
            "Creates: DataStage connection (on_prem, username+password+cert) +\n"
            "  lineage MDI (import_type=lineage, scope.paths=project/flow,\n"
            "  data_source_definition_id explicit, advanced_options)\n"
            "then runs via POST /v2/jobs/{id}/runs (NOT scan_executions).\n\n"
            "This is INDEPENDENT of the Presto metadata MDI and OpenLineage\n"
            "events — see the file header for the full two-path architecture."
        )
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="Print what would be done without making any changes.",
    )
    parser.add_argument(
        "--status", action="store_true",
        help="List existing lineage/DataStage jobs and their latest run state.",
    )
    parser.add_argument(
        "--force-recreate", action="store_true",
        help="Delete and recreate the connection and MDI even if they already exist.",
    )
    args = parser.parse_args()
    sys.exit(run(dry_run=args.dry_run, status_only=args.status,
                 force_recreate=args.force_recreate))


if __name__ == "__main__":
    try:
        main()
    except requests.exceptions.RequestException as exc:     # TLS / network: a line, not a traceback
        from lib import tls as _tls
        print(f"\n [FAIL] {_tls.explain(exc)}\n", file=sys.stderr)
        sys.exit(1)
