#!/usr/bin/env python3
# -----------------------------------------------------------------------------
#  create_complaints_status_summary_flow.py — DataStage lineage-combining demo
#
#  Location  : scripts/datastage/create_complaints_status_summary_flow.py
#  Project   : IBM Medallion Lakehouse IKC — optional DataStage lineage demo
#
#  WHAT THIS BUILDS, AND WHERE ITS LINEAGE STANDS
#  ----------------------------------------------
#  bronze_babtec_complaints (dbt-built) is read by a REAL IBM DataStage flow — not
#  dbt — which does a GROUP BY aggregation and writes a new small table,
#  <WXD_SCHEMA>_03_silver.silver_complaints_status_summary (silver, not bronze:
#  aggregation is business logic). The target node's table_action is "replace"
#  (verified live against the compile endpoint — append/create/replace/
#  truncate are accepted, overwrite/create_replace are not) — creates the table
#  if it doesn't exist yet, overwrites it if it does, one action, no separate
#  pre-flow table-reset step. Verified with real queried data (see --verify).
#
#  LINEAGE — THE RULE: it must come from DataStage itself (connection + Data
#  Source Definition + lineage metadata import, IBM's documented path), never
#  from events this script sends. Hand-sent OpenLineage events were tried on
#  2026-09-21 and rejected: they show up as "OpenLineage Job/Task" nodes with
#  edges we assert, not as the DataStage flow. NOTE: the push was reinstated
#  as the active WORKAROUND (emit_datastage_lineage.py, called after a verified
#  --run; docs/governance/lineage-options.md) while the native import below
#  fails on this build — so this script DOES send OpenLineage events today.
#
#  STATUS (re-tested 2026-09-21; docs/governance/lineage-options.md, "Update
#  2026-09-21"): the 2026-09-18 probe below used the metadata import type, the
#  internal PX-runtime host, an API key and no deployment_type/CA cert — its
#  "Unhandled datasource type" is the METADATA path's answer and is not
#  evidence about lineage import. Redone the documented way (CPD URL, on_prem,
#  CA cert, username/password, import_type="lineage") the import reaches WKC's
#  lineage service and fails there — `getDatasourceDefinitionInfo() is null` —
#  and the SAME failure happens for the Presto connection, so it is the
#  lineage-import mechanism on this build, not something DataStage-specific.
#
#  _probe_datastage_native_lineage() is the ORIGINAL metadata-type probe —
#  kept as a change detector only.  The real doc-conformant native lineage
#  scan is manta_data_lineage_scan.py (bin/demo datastage-native-scan).
#
#  HOW
#  ---
#  A DataStage flow is pipeline-flow v3 JSON stored as a `data_intg_flow` CAMS
#  asset (POST /data_intg/v3/data_intg_flows). No SDK, no MCP flow-authoring
#  tool exists for this — plain REST, the same contract already proven working
#  in the sibling project (../ibmas-watsonxdata-dbt/scripts/datastage/
#  create_medallion_flows_v2.py), reused here almost verbatim (single
#  SQL-pushdown source -> lakehouse target, the same shape as that script's
#  build_gold_daily()).
#
#  Auth follows this repo's convention: scripts/governance/provision_ikc.py's
#  resolve_token() (password -> API key -> stored bearer-token ladder).
#
#  Usage
#  -----
#    .venv/bin/python3 scripts/datastage/create_complaints_status_summary_flow.py --build
#    .venv/bin/python3 scripts/datastage/create_complaints_status_summary_flow.py --create --run
#    .venv/bin/python3 scripts/datastage/create_complaints_status_summary_flow.py --verify
# -----------------------------------------------------------------------------
from __future__ import annotations
import argparse, json, os, sys, time, uuid
from pathlib import Path

# Import the OpenLineage emitter from the same package — resolved lazily so
# this script stays importable even before emit_datastage_lineage.py exists.
def _emit_flow_lineage() -> None:
    """Emit OpenLineage START+COMPLETE events for the DataStage flow to Manta.

    Non-fatal: if OPENLINEAGE_MANTA_URL is unset or the emit fails the run
    still succeeded and the data is already in the table.  Called after a
    verified successful run (real row count > 0).
    """
    try:
        from emit_datastage_lineage import emit as _emit
        rc = _emit()
        if rc != 0:
            print(f"  [lineage] emit_datastage_lineage returned {rc} — "
                  f"lineage not updated (non-fatal)")
    except Exception as exc:
        print(f"  [lineage] could not emit DataStage lineage (non-fatal): {exc}")

ROOT = Path(__file__).resolve().parents[1].parent
sys.path.insert(0, str(ROOT / "scripts"))
from lib import tls  # noqa: E402
tls.init()   # one trust store; must run before requests/urllib3 are imported

import requests  # noqa: E402
from dotenv import load_dotenv  # noqa: E402

sys.path.insert(0, str(ROOT / "scripts" / "governance"))
load_dotenv(ROOT / ".env")
import provision_ikc as pikc  # resolve_token(), _env(), _ssl_verify() — this repo's shared auth code
from provision_cpd_catalog import (  # reused, not reimplemented
    CPD, find_project, find_connection, find_asset_by_name,
    run_import_and_verify, ensure_metadata_import, ensure_connection,
    find_dsd, resolve_datasource_type, check_catalogs,
    MDI_DBT_NAME, owner_marker,
)
from lib.names import datastage_probe_dsd_name  # noqa: E402 — shared with the drop

FLOWS_DIR = Path(__file__).resolve().parent / "flows"

# Resolved dynamically at runtime by _resolve_ids() — never hardcoded. A
# literal GUID baked in from one run breaks silently against a fresh CPD
# instance or after `bin/demo reset` recreates these with new asset ids; a
# name lookup, matching this repo's find_project()/find_connection()
# convention everywhere else, does not. Both must already exist — created by
# `bin/demo catalog`, not by this script.
#
# All names are derived from env vars so re-running on a different deployment
# never collides with existing assets.
def _demo_name() -> str:
    return os.getenv("DEMO_NAME", "").strip() or "ibmas-lakehouse-demo"

def _wxd_schema() -> str:
    return os.getenv("WXD_SCHEMA", "dbt_lh").strip()

# Names resolved at function-call time so they honour .env loaded by dotenv
# above — not at import time when the process env may be empty.
def _project_name() -> str:
    # One value names the DataStage project: WXD_DATASTAGE_PROJECT_NAME
    # (prepare_env writes it; it defaults to the CPD project, WXD_CPD_PROJECT).
    return (os.getenv("WXD_DATASTAGE_PROJECT_NAME", "").strip()
            or os.getenv("WXD_CPD_PROJECT", "").strip()
            or "ibmas-dlh-medallion-project")

def _connection_name() -> str:
    return (os.getenv("WXD_CPD_CONNECTION", "").strip()
            or "ibmas-watsonx-data-presto-con")

PROJECT_ID:  str | None = None   # set by _resolve_ids()
PRESTO_CONN: str | None = None   # set by _resolve_ids()
CATALOG     = "iceberg_data"
# Source and target deliberately live in DIFFERENT schemas: reading a bronze
# table and writing an aggregated (GROUP BY) result is business logic, which
# by this project's own medallion convention belongs in silver, not bronze —
# bronze stays raw/untyped with no aggregation. Table name keeps the
# "silver_" prefix too, matching every dbt-built silver_* table, even though
# the schema already encodes the layer.

def _src_schema() -> str:
    return f"{_wxd_schema()}_02_bronze"

def _tgt_schema() -> str:
    return f"{_wxd_schema()}_03_silver"

SRC_TABLE   = "bronze_babtec_complaints"
TGT_TABLE   = "silver_complaints_status_summary"

def _flow_name() -> str:
    return f"{_demo_name()} - Silver Complaints Status Summary (DataStage flow)"

def _job_name() -> str:
    return f"{_flow_name()}_job"

def _demo_mdi_name() -> str:
    return f"{_demo_name()} - DataStage Target Table Import"

def _demo_mdi_desc() -> str:
    tgt = f"{_tgt_schema()}.{TGT_TABLE}"
    return (
        f"Imports only the DataStage flow's target table ({tgt}) after a flow run, "
        f"scoped to that one table rather than the dbt '{MDI_DBT_NAME}' import."
    )

# String constants populated by _build_ds_names() — called at import time and
# again inside _resolve_ids() so they always match the current .env values.
FLOW_NAME:      str = ""
JOB_NAME:       str = ""
DEMO_MDI_NAME:  str = ""
DEMO_MDI_DESC:  str = ""
SRC_SCHEMA:     str = ""
TGT_SCHEMA:     str = ""
PROJECT_NAME:   str = ""
CONNECTION_NAME: str = ""
DATASTAGE_PROBE_NAME: str = ""
SQL:            str = ""

def _build_ds_names() -> None:
    """Populate all module-level string constants from the current environment."""
    global FLOW_NAME, JOB_NAME, DEMO_MDI_NAME, DEMO_MDI_DESC
    global SRC_SCHEMA, TGT_SCHEMA, PROJECT_NAME, CONNECTION_NAME
    global DATASTAGE_PROBE_NAME, SQL, _FLOW_JSON_PATH
    FLOW_NAME     = _flow_name()
    JOB_NAME      = _job_name()
    SRC_SCHEMA    = _src_schema()
    TGT_SCHEMA    = _tgt_schema()
    PROJECT_NAME  = _project_name()
    CONNECTION_NAME = _connection_name()
    DEMO_MDI_NAME = _demo_mdi_name()
    DEMO_MDI_DESC = _demo_mdi_desc()
    DATASTAGE_PROBE_NAME = _datastage_probe_name()
    SQL           = _sql()
    _FLOW_JSON_PATH = _flow_json_path()

# _build_ds_names() is called below _flow_json_path(): every helper it uses must
# be defined first (called here it raised NameError on import).

def _own_asset_names() -> set[str]:
    """The exact names of the assets this script creates — and the only ones
    it ever deletes: the flow, its job, and the companion job DataStage's
    compile step generates ("<flow>.DataStage job"). A substring match used to
    delete any asset in the project whose name contained "DataStage flow"."""
    return {FLOW_NAME, JOB_NAME, f"{FLOW_NAME}.DataStage job"}

# IBM's own documented DataStage-native lineage path (connection + DSD +
# metadata import against this connector) — see _probe_datastage_native_lineage().
DATASTAGE_CONNECTOR_NAME = "ibm-datastage-cp4d"

DATASTAGE_EXTERNAL_HOST = os.getenv("WXD_CPD_HOST", "").strip()
DATASTAGE_EXTERNAL_PORT = 443
# DataStage service name derives from WXD_DATASTAGE_PROJECT_NAME in .env,
# which is set to DEMO_NAME by prepare_env.py at setup time.
def _datastage_internal_svc() -> str:
    ds_proj = (os.getenv("WXD_DATASTAGE_PROJECT_NAME", "").strip()
               or os.getenv("WXD_CPD_PROJECT", "").strip()
               or "ibmas-dlh-medallion-project")
    return f"{ds_proj}-ibm-datastage-px-runtime"

def _datastage_internal_host() -> str:
    ns = os.getenv("WXD_OPENSHIFT_NAMESPACE", "cpd-instance").strip()
    return f"{_datastage_internal_svc()}.{ns}.svc.cluster.local"

DATASTAGE_INTERNAL_PORT = 443

def _datastage_probe_name() -> str:
    # One definition for the creator, `catalog --drop` and reset's verify probe.
    return datastage_probe_dsd_name()

DATASTAGE_PROBE_DESC = (
    "Probes IBM's documented DataStage-native lineage path — connection + "
    f"Data Source Definition + metadata import against the "
    f"{DATASTAGE_CONNECTOR_NAME} connector. Re-attempted on every run so a "
    "future CPD upgrade that ships the missing reader is caught automatically. "
    "See docs/governance/lineage-options.md. "
    f"{owner_marker()}"   # `catalog --drop` deletes only what carries it (or the text above)
)
DATASTAGE_KNOWN_ERROR_MARKER = "Unhandled datasource type"

def _sql() -> str:
    return (
        f"SELECT rek_status, CAST(count(*) AS bigint) AS status_count,"
        f" CAST(count(distinct fauf) AS bigint) AS distinct_fauf_count"
        f" FROM {CATALOG}.{_src_schema()}.{SRC_TABLE}"
        f" GROUP BY rek_status"
    )

COLS = [
    # (name, ftype, odbc, code, length, signed)
    ("rek_status",           "string", "VARCHAR", "STRING", 255, False),
    ("status_count",         "bigint", "BIGINT",  "INT64",  19,  True),
    ("distinct_fauf_count",  "bigint", "BIGINT",  "INT64",  19,  True),
]


# ─────────────────────────────────────────────────────────────────────────────
#  Pipeline-flow v3 builders — copied from the sibling project's proven
#  create_medallion_flows_v2.py (same connector contract, same field/schema
#  shape), trimmed to exactly the one source -> one target this flow needs.
# ─────────────────────────────────────────────────────────────────────────────
def _uid() -> str:
    return str(uuid.uuid4())


def _decs(label: str) -> list:
    return [
        {"image": "/data-intg/flows/graphics/flows/link-output-handle--default-selected.svg",
         "temporary": False, "outline": False, "distance": 0,
         "x_pos": -10, "id": "dec-3", "position": "source", "y_pos": -10,
         "class_name": "linkStartImage"},
        {"image": "/data-intg/flows/graphics/flows/link-marking--auto-partitioning.svg",
         "temporary": False, "outline": False, "distance": 2, "width": 50,
         "tooltip": "Auto-partition", "x_pos": -15, "id": "dec-6R",
         "position": "middle", "y_pos": 4, "height": 50},
        {"temporary": False, "label_single_line": True, "label_align": "center",
         "tooltip": label, "x_pos": 0, "label": label,
         "label_allow_return_key": "save",
         "width": max(len(label) * 8, 40), "label_editable": True,
         "id": "dec-8", "position": "middle", "y_pos": -20, "height": 20},
    ]


def _field(name: str, ftype: str, odbc: str, code: str,
           length: int = 1024, scale: int = 0, precision: int = 0,
           signed: bool = True, nullable: bool = True) -> dict:
    m = {"item_index": 0, "is_key": False,
         "min_length": 0, "max_length": max(length, 0),
         "decimal_scale": scale, "decimal_precision": precision,
         "description": " ", "TimeScale": 0, "is_signed": signed}
    return {"metadata": m, "nullable": nullable, "MisFieldProperties": "",
            "name": name, "isSelected": False, "type": ftype,
            "app_data": {"time_scale": 0, "odbc_type": odbc,
                         "is_unicode_string": False, "type_code": code},
            "LastSchemaColumnName": name}


def _colprop(name: str, dtype: str, length: int = 1024,
             scale: int = 0, signed: bool = True) -> dict:
    meta = f"{dtype}({length})" if length > 0 else dtype
    return {"Unicode": False, "Description": " ", "Signed": signed,
            "Metadata": meta, "Scale": scale, "TimeScale": 0,
            "OldColumnName": name, "TempOldColumnName": name,
            "ColumnName": name, "Length": max(length, 0),
            "DataType": dtype, "Key": False, "Nullable": True}


def _cp(c: tuple) -> dict:
    return _colprop(c[0], c[2].upper(), c[4], 0, c[5])


def _wire(src_node: dict, link_id: str) -> None:
    src_node["outputs"][0]["app_data"]["datastage"]["is_source_of_link"] = link_id


def _xfm(label: str, src_id: str, src_op: str, lnk_in: str,
         out_schema_ref: str, val_derivs: list, lnk_out: str,
         x: int, y: int, runtime_column_propagation: int = 1) -> tuple:
    """CTransformerStage — a real, visible transformation stage between source
    and target, not just a SQL pushdown at the source. Copied from the
    sibling project's proven create_medallion_flows_v2.py (its bronze flow
    uses exactly this shape to add ingest metadata columns), adapted to this
    file's helper conventions. ONLY derived/computed columns go in
    val_derivs — passthrough columns propagate automatically via
    runtime_column_propagation=1, same as the target node already relies on.
    Returns (id, out_port, node)."""
    nid, in_port, out_port, in_link = _uid(), _uid(), _uid(), _uid()
    return nid, out_port, {
        "id": nid, "type": "execution_node", "op": "CTransformerStage",
        "app_data": {"datastage": {"inputs_order": in_port, "outputs_order": out_port},
                     "ui_data": {"image": "/data-intg/flows/graphics/palette/CTransformerStage.svg",
                                 "x_pos": x, "y_pos": y, "label": label}},
        "inputs": [{"id": in_port,
                    "app_data": {"ui_data": {"label": "inPort",
                                             "cardinality": {"min": 1, "max": 1}}},
                    "parameters": {"keyColsPart": [], "perform_sort": False,
                                   "runtime_column_propagation": runtime_column_propagation},
                    "links": [{"id": in_link, "node_id_ref": src_id,
                               "port_id_ref": src_op, "type_attr": "PRIMARY",
                               "link_name": lnk_in,
                               "app_data": {"datastage": {}, "ui_data": {
                                   "decorations": _decs(lnk_in)}}}]}],
        "outputs": [{"id": out_port, "schema_ref": out_schema_ref,
                     "app_data": {"datastage": {}, "ui_data": {"label": "outPort",
                                  "cardinality": {"min": 1, "max": 2147483647}},
                                  "additionalProperties": {"enableAcp": True}},
                     "parameters": {"outputName": lnk_out,
                                    "valueDerivation": val_derivs,
                                    "buf_mode": "default"}}],
        "parameters": {"BlockSizeSelectedType": "systemSelected",
                       "StageVariables": [], "Triggers": [], "LoopVariables": [],
                       "OutputlinkOrderingList": [{"link_label": "0", "link_name": lnk_out}],
                       "InputlinkOrderingList": [{"link_label": "0", "link_name": lnk_in}],
                       "output_count": 1, "input_count": 1,
                       "execmode": "default_par", "combinability": "auto",
                       "SKKeySourceType": "file",
                       "runtime_column_propagation": bool(runtime_column_propagation),
                       "preserve": -3}}


def _src_sql(label: str, sql: str, schema_ref: str, colprops: list, x: int, y: int) -> tuple:
    nid, op = _uid(), _uid()
    return nid, op, {
        "id": nid, "type": "binding", "op": "lakehouse",
        "app_data": {"ui_data": {"image": "/data-intg/flows/graphics/palette/lakehouse.svg",
                                 "x_pos": x, "y_pos": y, "label": label}},
        "outputs": [{"id": op, "schema_ref": schema_ref,
                     "app_data": {"datastage": {}, "ui_data": {"label": "outPort",
                                  "cardinality": {"min": 0, "max": 1}},
                                  "additionalProperties": {"enableAcp": True}},
                     "parameters": {"buf_mode": "default"}}],
        "parameters": {"combinability": "auto", "output_count": 1, "input_count": 0,
                       "execmode": "default_par", "preserve": -3,
                       "outputcolProperties": colprops},
        "connection": {"ref": PRESTO_CONN, "project_ref": PROJECT_ID,
                       "connData": {"op": "existing-asset", "stageName": "lakehouse",
                                    "connectionName": CONNECTION_NAME},
                       "properties": {"read_mode": "select", "select_statement": sql,
                                      "outputAcpShouldHide": True,
                                      "enableFlowAcpControl": True,
                                      "node_number": 0, "node_count": 1}}}


def _tgt(label: str, schema: str, table: str,
         src_id: str, src_op: str, schema_ref: str,
         lnk_name: str, colprops: list, x: int, y: int) -> tuple:
    nid, in_port, in_link = _uid(), _uid(), _uid()
    return nid, {
        "id": nid, "type": "binding", "op": "lakehouse",
        "app_data": {"ui_data": {"image": "/data-intg/flows/graphics/palette/lakehouse.svg",
                                 "x_pos": x, "y_pos": y, "label": label}},
        "inputs": [{"id": in_port, "schema_ref": schema_ref,
                    "app_data": {"ui_data": {"label": "inPort",
                                             "cardinality": {"min": 0, "max": 1}}},
                    "parameters": {"runtime_column_propagation": 1},
                    "links": [{"id": in_link, "node_id_ref": src_id,
                               "port_id_ref": src_op, "type_attr": "PRIMARY",
                               "link_name": lnk_name,
                               "app_data": {"datastage": {}, "ui_data": {
                                   "decorations": _decs(lnk_name)}}}]}],
        "parameters": {"combinability": "auto", "input_count": 1, "output_count": 0,
                       "execmode": "default_par", "preserve": -3,
                       "inputName": lnk_name, "inputcolProperties": colprops},
        "connection": {"ref": PRESTO_CONN, "project_ref": PROJECT_ID,
                       "connData": {"op": "existing-asset", "stageName": "lakehouse",
                                    "connectionName": CONNECTION_NAME},
                       # table_action enum verified live by compiling a flow with
                       # each candidate: append/create/replace/truncate are
                       # accepted, overwrite/create_replace are rejected (422).
                       # "replace" is DataStage's classic drop-and-recreate
                       # semantic — the one value that is BOTH "create if it
                       # doesn't exist yet" and "overwrite, not append" in one
                       # action, so the target no longer needs the separate
                       # pre-flow Presto DROP/CREATE step (see _ensure_target_table).
                       "properties": {"write_mode": "write", "table_action": "replace",
                                      "catalog_name": CATALOG,
                                      "schema_name": schema, "table_name": table,
                                      "part_type": "auto", "showPartType": True,
                                      "enableFlowAcpControl": True,
                                      "node_number": 0, "node_count": 1}}}


# The transformer's one derived column — DSJobStartTimestamp is a built-in
# DataStage macro (the job run's own start time), the same "add ingest
# metadata via a real transform stage" convention the sibling project's
# bronze flow already uses for _ingested_at. Everything else (rek_status,
# status_count, distinct_fauf_count) passes through automatically via
# runtime_column_propagation=1 — only the NEW column needs a derivation.
XFM_COL = ("_transformed_at", "timestamp", "TIMESTAMP", "DATETIME", 19, False)


def build_flow() -> dict:
    src_sch, xfm_sch = _uid(), _uid()
    fields = [_field(c[0], c[1], c[2], c[3], c[4], signed=c[5]) for c in COLS]
    cps = [_cp(c) for c in COLS]
    xfm_fields = fields + [_field(*XFM_COL[:4], XFM_COL[4], signed=XFM_COL[5])]
    xfm_cps = cps + [_cp(XFM_COL)]

    lnk_src_xfm = f"Lnk_{SRC_TABLE}_to_xfm"
    lnk_xfm_tgt = f"Lnk_{TGT_TABLE}"

    sid, sop, sn = _src_sql(f"src_{SRC_TABLE}", SQL, src_sch, cps, 60, 120)
    xid, xop, xn = _xfm(f"Xfm_{TGT_TABLE}", sid, sop, lnk_src_xfm, xfm_sch,
                         [{"parsedExpression": "DSJobStartTimestamp",
                           "columnName": "_transformed_at"}],
                         lnk_xfm_tgt, 340, 120)
    _wire(sn, xn["inputs"][0]["links"][0]["id"])
    _, tn = _tgt(f"tgt_{TGT_TABLE}", TGT_SCHEMA, TGT_TABLE, xid, xop, xfm_sch,
                 lnk_xfm_tgt, xfm_cps, 620, 120)
    _wire(xn, tn["inputs"][0]["links"][0]["id"])

    pid = _uid()
    return {"doc_type": "pipeline", "version": "3.0",
            "json_schema": "http://api.dataplatform.ibm.com/schemas/common-pipeline/pipeline-flow/pipeline-flow-v3-schema.json",
            "primary_pipeline": pid,
            "pipelines": [{"id": pid, "runtime_ref": "pxOsh", "nodes": [sn, xn, tn],
                           "app_data": {"ui_data": {"comments": []}}}],
            "schemas": [{"id": src_sch, "fields": fields},
                        {"id": xfm_sch, "fields": xfm_fields}],
            "runtimes": [{"id": "pxOsh", "name": "pxOsh"}],
            "app_data": {}}


# ─────────────────────────────────────────────────────────────────────────────
#  CPD REST helpers
# ─────────────────────────────────────────────────────────────────────────────
def _token_and_host():
    verify = pikc._ssl_verify()
    host = pikc._env("WXD_CPD_HOST")
    user = pikc._env("WXD_CPD_USERNAME")
    auth_url = f"https://{host}/icp4d-api/v1/authorize"
    token = pikc.resolve_token(auth_url=auth_url, cpd_host=host, username=user, verify=verify,
                                env_path=ROOT / ".env", method="auto", save_api_key=False,
                                allow_prompt=False)
    return host, token, verify


def _resolve_ids(host: str, token: str, verify) -> None:
    """Look up PROJECT_ID / PRESTO_CONN by name — never hardcoded.

    Both are preconditions this script depends on but does not create;
    bin/demo catalog (provision_cpd_catalog.py) is what provisions them. A
    fresh bin/demo reset, or running against a different CPD instance
    entirely, hands out new asset ids for the same names — a name lookup
    keeps working, a baked-in GUID from one run silently doesn't.

    Also rebuilds all name constants so DEMO_NAME / WXD_SCHEMA from the
    loaded .env are reflected here, not the import-time defaults.
    """
    global PROJECT_ID, PRESTO_CONN
    _build_ds_names()
    api = CPD(host, token, verify)
    # WXD_DATASTAGE_PROJECT_ID / WXD_DATASTAGE_CONNECTION_ID are optional
    # overrides; by default both are resolved by name.
    PROJECT_ID = (os.getenv("WXD_DATASTAGE_PROJECT_ID", "").strip()
                  or find_project(api, PROJECT_NAME))
    if not PROJECT_ID:
        print(f"FATAL: project '{PROJECT_NAME}' not found — run 'bin/demo catalog' first.")
        sys.exit(1)
    PRESTO_CONN = (os.getenv("WXD_DATASTAGE_CONNECTION_ID", "").strip()
                   or find_connection(api, CONNECTION_NAME, project_id=PROJECT_ID))
    if not PRESTO_CONN:
        print(f"FATAL: connection '{CONNECTION_NAME}' not found in project "
              f"{PROJECT_ID} — run 'bin/demo catalog' first.")
        sys.exit(1)
    print(f"Resolved project '{PROJECT_NAME}'       -> {PROJECT_ID}")
    print(f"Resolved connection '{CONNECTION_NAME}' -> {PRESTO_CONN}")


def _check_source_exists() -> None:
    """Fail clearly, before touching CPD at all, if the dbt-built source table
    doesn't exist yet — otherwise this surfaces as a raw Presto error three
    steps into a run, with no hint that the real fix is `bin/demo dbt run`."""
    try:
        cur = _presto().cursor()
        cur.execute(f"SELECT 1 FROM {CATALOG}.{SRC_SCHEMA}.{SRC_TABLE} LIMIT 1")
        cur.fetchall()
    except Exception as e:
        print(f"FATAL: source table {CATALOG}.{SRC_SCHEMA}.{SRC_TABLE} not "
              f"queryable — run 'bin/demo dbt run' first (dbt builds this "
              f"table; this DataStage demo reads it, it does not create it).")
        print(f"  ({e})")
        sys.exit(1)
    print(f"Source table {CATALOG}.{SRC_SCHEMA}.{SRC_TABLE} exists — OK")


def _refresh_catalog_asset(host: str, token: str, verify) -> bool:
    """Import just the target table as a real, browsable CPD project asset —
    a dedicated import scoped to that one table (DEMO_MDI_NAME), adopted or
    created via ensure_metadata_import() (provision_cpd_catalog.py) rather
    than reimplementing MDI-triggering. Deliberately NOT the dbt MDI_DBT_NAME
    import bin/demo catalog uses: that one scans the whole silver+gold
    schema, and re-running it after every demo flow run would make this step
    wait far longer than importing one table needs to.

    This does NOT create lineage (see docs/governance/lineage-options.md's
    "Optional: DataStage lineage demo" section for exactly why not) — it only
    makes the table exist as a CPD asset at all, the same way every dbt
    medallion table already does.
    """
    api = CPD(host, token, verify)
    table_path = f"/{CATALOG}/{TGT_SCHEMA}/{TGT_TABLE}"
    mdi_id = ensure_metadata_import(
        api, PROJECT_ID, PRESTO_CONN, [table_path],
        name=DEMO_MDI_NAME, description=DEMO_MDI_DESC,
    )
    problems = run_import_and_verify(api, PROJECT_ID, mdi_id)
    if problems:
        print(f"  metadata import finished with problems: {problems}")
        return False
    asset_id = find_asset_by_name(api, PROJECT_ID, "data_asset", TGT_TABLE)
    if not asset_id:
        print(f"  import ran clean but {TGT_TABLE} still isn't a project "
              f"asset — check the MDI's scope covers {TGT_SCHEMA}")
        return False
    print(f"  {TGT_TABLE} is now a CPD project asset: {asset_id}")
    return True


def _presto():
    import prestodb
    u = os.environ.get("WXD_USER", "ibmlhapikey_cpadmin")  # dbt/JDBC-only prefix — see CLAUDE.md
    c = prestodb.dbapi.connect(
        host=os.environ["WXD_HOST"], port=int(os.getenv("WXD_PORT", "443")),
        user=u, catalog=CATALOG, http_scheme="https",
        auth=prestodb.auth.BasicAuthentication(u, os.environ["WXD_API_KEY"]),
        http_headers={"LhInstanceId": os.environ["WXD_INSTANCE_ID"]})
    c._http_session.verify = pikc._ssl_verify()
    return c


def _ensure_datastage_dsd(api: CPD, platform_catalog_id: str) -> str | None:
    """Adopt or create a Data Source Definition for the DataStage connector.

    Half of IBM's documented recipe for DataStage-native lineage ("create a
    connection, data source definition and metadata import job") — kept
    alongside the connection even though the metadata-import failure this
    probe expects (see _probe_datastage_native_lineage) happens before DSD
    resolution would ever matter, so the DSD is already in place, waiting,
    the moment a future build's reader makes it relevant. Registers BOTH
    endpoints, same reasoning as ensure_data_source_definition() for Presto:
    external (the CPD gateway — DataStage has no dedicated route of its own,
    unlike Presto) and internal (this project's own DataStage runtime
    service, read by hand via `oc get svc` — see the DATASTAGE_* constants
    above for exactly how, since there is no live discovery API for it the
    way presto_engines is for Presto).

    Non-fatal on failure: this is a probe of a documented-broken path, not a
    dependency of the primary flow demo.
    """
    existing = find_dsd(api, DATASTAGE_PROBE_NAME, platform_catalog_id)
    if existing:
        print(f"  DataStage DSD already exists  {existing}")
        return existing
    dstype = resolve_datasource_type(api, DATASTAGE_CONNECTOR_NAME)
    endpoints = [
        {"host": DATASTAGE_EXTERNAL_HOST or "(unavailable)",
         "port": DATASTAGE_EXTERNAL_PORT,
         "physical_collection": "ibm-datastage-cpd"},
        {"host": _datastage_internal_host(),
         "port": DATASTAGE_INTERNAL_PORT,
         "physical_collection": "ibm-datastage-cpd"},
    ]
    payload = {
        "metadata": {
            "name": DATASTAGE_PROBE_NAME,
            "description": DATASTAGE_PROBE_DESC,
            "asset_type": "ibm_data_source",
            "origin_country": "us",
            "rov": {"mode": 0},
        },
        "entity": {
            "ibm_data_source": {
                "data_source_state": "ACTIVE",
                "data_source_type_id": dstype,
                "data_source_endpoints": {"values": endpoints},
            }
        },
    }
    r = api.post(f"/v2/assets?catalog_id={platform_catalog_id}", json=payload)
    if not api.ok(r):
        print(f"  DataStage DSD create failed (non-fatal): {api.why(r)}")
        return None
    dsd_id = r.json()["metadata"]["asset_id"]
    print(f"  DataStage DSD created  {dsd_id}")
    return dsd_id


def _probe_datastage_native_lineage(host: str, token: str, verify) -> None:
    """ORIGINAL (2026-09-18) DataStage-native probe — metadata-type only.

    CAVEAT — this is NOT IBM's documented lineage import. It uses
    `import_type="metadata"`, the internal PX-runtime host, an API key and no
    `deployment_type`/certificate, and "Unhandled datasource type" is what the
    metadata path answers.

    The REAL doc-conformant native lineage scan is manta_data_lineage_scan.py
    (bin/demo datastage-native-scan): import_type="lineage", unified_lineage=true,
    CPD gateway host:443, on_prem, username+password+cert, data_source_definition_id
    explicit, scope.paths=["project/flow"].  That is COMPLETELY SEPARATE from
    the OpenLineage push path (emit_datastage_lineage.py) this script uses.

    Kept as a cheap change detector — if the metadata path starts working,
    it signals a CPD upgrade worth investigating. Never raises.
    """
    print(f"\nProbing IBM's documented DataStage-native lineage path "
          f"({DATASTAGE_CONNECTOR_NAME}):")
    try:
        api = CPD(host, token, verify)
        cats = check_catalogs(api)
        platform_catalog_id = (cats.get("platform") or {}).get("guid")
        if not platform_catalog_id:
            print("  Platform assets catalog not found — skipping (non-fatal)")
            return
        dstype = resolve_datasource_type(api, DATASTAGE_CONNECTOR_NAME)
        # host/port are flatly `required: true` on this connector's own
        # property schema (GET /v2/datasource_types/{id}?connection_properties
        # =true) — confirmed live 2026-09-18 (HTTP 400 CDICO2034E without
        # them). The INTERNAL address, not the external CPD gateway: whatever
        # backend reader would use this connection runs inside the cluster
        # (same as the metadata-import backend that's about to fail on it
        # anyway), so the real in-cluster service is the closer guess at what
        # a working reader would actually dial — see the DATASTAGE_* constants
        # above for exactly how that address was found (oc get svc, no live
        # discovery API exists for it the way presto_engines gives Presto's).
        conn_id = ensure_connection(
            api, DATASTAGE_PROBE_NAME, dstype,
            {
                "api_key": os.getenv("WXD_API_KEY", ""),
                "host": _datastage_internal_host(),
                "port": DATASTAGE_INTERNAL_PORT,
            },
            project_id=PROJECT_ID, description=DATASTAGE_PROBE_DESC,
        )
        _ensure_datastage_dsd(api, platform_catalog_id)
        mdi_id = ensure_metadata_import(
            api, PROJECT_ID, conn_id, ["/"],
            name=DATASTAGE_PROBE_NAME, description=DATASTAGE_PROBE_DESC,
        )
        problems = run_import_and_verify(api, PROJECT_ID, mdi_id)
    except Exception as exc:
        # A create-time rejection (e.g. a payload CPD's connection validation
        # itself refuses) lands here rather than in `problems` — check it for
        # the same known-error marker so it is not misreported as "a NEW,
        # different failure" the next time this connector's schema shifts.
        text = str(exc)
        if DATASTAGE_KNOWN_ERROR_MARKER in text:
            print(f"  metadata-type probe: {DATASTAGE_KNOWN_ERROR_MARKER} "
                  f"(old probe shape, not IBM's lineage import) — see "
                  f"docs/governance/lineage-options.md, Update 2026-09-21")
        else:
            print(f"  probe failed before reaching the known gap (non-fatal): {text}")
        return

    if not problems:
        print("  " + "!" * 70)
        print("  DataStage-native lineage import SUCCEEDED — this is NEW.")
        print("  IBM appears to have shipped the missing reader on this CPD")
        print("  build. Check the lineage graph for the DataStage demo's")
        print("  target table, then update docs/governance/lineage-options.md")
        print("  — the 'no combined lineage' finding is no longer current.")
        print("  " + "!" * 70)
        return

    text = " ".join(problems)
    if DATASTAGE_KNOWN_ERROR_MARKER in text:
        print(f"  metadata-type probe: {DATASTAGE_KNOWN_ERROR_MARKER} "
              f"(old probe shape, not IBM's lineage import) — see "
              f"docs/governance/lineage-options.md, Update 2026-09-21")
    else:
        print("  failed with a DIFFERENT error than the known gap — worth a look:")
        for p in problems:
            print(f"    {p}")


def _row_count() -> int:
    """Real row count of the target table via Presto — what the retry loop in
    main() checks after a "Completed" job state, since that state alone was
    verified live 2026-09-18 NOT to guarantee data was actually written."""
    try:
        cur = _presto().cursor()
        cur.execute(f"SELECT count(*) FROM {CATALOG}.{TGT_SCHEMA}.{TGT_TABLE}")
        return cur.fetchall()[0][0]
    except Exception as e:
        print(f"  (row count check failed: {e})")
        return 0


def _find_own(host, token, verify, asset_type) -> list[tuple[str, str]]:
    """(asset_id, name) of this script's own `asset_type` assets — exact names only."""
    h = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    r = requests.post(
        f"https://{host}/v2/asset_types/{asset_type}/search",
        params={"project_id": PROJECT_ID},
        headers=h, json={"query": "*:*", "limit": 200}, verify=verify, timeout=30)
    if not r.ok:
        print(f"  WARN: {asset_type} search answered HTTP {r.status_code} — nothing deleted")
        return []
    own = _own_asset_names()
    body = r.json()
    return [(a["metadata"]["asset_id"], a["metadata"].get("name", ""))
            for a in (body.get("results") or body.get("resources") or [])
            if a.get("metadata", {}).get("asset_id")
            and a.get("metadata", {}).get("name", "") in own]


def _delete_marked(host, token, verify, asset_type, exclude=None):
    """Delete this demo's own `asset_type` assets (exact names, see
    _own_asset_names()) so a re-run replaces rather than duplicates them."""
    h = {"Authorization": f"Bearer {token}"}
    for aid, name in _find_own(host, token, verify, asset_type):
        if exclude and aid == exclude:
            continue
        r = requests.delete(f"https://{host}/v2/assets/{aid}",
                            params={"project_id": PROJECT_ID}, headers=h,
                            verify=verify, timeout=30)
        if r.status_code in (200, 202, 204, 404):
            print(f"  deleted old {asset_type} asset {aid}  ({name})")
        else:
            print(f"  WARN: could not delete {asset_type} {aid} ({name}): HTTP {r.status_code}")


def _confirm_drop(host, token, verify, assume_yes: bool) -> bool:
    """List what --drop would delete, then require DELETE typed (or --yes)."""
    found = [(t, aid, n) for t in ("job", "data_intg_flow")
             for aid, n in _find_own(host, token, verify, t)]
    if not found:
        print("  nothing to delete — none of this demo's flow/job assets exist")
        return False
    print("  would delete:")
    for t, aid, n in found:
        print(f"    {t:<15} {aid}  {n}")
    if assume_yes:
        return True
    # stdin only: bin/demo pipes stderr through its log tee, so stderr is never a TTY
    # there and an interactive --drop would always have been refused.
    if not sys.stdin.isatty():
        print("  refusing --drop without --yes (non-interactive) — add --yes to confirm")
        sys.exit(2)
    answer = input("  Type DELETE to continue: ").strip()
    if answer != "DELETE":
        print("  aborted — nothing was removed")
        return False
    return True


def _post_flow(host, token, verify, doc):
    h = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    _delete_marked(host, token, verify, "data_intg_flow")
    r = requests.post(
        f"https://{host}/data_intg/v3/data_intg_flows",
        params={"project_id": PROJECT_ID, "data_intg_flow_name": FLOW_NAME},
        headers=h, data=json.dumps({"pipeline_flows": doc}), verify=verify, timeout=60)
    if r.status_code in (200, 201):
        aid = r.json()["metadata"]["asset_id"]
        print(f"  CREATED flow  ->  {aid}")
        return aid
    print(f"  FAILED create flow  ->  HTTP {r.status_code}  {r.text[:400]}")
    return ""


# ─────────────────────────────────────────────────────────────────────────────
#  Export/import helpers
# ─────────────────────────────────────────────────────────────────────────────
# The flow JSON filename is derived from the demo's schema prefix so different
# demo deployments don't overwrite each other's exported flow files.
def _flow_json_path() -> "Path":
    schema = _wxd_schema()
    return FLOWS_DIR / f"ds_{schema}_silver_complaints_status_summary.json"

_FLOW_JSON_PATH = _flow_json_path()   # module-level default; rebuilt in _resolve_ids()

_build_ds_names()


def _find_flow_id(host, token, verify) -> str:
    """Return the asset_id of the current flow on CPD, or '' if not found."""
    h = {"Authorization": f"Bearer {token}"}
    r = requests.post(
        f"https://{host}/v2/asset_types/data_intg_flow/search",
        params={"project_id": PROJECT_ID},
        headers={**h, "Content-Type": "application/json"},
        json={"query": "*:*", "limit": 100}, verify=verify, timeout=20)
    for item in (r.json().get("results") or r.json().get("resources") or []):
        if item.get("metadata", {}).get("name") == FLOW_NAME:
            return item["metadata"]["asset_id"]
    return ""


def cmd_export_flow(host, token, verify) -> None:
    """Download the live flow definition from CPD and save to flows/ JSON.

    GET /data_intg/v3/data_intg_flows/{id} returns a CAMS asset wrapper:
      {"metadata": {...}, "entity": {...}, "attachments": <pipeline-flow-v3-doc>}

    The pipeline-flow v3 document is in body["attachments"] — a dict with keys
    doc_type, version, json_schema, primary_pipeline, pipelines, schemas, etc.
    Only that inner doc is stored so the JSON matches the shape build_flow()
    produces and can be POSTed back as {"pipeline_flows": doc} on --import.

    Verified live 2026-10-01: attachments IS the pipeline doc (not a list, not
    nested under "pipeline_flows" — it IS the doc).
    """
    print(f"Exporting flow '{FLOW_NAME}' from project {PROJECT_ID}:")
    fid = _find_flow_id(host, token, verify)
    if not fid:
        print(f"  flow not found in project — run 'bin/demo datastage-demo' first")
        sys.exit(1)
    h = {"Authorization": f"Bearer {token}"}
    r = requests.get(
        f"https://{host}/data_intg/v3/data_intg_flows/{fid}",
        params={"project_id": PROJECT_ID},
        headers=h, verify=verify, timeout=30)
    if r.status_code != 200:
        print(f"  FAILED  HTTP {r.status_code}: {r.text[:400]}")
        sys.exit(1)
    body = r.json()
    # body["attachments"] IS the pipeline-flow v3 doc.
    # body["pipeline_flows"] does NOT exist — that is only the POST create-body key.
    # Fallback chain: attachments → pipelines-shaped nested doc → whole body,
    # so that an unexpected API shape degrades to "saved something" not a KeyError.
    doc = body.get("attachments") or body.get("pipeline_flows") or body
    if not isinstance(doc, dict) or "pipelines" not in doc:
        print(f"  ⚠  unexpected response shape — top-level keys: {list(body.keys())}")
        print(f"     attachments type: {type(body.get('attachments')).__name__}")
        print(f"     saving full body as fallback (import may fail)")
        doc = body
    FLOWS_DIR.mkdir(parents=True, exist_ok=True)
    _FLOW_JSON_PATH.write_text(json.dumps(doc, indent=2))
    n_nodes = len((doc.get("pipelines") or [{}])[0].get("nodes", []))
    print(f"  saved → {_FLOW_JSON_PATH.relative_to(ROOT)}  ({n_nodes} nodes)")
    print(f"  flow asset id: {fid}")


def cmd_import_flow(host, token, verify, run: bool = False) -> None:
    """Upload the saved flows/ JSON to CPD, compile, and optionally run.

    This is the import counterpart to --export: load the version-controlled
    flow definition from disk, POST it to CPD (replacing any existing flow
    with the same name), compile it, and — with --run — execute it exactly
    as --create --run does.

    Requires the flow JSON to exist at the path shown by _flow_json_path() which
    derives from WXD_SCHEMA (e.g. flows/ds_dbt_lh_silver_complaints_status_summary.json).
    Build it from source with --build, or download the live flow with --export.
    """
    if not _FLOW_JSON_PATH.exists():
        print(f"  flow JSON not found: {_FLOW_JSON_PATH.relative_to(ROOT)}")
        print(f"  build it first:  bin/demo datastage-demo  (or --build / --export)")
        sys.exit(1)

    doc = json.loads(_FLOW_JSON_PATH.read_text())
    print(f"Importing flow '{FLOW_NAME}' from {_FLOW_JSON_PATH.relative_to(ROOT)}:")
    n_nodes = len((doc.get("pipelines") or [{}])[0].get("nodes", []))
    print(f"  {n_nodes} nodes loaded from disk")

    if run:
        _check_source_exists()

    fid = _post_flow(host, token, verify, doc)
    if not fid:
        sys.exit(1)

    if run:
        print(f"\nCompiling:")
        if not _compile(host, token, verify, fid):
            print("  compile failed — stopping"); sys.exit(1)

        MAX_RUN_ATTEMPTS = 3
        state, entity, jid, rid, row_count = "", {}, "", "", 0
        for attempt in range(1, MAX_RUN_ATTEMPTS + 1):
            print(f"\nRunning (attempt {attempt}/{MAX_RUN_ATTEMPTS}):")
            jid, rid = _run_job(host, token, verify, fid)
            if not rid:
                print("  could not start run — stopping"); sys.exit(1)
            state, entity = _poll(host, token, verify, jid, rid)
            row_count = _row_count() if state == "Completed" else 0
            if state == "Completed" and row_count > 0:
                break
            if attempt < MAX_RUN_ATTEMPTS:
                reason = (f"job state '{state}'" if state != "Completed"
                          else "job reported Completed but wrote 0 rows")
                print(f"  {reason} — retrying in 20s")
                time.sleep(20)

        print(f"\nFlow asset id : {fid}")
        print(f"Job asset id  : {jid}")
        print(f"Run asset id  : {rid}")
        print(f"Final state   : {state}")
        print(f"Rows written  : {row_count}")
        if state != "Completed" or row_count == 0:
            print(f"  gave up after {MAX_RUN_ATTEMPTS} attempts")
            print(json.dumps(entity, indent=2)[:2000])
            sys.exit(1)

        print(f"\nRefreshing the project's metadata import so {TGT_TABLE} becomes a CPD asset:")
        _refresh_catalog_asset(host, token, verify)

        print(f"\nEmitting OpenLineage events for DataStage flow lineage:")
        _emit_flow_lineage()
    else:
        print(f"\nFlow imported (asset id {fid}).  Add --run to compile + execute.")


def _compile(host, token, verify, fid):
    h = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    print("  compiling ...", end=" ", flush=True)
    r = requests.post(
        f"https://{host}/data_intg/v3/ds_codegen/compile/{fid}",
        params={"project_id": PROJECT_ID}, headers=h, verify=verify, timeout=180)
    if r.status_code in (200, 201):
        print("OK")
        return True
    print(f"FAILED  HTTP {r.status_code}")
    try:
        body = r.json()
        for ex in body.get("message", {}).get("exceptions", []):
            print(f"    [{ex.get('error_node')}] {ex.get('error_message', '')[:200]}")
        if not body.get("message", {}).get("exceptions"):
            print(f"    {json.dumps(body)[:500]}")
    except Exception:
        print(f"    {r.text[:500]}")
    return False


def _run_job(host, token, verify, fid):
    h = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    _delete_marked(host, token, verify, "job")
    r = requests.post(
        f"https://{host}/v2/jobs", params={"project_id": PROJECT_ID}, headers=h,
        json={"job": {"asset_ref": fid, "name": JOB_NAME,
                      "configuration": {"env_type": "dsxlocal-px"}}},
        verify=verify, timeout=60)
    if r.status_code not in (200, 201):
        print(f"  job create failed: HTTP {r.status_code}  {r.text[:400]}")
        return "", ""
    jid = r.json()["metadata"]["asset_id"]
    print(f"  job: {JOB_NAME}  ({jid})")
    rr = requests.post(f"https://{host}/v2/jobs/{jid}/runs", params={"project_id": PROJECT_ID},
                       headers=h, json={"job_run": {}}, verify=verify, timeout=60)
    if rr.status_code not in (200, 201):
        print(f"  run failed: HTTP {rr.status_code}  {rr.text[:400]}")
        return jid, ""
    rid = rr.json()["metadata"]["asset_id"]
    print(f"  run: {rid}")
    return jid, rid


def _poll(host, token, verify, jid, rid, timeout=600):
    """Poll a job run to a terminal state, bounded by wall clock (monotonic).

    Every GET has its own timeout, so a half-open connection cannot hang the run;
    a transient error or a non-JSON 5xx is a missed poll, not a crash; a 401
    (the bearer token expired during 3 × 600 s of retries) refreshes it once.
    """
    h = {"Authorization": f"Bearer {token}"}
    print("  polling", end="", flush=True)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        time.sleep(10)
        try:
            r = requests.get(f"https://{host}/v2/jobs/{jid}/runs/{rid}",
                             params={"project_id": PROJECT_ID}, headers=h,
                             verify=verify, timeout=30)
        except requests.RequestException as exc:
            print(f" ({type(exc).__name__})", end="", flush=True)
            continue
        if r.status_code == 401:
            _, token, _ = _token_and_host()
            h = {"Authorization": f"Bearer {token}"}
            print(" (token refreshed)", end="", flush=True)
            continue
        if not r.ok:
            print(f" (HTTP {r.status_code})", end="", flush=True)
            continue
        try:
            entity = r.json().get("entity", {}).get("job_run", {})
        except ValueError:
            continue
        state = entity.get("state", "")
        print(f" {state}", end="", flush=True)
        if state in ("Completed", "Failed", "Canceled", "Error"):
            print()
            return state, entity
    print(" TIMEOUT")
    return "Timeout", {}


# ─────────────────────────────────────────────────────────────────────────────
#  MAIN
# ─────────────────────────────────────────────────────────────────────────────
def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--build",  action="store_true", help="write the flow JSON locally only")
    ap.add_argument("--create", action="store_true", help="POST the flow to CPD")
    ap.add_argument("--run",    action="store_true", help="with --create/--import: compile, run, poll")
    ap.add_argument("--verify", action="store_true", help="query the target table via Presto")
    ap.add_argument("--drop",   action="store_true",
                    help="delete this demo's flow/job assets (exact names: the flow, "
                         "its job, the compiler's companion job) and exit; asks for "
                         "DELETE unless --yes")
    ap.add_argument("--yes", "-y", action="store_true",
                    help="with --drop: skip the typed DELETE confirmation")
    ap.add_argument("--export", action="store_true",
                    help="download the live flow from CPD and save to the schema-derived "
                         "path under flows/ (e.g. flows/ds_<schema>_silver_complaints_status_summary.json)")
    ap.add_argument("--import", dest="import_flow", action="store_true",
                    help="upload the schema-derived flow JSON from flows/ to CPD; "
                         "add --run to compile + execute")
    args = ap.parse_args()
    if not (args.build or args.create or args.verify or args.drop
            or args.export or args.import_flow):
        ap.error("pass at least one of --build / --create [--run] / "
                 "--export / --import [--run] / --verify / --drop")

    # Resolved once, up front: build_flow() below embeds PROJECT_ID/PRESTO_CONN
    # into the connector nodes, so both --build (local JSON only) and --create
    # need real ids first — never a hardcoded guess.
    host, token, verify = _token_and_host()
    _resolve_ids(host, token, verify)

    if args.drop:
        print(f"Clearing DataStage demo assets from project {PROJECT_ID}:")
        if not _confirm_drop(host, token, verify, args.yes):
            return
        _delete_marked(host, token, verify, "job")
        _delete_marked(host, token, verify, "data_intg_flow")
        return

    if args.export:
        cmd_export_flow(host, token, verify)
        return

    if args.import_flow:
        cmd_import_flow(host, token, verify, run=args.run)
        return

    if args.create:
        _check_source_exists()

    doc = build_flow()
    if args.build or args.create:
        FLOWS_DIR.mkdir(parents=True, exist_ok=True)
        p = _FLOW_JSON_PATH
        p.write_text(json.dumps(doc, indent=2))
        print(f"Flow JSON written: {p.relative_to(ROOT)}  "
              f"({len(doc['pipelines'][0]['nodes'])} nodes)")

    if args.create:
        # No separate table-reset step: the target node's table_action is
        # "replace" (verified live, see build_flow()/_tgt()), so the flow
        # itself creates the table if it doesn't exist yet and overwrites it
        # if it does -- one action for both, not append.
        print(f"\nPosting flow '{FLOW_NAME}' to project {PROJECT_ID}:")
        fid = _post_flow(host, token, verify, doc)
        if not fid:
            sys.exit(1)

        if args.run:
            print(f"\nCompiling:")
            if not _compile(host, token, verify, fid):
                print("  compile failed — stopping"); sys.exit(1)

            # Retry the RUN only, never the compile above: a compile failure
            # is a real, deterministic flow-definition bug that retrying
            # cannot fix. A run failure here is a different thing — verified
            # live 2026-09-18, the final Iceberg REST commit
            # (POST .../namespaces/.../tables/<table>) intermittently drops
            # with NoHttpResponseException / CDICO9999E after the data files
            # already uploaded successfully. Same "authenticator was not
            # loaded"-style transient flakiness this watsonx.data cluster is
            # already known for elsewhere in this project (see the
            # presto-authenticator-flap pattern) — retry, don't debug.
            #
            # state == "Completed" is NOT enough on its own — verified live
            # 2026-09-18: a run reported "Completed" (stage_metrics showed
            # rows_read=2 into the target stage) while writing ZERO rows to
            # the actual Iceberg table (querying it directly, not trusting
            # the job's own status, is what caught this). The very next
            # attempt, same flow, same table_action, wrote the correct 2 rows
            # — another instance of this cluster's known transient
            # flakiness, just surfacing as silent data loss instead of a
            # hard error this time. So every attempt is verified by an actual
            # row count against Presto, not the job's reported state alone.
            MAX_RUN_ATTEMPTS = 3
            state, entity, jid, rid, row_count = "", {}, "", "", 0
            for attempt in range(1, MAX_RUN_ATTEMPTS + 1):
                print(f"\nRunning (attempt {attempt}/{MAX_RUN_ATTEMPTS}):")
                jid, rid = _run_job(host, token, verify, fid)
                if not rid:
                    print("  could not start run — stopping"); sys.exit(1)
                state, entity = _poll(host, token, verify, jid, rid)
                row_count = _row_count() if state == "Completed" else 0
                if state == "Completed" and row_count > 0:
                    break
                if attempt < MAX_RUN_ATTEMPTS:
                    reason = (f"job state '{state}'" if state != "Completed"
                              else "job reported Completed but wrote 0 rows")
                    print(f"  {reason} — retrying in 20s (known transient "
                          f"watsonx.data metastore flakiness on this cluster, "
                          f"not necessarily a flow bug; _run_job() already "
                          f"deletes the failed job/run before creating a "
                          f"fresh one)")
                    time.sleep(20)

            print(f"\nFlow asset id : {fid}")
            print(f"Job asset id  : {jid}")
            print(f"Run asset id  : {rid}")
            print(f"Final state   : {state}")
            print(f"Rows written  : {row_count}")
            if state != "Completed" or row_count == 0:
                print(f"  gave up after {MAX_RUN_ATTEMPTS} attempts")
                print(json.dumps(entity, indent=2)[:2000])
                sys.exit(1)

            # Data is real and verified — now make it a CPD-visible asset too.
            # This does NOT create lineage (see docs/governance/
            # lineage-options.md); it only makes the table browsable/
            # governable in the project, the same as every dbt table already
            # is. Non-fatal: the run above already succeeded on its own terms.
            print(f"\nRefreshing the project's metadata import so "
                  f"{TGT_TABLE} becomes a CPD asset:")
            _refresh_catalog_asset(host, token, verify)

            # Emit OpenLineage events for this run so the DataStage flow
            # OpenLineage push path: emit events directly to Manta's
            # scanner-service with presto:// namespaces so Manta resolves
            # inputs/outputs to real Table catalog assets.  Non-fatal.
            print(f"\nEmitting OpenLineage events for DataStage flow lineage:")
            _emit_flow_lineage()

            # Original metadata-type probe — kept as a cheap change detector.
            # For the REAL native DataStage lineage scan (import_type=lineage,
            # project/flow scope), run: bin/demo datastage-native-scan
            # (manta_data_lineage_scan.py — completely independent path).
            _probe_datastage_native_lineage(host, token, verify)
        else:
            print(f"\nFlow created (asset id {fid}). Run with --run to compile + execute.")

    if args.verify:
        cur = _presto().cursor()
        fqn = f"{CATALOG}.{TGT_SCHEMA}.{TGT_TABLE}"
        cur.execute(f"SELECT * FROM {fqn} ORDER BY rek_status")
        rows = cur.fetchall()
        cols = [d[0] for d in cur.description]
        print(f"\n{fqn}  ({len(rows)} rows)")
        print("  " + " | ".join(cols))
        for row in rows:
            print("  " + " | ".join(str(v) for v in row))


if __name__ == "__main__":
    main()
