#!/usr/bin/env python3
# =============================================================================
#  provision_cpd_catalog.py — connection → project → metadata import → metadata
#  enrichment, end to end, over the CPD 5.3 REST API.
#
#  Where provision_ikc.py builds the *governance vocabulary* (categories, terms,
#  classifications, data classes) this script builds the *cataloguing pipeline*
#  that consumes it:
#
#     [1] platform connection  → watsonx.data Presto, in the Platform assets
#                                catalog, so every project on the cluster can
#                                reuse it
#     [2] project connection   → the same connector inside our project, because
#                                a metadata import resolves its connection by
#                                project, never by platform catalog
#     [3] project              → the container for the import and the enrichment
#     [4] metadata import      → one per build path (dbt, Spark, Kafka): its
#                                bronze/silver/gold schemas, never another path's
#     [5] metadata enrichment  → one per build path: profiling + data-class
#                                assignment + business term assignment, scoped to
#                                the Manufacturing categories
#
#  Every step is idempotent: it looks the object up by name first and adopts it
#  rather than creating a duplicate. Re-running is safe and is the intended way
#  to pick up after a failure. A name match is not ownership on this shared
#  cluster: objects created here carry an owner marker (is_ours), --drop only
#  deletes marked objects, and a same-named foreign project / DSD / credential
#  is refused or left unchanged unless --adopt-foreign. A lookup that fails
#  (5xx, 401, timeout) raises — it is never read as "absent".
#
#  Usage
#  -----
#    python scripts/governance/provision_cpd_catalog.py --dry-run
#    python scripts/governance/provision_cpd_catalog.py
#    python scripts/governance/provision_cpd_catalog.py --stage mdi --run
#    python scripts/governance/provision_cpd_catalog.py --status
#
#  Verified live against
#    https://cpd-cpd-instance.apps.cluster.example.com  (CPD 5.3,
#    watsonx.data 2.3) — see docs/governance/cpd-catalog-api.md for the endpoint
#    contracts and the traps behind each one.
# =============================================================================
"""Provision the CPD connection / project / MDI / MDE chain for the Manufacturing demo."""

from __future__ import annotations

import argparse
import csv
import json
import os
import re
import sys
import time
from dataclasses import dataclass
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))    # -> scripts/
sys.path.insert(0, str(REPO / "scripts" / "governance"))

# tls.init() must run BEFORE requests/urllib3 are imported (see scripts/lib/tls.py).
from lib import tls  # noqa: E402
tls.init()

import requests  # noqa: E402

# The shared progress vocabulary: one step frame, one detail line, one summary
# block, and an expected duration read out of logs/run-history.jsonl. This
# script spends most of its wall clock inside two job polls that used to print
# nothing at all for minutes on end.
from lib import progress, runlog  # noqa: E402
from lib.names import DATASTAGE_PROBE_LEGACY_MARKERS, datastage_probe_dsd_name  # noqa: E402,F401

# Reuse the auth ladder (password → API key → stored bearer token) that
# provision_ikc.py already hardened against this cluster's expiry behaviour.
from provision_ikc import resolve_token, _env, _ssl_verify  # noqa: E402
from document_catalog import document_everything, publish_to_catalog  # noqa: E402

try:
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover - the wrapper installs this
    load_dotenv = None

#: The tag every progress line from this script carries. `governance` is
#: provision_ikc.py; keeping them distinct is what makes a merged run log
#: readable when bin/demo runs both.
SRC = "catalog"

# progress writes to stderr and the report bodies below write to stdout, and
# bin/demo merges the two into one log file. Python block-buffers stdout as soon
# as it is a pipe rather than a terminal, so without this the two halves of the
# log arrive in the wrong order — the summary of a step before the step that
# produced it. Line buffering costs nothing here and makes the merged order the
# real order.
try:
    sys.stdout.reconfigure(line_buffering=True)
except (AttributeError, ValueError):   # pragma: no cover - not a text stream
    pass


# ---------------------------------------------------------------------------
# Names and descriptions of everything this script creates.
#
# CPD object names come from .env (each falls back to the default shown), so a
# shared cluster never collides and every script finds the same objects by name:
#
#   WXD_CPD_PROJECT     (ibmas-dlh-medallion-project)
#   WXD_CPD_CATALOG     (ibmas-dlh-medallion-catalog)
#   WXD_CPD_CONNECTION  (ibmas-watsonx-data-presto-con)
#   WXD_CPD_DSD         (ibmas-watsonx-data-presto-dsd)
#   WXD_CPD_MDI         (ibmas-dlh-medallion-mdi)       BASE name of the imports
#   WXD_CPD_MDE         (ibmas-dlh-medallion-mde)       BASE name of the enrichments
#   WXD_CPD_MDI_DBT     (<WXD_CPD_MDI>-dbt)             dbt build path
#   WXD_CPD_MDE_DBT     (<WXD_CPD_MDE>-dbt)
#   WXD_CPD_MDI_SPARK   (<WXD_CPD_MDI>-spark)           Spark build path
#   WXD_CPD_MDE_SPARK   (<WXD_CPD_MDE>-spark)
#   WXD_CPD_MDI_KAFKA   (<WXD_CPD_MDI>-kafka)           Kafka build path
#   WXD_CPD_MDE_KAFKA   (<WXD_CPD_MDE>-kafka)
#   WXD_SCHEMA          (dbt_lh)    dbt schema prefix
#   WXD_SPARK_SCHEMA    (spark_lh)  Spark schema prefix
#   WXD_KAFKA_SCHEMA    (kafka_lh_02_bronze) / WXD_KAFKA_MERGE_SCHEMA (kafka_lh)
#   DEMO_NAME           -> now only used inside descriptions / the project generator
#
# The provisioner adopts objects by name, so changing a name creates a NEW object
# rather than renaming the old one.  [unverified against the live cluster]
#
# The module-level constants below are plain strings in the module namespace
# but are populated at import time from the environment, so every downstream
# function that refers to PROJECT_NAME, CONNECTION_NAME, etc. sees the right
# value without any argument threading.
#
# DataStage artifacts (flow, job, DataStage-specific MDI) are named in
# create_complaints_status_summary_flow.py and manta_data_lineage_scan.py,
# which read WXD_CPD_PROJECT / WXD_DATASTAGE_PROJECT_NAME.
# ---------------------------------------------------------------------------

def _demo_name() -> str:
    """The deployment identity — prefix for every CPD artifact name."""
    return os.getenv("DEMO_NAME", "").strip() or "ibmas-lakehouse-demo"   # set-but-empty too


def _name(var: str, default: str) -> str:
    """CPD object name from the environment, falling back to the shared default."""
    return os.getenv(var, "").strip() or default


def _wxd_schema() -> str:
    return os.getenv("WXD_SCHEMA", "dbt_lh").strip()


# ---------------------------------------------------------------------------
# Ownership — this cluster is shared with the sibling ibmas-watsonxdata-dbt demo,
# and the default WXD_CPD_* names are identical in both. A name match therefore
# says nothing about who created an object, and a drop by bare name once took the
# other demo's catalog and connection with it.
#
# Every catalog, project, platform connection and DSD created here carries the
# owner marker in its description (written at create time only — nothing here
# rewrites a description later, so the sibling's objects can never acquire it).
# Objects created before the marker existed are recognised by the quoted
# "'<DEMO_NAME>'" every description template has always contained. Tags are NOT
# evidence: document_catalog tags adopted connections with DEMO_NAME too.
# ---------------------------------------------------------------------------

def owner_marker() -> str:
    """The token that marks a CPD object as created by this demo."""
    return f"[owner:{_demo_name()}]"


def is_ours(description: str | None, *, legacy: tuple[str, ...] = (),
            generator: str | None = None) -> bool:
    """Was this object created by this demo (DEMO_NAME), judging by what it carries?

    `legacy` adds substrings that identified our objects before the marker
    existed (the reporting PostgreSQL descriptions never named DEMO_NAME).
    """
    d = description or ""
    dn = _demo_name()
    if owner_marker() in d or f"'{dn}'" in d:
        return True
    if any(s and s in d for s in legacy):
        return True
    return bool(generator) and generator == dn


def foreign_hint(kind: str, name: str, env_var: str) -> str:
    """The actionable line printed whenever a same-named foreign object is met."""
    return (f"{kind} '{name}' exists but was not created by '{_demo_name()}' "
            f"(no {owner_marker()} in its description) — it is shared with, or "
            f"owned by, another demo. Set {env_var} in .env to a name of this "
            f"demo's own to stop sharing it")


def _governance_root() -> str:
    """Root IKC category used by the governance CSV import."""
    env_root = os.getenv("DEMO_GOVERNANCE_ROOT", "").strip()
    if env_root:
        return env_root

    categories_csv = REPO / "governance" / "ikc" / "01_categories.csv"
    try:
        with categories_csv.open(newline="", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                name = (row.get("Name") or "").strip()
                parent = (row.get("Category") or "").strip()
                if name and not parent:
                    return name
    except OSError:
        pass

    return _demo_name()


def _governance_categories_from_csv() -> list[str]:
    """Category names to include in the MDE governance scope, root first."""
    categories_csv = REPO / "governance" / "ikc" / "01_categories.csv"
    out: list[str] = []
    try:
        with categories_csv.open(newline="", encoding="utf-8") as f:
            for row in csv.DictReader(f):
                name = (row.get("Name") or "").strip()
                if name and name not in out:
                    out.append(name)
    except OSError:
        pass
    return out


def _build_names() -> None:
    """Populate module-level name constants from the current environment.

    Called once at module load (bottom of this block) and again at the start
    of main() after dotenv has been loaded, so interactive re-runs after an
    .env edit always pick up the latest values.
    """
    global PROJECT_NAME, PROJECT_DESC, PROJECT_GENERATOR
    global CONNECTION_NAME, CONNECTION_DESC
    global MDI_NAME, MDI_DESC, MDI_DBT_NAME
    global MDE_NAME, MDE_DESC, MDE_DBT_NAME
    global GOVERNANCE_CATEGORIES, PRIMARY_CATEGORY
    global DSD_NAME, DSD_DESC
    global TARGET_CATALOG_NAME, TARGET_CATALOG_DESC

    dn = _demo_name()
    schema = _wxd_schema()

    PROJECT_NAME = _name("WXD_CPD_PROJECT", "ibmas-dlh-medallion-project")
    PROJECT_DESC = (
        f"Governance workspace for the '{dn}' medallion lakehouse. "
        "Holds one metadata import and one metadata enrichment per build path "
        "(dbt, Spark, Kafka) over its bronze, silver and gold Iceberg tables in "
        f"watsonx.data (dbt schema prefix: {schema}); the enrichments profile the "
        "tables and assign business glossary terms. "
        f"{owner_marker()}"
    )
    # The transactional project API validates `generator`: >= 8 characters, no dots
    # or underscores. Hyphens are fine.
    PROJECT_GENERATOR = dn if len(dn) >= 8 else f"{dn}-lakehouse"

    CONNECTION_NAME = _name("WXD_CPD_CONNECTION", "ibmas-watsonx-data-presto-con")
    CONNECTION_DESC = (
        "IBM watsonx.data Presto engine {{engine}} for the '{dn}' lakehouse. "
        "Iceberg catalog '{{catalog}}', schemas {{schemas}}. "
        "Authenticates as {{user}} with a Cloud Pak for Data API key. {owner}"
    ).format(dn=dn, owner=owner_marker())

    # WXD_CPD_MDI / WXD_CPD_MDE are the BASE names; every build path gets its own suffix
    # (`<base>-dbt`, `-spark`, `-kafka`) so the three imports/enrichments sort together and
    # none looks like the "default" one. build_use_cases() derives the three names.
    MDI_NAME = _name("WXD_CPD_MDI", "ibmas-dlh-medallion-mdi")
    MDI_DBT_NAME = _name("WXD_CPD_MDI_DBT", f"{MDI_NAME}-dbt")
    MDI_DESC = (
        f"Metadata import for the '{dn}' deployment. "
        "Imports the technical metadata of the dbt-built medallion tables "
        f"(bronze, silver, gold; schema prefix: {schema}) from watsonx.data "
        "into the project. The Spark and Kafka build paths have imports of "
        "their own, so the three stay comparable."
    )

    MDE_NAME = _name("WXD_CPD_MDE", "ibmas-dlh-medallion-mde")
    MDE_DBT_NAME = _name("WXD_CPD_MDE_DBT", f"{MDE_NAME}-dbt")
    MDE_DESC = (
        f"Profiles the imported dbt medallion tables for '{dn}', assigns data "
        "classes, and matches columns against the business glossary."
    )

    # Governance categories scoping MDE term and data-class assignment.
    # DEMO_GOVERNANCE_CATEGORIES env var overrides; otherwise include every
    # category declared in the governance CSVs. CPD 5.3 does not treat the root
    # category as recursively including its children for data-class matching.
    root = _governance_root()
    _cats_env = os.getenv("DEMO_GOVERNANCE_CATEGORIES", "").strip()
    if _cats_env:
        GOVERNANCE_CATEGORIES = [c.strip() for c in _cats_env.split(",") if c.strip()]
    else:
        GOVERNANCE_CATEGORIES = _governance_categories_from_csv() or [root, "Data Governance"]
    PRIMARY_CATEGORY = root

    DSD_NAME = _name("WXD_CPD_DSD", "ibmas-watsonx-data-presto-dsd")
    DSD_DESC = (
        f"Presto query engine data source definition for '{dn}'. "
        "External (route): {{external_host}}:{{external_port}}. "
        "Internal (cluster-local, from GET /lakehouse/api/v3/presto_engines/{{id}}): "
        "{{internal_host}}:{{internal_port}}. "
        "Instance ID: {{instance_id}}. "
        f"{owner_marker()}"
    )

    TARGET_CATALOG_NAME = _name("WXD_CPD_CATALOG", "ibmas-dlh-medallion-catalog")
    TARGET_CATALOG_DESC = (
        f"Governed catalog for the '{dn}' medallion lakehouse. Destination for "
        "the silver and gold Iceberg tables of one build path in watsonx.data, "
        "together with their profiling results, assigned data classes and "
        "business glossary terms. Data protection rules are enforced on every "
        "asset, asset metadata is available to reporting, and enrichment "
        "properties are shared across workspaces. Re-adding an asset overwrites "
        "the original, and removing an asset purges it from storage. "
        f"{owner_marker()}"
    )


# _build_names() is called at import time further down, BELOW the stubs that
# declare these constants: called here, the stubs reset every name to "" and an
# importer (reset's verify probe, the DataStage scripts) looked up "" objects.

# The enrichment objectives to switch on. `assign_terms` is the one the whole
# exercise is about; `profile` is its prerequisite (a term is matched against a
# profiled column) and `analyze_quality` is what makes the results readable in
# the UI.
#
# `analyze_relationships` is the UI's "Set relationships": during the enrichment
# job it derives primary/foreign key candidates and relationships between assets
# and columns from the *profiling statistics and column-name similarity* — no
# second data scan. The deeper, value-comparing variant is a separate job; see
# MDE_RELATIONSHIP_ANALYSES below.
# "Expand metadata" (semantic_expansion: fuzzy matching + generative AI) needs a foundation model on the
# platform. This cluster has none (GET /ml/v1/foundation_model_specs -> total_count 0) and a run with the
# objective on fails after ~36 s: "Requested objective 'Expand metadata' cannot be executed because the
# required foundation model is currently not available." So it is off by default;
# WXD_CPD_MDE_EXPAND=true switches it on once an AI service / model exists.
MDE_EXPAND_METADATA = os.getenv("WXD_CPD_MDE_EXPAND", "false").strip().lower() in ("1", "true", "yes", "on")
MDE_OBJECTIVES = ["profile", "assign_terms", "analyze_quality", "analyze_relationships"] \
    + (["semantic_expansion"] if MDE_EXPAND_METADATA else [])

# What the suggested data quality checks are derived from
# (`objective.data_quality.structured.quality_origins`). The platform default is
# profiling alone; both of the others are switched on here deliberately:
#   business_terms  a term assigned to a column carries the quality expectations
#                   defined on the term, so the glossary — not just the observed
#                   values — decides what "good" means
#   relationships   the keys and relationships found by `analyze_relationships`
#                   become referential-integrity and uniqueness checks
MDE_QUALITY_ORIGINS = {
    "profiling": True,
    "business_terms": True,
    "relationships": True,
}

# The suggested data quality checks to enable. `referential_integrity` and
# `uniqueness` are the two that only mean something once relationships and keys
# are known, which is why the list travels with the origins above.
MDE_DQ_CHECKS = (
    "case", "completeness", "data_type", "format", "uniqueness",
    "range", "regex", "length", "possible_values", "data_class",
    "nonstandard_missing_values", "rule", "suspect_values",
    "referential_integrity", "history_stability",
)

# Deep key analysis — the pass that confirms the shallow suggestions by reading
# the data. It is NOT part of the enrichment job: it is started per analysis
# type against the enrichment area (POST .../start_relationship_analysis) and
# each type is its own job run.
#
# The API accepts only `pk_deep`, `fk_deep` and `overlap` here — `pk_shallow` /
# `fk_shallow` are rejected, because shallow *is* the `analyze_relationships`
# objective above. Primary keys first: foreign-key detection matches columns
# against the primary keys that pass.
MDE_RELATIONSHIP_ANALYSES = ("pk_deep", "fk_deep")

# "Moderate sampling": there is no named preset in this API — sampling is a
# percentage of the records, drawn at random, and 0 means every record. Half the
# data is a deliberate middle: enough rows for a uniqueness or overlap claim to
# survive review, far short of a full scan of every medallion table.
MDE_RELATIONSHIP_SAMPLING_PERCENT = 50

# Enrichment sampling = the UI's "Basic" preset. IBM's own MCP server
# (app/services/metadata_enrichment/utils/advanced_profiling_utils.py) defines it as:
# random sample, fixed analysis, 1,000 rows, 100 classify values, sample size named "Basic".
# (Moderate = 10,000 rows; Comprehensive = percentage 1.0, 100,000 rows.)
MDE_SAMPLING = {
    "structured": {
        "method": "random",
        "analysis_method": "fixed",
        "sample_size": {"name": "Basic",
                        "options": {"row_number": 1000, "classify_value_number": 100}},
    }
}

# Thresholds for the deep analysis. These are the platform's own defaults, named
# here because the analysis silently uses them and the numbers decide how much a
# steward has to review by hand.
MDE_RELATIONSHIP_CONFIG = {
    "max_number_of_multiple_columns": 3,    # widest composite key considered
    "min_confidence": 0.8,                  # below this, not even suggested
    "auto_selection": True,                 # accept the strongest candidates
    "auto_selection_threshold": 0.9,        # …at or above this confidence
    "pk_min_confidence": 0.9,               # a primary key has to be convincing
}

# ---------------------------------------------------------------------------
# Project-level enrichment settings — the UI's Manage ▸ Metadata enrichment.
#
# These are the *defaults every enrichment in the project inherits*, and they
# have to exist before the first job run: an enrichment reads them when it runs,
# so settings applied afterwards mean re-running to see any effect. This script
# therefore writes them immediately after the project is created.
#
# The confidence at which a key relationship is not only suggested but assigned
# without a steward confirming it. 0.8 is deliberately below the platform's 0.9:
# these are dbt-built tables with honest key columns, and the point of the demo
# is that the relationships show up on their own.
MDE_KEY_ANALYSIS_CONFIDENCE = 0.8

# Term-assignment tuning ("Tuning options" in the UI). The parameter values are
# the server's, not ours — the version *is* the preset, and the platform fills
# the five numbers in:
#   v1      neutral, every factor 0.0 — tuning enabled but doing nothing
#   v2      balanced: a 5% confidence cut for an algorithm suggesting more than
#           4 terms over the average, a 10% cut past 4 data classes, and a 10%
#           raise when several algorithms confirm each other
#   custom  your own five numbers, which then must be sent with them
MDE_TUNING_VERSION = "v2"

# "Gen AI based term assignment" (Manage > Metadata enrichment settings > Term assignment):
# a fourth method next to name matching, class based and ML based, which asks the LLM of the
# platform's AI service for suggestions. API field: term_assignment.llm_based_assignments.
# On by default here; WXD_CPD_MDE_LLM_TERMS=false switches it off again (the PATCH is then
# sent with false, so an earlier "on" is undone rather than left behind).
MDE_LLM_TERM_ASSIGNMENT = os.getenv("WXD_CPD_MDE_LLM_TERMS", "true").strip().lower() not in ("0", "false", "no", "off")

# Where the assets that train and adjust term assignment come from. "project"
# means this project's own enriched assets — the medallion tables — instead of
# any other catalog's assets. This ensures term assignment is tuned against the
# tables actually imported here.
MDE_TRAINING_SCOPE = "project"

# watsonx.data's connector id on this cluster: "IBM watsonx.data Presto".
# Resolved by name at runtime; this is the fallback and the documentation of
# what we expect to find.
LAKEHOUSE_DATASOURCE_NAME = "lakehouse"

# CPD Data Source Definition (DSD) for the Presto engine — the catalog-side
# registration IBM Manta Data Lineage's OpenLineage mapping rules resolve
# `presto://<host>:<port>` dataset namespaces against.
#
# A DSD is NOT its own REST resource: POST/GET /v2/datasource_definitions is a
# routing-level 404 on this cluster (plain-text "Error 404 - Not Found", not
# even a CAMS JSON error — nothing is wired to that path). A DSD is a generic
# catalog asset of type 'ibm_data_source' (GET /v2/asset_types/ibm_data_source;
# 'data_source_definition' itself 404s), and its scope_restrictions lock it to
# the Platform assets catalog only — never a project_id or another catalog_id.
# Confirmed live 2026-09-18 by reading back a real example already on this
# cluster (IBMAS-Reporting-Postgres-DSD, asset_id ee955f56-4081-413a-945f-
# 2b20531a9b99, created by the sibling ibmas-watsonxdata-dbt project against
# the identical cluster/catalog):
#   entity.ibm_data_source = {data_source_state, data_source_type_id,
#     data_source_endpoints: {values: [{host, port}, ...]}}
# `data_source_endpoints.values` is an array (confirmed via the asset type's
# own schema, GET /v2/asset_types/ibm_data_source) — one DSD can hold several
# endpoints, which is how a single Presto DSD carries both the external route
# and the internal cluster-local address. Each endpoint entry supports FOUR
# fields, not just host/port — the schema's `values.properties` also has
# `normalized_address` and `physical_collection` (label "Physical collection").
# There is no field literally named instance_id or crn, but `physical_collection`
# is what the CPD UI shows as "Instance ID or CRN" for a multi-tenant/CRN-based
# connector (it is the same field the search_data_source_definition MCP tool
# describes as "database name, bucket name, or project ID of the data source" —
# relabelled per connector, and watsonx.data's label for it is the instance
# id/CRN). Set it to WXD_INSTANCE_ID on every endpoint.
#
# `data_source_type_id` is a CAMS /v2/datasource_types id. It is bookkeeping on
# the DSD asset itself — what kind of system this is, for the CPD UI — not the
# field Manta's OpenLineage mapping resolves against: the predefined
# `presto://` namespace mapping (GET /gov_lineage/v2/scanner_configuration/
# openlineage/namespace_mappings) points at Manta's own technology_template
# registry, a completely separate id space from /v2/datasource_types (checked
# live 2026-09-18: neither "presto" nor "lakehouse"'s CAMS id appears anywhere
# in that response), and the tutorial at
# ibm.com/docs/en/watsonx/wdi/2.2.x?topic=events-openlineage-mappings-tutorial
# describes dataset resolution as "automatic data source assignment based on
# extracted hostname/port" — i.e. by matching data_source_endpoints, not this
# field. So this DSD is what it actually is: this cluster serves Presto through
# **IBM watsonx.data**, not a standalone Presto/Trino install, and every other
# asset in this chain (the connection, above) already says so — reuse
# LAKEHOUSE_DATASOURCE_NAME rather than resolving a second, generic "Presto"
# connector that would make this DSD the only thing in the chain disagreeing
# with itself about what it's registering.
# DSD_NAME / DSD_DESC / TARGET_CATALOG_NAME / TARGET_CATALOG_DESC are set by
# _build_names() above.  These stubs make IDEs and type-checkers happy and
# document the expected shape; they are overwritten before any function uses them.
DSD_NAME: str = ""
DSD_DESC: str = ""
TARGET_CATALOG_NAME: str = ""
TARGET_CATALOG_DESC: str = ""

PLATFORM_CATALOG_UID = "ibm-global-catalog"  # fixed uid of the Platform assets catalog

# The four options the catalog is asked to have, and the fields they map to.
# `is_governed` is fixed at creation and cannot be turned on afterwards, which is
# why a mismatch here is reported rather than patched.
# Which medallion layers belong in the consumer-facing catalog. Bronze is
# raw-typed landing data — correct types, no business logic, audit columns still
# attached — and publishing it invites consumers to build on the wrong layer.
# metricflow_time_spine is semantic-layer scaffolding, not a business entity, so
# it is excluded too. Silver is the governed cleansed layer; gold is the marts.
CATALOG_LAYERS = ("silver", "gold")

# Stubs populated by _build_names(); listed here for reference and IDE support.
PROJECT_NAME: str = ""
PROJECT_DESC: str = ""
PROJECT_GENERATOR: str = ""
CONNECTION_NAME: str = ""
CONNECTION_DESC: str = ""
MDI_NAME: str = ""            # base name; the per-path names are MDI_DBT_NAME / <base>-spark / <base>-kafka
MDI_DBT_NAME: str = ""
MDI_DESC: str = ""
MDE_NAME: str = ""
MDE_DBT_NAME: str = ""
MDE_DESC: str = ""
GOVERNANCE_CATEGORIES: list = []
PRIMARY_CATEGORY: str = ""

# Populate at import time — after the stubs above — so an importer that reads
# PROJECT_NAME, DSD_NAME, MDI_NAME … sees the .env value, not "". main() calls
# _build_names() again after load_dotenv() so that an .env file present on disk
# but not yet exported into the calling shell is honoured.
_build_names()


# ---------------------------------------------------------------------------
# Build paths ("use cases") — dbt, Spark, Kafka. One project, one metadata
# import and one metadata enrichment per path, so each can be demoed alone and
# the three stay comparable. The tables carry the same names on every path; what
# tells them apart is the schema in the asset's resource_key.
# ---------------------------------------------------------------------------

USE_CASE_KEYS = ("dbt", "spark", "kafka")


@dataclass(frozen=True)
class UseCase:
    key: str                  # "dbt" | "spark" | "kafka"
    prefix: str               # schema prefix, e.g. dbt_lh -> dbt_lh_02_bronze
    raw: "str | None"         # raw schema, None for Kafka (no raw layer)
    mdi_name: str
    mdi_desc: str
    mde_name: str
    mde_desc: str

    def layer_schemas(self) -> list[str]:
        """bronze, silver and gold — the governed scope."""
        return [f"{self.prefix}_{n}" for n in ("02_bronze", "03_silver", "04_gold")]

    def schemas(self, *, include_raw: bool = False) -> list[str]:
        out = list(self.layer_schemas())
        if include_raw and self.raw:
            out.insert(0, self.raw)
        return out

    def owns(self, schema: str) -> bool:
        """Is this schema one of this build path's (raw included)?"""
        return schema == self.raw or schema.startswith(f"{self.prefix}_0")


def build_use_cases() -> list[UseCase]:
    """The three build paths, from the environment. Safe to call repeatedly."""
    dn = _demo_name()
    dbt = _wxd_schema()
    spark = _env("WXD_SPARK_SCHEMA", "spark_lh")
    kafka = (os.getenv("WXD_KAFKA_MERGE_SCHEMA", "").strip()
             or os.getenv("WXD_KAFKA_SCHEMA", "").strip() or "kafka_lh")
    kafka = kafka.rsplit("_0", 1)[0] if "_0" in kafka else kafka
    mdi_spark = _name("WXD_CPD_MDI_SPARK", f"{MDI_NAME}-spark")
    mde_spark = _name("WXD_CPD_MDE_SPARK", f"{MDE_NAME}-spark")
    mdi_kafka = _name("WXD_CPD_MDI_KAFKA", f"{MDI_NAME}-kafka")
    mde_kafka = _name("WXD_CPD_MDE_KAFKA", f"{MDE_NAME}-kafka")

    def mdi_desc(label: str, prefix: str) -> str:
        return (f"Metadata import for the '{dn}' deployment, {label} build path. "
                f"Imports the technical metadata of the {label}-built medallion "
                f"tables (bronze, silver, gold; schema prefix: {prefix}) from "
                "watsonx.data into the project.")

    def mde_desc(label: str) -> str:
        return (f"Profiles the imported {label} medallion tables for '{dn}', "
                "assigns data classes, and matches columns against the business "
                "glossary.")

    return [
        UseCase("dbt", dbt, _env("WXD_INGEST_SCHEMA", f"{dbt}_01_raw"),
                MDI_DBT_NAME, MDI_DESC, MDE_DBT_NAME, MDE_DESC),
        UseCase("spark", spark, f"{spark}_01_raw",
                mdi_spark, mdi_desc("Spark", spark), mde_spark, mde_desc("Spark")),
        UseCase("kafka", kafka, None,
                mdi_kafka, mdi_desc("Kafka", kafka), mde_kafka, mde_desc("Kafka")),
    ]


def use_case_scope(schema_paths: list[str], uc: UseCase, *,
                   include_raw: bool) -> list[str]:
    """The schemas of one build path out of what the connection exposes.

    Bronze, silver and gold (raw only with --include-raw) — never the whole
    catalog, and never another path's schemas.
    """
    wanted = []
    for p in schema_paths:
        leaf = p.strip("/").split("/")[-1]
        if leaf == uc.raw and not include_raw:
            continue
        if uc.owns(leaf):
            wanted.append(p)
    return sorted(wanted)


def asset_schema(asset: dict) -> str:
    """Schema of a data asset, from `metadata.resource_key`
    (`lh_<id>:/iceberg_data/<schema>/<table>`). Empty when it cannot be read."""
    key = (asset.get("metadata", {}) or {}).get("resource_key") or ""
    parts = key.split(":", 1)[-1].strip("/").split("/")
    return parts[1] if len(parts) >= 3 else ""


TARGET_CATALOG_SETTINGS = {
    "is_governed": True,             # Enforce data protection rules
    "is_sharing_properties": True,   # Share properties across workspaces
}
TARGET_CATALOG_CONFIG = {
    "reporting_authorized": True,     # Allow reporting on asset metadata
    "duplicate_action": "UPDATE",     # Overwrite the original asset if re-created
    "default_purge_on_delete": True,  # Purge assets automatically upon removal
}


# ---------------------------------------------------------------------------
# Transport
# ---------------------------------------------------------------------------

class CPDError(RuntimeError):
    pass


_SECRET_KEYS = {"api_key", "apikey", "password", "user_apikey", "token", "secret"}


def _redact(obj):
    """A copy of a request body with every credential value replaced.

    Covers plain keys (`properties.api_key`) and json-patch ops whose path
    ends in one (`{"op": "add", "path": "/properties/password", "value": …}`).
    """
    if isinstance(obj, dict):
        path = str(obj.get("path", ""))
        leaf = path.rsplit("/", 1)[-1].lower()
        out = {}
        for k, v in obj.items():
            if k.lower() in _SECRET_KEYS or (k == "value" and leaf in _SECRET_KEYS):
                out[k] = "***"
            else:
                out[k] = _redact(v)
        return out
    if isinstance(obj, list):
        return [_redact(v) for v in obj]
    return obj


class CPD:
    """A thin, retrying client for the CPD APIs this script touches.

    Retries transport failures only. An HTTP status is a real answer and is
    never retried — this cluster drops connections often enough that the
    distinction matters.
    """

    def __init__(self, host: str, token: str, verify, dry_run: bool = False):
        """Hold the session, the TLS setting and whether writes are real.

        `dry_run` lives on the client rather than being threaded through every
        call site, because a single missed argument would make a "dry" run
        write to the cluster.
        """
        self.host = host.rstrip("/")
        self.verify = verify
        self.dry_run = dry_run
        self.s = requests.Session()
        self.s.headers.update({
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
        })

    def _url(self, path: str) -> str:
        """Absolute URL for a CPD path. Every call in this file passes a path."""
        return f"https://{self.host}{path}"

    def request(self, method: str, path: str, *, write: bool = False, **kw):
        """One HTTP call, retried on transport failure only.

        `write=True` is what makes --dry-run mean anything: it is the marker
        that this call changes the cluster, and a dry run prints the request
        and answers None instead of sending it. Every caller therefore has to
        cope with a None response — that is not defensive coding, it is the
        dry-run contract.
        """
        if write and self.dry_run:
            progress.detail(SRC, f"{method} {path}", "DRY")
            if kw.get("json") is not None:
                # Redacted: a connection create or credential patch carries the
                # API key / password, and this line lands in logs/.
                body = json.dumps(_redact(kw["json"]), ensure_ascii=False)
                progress.detail(SRC, f"{body[:400]}{'…' if len(body) > 400 else ''}")
            return None

        last = None
        for attempt in range(4):
            try:
                r = self.s.request(method, self._url(path), verify=self.verify,
                                   timeout=180, **kw)
                return r
            except (requests.ConnectionError, requests.Timeout,
                    requests.exceptions.ChunkedEncodingError) as exc:
                last = exc
                time.sleep(2 ** attempt)
        raise CPDError(f"{method} {path} failed after retries: {last}")

    def get(self, path, **kw):
        """A read. Never suppressed by --dry-run — reads are what it inspects."""
        return self.request("GET", path, **kw)

    def post(self, path, **kw):
        """A create. Marked as a write, so --dry-run prints it and sends nothing."""
        return self.request("POST", path, write=True, **kw)

    def patch(self, path, **kw):
        """An update. Marked as a write for the same reason as post()."""
        return self.request("PATCH", path, write=True, **kw)

    def delete(self, path, **kw):
        """A removal. Marked as a write for the same reason as post()."""
        return self.request("DELETE", path, write=True, **kw)

    @staticmethod
    def ok(r) -> bool:
        """2xx, and not the None that a dry run hands back."""
        return r is not None and 200 <= r.status_code < 300

    @staticmethod
    def why(r) -> str:
        """The most specific error string the response carries."""
        if r is None:
            return "dry-run"
        try:
            d = r.json()
        except Exception:
            return f"HTTP {r.status_code}: {r.text[:300]}"
        for key in ("reason", "message", "errors", "trace"):
            if key in d:
                return f"HTTP {r.status_code}: {d[key]}"
        return f"HTTP {r.status_code}: {json.dumps(d)[:300]}"


def _lookup_ok(api: CPD, r, what: str) -> bool:
    """Is this lookup response a real answer? Raises when it is not.

    A lookup has three outcomes, not two: found, genuinely absent, and "could
    not tell". Folding the third into "absent" is what made a 503 from
    catalog-api print "nothing to drop", made `_confirm_gone` report "verified
    gone" over an object that was still there, and made ensure_connection POST
    a second same-named connection after one transient 5xx on the GET.

    True for 2xx, False for None (the dry-run contract) and for 404, CPDError
    for everything else — 401, 403, 5xx — so a caller can never read an outage
    as an empty cluster.
    """
    if r is None:
        return False
    if 200 <= r.status_code < 300:
        return True
    if r.status_code == 404:
        return False
    raise CPDError(f"{what} lookup failed — {api.why(r)}")


# ---------------------------------------------------------------------------
# [0] Catalogs — is this a fresh instance?
# ---------------------------------------------------------------------------

def check_catalogs(api: CPD) -> dict:
    """Confirm IKC's two post-install catalogs exist.

    On a genuinely fresh instance the 'wkc post install' job has not run and
    neither catalog is present. Nothing downstream works in that state, so this
    is a precondition, not a nicety.
    """
    r = api.get("/v2/catalogs?limit=100")
    if not api.ok(r):
        raise CPDError(f"cannot list catalogs — {api.why(r)}")
    # /v2/catalogs is its own snowflake: the list key is "catalogs", not the
    # "resources" every other v2 collection uses.
    cats = r.json().get("catalogs") or r.json().get("resources") or []
    found = {}
    for c in cats:
        e = c.get("entity", {})
        found[e.get("uid") or e.get("name")] = {
            "guid": c["metadata"]["guid"],
            "name": e.get("name"),
            "governed": e.get("is_governed"),
        }
    platform = found.get(PLATFORM_CATALOG_UID)
    default = found.get("ibm-default-catalog")
    progress.detail(SRC, f"catalogs on the instance: {len(cats)}")
    for key, label in ((PLATFORM_CATALOG_UID, "Platform assets catalog"),
                       ("ibm-default-catalog", "Default catalog")):
        hit = found.get(key)
        progress.detail(SRC, f"{label:24} {hit['guid'] if hit else '(absent)'}",
                        "OK" if hit else "FAIL")
    if not platform:
        raise CPDError(
            "The Platform assets catalog is absent. IKC's post-install job has "
            "not completed on this instance — no connection or catalog work can "
            "proceed until it has."
        )

    # The explicit governance-initialisation signal. Better than inferring it
    # from whether default categories happen to exist, and it also carries the
    # build version — /api/v1/aboutInfo is a 404 on this deployment.
    hb = api.get("/v3/glossary_status/heartbeat")
    if api.ok(hb):
        b = hb.json()
        progress.detail(SRC, f"glossary service          {b.get('status')} "
                             f"build {b.get('version')} (db2 {b.get('db2_status')})")
    ti = api.get("/v3/glossary_status/tenant_init_status")
    if api.ok(ti):
        state = ti.json().get("status")
        progress.detail(SRC, f"governance tenant         {state}",
                        "OK" if state == "READY" else "FAIL")
        if state != "READY":
            raise CPDError(
                f"the governance tenant is '{state}', not READY — initialise it "
                f"with POST /v3/glossary_status/tenant_init before continuing"
            )
    return {"platform": platform, "default": default}


def prime_catalog_storage(api: CPD, catalog_id: str) -> bool:
    """Force the catalog's storage root into existence.

    A freshly created catalog has no storage root, and the first thing that
    needs one is a *publish from a project* — which then fails with

        NGPDL4105E: Failed to copy object … target container_type='catalog' …
        message='{"reason":"Target root location does not exist"}'

    Creating an asset natively *in* the catalog does not need to copy anything,
    and the root exists afterwards. So we create a throwaway asset and delete it
    again; publishing works from then on. Observed on this cluster — the first
    publish failed, a native create succeeded, and the same publish then went
    through for all 12 assets.

    `/v2/asset_files` would be the direct way to provision it, but it answers
    403 "Permission denied to non service" to a user token.
    """
    body = {
        "metadata": {
            "asset_type": "data_asset",
            "name": "__storage_bootstrap",
            "description": "Temporary asset used to provision the catalog's "
                           "storage root. Safe to delete.",
            "origin_country": "us",
            "rov": {"mode": 0},
        },
        "entity": {"data_asset": {"mime_type": "application/octet-stream"}},
    }
    r = api.post(f"/v2/assets?catalog_id={catalog_id}",
                 headers={"Content-Type": "application/json"}, json=body)
    if api.dry_run:
        return True
    if not api.ok(r):
        progress.detail(SRC, f"could not prime the catalog's storage — {api.why(r)}",
                        "WARN")
        return False
    asset_id = r.json()["metadata"]["asset_id"]
    d = api.request("DELETE", f"/v2/assets/{asset_id}?catalog_id={catalog_id}", write=True)
    if not api.ok(d):
        # The root exists either way — only a stray throwaway asset is left.
        progress.detail(SRC, f"throwaway asset __storage_bootstrap {asset_id} left "
                             f"in the catalog — delete it in the UI ({api.why(d)})",
                        "WARN")
    progress.detail(SRC, "catalog storage root provisioned", "OK")
    return True


# ---------------------------------------------------------------------------
# Dropping the CPD chain
# ---------------------------------------------------------------------------

def _confirm_gone(label: str, still_there, attempts: int = 12, delay: int = 5) -> bool:
    """Read the object back until it is really gone.

    Deletion here is asynchronous more often than not: the DELETE answers 2xx
    and the object is still readable for a while. A reset that trusts the status
    code reports success and leaves the object behind, which is worse than
    failing — the next provisioning run adopts the survivor by name and the
    "clean rebuild" silently continues from the old state.

    A lookup that fails (CPDError from _lookup_ok) is "unknown", not "gone":
    it is polled again, and an answer that is still unknown at the end counts
    as a failure. Only a lookup that succeeded and came back empty proves it.
    """
    unknown = ""
    for attempt in range(attempts):
        try:
            present = still_there()
        except CPDError as exc:
            if not unknown:
                print(f"     cannot read {label} back yet — {exc}")
            unknown = str(exc)
        else:
            unknown = ""
            if not present:
                print(f"     verified gone: {label}")
                return True
        if attempt < attempts - 1:
            time.sleep(delay)
    if unknown:
        print(f"     [FAIL] {label} could not be verified gone — {unknown}")
        return False
    print(f"     [FAIL] {label} still present after "
          f"{attempts * delay}s — it was NOT deleted")
    return False


#: A run in any other state is still busy — including `Canceling` and `Paused`.
_TERMINAL_JOB_STATES = ("Completed", "CompletedWithErrors", "CompletedWithWarnings",
                        "Failed", "Canceled")


def _clear_datastage_flows_and_jobs(api: CPD, project_id: str) -> None:
    """Delete every `data_intg_flow` and `job` asset in the project.

    The project DELETE cascades ordinary data assets fine, but refuses with
    HTTP 500 "Cannot delete the project due to active jobs" while a
    DataStage flow's job asset is around — and DataStage's own compile step
    auto-creates an orphan companion job asset ("<FlowName>.DataStage job",
    separate from the explicitly-created job) that this repo's own
    create_complaints_status_summary_flow.py cleanup never catches, because
    it only matches the CURRENT FLOW_NAME/JOB_NAME and an orphan is left
    behind by an earlier rename. Confirmed live 2026-09-18: project delete
    failed with exactly that 500 until the flow, its job, and the orphan job
    were deleted by hand; it then succeeded immediately (204).

    `GET /v2/jobs` under-lists CAMS job assets on this cluster (found 0 here
    where `POST /v2/asset_types/job/search` found 53) — use the asset-type
    search, not the jobs list, to actually find them all. Runs are cancelled
    first (same non-terminal-run precondition MDE deletion needs), then the
    asset itself is deleted outright — the project is about to be destroyed,
    so there is nothing here worth preserving.
    """
    for asset_type in ("job", "data_intg_flow"):
        r = api.post(f"/v2/asset_types/{asset_type}/search?project_id={project_id}&limit=200",
                     json={"query": "*:*"})
        if not api.ok(r):
            continue
        assets = r.json().get("results", []) or r.json().get("resources", [])
        if not assets:
            continue
        print(f"     clearing {len(assets)} '{asset_type}' asset(s) ...")
        for a in assets:
            aid = a.get("metadata", {}).get("asset_id")
            name = a.get("metadata", {}).get("name", aid)
            if not aid:
                continue
            if asset_type == "job":
                rr = api.get(f"/v2/jobs/{aid}/runs?project_id={project_id}")
                if api.ok(rr):
                    runs = rr.json().get("results", []) or rr.json().get("resources", [])
                    for run in runs:
                        state = run.get("entity", {}).get("job_run", {}).get("state")
                        run_id = run.get("metadata", {}).get("asset_id")
                        if run_id and state not in _TERMINAL_JOB_STATES:
                            api.post(f"/v2/jobs/{aid}/runs/{run_id}/cancel"
                                     f"?project_id={project_id}")
            d = api.delete(f"/v2/assets/{aid}?project_id={project_id}")
            if api.ok(d):
                print(f"       [OK] {asset_type} {name}  ({aid})")
            else:
                print(f"       [WARN] {asset_type} {name} ({aid}) — {api.why(d)}")


def drop_cpd_chain(api: CPD, *, assume_yes: bool = False) -> int:
    """Delete everything this project created in CPD, verifying each removal.

    Order matters and is the reverse of creation:

      catalog             takes its published assets and its connection copy
      project             cascades its data assets, jobs, MDI, MDE and the
                          project-scoped connection reference
      DSDs                the Presto DSD and the DataStage native-lineage probe
                          DSD ('<DEMO_NAME> - DataStage Native Lineage Probe',
                          created by `datastage-demo` / `datastage-native-scan`)
      platform connection last, because the project's connection is a
                          reference to it and CPD refuses to remove the target
                          while a reference exists

    The IKC governance artifacts are NOT touched here — they are instance-wide
    and belong to provision_ikc.py --drop, which scopes them by category id.

    Only objects that carry this demo's owner marker are deleted (see
    is_ours). A same-named object without it belongs to — or is shared with —
    another demo on this cluster and is listed as KEPT, never deleted. Every
    lookup raises on an HTTP error (_lookup_ok), so an outage aborts the drop
    instead of being reported as "nothing to drop".
    """
    print("\n== dropping the CPD chain ==")

    try:
        platform_catalog_id = platform_catalog_guid(api)
        cat = find_catalog(api, TARGET_CATALOG_NAME)
        proj = find_project_obj(api, PROJECT_NAME)
        conn = (find_connection_obj(api, CONNECTION_NAME, catalog_id=platform_catalog_id)
                if platform_catalog_id else None)
        dsd = find_dsd_obj(api, DSD_NAME, platform_catalog_id) if platform_catalog_id else None
        probe_name = datastage_probe_dsd_name()
        probe = (find_dsd_obj(api, probe_name, platform_catalog_id)
                 if platform_catalog_id else None)
    except CPDError as exc:
        print(f"   [FAIL] cannot tell what exists — {exc}")
        print("   nothing was deleted; re-run once the cluster answers")
        return 1

    catalog_id = cat["metadata"]["guid"] if cat else None
    project_id = proj["metadata"]["guid"] if proj else None
    platform_conn = conn["metadata"]["asset_id"] if conn else None
    dsd_id = dsd["metadata"]["asset_id"] if dsd else None
    probe_id = probe["metadata"]["asset_id"] if probe else None
    owned = {
        "catalog": bool(cat) and catalog_is_ours(cat),
        "project": bool(proj) and is_ours(
            (proj.get("entity") or {}).get("description"),
            generator=(proj.get("entity") or {}).get("generator")),
        "data source definition": bool(dsd) and is_ours(
            (dsd.get("metadata") or {}).get("description")),
        "platform connection": bool(conn) and is_ours(
            (conn.get("entity") or {}).get("description")),
        # The name already carries DEMO_NAME; the description confirms it is this
        # repo's probe (owner marker, or the text both creators have always written).
        "DataStage probe DSD": bool(probe) and is_ours(
            (probe.get("metadata") or {}).get("description"),
            legacy=DATASTAGE_PROBE_LEGACY_MARKERS),
    }
    env_of = {"catalog": "WXD_CPD_CATALOG", "project": "WXD_CPD_PROJECT",
              "data source definition": "WXD_CPD_DSD",
              "platform connection": "WXD_CPD_CONNECTION",
              "DataStage probe DSD": "DEMO_NAME"}

    targets = [
        ("catalog", TARGET_CATALOG_NAME, catalog_id),
        ("project", PROJECT_NAME, project_id),
        ("data source definition", DSD_NAME, dsd_id),
        ("DataStage probe DSD", probe_name, probe_id),
        ("platform connection", CONNECTION_NAME, platform_conn),
    ]
    kept = [t for t in targets if t[2] and not owned[t[0]]]
    for kind, name, oid in kept:
        print(f"   [KEEP] {kind:20} {name:38} {oid}")
        print(f"          {foreign_hint(kind, name, env_of[kind])}")
    if catalog_id and not owned["catalog"]:
        print("          assets this demo published into that catalog stay there too "
              "— remove them in the UI if they should go")
    # Never delete what is not ours, whatever the confirmation says.
    catalog_id = catalog_id if owned["catalog"] else None
    project_id = project_id if owned["project"] else None
    dsd_id = dsd_id if owned["data source definition"] else None
    probe_id = probe_id if owned["DataStage probe DSD"] else None
    platform_conn = platform_conn if owned["platform connection"] else None

    present = [t for t in targets if t[2] and owned[t[0]]]
    if not present:
        print("   nothing of ours to drop — no catalog, project, DSD, DataStage probe "
              "DSD or platform connection carries this demo's owner marker  [OK]")
        return 0

    print("   this deletes, on "
          f"{_env('WXD_CPD_HOST')}:")
    for kind, name, oid in present:
        print(f"     {kind:20} {name:38} {oid}")
    if project_id:
        n = api.request("POST", f"/v2/asset_types/data_asset/search"
                                f"?project_id={project_id}&limit=200",
                        write=False, json={"query": "*:*"})
        if api.ok(n):
            print(f"     {'data assets':20} {len(n.json().get('results', []))} in the project "
                  f"(removed with it)")
    print("   the IKC glossary is NOT dropped here — use: bin/demo governance --drop-only")

    if not assume_yes and not api.dry_run:
        if not sys.stdin.isatty():
            print("\n   Refusing to drop non-interactively without --yes.")
            return 1
        if input("\n   Type DELETE to proceed (anything else aborts): ").strip() != "DELETE":
            print("   Aborted — nothing was deleted.")
            return 1

    rc = 0

    if catalog_id:
        print(f"\n   catalog {TARGET_CATALOG_NAME}")
        r = api.delete(f"/v2/catalogs/{catalog_id}")
        if not api.dry_run:
            if not api.ok(r):
                print(f"     [FAIL] delete refused — {api.why(r)}")
                rc = 1
            elif not _confirm_gone(f"catalog {catalog_id}",
                                   lambda: find_catalog(api, TARGET_CATALOG_NAME) is not None):
                rc = 1

    if project_id:
        print(f"\n   project {PROJECT_NAME}")
        if not api.dry_run:
            _clear_datastage_flows_and_jobs(api, project_id)
        r = api.delete(f"/transactional/v2/projects/{project_id}")
        if not api.dry_run:
            if not api.ok(r):
                print(f"     [FAIL] delete refused — {api.why(r)}")
                rc = 1
            elif not _confirm_gone(f"project {project_id}",
                                   lambda: find_project(api, PROJECT_NAME) is not None):
                rc = 1
            else:
                print("     an IKC reporting zone that named this project now points "
                      "at a deleted one — after the next  bin/demo catalog --run,  "
                      "re-run  bin/demo reporting-db --register-only")

    if dsd_id and platform_catalog_id:
        print(f"\n   data source definition {DSD_NAME}")
        r = api.delete(f"/v2/assets/{dsd_id}?catalog_id={platform_catalog_id}")
        if not api.dry_run:
            if not api.ok(r):
                print(f"     [FAIL] delete refused — {api.why(r)}")
                rc = 1
            elif not _confirm_gone(f"DSD {dsd_id}",
                                   lambda: find_dsd(api, DSD_NAME, platform_catalog_id) is not None):
                rc = 1

    if probe_id and platform_catalog_id:
        print(f"\n   DataStage probe DSD {probe_name}")
        r = api.delete(f"/v2/assets/{probe_id}?catalog_id={platform_catalog_id}")
        if not api.dry_run:
            if not api.ok(r):
                print(f"     [FAIL] delete refused — {api.why(r)}")
                rc = 1
            elif not _confirm_gone(f"DSD {probe_id}",
                                   lambda: find_dsd(api, probe_name, platform_catalog_id) is not None):
                rc = 1

    if platform_conn and platform_catalog_id:
        print(f"\n   platform connection {CONNECTION_NAME}")
        r = api.delete(f"/v2/connections/{platform_conn}?catalog_id={platform_catalog_id}")
        if not api.dry_run:
            if not api.ok(r):
                print(f"     [FAIL] delete refused — {api.why(r)}")
                rc = 1
            elif not _confirm_gone(
                    f"connection {platform_conn}",
                    lambda: find_connection(api, CONNECTION_NAME,
                                            catalog_id=platform_catalog_id) is not None):
                rc = 1

    print("\n   [OK] CPD chain dropped and verified" if rc == 0
          else "\n   [FAIL] some objects survived — see above")
    return rc


def find_catalog(api: CPD, name: str) -> dict | None:
    """The whole catalog object for `name`, or None.

    The object rather than the guid, because callers need `entity` to check the
    settings a catalog was created with — `is_governed` in particular cannot be
    changed afterwards, so it has to be read, not assumed.
    """
    r = api.get("/v2/catalogs?limit=100")
    if not _lookup_ok(api, r, "catalog"):
        return None
    for c in (r.json().get("catalogs") or r.json().get("resources") or []):
        if c.get("entity", {}).get("name") == name:
            return c
    return None


def platform_catalog_guid(api: CPD) -> str | None:
    """The Platform assets catalog's guid, quietly — for teardown and probes.

    check_catalogs() prints a section and raises on a missing platform catalog,
    neither of which belongs in a teardown path. An HTTP error still raises
    (via _lookup_ok): "cannot list catalogs" is not "no platform catalog".
    """
    r = api.get("/v2/catalogs?limit=100")
    if not _lookup_ok(api, r, "platform catalog"):
        return None
    for c in (r.json().get("catalogs") or r.json().get("resources") or []):
        if c.get("entity", {}).get("uid") == PLATFORM_CATALOG_UID:
            return c["metadata"]["guid"]
    return None


def catalog_is_ours(cat: dict) -> bool:
    """Was this catalog object created by this demo? See is_ours."""
    e = cat.get("entity") or {}
    return is_ours(e.get("description"), generator=e.get("generator"))


def ensure_governed_catalog(api: CPD, name: str) -> tuple[str | None, list[str]]:
    """Find or create the governed catalog. Returns (guid, list of complaints).

    Two things have to be right together, and their failure modes look unrelated:

      bucket_type "assetfiles"     must match the project's own storage type. An
                                   S3 bucket is accepted at create time and then
                                   refuses every publish with ATTSV3058E
                                   "bucket types are not the same".
      check_bucket_existence=false is required, not optional: with the check on
                                   the create 404s with BUCSV3015E, because the
                                   catalog's bucket cannot exist before the
                                   catalog does.

    And a 201 here proves nothing — probes returned a guid and were then absent
    from GET /v2/catalogs entirely. The list is read back before believing it.
    """
    existing = find_catalog(api, name)
    if existing and not catalog_is_ours(existing):
        # Publishing into a shared catalog is allowed — sharing it is a choice
        # made through WXD_CPD_CATALOG — but it is said, not done silently.
        progress.detail(SRC, foreign_hint("catalog", name, "WXD_CPD_CATALOG"), "WARN")
    if not existing:
        payload = {
            "name": name,
            "description": TARGET_CATALOG_DESC,
            "generator": PROJECT_GENERATOR,
            "bss_account_id": "999",
            **TARGET_CATALOG_SETTINGS,
            "configurations": dict(TARGET_CATALOG_CONFIG),
            # assetfiles, to match the project's own storage type. An S3 bucket
            # is accepted here but then refuses every publish from an assetfiles
            # project: "bucket types are not the same. The source bucket is of
            # type 'assetfiles', and the target bucket ... ".
            "bucket": {"bucket_type": "assetfiles"},
        }
        # check_bucket_existence=false is required, not optional: with the check
        # on, the create 404s with BUCSV3015E because the catalog's own bucket
        # cannot exist before the catalog does.
        r = api.post("/v2/catalogs?check_bucket_existence=false",
                     headers={"Content-Type": "application/json"}, json=payload)
        if api.dry_run:
            return "<catalog-id>", []
        if not api.ok(r):
            raise CPDError(f"catalog create failed — {api.why(r)}")
        # A 201 is not proof: the bucket step can fail afterwards and the catalog
        # is discarded silently. Read the list back.
        existing = find_catalog(api, name)
        if not existing:
            raise CPDError(
                "the catalog create returned success but the catalog is absent "
                "from GET /v2/catalogs — the storage step was rejected. Create "
                "the catalog once in the UI instead; its dialog provisions "
                "storage through a service-only path."
            )
        progress.detail(SRC, f"catalog '{name}' created  "
                             f"{existing['metadata']['guid']}", "OK")
        if not prime_catalog_storage(api, existing["metadata"]["guid"]):
            # Not a problem of its own: publish_to_catalog primes and retries
            # once on "Target root location does not exist".
            progress.detail(SRC, "the first publish will retry priming the storage root")
        # A reporting registration made before this catalog existed does not
        # report on it; the reporting stage reconciles its zone when re-run.
        progress.detail(SRC, "if IKC reporting is set up, add this catalog to its "
                             "zone:  bin/demo reporting-db --register-only")

    guid = existing["metadata"]["guid"]
    e = existing["entity"]
    cfg = e.get("configurations", {}) or {}
    progress.detail(SRC, f"catalog '{name}'  {guid}", "OK")

    # Verify the four requested options rather than assume them. is_governed in
    # particular is fixed at creation time — it cannot be switched on later.
    labels = {
        "is_governed": "enforce data protection rules",
        "is_sharing_properties": "share properties across workspaces",
        "reporting_authorized": "allow reporting on asset metadata",
        "duplicate_action": "overwrite the original asset if re-created",
        "default_purge_on_delete": "purge assets automatically upon removal",
    }
    complaints = []
    for key, want in TARGET_CATALOG_SETTINGS.items():
        got = e.get(key)
        progress.detail(SRC, f"{labels[key]:38} {got}",
                        "OK" if got == want else "WARN")
        if got != want:
            complaints.append(f"{labels[key]}: expected {want}, found {got}")
    for key, want in TARGET_CATALOG_CONFIG.items():
        got = cfg.get(key)
        progress.detail(SRC, f"{labels[key]:38} {got}",
                        "OK" if got == want else "WARN")
        if got != want:
            complaints.append(f"{labels[key]}: expected {want}, found {got}")
    if complaints:
        progress.detail(SRC, "the catalog does not match the requested settings:",
                        "WARN")
        for c in complaints:
            progress.detail(SRC, f"- {c}")
        progress.detail(SRC, "'Enforce data protection rules' is fixed at creation "
                             "and cannot be enabled later — recreate the catalog "
                             "to change it.")
    return guid, complaints


# ---------------------------------------------------------------------------
# [1] Project
# ---------------------------------------------------------------------------

def find_project(api: CPD, name: str) -> str | None:
    """The project's guid, or None. Name is the only stable handle we have.

    `?name=` is a server-side filter, not a search: it still has to be checked
    against the row that comes back, because the filter matches loosely and
    adopting the wrong project by a near name would write this demo's assets
    into someone else's workspace.
    """
    p = find_project_obj(api, name)
    return p["metadata"]["guid"] if p else None


def find_project_obj(api: CPD, name: str) -> dict | None:
    """The project's list row ({metadata, entity}) — entity carries the
    description and generator the ownership check reads."""
    r = api.get(f"/v2/projects?limit=100&name={requests.utils.quote(name)}")
    if not _lookup_ok(api, r, "project"):
        return None
    for p in r.json().get("resources", []):
        if p.get("entity", {}).get("name") == name:
            return p
    return None


def ensure_project(api: CPD, name: str, *, adopt_foreign: bool = False) -> str:
    """Adopt the project by name, or create it. Idempotent by design.

    A concurrent create is the interesting case: the transactional endpoint
    answers 409 "not unique", and the correct response is to adopt what is
    already there rather than fail a rerun that is otherwise harmless.

    A same-named project that is not ours is refused unless `adopt_foreign`:
    everything after this step writes into it — settings, import, enrichment.
    """
    obj = find_project_obj(api, name)
    existing = obj["metadata"]["guid"] if obj else None
    if existing:
        e = obj.get("entity") or {}
        if not is_ours(e.get("description"), generator=e.get("generator")):
            if not adopt_foreign:
                raise CPDError(
                    foreign_hint("project", name, "WXD_CPD_PROJECT") + ".\n"
                    "      Nothing was written into it. Pick one:\n"
                    f"        - it IS this demo's (created by hand, through MCP, or before the "
                    f"owner marker existed):  bin/demo catalog --mark-owned  — appends "
                    f"{owner_marker()} to its description once; later runs (and --drop / "
                    f"bin/demo reset, which then DELETE it) treat it as ours\n"
                    "        - use it for this run only, without claiming it:  "
                    "bin/demo catalog --run --adopt-foreign\n"
                    "        - it belongs to another demo:  set WXD_CPD_PROJECT (and the other "
                    "WXD_CPD_* names) in .env to names of this demo's own")
            progress.detail(SRC, foreign_hint("project", name, "WXD_CPD_PROJECT")
                            + " — adopted (--adopt-foreign)", "WARN")
        progress.detail(SRC, f"project '{name}' already exists  {existing}", "OK")
        return existing

    # POST /transactional/v2/projects — IBM's own guidance is that programmatic
    # creation must use this endpoint, not POST /v2/projects. The latter exists
    # but leaves the asset container unwired.
    payload = {
        "name": name,
        "description": PROJECT_DESC,
        "generator": PROJECT_GENERATOR,
        "type": "cpd",                      # the on-prem project type
        "public": False,
        "enforce_members": False,
        "storage": {"type": "assetfiles"},  # the Software Hub backing store
        "tags": [_demo_name(), "lakehouse", "governance"],
    }
    r = api.post("/transactional/v2/projects?verify_unique_name=true", json=payload)
    if api.dry_run:
        return "<project-id>"
    if r.status_code == 409 or "not unique" in r.text:
        adopted = find_project(api, name)
        if adopted:
            progress.detail(SRC, f"project '{name}' appeared concurrently — "
                                 f"adopted  {adopted}", "OK")
            return adopted
    if not api.ok(r):
        raise CPDError(f"project create failed — {api.why(r)}")

    # The transactional endpoint answers {"location": "/v2/projects/<guid>"} and
    # does NOT return metadata.guid.
    body = r.json()
    loc = body.get("location") or body.get("href") or ""
    m = re.search(r"([0-9a-fA-F-]{36})", loc)
    guid = m.group(1) if m else (body.get("metadata", {}) or {}).get("guid", "")
    if not guid:
        raise CPDError(f"project created but no guid in response: {body}")
    progress.detail(SRC, f"project '{name}' created  {guid}", "OK")
    return guid


# ---------------------------------------------------------------------------
# [2] Connection
# ---------------------------------------------------------------------------

def resolve_datasource_type(api: CPD, name: str) -> str:
    """Find a connector's asset id by its internal name.

    The registry is global — no project or catalog scope — and pages by offset,
    unlike /v2/connections which pages by token. This build caps limit at 100.
    """
    offset = 0
    while offset < 500:
        r = api.get(f"/v2/datasource_types?limit=100&offset={offset}")
        if not api.ok(r):
            raise CPDError(f"cannot list datasource types — {api.why(r)}")
        rows = r.json().get("resources", [])
        if not rows:
            break
        for t in rows:
            if t.get("entity", {}).get("name") == name:
                dsid = t["metadata"]["asset_id"]
                label = t["entity"].get("label")
                progress.detail(SRC, f"connector '{name}' ({label})  {dsid}", "OK")
                return dsid
        offset += 100
    raise CPDError(f"datasource type '{name}' not found in the registry")


def build_connection_properties() -> dict:
    """The watsonx.data connector's property set for a CPD software install.

    Which properties are required is decided by `deployment_type` through the
    connector's complexConditions, not by the flat `required` flags:

      software_ent  → instance_id, auth_method, api_key, username, host, port
      saas          → cloud_resource_name, crn instead

    So `deployment_type` is not optional garnish — omit it and the server
    evaluates the "not_set" branch, which additionally demands `instance_name`.

    Two values are counter-intuitive and were established by probing this
    cluster (all other combinations answer HTTP 561 "Invalid username, password,
    CRN or API key"):

      host      the CPD host, NOT the Presto engine route. This connector talks
                to the watsonx.data control plane at /lakehouse/api/v3 and finds
                the engine itself from instance_id. Pointing `host` at the
                Presto route fails auth.
      username  the plain CPD username ("cpadmin"). The `ibmlhapikey_<user>`
                form is a Presto *JDBC* convention — dbt needs it, this
                connector rejects it.

    The Presto route still has a home: engine_host/engine_port/engine_ssl pin
    the query engine explicitly instead of letting the control plane choose.

    Every value is sent as a string. That is the form the platform itself writes
    into its own connection assets, port included.
    """
    ca_path = os.getenv("WXD_SSL_VERIFY", "")
    cert = ""
    if ca_path and Path(ca_path).is_file():
        cert = Path(ca_path).read_text()

    props = {
        "deployment_type": "software_ent",
        "host": _env("WXD_CPD_HOST"),
        "port": "443",
        "instance_id": _env("WXD_INSTANCE_ID"),
        "auth_method": "username_apikey",
        "username": _env("WXD_CPD_USERNAME", "cpadmin"),
        "api_key": _env("WXD_API_KEY"),
        "ssl": "true",
    }
    if cert:
        props["ssl_certificate"] = cert
        props["ssl_certificate_validation"] = "true"
    else:
        # No CA on disk: the route's certificate cannot be chained, so validation
        # has to be off or every call fails handshake.
        props["ssl_certificate_validation"] = "false"

    # Pin the query engine. Optional — without it the control plane picks one —
    # but this demo has a single named Presto engine and drift is easier to spot
    # when it is stated.
    engine = os.getenv("WXD_PRESTO_ENGINE_ID", "").strip()
    engine_host = os.getenv("WXD_HOST", "").strip()
    if engine:
        props["engine_id"] = engine
    if engine_host:
        props["engine_host"] = engine_host
        props["engine_port"] = str(_env("WXD_PORT", "443"))
        props["engine_ssl"] = "true"
        if cert:
            props["engine_ssl_certificate"] = cert
    return props


# ---------------------------------------------------------------------------
# Data Source Definition (Manta lineage registration)
# ---------------------------------------------------------------------------

def find_dsd(api: CPD, name: str, platform_catalog_id: str) -> str | None:
    """Return the DSD's asset_id by name, or None.

    A DSD is a generic 'ibm_data_source' catalog asset, scope-locked to the
    Platform assets catalog — see the module-level comment above DSD_NAME for
    why. There is no plain GET filter for a generic asset type the way there is
    for connections; the asset-type search endpoint is the confirmed-working
    way to query it. The query is fuzzy, so the result is checked for an exact
    name match before being trusted — same discipline as find_asset_by_name.

    The response key is `results`, like find_asset_by_name's search — NOT
    `resources`, despite every other v2 collection in this file using that key
    and despite the sibling ibmas-watsonxdata-dbt project's shell script
    reading `resources` for this exact endpoint. Confirmed live 2026-09-18: a
    `resources`-keyed read silently sees zero results forever (`total_rows` is
    correct; the array it names is just always empty), which looks exactly
    like search-index lag and is not.
    """
    a = find_dsd_obj(api, name, platform_catalog_id)
    return a["metadata"]["asset_id"] if a else None


def find_dsd_obj(api: CPD, name: str, platform_catalog_id: str) -> dict | None:
    """The DSD's search row; `metadata.description` is in it (read live).

    The search is a POST but a read, so it is sent with write=False: a dry run
    has to see the real DSDs, not None. An HTTP error raises (_lookup_ok)
    rather than reading as "no DSD" — that used to send a dry run and a reset
    probe down the "absent" branch.
    """
    r = api.request("POST", f"/v2/asset_types/ibm_data_source/search"
                            f"?catalog_id={platform_catalog_id}",
                    write=False, json={"query": f'asset.name:"{name}"'})
    if not _lookup_ok(api, r, "DSD"):
        return None
    for a in r.json().get("results", []):
        if a.get("metadata", {}).get("name") == name:
            return a
    return None


def fetch_presto_internal_endpoint(api: CPD) -> tuple[str, int] | None:
    """The Presto engine's cluster-internal host:port, read from the watsonx.data
    control plane rather than guessed from a service-naming convention.

    GET /lakehouse/api/v3/presto_engines/{id} returns `host_name` — confirmed
    live to match the real k8s Service (`oc get svc -n cpd-instance` shows
    ibm-lh-lakehouse-presto653-presto-svc listening on 8443/8481, exactly what
    this call reports) — and `port`, the internal TLS port (8443), distinct
    from the external route's port (always 443). This is a /lakehouse/api/v3
    call, which needs AuthInstanceId; /v2 and /v3 do not.
    """
    engine_id = os.getenv("WXD_PRESTO_ENGINE_ID", "").strip()
    instance_id = os.getenv("WXD_INSTANCE_ID", "").strip()
    if not engine_id or not instance_id:
        return None
    r = api.get(f"/lakehouse/api/v3/presto_engines/{engine_id}",
               headers={"AuthInstanceId": instance_id})
    if not api.ok(r):
        progress.detail(SRC, f"could not read the internal Presto endpoint — "
                             f"{api.why(r)}", "WARN")
        return None
    body = r.json()
    host = (body.get("host_name") or "").strip()
    port = body.get("port")
    if not host or not port:
        progress.detail(SRC, "presto_engines response had no host_name/port — "
                             "internal endpoint omitted from the DSD", "WARN")
        return None
    return host, int(port)


def _dsd_endpoints(entity: dict) -> list[dict]:
    return (entity.get("ibm_data_source", {})
                  .get("data_source_endpoints", {}).get("values", []) or [])


def ensure_dsd_connection_identity_endpoint(api: CPD, dsd_id: str,
                                            platform_catalog_id: str) -> None:
    """Add the endpoint a metadata import's `import_type="lineage"` actually
    resolves the CONNECTION to, if the DSD doesn't already carry it.

    The two endpoints ensure_data_source_definition() registers below (the
    Presto engine's external route and internal address) are what an
    OpenLineage event's `presto://host:port` namespace matches — proven
    working for dbt. A native `import_type="lineage"` metadata import
    resolves differently: per the `lakehouse` connector's own schema
    (`GET /v2/datasource_types/lakehouse?connection_properties=true` →
    `identity_mappings`), it matches the CONNECTION's own `host`/`port`
    properties — on this connection, the CPD host (`WXD_CPD_HOST`), not the
    Presto route. Confirmed live 2026-09-18: without this third endpoint,
    `import_type="lineage"` against the lakehouse connection fails with a
    genuine server-side NullPointerException
    (`getDatasourceDefinitionInfo()` returns null) — not a licensing or
    missing-service message, an unresolved DSD lookup this endpoint fixes.

    Additive only — never touches the two endpoints already there, and never
    raises: this is a best-effort enhancement to an optional asset (lineage
    is already non-fatal everywhere else in this chain).
    """
    cpd_host = os.getenv("WXD_CPD_HOST", "").strip()
    if not cpd_host:
        return
    cpd_port = int(_env("WXD_CPD_PORT", "443"))

    r = api.get(f"/v2/assets/{dsd_id}?catalog_id={platform_catalog_id}")
    if not api.ok(r):
        progress.detail(SRC, f"could not read DSD {dsd_id} to check its "
                             f"endpoints — {api.why(r)}", "WARN")
        return
    values = _dsd_endpoints(r.json().get("entity", {}))
    if any(ep.get("host") == cpd_host and str(ep.get("port")) == str(cpd_port)
           for ep in values):
        return  # already registered

    value = {"host": cpd_host, "port": cpd_port}
    instance_id = os.getenv("WXD_INSTANCE_ID", "").strip()
    if instance_id:
        value["physical_collection"] = instance_id
    # PATCH /v2/assets/{id} only covers the `metadata` block — confirmed live
    # 2026-09-18: every path under `/entity/...` 400s there with "no such path
    # in target JSON document", even a no-op replace of an unchanged value.
    # The type-specific `entity.ibm_data_source` block lives behind the CAMS
    # attribute-block endpoint instead, whose json-patch paths are relative to
    # that block's own root (no `/entity/ibm_data_source` prefix). `/-` array
    # append also fails there ("parent of node to add does not exist"); a
    # whole-array `replace` (built in Python: existing values + the new one)
    # works.
    patch = [{"op": "replace", "path": "/data_source_endpoints/values",
              "value": values + [value]}]
    rr = api.request("PATCH", f"/v2/assets/{dsd_id}/attributes/ibm_data_source"
                              f"?catalog_id={platform_catalog_id}",
                     write=True, json=patch,
                     headers={"Content-Type": "application/json-patch+json"})
    if rr is None:  # dry-run
        return
    if not api.ok(rr):
        progress.detail(SRC, f"could not add the connection-identity DSD "
                             f"endpoint {cpd_host}:{cpd_port} — {api.why(rr)}",
                        "WARN")
        return
    progress.detail(SRC, f"DSD {dsd_id}: added connection-identity endpoint "
                         f"{cpd_host}:{cpd_port}", "OK")


def ensure_data_source_definition(api: CPD, platform_catalog_id: str, *,
                                  env_path: "Path | None" = None,
                                  adopt_foreign: bool = False) -> str | None:
    """Adopt or create the CPD Data Source Definition (DSD) for the Presto engine.

    Created unconditionally at provision time — independent of whether Manta
    lineage is switched on. It must exist BEFORE the first OpenLineage emit:
    Manta resolves `presto://host:port` to this data source only at ingest
    time, and events sent while it is missing land as nodes without a
    technology association (they are not re-resolved later). On a fresh cluster
    the dbt stage runs before the catalog stage, so emit_openlineage.py checks
    for this DSD and skips Manta (exit 3) until it exists; `--dsd-only` creates
    just this asset so it can run ahead of dbt, and a re-emit after it exists
    repairs an earlier run. Registers the external route (WXD_HOST:WXD_PORT, what a
    workstation-run dbt/OpenLineage emitter uses), the internal cluster-local
    address (what an in-cluster emitter, e.g. Spark, would use), AND — via
    ensure_dsd_connection_identity_endpoint() below — the CPD-host endpoint a
    native `import_type="lineage"` metadata import resolves the connection to.
    All three live in the same data_source_endpoints.values array; any of
    them resolves to this one asset.

    On success, writes WXD_DSD_ID back to .env when env_path is given.
    Non-fatal on failure: lineage is optional, and the rest of the chain does
    not depend on this asset existing.

    A same-named DSD that is not ours is adopted for reading but not patched
    (no endpoint is added to it) unless `adopt_foreign`.
    """
    if api.dry_run:
        env_path = None      # the lookup is real in a dry run now; .env stays untouched
    obj = find_dsd_obj(api, DSD_NAME, platform_catalog_id)
    existing = obj["metadata"]["asset_id"] if obj else None
    if existing:
        progress.detail(SRC, f"DSD '{DSD_NAME}' already exists  {existing}", "OK")
        _dsd_writeback(existing, env_path)
        if is_ours((obj.get("metadata") or {}).get("description")) or adopt_foreign:
            ensure_dsd_connection_identity_endpoint(api, existing, platform_catalog_id)
        else:
            progress.detail(SRC, foreign_hint("DSD", DSD_NAME, "WXD_CPD_DSD")
                            + " — left unchanged (--adopt-foreign to patch it)", "WARN")
        return existing

    external_host = os.getenv("WXD_HOST", "").strip()
    if not external_host:
        progress.detail(SRC, "WXD_HOST not set — skipping DSD creation", "WARN")
        return None
    external_port = int(_env("WXD_PORT", "443"))

    endpoints = [{"host": external_host, "port": external_port}]
    internal = fetch_presto_internal_endpoint(api)
    internal_host, internal_port = internal if internal else ("(unavailable)", 0)
    if internal:
        endpoints.append({"host": internal_host, "port": internal_port})

    instance_id = os.getenv("WXD_INSTANCE_ID", "").strip()
    if instance_id:
        # "Physical collection" is the field the CPD UI shows as "Instance ID
        # or CRN" for a multi-tenant connector like watsonx.data — see the
        # module-level comment above DSD_NAME.
        for ep in endpoints:
            ep["physical_collection"] = instance_id

    cpd_host = os.getenv("WXD_CPD_HOST", "").strip()
    if cpd_host:
        # The connection-identity endpoint (see
        # ensure_dsd_connection_identity_endpoint's docstring) — registered
        # here too so a fresh DSD create already carries it, not just a
        # reconciled existing one.
        cpd_ep = {"host": cpd_host, "port": int(_env("WXD_CPD_PORT", "443"))}
        if instance_id:
            cpd_ep["physical_collection"] = instance_id
        endpoints.append(cpd_ep)

    desc = DSD_DESC.format(
        external_host=external_host, external_port=external_port,
        internal_host=internal_host, internal_port=internal_port,
        instance_id=instance_id or "(not set)",
    )

    dstype = resolve_datasource_type(api, LAKEHOUSE_DATASOURCE_NAME)

    # asset_type=ibm_data_source, confirmed live against a real example already
    # on this cluster (see the module-level comment above DSD_NAME): port is a
    # NUMBER (unlike the connection asset's string properties), and there is no
    # 'database' field — a DSD is host/port endpoints only.
    payload = {
        "metadata": {
            "name": DSD_NAME,
            "description": desc,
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
    if api.dry_run:
        progress.detail(SRC, f"[dry-run] would POST /v2/assets?catalog_id="
                             f"{platform_catalog_id}  name={DSD_NAME!r} "
                             f"endpoints={endpoints}")
        return "<dsd-id>"
    if not api.ok(r):
        msg = api.why(r)
        if "ReservedValue" in msg or "already exist" in msg.lower():
            # CAMS's asset-type search (find_dsd) lags what it is meant to find
            # — confirmed live 2026-09-18: a DSD created seconds earlier by
            # this same command was invisible to the pre-create lookup above,
            # so the create was retried and rejected 400 "These endpoints
            # already exist in another data source definition asset" against
            # the DSD the lookup just failed to see. Poll the same lookup
            # instead of reporting a spurious failure — same discipline as
            # _confirm_gone() uses for the mirror-image deletion lag.
            progress.detail(SRC, "create rejected as a duplicate — the asset "
                                 "search index likely lags a DSD that already "
                                 "exists; retrying the lookup", "WARN")
            for _ in range(5):
                time.sleep(3)
                existing = find_dsd(api, DSD_NAME, platform_catalog_id)
                if existing:
                    progress.detail(SRC, f"DSD '{DSD_NAME}' adopted after retry  "
                                         f"{existing}", "OK")
                    _dsd_writeback(existing, env_path)
                    ensure_dsd_connection_identity_endpoint(api, existing, platform_catalog_id)
                    return existing
            progress.detail(SRC, "still not found by name after retrying — the "
                                 "endpoints belong to a DIFFERENT DSD asset; "
                                 f"check the Platform assets catalog ("
                                 f"{platform_catalog_id}) by hand", "WARN")
            return None
        progress.detail(SRC, f"DSD create failed — {msg}", "WARN")
        return None

    dsd_id = r.json()["metadata"]["asset_id"]
    progress.detail(SRC, f"DSD '{DSD_NAME}' created  {dsd_id}", "OK")
    for ep in endpoints:
        progress.detail(SRC, f"  endpoint {ep['host']}:{ep['port']}")
    _dsd_writeback(dsd_id, env_path)
    return dsd_id


def _dsd_writeback(dsd_id: str, env_path: "Path | None") -> None:
    """Persist WXD_DSD_ID to .env when a path is given and python-dotenv is available."""
    if not env_path or not dsd_id or dsd_id == "<dsd-id>":
        return
    try:
        from dotenv import set_key as _set_key
        # Unquoted, like every other writer of .env here: a quoted value is read
        # back with its quotes by the hand-rolled .env readers.
        _set_key(str(env_path), "WXD_DSD_ID", dsd_id, quote_mode="never")
        os.chmod(env_path, 0o600)   # dotenv rewrites via a temp file; .env holds secrets
        progress.detail(SRC, f"WXD_DSD_ID={dsd_id}  → {env_path.name}", "OK")
    except Exception:
        progress.detail(SRC, f"tip: add WXD_DSD_ID={dsd_id} to .env manually")


def find_connection(api: CPD, name: str, *, project_id: str = "", catalog_id: str = "") -> str | None:
    """The connection asset id in exactly one container, or None.

    A connection exists twice on this cluster — once in the platform catalog
    where the credential lives, once in the project as a reference — and the
    two have different ids. The caller must say which one it means, so the
    scope is a keyword argument rather than a default.
    """
    c = find_connection_obj(api, name, project_id=project_id, catalog_id=catalog_id)
    return c["metadata"]["asset_id"] if c else None


def find_connection_obj(api: CPD, name: str, *, project_id: str = "",
                        catalog_id: str = "") -> dict | None:
    """The connection's list row; `entity.description` is in it (read live)."""
    scope = f"project_id={project_id}" if project_id else f"catalog_id={catalog_id}"
    r = api.get(f"/v2/connections?{scope}&limit=200")
    if not _lookup_ok(api, r, "connection"):
        return None
    for c in r.json().get("resources", []):
        if c.get("entity", {}).get("name") == name:
            return c
    return None


def check_connection_credentials(api: CPD, connection_id: str, props: dict, *,
                                 project_id: str = "", catalog_id: str = "",
                                 fix: bool = False) -> bool:
    """Compare the connection's stored credential with .env, and optionally fix it.

    A connection asset keeps a *copy* of the API key it was created with. Rotate
    the key (`bin/demo setup --rotate-api-key`, or anything else that calls
    `GET /usermgmt/v1/user/apiKey`) and the copy is silently dead: the asset
    still exists, `--status` still lists it, and every read through it answers
    HTTP 561 "Invalid username, password, CRN or API key". Metadata import,
    profiling and deep key analysis all fail that way — the jobs still finish,
    "completed with errors".

    Detection is free, so it always runs. The repair is not silent: rewriting a
    shared platform connection is `--refresh-credentials`.
    """
    scope = f"project_id={project_id}" if project_id else f"catalog_id={catalog_id}"
    r = api.get(f"/v2/connections/{connection_id}?{scope}")
    if not api.ok(r):
        return False
    stored = (r.json().get("entity", {}) or {}).get("properties", {}) or {}
    if not stored.get("api_key"):
        return False                       # a reference resolves the original's
    drift = [k for k in ("api_key", "username", "host", "instance_id")
             if props.get(k) and stored.get(k) != props[k]]
    if not drift:
        return False
    progress.detail(SRC, f"the stored credential no longer matches .env: "
                         f"{', '.join(drift)}", "WARN")
    if not fix:
        progress.detail(SRC, "every read through this connection will fail 561 — "
                             "repair it with --refresh-credentials", "WARN")
        return True
    # /v2/connections takes a **json-patch array** and nothing else: a merge
    # body — with or without `application/merge-patch+json` — is refused 415
    # "unsupported_content". `add` doubles as replace on an existing member.
    rr = api.request("PATCH", f"/v2/connections/{connection_id}?{scope}",
                     write=True,
                     json=[{"op": "add", "path": f"/properties/{k}",
                            "value": props[k]} for k in drift],
                     headers={"Content-Type": "application/json-patch+json"})
    if not api.ok(rr):
        raise CPDError(f"refreshing the connection failed — {api.why(rr)}")
    progress.detail(SRC, f"refreshed from .env  {', '.join(drift)}", "OK")
    return True


def ensure_connection(api: CPD, name: str, dstype: str, props: dict | None, *,
                      project_id: str = "", catalog_id: str = "",
                      description: str = "", refresh: bool = False,
                      ref: tuple[str, str] | None = None,
                      adopt_foreign: bool = False,
                      legacy_markers: tuple[str, ...] = (),
                      owner_env: str = "WXD_CPD_CONNECTION",
                      problems: list[str] | None = None) -> str:
    """Create the connection in exactly one container.

    catalog_id vs project_id is a QUERY PARAMETER on the create URL, not part of
    the payload. The payload is byte-identical either way.

    Pass `ref=(catalog_id, asset_id)` to create a *reference* to an existing
    connection instead of a copy. The referencing asset carries no credentials
    of its own — it resolves the original's properties on read — so the API key
    lives in exactly one place and rotating it does not mean editing every
    project. This is how the project connection is made here.

    A platform-catalog connection that is not ours (is_ours, plus
    `legacy_markers`) is adopted for reading, but its stored credential is not
    rewritten by `refresh` unless `adopt_foreign` — it is another demo's copy of
    the key. An adopted *reference* whose ref_asset_id is not `ref[1]` points
    at some other connection; that is reported (and appended to `problems`),
    never silently replaced, because the import and the published assets hold
    its id.
    """
    where = "project" if project_id else "platform catalog"
    obj = find_connection_obj(api, name, project_id=project_id, catalog_id=catalog_id)
    existing = obj["metadata"]["asset_id"] if obj else None
    if existing:
        progress.detail(SRC, f"connection '{name}' already in the {where}  "
                             f"{existing}", "OK")
        fix = refresh
        if not project_id and not is_ours((obj.get("entity") or {}).get("description"),
                                          legacy=legacy_markers):
            progress.detail(SRC, foreign_hint("connection", name, owner_env), "WARN")
            if refresh and not adopt_foreign:
                progress.detail(SRC, "its stored credential is NOT rewritten "
                                     "(--adopt-foreign to rewrite it anyway)", "WARN")
                fix = False
        if ref and not api.dry_run and ref[1] and not ref[1].startswith("<"):
            have = (obj.get("entity") or {}).get("ref_asset_id")
            if not have:            # the list row may omit it; the asset GET has it
                g = api.get(f"/v2/connections/{existing}?project_id={project_id}")
                if api.ok(g):
                    have = (g.json().get("entity") or {}).get("ref_asset_id")
            if have and have != ref[1]:
                msg = (f"project connection '{name}' references {have}, not the "
                       f"platform connection {ref[1]} — delete it in the project "
                       f"(the next run recreates the reference) once nothing "
                       f"depends on it")
                progress.detail(SRC, msg, "WARN")
                if problems is not None:
                    problems.append(msg)
        if props:
            check_connection_credentials(api, existing, props,
                                         project_id=project_id,
                                         catalog_id=catalog_id, fix=fix)
        return existing

    payload = {
        "name": name,
        "description": description,
        "datasource_type": dstype,
        "origin_country": "us",
    }
    if ref:
        payload["ref_catalog_id"], payload["ref_asset_id"] = ref
    else:
        payload["properties"] = props
    scope = f"project_id={project_id}" if project_id else f"catalog_id={catalog_id}"
    r = api.post(f"/v2/connections?{scope}", json=payload)
    if api.dry_run:
        return "<connection-id>"
    if not api.ok(r):
        # CPD 5.3 rejects unknown properties outright and names them, which is
        # the fastest way to learn a connector's real contract.
        raise CPDError(
            f"connection create in the {where} failed — {api.why(r)}\n"
            f"      authoritative property list: "
            f"GET /v2/datasource_types/{dstype}?connection_properties=true"
        )
    cid = r.json()["metadata"]["asset_id"]
    kind = "reference" if ref else "connection"
    progress.detail(SRC, f"{kind} '{name}' created in the {where}  {cid}", "OK")
    return cid


def discover_paths(api: CPD, connection_id: str, project_id: str,
                   path: str = "/") -> list[str]:
    """List what the connection can see, one level at a time.

    This doubles as the connection test: a connector with wrong credentials or
    an unreachable host fails here with a real message, where POST /v2/connections
    would have happily stored it.
    """
    r = api.get(f"/v2/connections/{connection_id}/assets",
                params={"project_id": project_id, "path": path, "limit": 200})
    if not api.ok(r):
        raise CPDError(f"connection discovery on '{path}' failed — {api.why(r)}")
    return [a["path"] for a in r.json().get("assets", []) if "path" in a]


# ---------------------------------------------------------------------------
# [3] Metadata import
# ---------------------------------------------------------------------------

def find_asset_by_name(api: CPD, project_id: str, asset_type: str, name: str) -> str | None:
    """The id of one project asset of `asset_type`, matched on its exact name.

    The search is fuzzy — `asset.name:"x"` also returns near matches — so the
    result is filtered on equality afterwards. Adopting a near match would mean
    running this demo's import against someone else's definition.

    A read sent as POST, so write=False (a dry run sees the real asset), and an
    HTTP error raises instead of reading as "absent" — which used to send the
    caller on to create a second same-named import.
    """
    r = api.request("POST", f"/v2/asset_types/{asset_type}/search?project_id={project_id}",
                    write=False, json={"query": f"asset.name:\"{name}\""})
    if not _lookup_ok(api, r, asset_type):
        return None
    for a in r.json().get("results", []):
        if a.get("metadata", {}).get("name") == name:
            return a["metadata"]["asset_id"]
    return None


def ensure_metadata_import(api: CPD, project_id: str, connection_id: str,
                           scope_paths: list[str], *,
                           name: str | None = None, description: str | None = None,
                           import_type: str = "metadata",
                           problems: list[str] | None = None) -> str:
    """Adopt or create a metadata import over `scope_paths`.

    Defaults to the dbt-medallion import (`MDI_DBT_NAME`/`MDI_DESC`) — the
    one `bin/demo catalog` uses. Pass a distinct `name`/`description` to adopt
    or create a separate, narrower-scoped import instead (e.g. one table) —
    scripts.datastage.create_complaints_status_summary_flow does this so its
    post-run refresh doesn't wait on a full silver+gold rescan.

    `import_type="lineage"` is a DIFFERENT, genuinely native scan — confirmed
    live 2026-09-18, this is not the "not installed here" `unified_lineage`
    note below talks about (that note predates Manta's scanner-service
    actually being switched on). It resolves the CONNECTION itself to a Data
    Source Definition via the connector's own `identity_mappings`
    (`GET /v2/datasource_types/{type}?connection_properties=true`) — for the
    `lakehouse` connector that means matching `host`/`port`/`instance_id`,
    which is the CPD host, NOT the Presto route the OpenLineage-facing DSD
    endpoints (`ensure_data_source_definition`) register. It also RUNS
    IMMEDIATELY on creation, synchronously — unlike `import_type="metadata"`,
    which is a draft until something POSTs to its job. A "lineage" import
    created without a matching DSD endpoint fails with a genuine server-side
    NullPointerException (`getDatasourceDefinitionInfo()` returns null), not
    a licensing or missing-service message — see
    `ensure_dsd_connection_identity_endpoint()`, which is what closes that gap.

    An existing import is adopted by name, and its stored scope.paths and
    connection_id are read back and compared with what this run asked for.
    A scope that differs (--include-raw on a rerun, another WXD_SCHEMA, a
    schema layout that was renamed) is REWRITTEN in place with
    `PATCH /v2/metadata_imports/{id}` — same id, so the enrichment bound to it
    stays bound (verified live 2026-11-04: 200, read-back shows the new paths).
    A connection_id difference is only warned about and added to `problems`.
    """
    name = name or MDI_DBT_NAME
    description = description or MDI_DESC

    existing = find_asset_by_name(api, project_id, "metadata_import", name)
    if existing:
        progress.detail(SRC, f"metadata import '{name}' already exists  "
                             f"{existing}", "OK")
        drift = mdi_drift(api, project_id, existing, connection_id, scope_paths)
        scope_drift = [d for d in drift if d.startswith("existing import scope")]
        other_drift = [d for d in drift if d not in scope_drift]
        if scope_drift:
            for line in scope_drift:
                progress.detail(SRC, line, "WARN")
            r = api.patch(f"/v2/metadata_imports/{existing}",
                          params={"project_id": project_id},
                          json={"scope": {"paths": scope_paths}})
            if api.dry_run:
                pass
            elif api.ok(r):
                progress.detail(SRC, f"scope rewritten: {', '.join(scope_paths)}", "OK")
            else:
                other_drift.append(f"scope rewrite failed — {api.why(r)}")
        for line in other_drift:
            progress.detail(SRC, line, "WARN")
        if other_drift:
            hint = (f"metadata import '{name}' differs from this run — delete it "
                    f"in the project UI and re-run bin/demo catalog --run "
                    f"--recreate-enrichment to rebuild it")
            progress.detail(SRC, hint, "WARN")
            if problems is not None:
                problems.append("; ".join(other_drift) + f" ({hint})")
        return existing

    # The MDI body is small but every field is load-bearing:
    #   import_type "metadata"  — asset/schema cataloguing only, what
    #                             everything except the lineage-scan callers
    #                             above use. "lineage" is a real, different
    #                             scan type — see the docstring above.
    #   scope.paths             — "/schema" imports a whole schema,
    #                             "/schema/table" a single table, "/" everything.
    #   target_project_id       — omit target_catalog_id and assets land in the
    #                             project, which is what enrichment needs.
    payload = {
        "name": name,
        "description": description,
        "import_type": import_type,
        "unified_lineage": import_type == "lineage",
        "connection_id": connection_id,
        "target_project_id": project_id,
        "scope": {"paths": scope_paths},
    }
    # create_job=true is what makes the import runnable — without it the MDI is
    # a draft definition with nothing to execute.
    params = {
        "project_id": project_id,
        "job_name": f"{name} job",
        "create_job": "true",
    }
    r = api.post("/v2/metadata_imports", json=payload, params=params)
    if api.dry_run:
        return "<mdi-id>"
    if not api.ok(r):
        raise CPDError(f"metadata import create failed — {api.why(r)}")
    mdi_id = r.json()["metadata"]["asset_id"]
    progress.detail(SRC, f"metadata import '{name}' created  {mdi_id}", "OK")
    progress.detail(SRC, f"scope: {', '.join(scope_paths)}")
    return mdi_id


def mdi_drift(api: CPD, project_id: str, mdi_id: str, connection_id: str,
              scope_paths: list[str]) -> list[str]:
    """How an existing import differs from the scope and connection asked for.

    Reads `entity.metadata_import.scope.paths` and `.connection_id` (both
    read live from GET /v2/assets/{id}). Empty when they match, when the asset
    cannot be read (nothing to compare against), or in a dry run.
    """
    if api.dry_run or not mdi_id or mdi_id.startswith("<"):
        return []
    r = api.get(f"/v2/assets/{mdi_id}?project_id={project_id}")
    if not api.ok(r):
        return []
    mi = (r.json().get("entity") or {}).get("metadata_import") or {}
    have = sorted((mi.get("scope") or {}).get("paths") or [])
    want = sorted(scope_paths or [])
    out = []
    if want and have != want:
        added = [p for p in want if p not in have]
        dropped = [p for p in have if p not in want]
        out.append("existing import scope: " + (", ".join(have) or "(none)")
                   + "; this run asked for "
                   + ", ".join([f"+{p}" for p in added] + [f"-{p}" for p in dropped]))
    have_conn = mi.get("connection_id")
    if connection_id and have_conn and have_conn != connection_id:
        out.append(f"import connection_id {have_conn} != project connection "
                   f"{connection_id}")
    return out


def read_job_id(api: CPD, project_id: str, asset_id: str, entity_key: str) -> str | None:
    """The job attached to an import or an enrichment.

    The two asset types nest it differently:
      metadata_import           entity.metadata_import.job_id
      metadata_enrichment_area  entity.metadata_enrichment_area.job.id
    """
    r = api.get(f"/v2/assets/{asset_id}?project_id={project_id}")
    if not api.ok(r):
        return None
    block = r.json().get("entity", {}).get(entity_key, {}) or {}
    return block.get("job_id") or (block.get("job", {}) or {}).get("id")


def _run_id_of(body: dict) -> str:
    """Pull the run id out of a job-run create response.

    POST /v2/jobs/{id}/runs answers {"href": ".../runs/<run-id>?project_id=..",
    "entity": {...}} — there is no metadata.asset_id on this response, unlike
    most v2 creates.
    """
    href = body.get("href", "")
    m = re.search(r"/runs/([0-9a-fA-F-]{36})", href)
    if m:
        return m.group(1)
    return (body.get("metadata", {}) or {}).get("asset_id", "") or "<unknown>"


def active_run(api: CPD, project_id: str, job_id: str) -> tuple[str, str] | None:
    """(run_id, state) of a run of this job that has not finished, or None.

    `GET /v2/jobs/{id}/runs?project_id=` answers `{"results": [...]}` with the
    state at `entity.job_run.state` and the id at `metadata.asset_id` (read
    live). Busy is "not in _TERMINAL_JOB_STATES" — never a hand-written list of
    busy states, which is how `Canceling` and a paused run used to read as
    finished.
    """
    if api.dry_run or not job_id:
        return None
    r = api.get(f"/v2/jobs/{job_id}/runs?project_id={project_id}")
    if not api.ok(r):
        return None
    for run in r.json().get("results", []) or r.json().get("resources", []) or []:
        state = (run.get("entity", {}).get("job_run", {}) or {}).get("state")
        rid = (run.get("metadata") or {}).get("asset_id")
        if rid and state and state not in _TERMINAL_JOB_STATES:
            return rid, state
    return None


def _start_or_adopt_run(api: CPD, project_id: str, job_id: str, label: str) -> str | None:
    """The id of a run of `job_id` this call should wait on.

    An earlier run still going — a Ctrl-C'd `bin/demo`, a poll budget that ran
    out — is adopted rather than started over: a second import while the first
    still writes, or an enrichment over a half-imported scope, is the failure.
    Returns None when nothing was adopted (the caller starts a run).
    """
    busy = active_run(api, project_id, job_id)
    if not busy:
        return None
    rid, state = busy
    progress.detail(SRC, f"an earlier {label} run {rid} is still {state} — waiting on "
                         f"it instead of starting a second", "WARN")
    return rid


def run_metadata_import(api: CPD, project_id: str, mdi_id: str) -> str | None:
    """Kick off the import's job and return the job run id.

    An unfinished earlier run of the same job is adopted instead (see
    _start_or_adopt_run).
    """
    job_id = read_job_id(api, project_id, mdi_id, "metadata_import")
    if not job_id:
        progress.detail(SRC, "the metadata import has no job attached — run it "
                             "from the UI", "WARN")
        return None
    adopted = _start_or_adopt_run(api, project_id, job_id, "metadata import")
    if adopted:
        return adopted
    rr = api.post(f"/v2/jobs/{job_id}/runs?project_id={project_id}",
                  json={"job_run": {}})
    if api.dry_run:
        return "<run-id>"
    if not api.ok(rr):
        raise CPDError(f"metadata import run failed — {api.why(rr)}")
    run_id = _run_id_of(rr.json())
    progress.detail(SRC, f"metadata import run started  {run_id}", "OK")
    return run_id


# ---------------------------------------------------------------------------
# Did the import actually import everything?
#
# A metadata import can finish `CompletedWithErrors` having failed to discover
# part of its scope, and every downstream step then behaves perfectly over the
# assets that did land. On 2026-09-07 that dropped five of twelve assets — the
# whole gold layer — and the run still exited 0, because the job state was the
# only thing anyone read.
#
# The counters below are the run's own account of it. They are aggregated with
# max() rather than sum(): the same counter appears both in the run's summary
# and, on some payload shapes, again per scope path, and adding those together
# would report more failures than there are assets. The exact nesting is not
# contractual, so they are searched for by name at any depth instead of being
# addressed by path — a payload that renames the block degrades to "no counters
# found", never to a wrong number.
#
# The state is evidence in its own right: `CompletedWithErrors` counts as a
# failure even when no counter is found, which is what makes this check hold
# whatever shape the counters arrive in.
# ---------------------------------------------------------------------------

#: Counters a metadata-import job run carries when discovery failed. A parent
#: that failed and took its columns with it is `create_fail_with_children`.
IMPORT_FAIL_COUNTERS = ("create_fail", "create_fail_with_children")


def _collect_values(payload, key: str) -> list:
    """Every value stored under `key`, at any depth of a nested JSON body.

    Used instead of a fixed path because the import run's summary block has
    moved between CPD builds and an addressing mistake reads as "nothing
    failed" — the one answer this check must never give by accident.
    """
    found: list = []
    stack = [payload]
    while stack:
        node = stack.pop()
        if isinstance(node, dict):
            for k, v in node.items():
                if k == key:
                    found.append(v)
                elif isinstance(v, (dict, list)):
                    stack.append(v)
        elif isinstance(node, list):
            stack.extend(x for x in node if isinstance(x, (dict, list)))
    return found


def _max_int(values: list) -> int:
    """The largest integer among `values`, ignoring anything that is not one."""
    out = 0
    for v in values:
        try:
            out = max(out, int(v))
        except (TypeError, ValueError):
            continue
    return out


def _failure_messages(payload) -> list[str]:
    """The per-asset reasons an import gives, deduplicated, in payload order.

    `error_details` is a list of objects whose `message` names the table that
    could not be read; on this cluster it is nearly always the transient Presto
    flap ("Columns could not be obtained: IBM watsonx.data instance is not
    responding"). Anything unrecognised is serialised rather than dropped —
    an unreadable reason is still better than a silent one.
    """
    out: list[str] = []
    for block in _collect_values(payload, "error_details"):
        entries = block if isinstance(block, list) else [block]
        for e in entries:
            if isinstance(e, dict):
                msg = e.get("message") or e.get("error") or json.dumps(e)[:300]
                where = (e.get("path") or e.get("asset_name") or e.get("name")
                         or e.get("object_name") or "")
                out.append(f"{where}: {msg}" if where else str(msg))
            elif isinstance(e, str):
                out.append(e)
    seen, unique = set(), []
    for m in out:
        if m not in seen:
            seen.add(m)
            unique.append(m)
    return unique


def import_run_failures(api: CPD, project_id: str, job_id: str, run_id: str,
                        state: str) -> tuple[bool, dict[str, int], list[str]]:
    """Read an import run back and say whether it dropped anything.

    Returns (failed, counters, messages). `failed` is true when any counter is
    non-zero OR the run ended `CompletedWithErrors` — treating that state as
    success is the defect this function exists to close.
    """
    r = api.get(f"/v2/jobs/{job_id}/runs/{run_id}?project_id={project_id}")
    body = r.json() if api.ok(r) else {}
    counters = {k: _max_int(_collect_values(body, k)) for k in IMPORT_FAIL_COUNTERS}
    messages = _failure_messages(body)
    failed = any(counters.values()) or state == "CompletedWithErrors"
    return failed, counters, messages


#: Marks a `problems` line that means "a CPD job was left running" — main()
#: turns it into EXIT_STILL_RUNNING under --strict.
STILL_RUNNING_PREFIX = "still running: "


def _dead_import_connection(api: CPD, project_id: str, mdi_id: str) -> str:
    """A message when the import's connection_id no longer exists, else "".

    Checked before blaming "the transient Presto flap": after the project
    connection was recreated, the import still names the old id and every
    run fails the same way, so a retry only costs two minutes.
    """
    r = api.get(f"/v2/assets/{mdi_id}?project_id={project_id}")
    if not api.ok(r):
        return ""
    cid = ((r.json().get("entity") or {}).get("metadata_import") or {}).get("connection_id")
    if not cid:
        return ""
    c = api.get(f"/v2/connections/{cid}?project_id={project_id}")
    if c is not None and c.status_code == 404:
        return (f"the metadata import uses connection {cid}, which no longer exists "
                f"in the project — delete the import in the UI and re-run "
                f"bin/demo catalog --run --recreate-enrichment")
    return ""


def run_import_and_verify(api: CPD, project_id: str, mdi_id: str,
                          st: "progress.Step | None" = None) -> list[str]:
    """Run the metadata import, check what it actually created, retry once.

    The retry is not optimism: the failure this recovers from is the Presto
    engine flapping mid-discovery ("IBM watsonx.data instance is not
    responding"), which clears on its own within seconds. A second attempt costs
    two minutes and has recovered the whole scope every time it has been needed.
    Re-running is safe — an import adopts and updates the assets it already
    created rather than duplicating them.

    Returns the problems that survived the retry, as lines for the final
    summary. An empty list means the import is complete.
    """
    job_id = read_job_id(api, project_id, mdi_id, "metadata_import")
    if not job_id:
        progress.detail(SRC, "the metadata import has no job attached — "
                             "run it from the UI", "WARN")
        return ["metadata import has no job attached"]

    for attempt in (1, 2):
        run_id = run_metadata_import(api, project_id, mdi_id)
        if not run_id:
            return ["metadata import could not be started"]
        state = wait_for_job_run(api, project_id, job_id, run_id, "import", st=st)
        if not api.dry_run and state not in _TERMINAL_JOB_STATES:
            # Not "no failed assets": an unfinished run has not said yet. No
            # retry either — a second run would race the one still writing.
            if st is not None:
                st.warn(f"import still {state}")
            return [f"{STILL_RUNNING_PREFIX}metadata import still {state} — re-run "
                    f"bin/demo catalog --run to wait on it"]
        failed, counters, messages = import_run_failures(
            api, project_id, job_id, run_id, state)
        counted = ", ".join(f"{k}={v}" for k, v in counters.items() if v)
        if not failed:
            progress.detail(SRC, f"import run {state}, no failed assets", "OK")
            return []

        progress.detail(SRC, f"import run {state}"
                             f"{' — ' + counted if counted else ''} — assets were "
                             f"dropped from the scope", "FAIL")
        for msg in messages[:20]:
            progress.detail(SRC, msg[:300], "FAIL")
        if len(messages) > 20:
            progress.detail(SRC, f"… and {len(messages) - 20} more", "FAIL")
        if not messages:
            progress.detail(SRC, "the run carried no error_details — open the run "
                                 f"in the UI: /jobs/{job_id}/runs/{run_id}", "WARN")

        if attempt == 1:
            dead = _dead_import_connection(api, project_id, mdi_id)
            if dead:
                # Not the flap: a retry cannot help an import whose connection
                # was deleted and recreated under it.
                progress.detail(SRC, dead, "FAIL")
                if st is not None:
                    st.warn("import connection gone")
                return [dead]
            progress.detail(SRC, "retrying the import once — this is normally the "
                                 "transient Presto flap, not a scope error",
                            "WARN")
            continue

        problem = (f"metadata import finished {state} after a retry"
                   f"{' — ' + counted if counted else ''}"
                   f"{f'; {len(messages)} distinct error(s)' if messages else ''}"
                   f" — assets are missing from the project")
        progress.detail(SRC, "the enrichment below will run over an incomplete "
                             "scope; re-run  bin/demo catalog --run  once the "
                             "engine is healthy", "WARN")
        if st is not None:
            st.warn("import incomplete")
        return [problem]
    return []


# ---------------------------------------------------------------------------
# [4] Metadata enrichment
# ---------------------------------------------------------------------------

MDE_BASE = "/metadata_enrichment/v3"

#: Every category id the last find_category_ids() search saw, ours or not. An
#: enrichment whose governance_scope names an id outside this set was created
#: against a glossary that has since been dropped and rebuilt.
LIVE_CATEGORY_IDS: set[str] = set()


def find_category_ids(api: CPD, names: list[str],
                      root_name: str | None = None) -> dict[str, str]:
    """Resolve the governance categories to the ids the MDE scope wants.

    Resolution is by OWNERSHIP, not by bare name, and that is the whole point
    of this function.

    This cluster hosts more than one demo, and category names collide across
    them: there are two categories called `Data Governance`, one under
    `Manufacturing Lakehouse` and one under `Retail Medallion Lakehouse`. A lookup that
    took the first search hit for a name picked the retail one, so the
    enrichment's `governance_scope` gated our run on a category we do not own
    and never proposed anything from our own. The visible symptom was a clean
    run with 83% term coverage instead of 100%, and the 37 uncovered columns
    were exactly the ones whose data classes live in that category
    (`_ingested_at`, `_source_file`, `_ingest_batch_id`, `*_row_id`,
    `date_day`). Nothing failed: 77/77 data classes published, seven ids in the
    scope, every count correct — only the wrong seven.

    So a candidate counts only when it sits under `root_name` (the first entry
    of :data:`GOVERNANCE_CATEGORIES`, i.e. our glossary root). A homonym owned
    by another demo is reported and skipped, never silently adopted, and a name
    that resolves to two of OUR categories raises rather than guessing.

    A name that resolves to nothing is dropped with a warning rather than being
    fatal: the enrichment still works over the categories that did resolve. It
    is worth reading, though — a category missing here is invisible to term
    *and* data-class assignment, which looks like a matching problem later.
    """
    root_name = root_name or (names[0] if names else "")
    r = api.post("/v3/search", json={
        "query": {"bool": {"must": [{"match": {"metadata.artifact_type": "category"}}]}},
        "size": 200,
    })
    if not api.ok(r):
        raise CPDError(f"cannot search categories — {api.why(r)}")

    # name -> [(artifact_id, owning root name)]
    candidates: dict[str, list[tuple[str, str]]] = {}
    LIVE_CATEGORY_IDS.clear()
    for row in r.json().get("rows", []):
        name = (row.get("metadata") or {}).get("name")
        aid = row.get("artifact_id")
        if aid:
            LIVE_CATEGORY_IDS.add(aid)
        if not name or not aid:
            continue
        owner = ((row.get("categories") or {}).get("primary_category_name") or "")
        candidates.setdefault(name, []).append((aid, owner))

    out: dict[str, str] = {}
    for n in names:
        cands = candidates.get(n, [])
        if not cands:
            progress.detail(SRC, f"category '{n}' not found — dropped from the "
                                 f"scope", "WARN")
            continue
        if n == root_name:
            # The root reports itself (or nothing) as its own primary category.
            owned = [aid for aid, owner in cands if owner in ("", root_name, n)]
        else:
            owned = [aid for aid, owner in cands if owner == root_name]

        if len(owned) == 1:
            out[n] = owned[0]
            foreign = len(cands) - 1
            if foreign:
                progress.detail(
                    SRC,
                    f"category '{n}': {foreign} same-named categor"
                    f"{'y' if foreign == 1 else 'ies'} under another root ignored",
                    "OK")
        elif not owned:
            owners = ", ".join(sorted({o or "?" for _, o in cands}))
            progress.detail(
                SRC,
                f"category '{n}' exists but only under [{owners}], not under "
                f"'{root_name}' — dropped from the scope rather than binding "
                f"another demo's category", "WARN")
        else:
            raise CPDError(
                f"category '{n}' resolves to {len(owned)} categories under "
                f"'{root_name}' ({', '.join(owned)}) — refusing to guess which "
                f"one the enrichment should be scoped to")
    return out


def find_metadata_enrichment(api: CPD, project_id: str, name: str) -> str | None:
    """The enrichment area's asset id, or None.

    The list response is inconsistent about where it puts the name and the id —
    top level on some builds, under `entity` / `metadata` on others — so both
    shapes are read rather than assuming the one this cluster answered with
    last time.
    """
    r = api.get(f"{MDE_BASE}/metadata_enrichment_assets?project_id={project_id}")
    if not _lookup_ok(api, r, "metadata enrichment"):
        return None
    for a in r.json().get("metadata_enrichment_assets", []):
        if a.get("name") == name or a.get("entity", {}).get("name") == name:
            return a.get("asset_id") or a.get("id") or a.get("metadata", {}).get("asset_id")
    return None


def delete_metadata_enrichment(api: CPD, project_id: str, mde_id: str) -> bool:
    """Delete an enrichment asset so the next run creates it fresh.

    Why this exists: an enrichment's `objective` — the eight enrichment_options
    flags, the governance scope, the sampling and DQ settings — is honoured as
    written AT CREATE TIME. reconcile_mde_objective() patches what the API lets
    it patch, but a genuinely changed objective (a new objective flag, a changed
    sampling method) only takes effect on a freshly created asset. Deleting also
    drops the accumulated results, which is the point when the previous run's
    assignments were made against a glossary that has since changed.

    The job and its run history go with it; the metadata import does not.

    The delete is refused 403 "incomplete job runs" while any run of the area's
    job — or of a `wkc_relationship_analysis_flow*` job a deep key analysis
    spawned — is not terminal. So those runs are cancelled first and waited out
    (`Canceling` is not terminal), and the DELETE is sent once they are.
    """
    if not api.dry_run:
        cancel_enrichment_runs(api, project_id, mde_id)
    r = api.delete(f"{MDE_BASE}/metadata_enrichment_assets/{mde_id}"
                   f"?project_id={project_id}")
    if api.dry_run:
        return True
    if api.ok(r):
        progress.detail(SRC, f"metadata enrichment deleted  {mde_id}", "OK")
        return True
    progress.detail(SRC, f"enrichment delete failed — {api.why(r)}", "WARN")
    return False


def _enrichment_job_ids(api: CPD, project_id: str, mde_id: str) -> list[str]:
    """The area's own job plus every `wkc_relationship_analysis_flow*` job.

    Found through the asset-type search, not GET /v2/jobs, which under-lists
    job assets on this cluster (see _clear_datastage_flows_and_jobs).
    """
    ids = []
    own = read_job_id(api, project_id, mde_id, "metadata_enrichment_area")
    if own:
        ids.append(own)
    r = api.request("POST", f"/v2/asset_types/job/search?project_id={project_id}&limit=200",
                    write=False, json={"query": "*:*"})
    if api.ok(r):
        for a in r.json().get("results", []) or r.json().get("resources", []) or []:
            m = a.get("metadata") or {}
            if (m.get("name") or "").startswith("wkc_relationship_analysis_flow") \
                    and m.get("asset_id") and m["asset_id"] not in ids:
                ids.append(m["asset_id"])
    return ids


def cancel_enrichment_runs(api: CPD, project_id: str, mde_id: str,
                           budget: int = 300, interval: int = 10) -> list[str]:
    """Cancel every unfinished run that blocks deleting the area; wait them out.

    `POST /v2/jobs/{job}/runs/{run}/cancel?project_id=` per run, then poll until
    no run of those jobs is outside _TERMINAL_JOB_STATES. Returns the
    "<job>/<run> <state>" of runs still busy when the budget ran out — empty
    when everything finished.
    """
    jobs = _enrichment_job_ids(api, project_id, mde_id)
    cancelled = set()
    deadline = time.time() + budget
    while True:
        busy = []
        for jid in jobs:
            r = api.get(f"/v2/jobs/{jid}/runs?project_id={project_id}")
            if not api.ok(r):
                continue
            for run in r.json().get("results", []) or r.json().get("resources", []) or []:
                state = (run.get("entity", {}).get("job_run", {}) or {}).get("state")
                rid = (run.get("metadata") or {}).get("asset_id")
                if not rid or not state or state in _TERMINAL_JOB_STATES:
                    continue
                busy.append(f"{jid}/{rid} {state}")
                if rid not in cancelled and state != "Canceling":
                    progress.detail(SRC, f"cancelling run {rid} ({state}) so the "
                                         f"enrichment can be deleted", "WARN")
                    api.post(f"/v2/jobs/{jid}/runs/{rid}/cancel?project_id={project_id}")
                    cancelled.add(rid)
        if not busy or time.time() >= deadline:
            return busy
        time.sleep(interval)


ALL_MDE_OBJECTIVES = (
    "profile", "assign_terms", "analyze_quality", "analyze_relationships",
    "semantic_expansion", "data_search", "dq_sla_assessment",
    "dq_gen_constraints",
)


def mde_enrichment_options() -> dict:
    """The eight objective flags, on for everything in MDE_OBJECTIVES."""
    return {name: name in MDE_OBJECTIVES for name in ALL_MDE_OBJECTIVES}


def build_mde_payload(asset_ids: list[str], category_ids: list[str],
                      mdi_ids: list[str], primary_category_id: str | None,
                      name: str | None = None) -> dict:
    """The enrichment asset body, exactly as the platform writes it.

    Shape notes that are easy to get wrong:
      * `job` is REQUIRED and its name is what appears in the Jobs list.
      * `objective.governance_scope` is a list of {"id", "type": "category"} —
        term assignment proposes terms from these categories and nowhere else.
      * `objective.term_assignment.term_generation_target_category_id` is where
        *newly generated* terms are filed; it is not the assignment scope.
      * `data_scope.container_assets.metadata_imports` binds the enrichment to
        the import, so re-running the import re-feeds the enrichment.
      * every one of the eight `enrichment_options.structured` flags has to be
        present — the server does not fill in the ones you leave out.
    """
    obj = {
        "enrichment_options": {"structured": mde_enrichment_options()},
        "governance_scope": [{"id": cid, "type": "category"} for cid in category_ids],
        "sampling": json.loads(json.dumps(MDE_SAMPLING)),
        "datascope_of_reruns": "all",
        "data_quality": {
            "structured": {
                "dq_checks_suggested": [{"id": c, "enabled": True}
                                        for c in MDE_DQ_CHECKS],
                "quality_origins": dict(MDE_QUALITY_ORIGINS),
            }
        },
    }
    if primary_category_id:
        obj["term_assignment"] = {
            "term_generation_target_category_id": primary_category_id
        }

    data_scope: dict = {}
    if asset_ids:
        data_scope["enrichment_assets"] = asset_ids
    if mdi_ids:
        data_scope["container_assets"] = {"metadata_imports": mdi_ids}

    name = name or MDE_DBT_NAME
    return {
        "name": name,
        "job": {"name": name},
        "data_scope": data_scope,
        "objective": obj,
        "tags": [_demo_name(), "medallion", "metadata-enrichment"],
    }


def _wait_until_enrichment_gone(api: CPD, project_id: str, name: str,
                                budget: int = 120, interval: int = 5) -> bool:
    """Block until the enrichment name is free again, after a delete.

    The delete is EVENTUALLY CONSISTENT. `DELETE` answers 2xx and
    `metadata enrichment deleted [OK]` is printed, but the name stays
    registered for a few seconds afterwards, so an immediate create comes back

        HTTP 400 invalid_request
        "Metadata enrichment area asset with this name already exists"

    and `--recreate-enrichment` then exits 1 having deleted a working
    enrichment and created nothing — the project is left with none at all.
    That is the worst possible outcome for a flag whose entire purpose is to
    replace the thing, and it happened twice before the step frame made the
    error visible at all.

    So the name is read back until it is actually gone rather than trusting the
    delete's status code. Returns True when the name is free, False if the
    budget ran out — the caller still attempts the create in that case, because
    a create that fails loudly beats a silent skip.
    """
    st = progress.step(SRC, "awaiting delete", record=False).start()
    progress.detail(SRC, f"confirming '{name}' is gone, budget "
                         f"{runlog.fmt_duration(budget)}")
    deadline = time.time() + budget
    while time.time() < deadline:
        try:
            if find_metadata_enrichment(api, project_id, name) is None:
                st.ok("name released")
                return True
            st.tick("still registered")
        except CPDError as exc:          # unknown, not gone: keep polling
            st.tick(f"cannot read back ({str(exc)[:60]})")
        time.sleep(interval)
    st.warn(f"still registered after {runlog.fmt_duration(budget)}")
    return False


def stale_enrichment_scope(api: CPD, project_id: str, mde_id: str,
                           category_ids: list[str]) -> list[str]:
    """The area's governance_scope ids, when NONE of them is a live category.

    Deliberately all-or-nothing. A glossary drop + re-import gives every
    category a new id, so all stored ids are gone at once. One id missing is a
    category removed from the CSV, or a lagging index — reconcile_mde_objective
    patches the scope for that, and steward-confirmed assignments are kept.
    Nothing is judged without both a live category list (LIVE_CATEGORY_IDS,
    filled by find_category_ids) and resolved current ids.
    """
    if not category_ids or not LIVE_CATEGORY_IDS:
        return []
    try:
        obj = read_metadata_enrichment(api, project_id, mde_id).get("objective") or {}
    except CPDError:
        return []
    have = [c.get("id") for c in (obj.get("governance_scope") or []) if c.get("id")]
    if have and not any(i in LIVE_CATEGORY_IDS for i in have):
        return have
    return []


def ensure_metadata_enrichment(api: CPD, project_id: str, asset_ids: list[str],
                               category_ids: list[str], mdi_ids: list[str],
                               primary_category_id: str | None,
                               recreate: bool = False,
                               name: str | None = None) -> str:
    """Adopt or create the enrichment area, reconciling what can be reconciled.

    The objective is honoured at CREATE time only, so an existing area is
    brought as close to the configured one as the API allows and no closer —
    `--recreate-enrichment` is the only way to change the rest. Adopting
    silently is deliberate: deleting an area throws away every assignment a
    steward has confirmed.

    One exception is detected, not left to a flag: an area whose
    governance_scope names categories that no longer exist at all
    (stale_enrichment_scope) was built against a glossary that has since been
    dropped and re-imported (`bin/demo reset --keep-cpd`). Its columns carry
    assignments to deleted terms, and a re-run only enriches assets not yet
    enriched — so it is recreated as if --recreate-enrichment had been passed.

    A recreate that cannot delete the old area raises CPDError — it never
    falls through to adopting the area it was asked to replace.
    """
    name = name or MDE_DBT_NAME
    existing = find_metadata_enrichment(api, project_id, name)
    if existing and not recreate and not api.dry_run:
        stale = stale_enrichment_scope(api, project_id, existing, category_ids)
        if stale:
            progress.detail(SRC, f"'{name}' was created against a glossary that "
                                 f"has since been rebuilt — none of its {len(stale)} "
                                 f"scope categor{'y' if len(stale) == 1 else 'ies'} "
                                 f"exists any more; recreating it", "WARN")
            recreate = True
    if existing and recreate:
        # Objectives are create-time only, so replacing the asset is the only
        # way to change them — and the only way to re-assign every column
        # against a glossary that has grown since the last run.
        progress.detail(SRC, f"recreate: deleting '{name}'  {existing}", "WARN")
        if not delete_metadata_enrichment(api, project_id, existing):
            raise CPDError(
                f"the enrichment '{name}' ({existing}) was to be recreated but "
                f"could not be deleted — a job run is still not finished (see the "
                f"WARN lines above). Re-run  bin/demo catalog --run --no-deep-keys "
                f"--recreate-enrichment  once it has")
        existing = None
        _wait_until_enrichment_gone(api, project_id, name)
    if existing:
        progress.detail(SRC, f"metadata enrichment '{name}' already exists  "
                             f"{existing}", "OK")
        # An enrichment created before an objective was added here keeps the
        # options it was created with — it is the payload above that changed,
        # not the asset. Bring it up to date instead of leaving the difference
        # to be discovered in the UI.
        reconcile_mde_objective(api, project_id, existing,
                                category_ids, primary_category_id)
        return existing

    payload = build_mde_payload(asset_ids, category_ids, mdi_ids, primary_category_id,
                                name=name)
    # Create and read share one collection here: POST and GET both go to
    # metadata_enrichment_assets. IBM's own MCP server posts to
    # `metadata_enrichment_legacy_assets` instead — that route is SaaS-only and
    # answers HTTP 500 "Could not find resource for full path" on CPD 5.3.
    r = api.post(f"{MDE_BASE}/metadata_enrichment_assets?project_id={project_id}",
                 json=payload)
    if api.dry_run:
        return "<mde-id>"
    if not api.ok(r):
        raise CPDError(f"metadata enrichment create failed — {api.why(r)}")
    body = r.json()
    # The create is ASYNCHRONOUS: it answers with a data-scope operation, not the
    # asset. The asset id is target_resource_id.
    mde_id = body.get("target_resource_id") or body.get("id")
    op_id = body.get("id")
    progress.detail(SRC, f"metadata enrichment '{name}' created  {mde_id}", "OK")
    if op_id and mde_id and op_id != mde_id:
        wait_for_data_scope(api, project_id, op_id)
    return mde_id


def build_enrichment_settings(project_id: str) -> dict:
    """The project's default enrichment settings, as a merge-patch.

    Only the sections named here are touched; everything else the platform
    seeded the project with (profiling thresholds, execution windows, the DQ
    check list) is left exactly as it is.
    """
    key_cfg = {
        "min_confidence": MDE_KEY_ANALYSIS_CONFIDENCE,
        "auto_selection": True,
        "auto_selection_threshold": MDE_KEY_ANALYSIS_CONFIDENCE,
    }
    return {
        "term_assignment": {
            # The three assignment methods run together and vote; rule-based is
            # the one that reads the data classes bound to our terms, so it is
            # what makes the DHL_ data classes pull their term onto a column.
            "name_matching": True,
            "class_based_assignments": True,
            "ml_based_assignments_default": True,
            "rule_based_assignments": True,
            # Gen AI based term assignment: the LLM method (see MDE_LLM_TERM_ASSIGNMENT).
            "llm_based_assignments": MDE_LLM_TERM_ASSIGNMENT,
            # Training and adjustment assets come from this project.
            "default_ml_configuration": {"scope": MDE_TRAINING_SCOPE},
            "fine_tuning_parameters_enabled": True,
            "fine_tuning_parameters_version": MDE_TUNING_VERSION,
        },
        "semantic_expansion": {
            # The assets whose curated display names are used to adjust
            # suggestions — again this project, not a foreign catalog.
            "use_assets_with_assigned_display_names": True,
            "assets_with_assigned_display_names_container_type": MDE_TRAINING_SCOPE,
            "assets_with_assigned_display_names_container_id": project_id,
        },
        # "Key relationships": suggest at 80% confidence and assign at 80% too,
        # for primary and foreign keys alike, rather than only proposing them.
        "key_analysis": {
            "pk_shallow_analysis_config": dict(key_cfg),
            "fk_shallow_analysis_config": dict(key_cfg),
        },
        # The same three origins the enrichment asset asks for, so a new
        # enrichment in this project starts out that way.
        "data_quality": {"quality_origins": dict(MDE_QUALITY_ORIGINS)},
    }


def _tuning_is_blank(settings: dict) -> bool:
    """True when tuning is on but every parameter is zero — i.e. doing nothing.

    Switching tuning on and choosing its version in one PATCH is accepted and
    leaves the five parameters at zero, which reads as "balanced" in the API
    and behaves as "neutral" in the enrichment. This is how that state is
    detected so the version can be sent again on its own.
    """
    params = ((settings.get("term_assignment") or {})
              .get("fine_tuning_parameters") or {})
    return bool(params) and not any(params.values())


def ensure_enrichment_settings(api: CPD, project_id: str) -> None:
    """Write the project's default enrichment settings.

    `PATCH /metadata_enrichment/v3/settings?project_id=…` with
    `application/merge-patch+json`. Three rules the endpoint enforces and one it
    does not:

      * `fine_tuning_parameters_version` may only be sent while
        `fine_tuning_parameters_enabled` is true, and
      * the explicit `fine_tuning_parameters` may only be sent with version
        `custom` — a preset version refuses them,
      * `default_ml_configuration` has no project_id field: `scope: "project"`
        alone means this project, and the `catalog_id` left over from the
        default configuration stays in the body without being used,
      * and switching the version in the same call that enables tuning is
        accepted but leaves the five parameters at zero. The version has to be
        set once more, on its own, which is what the retry below does.
    """
    body = build_enrichment_settings(project_id)
    path = f"{MDE_BASE}/settings?project_id={project_id}"
    r = api.request("PATCH", path, write=True, json=body,
                    headers={"Content-Type": "application/merge-patch+json"})
    if api.dry_run:
        return
    if not api.ok(r):
        raise CPDError(f"enrichment settings update failed — {api.why(r)}")
    settings = r.json()

    if _tuning_is_blank(settings):
        r = api.request("PATCH", path, write=True,
                        json={"term_assignment": {
                            "fine_tuning_parameters_version": MDE_TUNING_VERSION}},
                        headers={"Content-Type": "application/merge-patch+json"})
        if api.ok(r):
            settings = r.json()

    ta = settings.get("term_assignment", {}) or {}
    ka = settings.get("key_analysis", {}) or {}
    fk = ka.get("fk_shallow_analysis_config", {}) or {}
    progress.detail(SRC, "enrichment settings written", "OK")
    progress.detail(SRC, f"term assignment      name+class+ML"
                         f"{'+rule' if ta.get('rule_based_assignments') else ' (no rule-based!)'}"
                         f"{'+Gen AI' if ta.get('llm_based_assignments') else ''}"
                         f", assign at {ta.get('term_assignment_threshold')}")
    progress.detail(SRC, f"training assets      "
                         f"{(ta.get('default_ml_configuration') or {}).get('scope')}")
    progress.detail(SRC, f"tuning               {ta.get('fine_tuning_parameters_version')}"
                         f"{' (enabled)' if ta.get('fine_tuning_parameters_enabled') else ' (OFF)'}"
                         f"  {json.dumps(ta.get('fine_tuning_parameters', {}))}")
    progress.detail(SRC, f"key relationships    suggest ≥ {fk.get('min_confidence')}, "
                         f"auto-assign ≥ {fk.get('auto_selection_threshold')}"
                         f"{'' if fk.get('auto_selection') else ' (auto-assign OFF)'}")
    progress.detail(SRC, f"quality origins      "
                         f"{', '.join(k for k, v in ((settings.get('data_quality') or {}).get('quality_origins') or {}).items() if v)}")


def read_metadata_enrichment(api: CPD, project_id: str, mde_id: str) -> dict:
    """The enrichment area as stored, for read-modify-write patching.

    Raises rather than returning {} on failure: every caller patches what it
    reads, and patching an empty objective would erase the DQ check list.
    """
    r = api.get(f"{MDE_BASE}/metadata_enrichment_assets/{mde_id}"
                f"?project_id={project_id}")
    if not api.ok(r):
        raise CPDError(f"cannot read the enrichment — {api.why(r)}")
    return r.json()


def reconcile_mde_objective(api: CPD, project_id: str, mde_id: str,
                            category_ids: list[str] | None = None,
                            primary_category_id: str | None = None) -> bool:
    """Switch on the objectives, quality origins and categories this script asks for.

    The enrichment's options are only ever written at create time, so an area
    that already exists is *not* covered by a change to build_mde_payload(). It
    is patched here instead.

    The patch is a **merge-patch** (`application/merge-patch+json`) and it is
    sent as the whole objective read back with the two blocks replaced. Sending
    just the changed leaves works too, but the server replaces `structured`
    wholesale rather than merging into it, which silently drops the fifteen
    suggested data quality checks — read-modify-write is the safe form.

    Returns True when something was changed.
    """
    if api.dry_run:
        progress.detail(SRC, "reconcile enrichment objective", "DRY")
        return False

    obj = read_metadata_enrichment(api, project_id, mde_id).get("objective", {}) or {}
    opts = ((obj.get("enrichment_options") or {}).get("structured") or {})
    dq = ((obj.get("data_quality") or {}).get("structured") or {})
    origins = dq.get("quality_origins") or {}

    want_opts = mde_enrichment_options()
    drift = [k for k, v in want_opts.items() if opts.get(k) is not v]
    drift += [f"quality_origins.{k}" for k, v in MDE_QUALITY_ORIGINS.items()
              if origins.get(k) is not v]
    # The governance scope is the UI's list of selectable categories: the terms
    # and data classes an assignment may come from. A category added to
    # GOVERNANCE_CATEGORIES after the area was created is invisible until it is
    # patched in here.
    have_cats = {c.get("id") for c in (obj.get("governance_scope") or [])}
    if category_ids and have_cats != set(category_ids):
        drift.append(f"governance_scope ({len(category_ids)} categories)")
    if (obj.get("sampling") or {}) != MDE_SAMPLING:
        drift.append("sampling (Basic)")
    if not drift:
        progress.detail(SRC, "enrichment options already as configured", "OK")
        return False

    patched = json.loads(json.dumps(obj))          # don't mutate what we read
    patched.setdefault("enrichment_options", {})["structured"] = want_opts
    patched["sampling"] = json.loads(json.dumps(MDE_SAMPLING))
    patched.setdefault("data_quality", {}).setdefault("structured", {})
    patched["data_quality"]["structured"]["quality_origins"] = dict(MDE_QUALITY_ORIGINS)
    if not patched["data_quality"]["structured"].get("dq_checks_suggested"):
        patched["data_quality"]["structured"]["dq_checks_suggested"] = [
            {"id": c, "enabled": True} for c in MDE_DQ_CHECKS]
    if category_ids:
        patched["governance_scope"] = [{"id": cid, "type": "category"}
                                       for cid in category_ids]
    if primary_category_id:
        patched["term_assignment"] = {
            "term_generation_target_category_id": primary_category_id}

    r = api.request("PATCH",
                    f"{MDE_BASE}/metadata_enrichment_assets/{mde_id}"
                    f"?project_id={project_id}",
                    write=True, json={"objective": patched},
                    headers={"Content-Type": "application/merge-patch+json"})
    if not api.ok(r):
        raise CPDError(f"updating the enrichment options failed — {api.why(r)}")
    progress.detail(SRC, f"enrichment options updated  {', '.join(sorted(drift))}",
                    "OK")
    return True


def start_relationship_analysis(api: CPD, project_id: str, mde_id: str,
                                kind: str, sampling_percent: int) -> tuple[str, str] | None:
    """Start one deep key analysis over every asset in the enrichment area.

    POST .../start_relationship_analysis answers 202 with `{"job_run_id", "href"}`
    — the job id is only in the href, not in a field of its own.

    `overwritten_config.options` is all-or-nothing: send one threshold and the
    server expects the whole set, so MDE_RELATIONSHIP_CONFIG is always sent
    complete.

    **One analysis at a time per area.** Start a second while one is still
    active and the job fails with `The key analysis service is already running
    (analysis service Id=…, analysis type=…, task Id=…)` — wrapped in a
    misleading "The pod for this service might not be running". That also
    happens after a run is *cancelled* while its task keeps going, and whenever
    two people drive the same enrichment. It is reported and skipped here rather
    than aborting a provisioning run at its last step.
    """
    payload = {
        "key_analysis_objectives": {
            "type": kind,
            "is_all_dataset": True,
            "sampling_percent": sampling_percent,
            "overwritten_config": {"options": dict(MDE_RELATIONSHIP_CONFIG)},
        }
    }
    r = api.post(f"{MDE_BASE}/metadata_enrichment_assets/{mde_id}"
                 f"/start_relationship_analysis?project_id={project_id}",
                 json=payload)
    if api.dry_run:
        return None
    if not api.ok(r):
        why = api.why(r)
        if "already running" in why:
            progress.detail(SRC, f"{kind} not started — the key analysis service "
                                 f"is busy on this area", "WARN")
            progress.detail(SRC, "wait for the running analysis (or its cancelled "
                                 "task) to finish, then re-run --relationships")
            return None
        raise CPDError(f"{kind} analysis failed to start — {why}")
    body = r.json()
    run_id = body.get("job_run_id", "")
    m = re.search(r"/jobs/([0-9a-fA-F-]{36})/runs/", body.get("href", ""))
    job_id = m.group(1) if m else ""
    progress.detail(SRC, f"{kind} analysis started "
                         f"({sampling_percent or 100}% of rows)  {run_id}", "OK")
    return (job_id, run_id) if job_id and run_id else None


def job_run_log(api: CPD, project_id: str, job_id: str, run_id: str) -> list[str]:
    """The run log, which is where a key analysis says what actually happened.

    `GET /v2/jobs/{id}/runs/{run}/logs` answers `{"results": [line, …]}`. The
    job state alone is not enough: a per-asset failure and "the service was
    already busy" both surface only here.
    """
    r = api.get(f"/v2/jobs/{job_id}/runs/{run_id}/logs?project_id={project_id}")
    if not api.ok(r):
        return []
    return [ln for ln in r.json().get("results", []) if ln.strip()]


def run_relationship_analyses(api: CPD, project_id: str, mde_id: str,
                              sampling_percent: int = MDE_RELATIONSHIP_SAMPLING_PERCENT,
                              wait: bool = True,
                              st: "progress.Step | None" = None) -> None:
    """Run the deep key analyses in order — primary keys, then foreign keys.

    Foreign-key detection scores column pairs against the primary keys that were
    accepted, so running fk_deep first finds nothing to match against. The runs
    are therefore serialised even though the API would accept both at once.

    A run that ends `CompletedWithErrors` is usually the connection, not the
    analysis: deep analysis reads the data, so a stale API key in the connection
    asset fails every table while the job itself still reports a result. A run
    that ends `Failed` usually never started at all — the area was already busy.
    Both are read out of the run log rather than guessed at.
    """
    for kind in MDE_RELATIONSHIP_ANALYSES:
        started = start_relationship_analysis(api, project_id, mde_id, kind,
                                              sampling_percent)
        if started and wait:
            job_id, run_id = started
            # Deep foreign-key detection fans out into a `wkc_relationship_
            # analysis_flow_*` job per column pair and takes far longer than the
            # primary-key pass — half an hour for twelve medallion tables is
            # normal, so the budget here is generous on purpose.
            state = wait_for_job_run(api, project_id, job_id, run_id, kind,
                                     tries=160, every=15, st=st)
            if state in ("CompletedWithErrors", "Failed"):
                progress.detail(SRC, f"{kind} {state}:", "WARN")
                for line in job_run_log(api, project_id, job_id, run_id):
                    if "error" in line.lower() or "failed" in line.lower():
                        progress.detail(SRC, line[:300])
                progress.detail(SRC, f"https://{api.host}/jobs/{job_id}/runs/{run_id}"
                                     f"?project_id={project_id}")


def wait_for_data_scope(api: CPD, project_id: str, op_id: str, tries: int = 24,
                        st: "progress.Step | None" = None) -> None:
    """Poll the data-scope operation until the enrichment's assets are attached.

    Running the job before this settles enriches an empty scope and still
    reports success, which is the most confusing way this can fail. Two minutes
    of budget, ticked so the wait is visible rather than inferred.
    """
    progress.detail(SRC, f"waiting for the data scope, budget "
                         f"{runlog.fmt_duration(tries * 5)}")
    for _ in range(tries):
        r = api.get(f"{MDE_BASE}/data_scope_operations/{op_id}"
                    f"?project_id={project_id}")
        if api.ok(r):
            status = r.json().get("status")
            if status in ("succeeded", "succeeded_with_errors"):
                progress.detail(SRC, f"data scope ready ({status})", "OK")
                return
            if status in ("failed", "canceled"):
                raise CPDError(f"data scope operation {status}")
        if st is not None:
            st.tick("data scope")
        time.sleep(5)
    progress.detail(SRC, "data scope operation still pending — check before "
                         "running", "WARN")


def bind_data_scope(api: CPD, project_id: str, mde_id: str,
                    asset_ids: list[str],
                    st: "progress.Step | None" = None) -> None:
    """Attach the imported data assets to the enrichment.

    Binding the enrichment to the metadata import (data_scope.container_assets)
    at create time makes the UI show the link and sets `MDE_instrumented` on the
    import, but it does NOT populate the enrichment's asset list — the created
    asset reads back with `data_scope: null`. The assets have to be added
    explicitly, and the import has to have run first so they exist.

    This is a background operation, not a synchronous write; the returned
    operation id must be polled before the job is started.
    """
    if not asset_ids:
        progress.detail(SRC, "no data assets to bind — run the metadata import "
                             "first", "WARN")
        return
    r = api.post(f"{MDE_BASE}/metadata_enrichment_assets/{mde_id}/update_data_scope"
                 f"?project_id={project_id}",
                 json={"assets_to_add": {"ids": asset_ids}})
    if api.dry_run:
        return
    if not api.ok(r):
        raise CPDError(f"binding the enrichment data scope failed — {api.why(r)}")
    progress.detail(SRC, f"bound {len(asset_ids)} data assets to the enrichment",
                    "OK")
    op_id = r.json().get("id")
    if op_id:
        wait_for_data_scope(api, project_id, op_id, st=st)


def _search_data_assets(api: CPD, project_id: str,
                        use_case: "UseCase | None") -> list[dict]:
    """Project data assets, narrowed to one build path's schemas when given.

    The three paths hold tables of the same names, so the name cannot tell them
    apart — the schema in `metadata.resource_key` can.
    """
    r = api.post(f"/v2/asset_types/data_asset/search?project_id={project_id}&limit=200",
                 json={"query": "*:*"})
    if not api.ok(r):
        return []
    results = r.json().get("results", [])
    if use_case is None:
        return results
    return [a for a in results if use_case.owns(asset_schema(a))]


def list_data_assets(api: CPD, project_id: str,
                     use_case: "UseCase | None" = None) -> list[str]:
    """Every data asset in the project — i.e. what the import produced."""
    return [a["metadata"]["asset_id"]
            for a in _search_data_assets(api, project_id, use_case)]


def list_data_assets_full(api: CPD, project_id: str,
                          use_case: "UseCase | None" = None) -> list[dict]:
    """Project data assets as {"asset_id", "name"} — what the documenter needs."""
    return [{"asset_id": a["metadata"]["asset_id"], "name": a["metadata"]["name"]}
            for a in _search_data_assets(api, project_id, use_case)]


def unbound_assets(api: CPD, project_id: str, mde_id: str,
                   asset_ids: list[str]) -> list[str]:
    """Those not already attached to an enrichment area.

    Each data asset records its owner in
    `entity.metadata_enrichment_area_info.area_id`, and an asset belongs to at
    most one area. Re-adding an already-bound asset is accepted (HTTP 200) but
    spawns a background operation for nothing, and an asset owned by a
    *different* enrichment must not be stolen — so filter instead.
    """
    out = []
    for aid in asset_ids:
        r = api.get(f"/v2/assets/{aid}?project_id={project_id}")
        if not api.ok(r):
            continue
        area = ((r.json().get("entity", {}) or {})
                .get("metadata_enrichment_area_info", {}) or {}).get("area_id")
        if not area:
            out.append(aid)
        elif area != mde_id:
            progress.detail(SRC, f"{aid} belongs to enrichment {area}", "SKIP")
    return out


def wait_for_job_run(api: CPD, project_id: str, job_id: str, run_id: str,
                     label: str, tries: int = 80, every: int = 15,
                     st: "progress.Step | None" = None) -> str:
    """Block until a job run leaves its running states.

    This is where the script spends most of its wall clock — the import poll ran
    for three minutes and the enrichment poll for fifteen with no output at all,
    which is indistinguishable from a hung process. Pass `st` and every poll
    reports elapsed against expected, so a slow run and a stuck one look
    different. The poll budget is announced up front for the same reason: a
    reader can then tell whether the wait is nearly over or barely started.

    Returns the terminal state, or "Running" when the budget ran out — the
    caller decides whether that is fatal, exactly as before.

    Finished means in _TERMINAL_JOB_STATES. Anything else — `Canceling`,
    `Paused`, a state this build has not shown yet — is still busy.
    """
    progress.detail(SRC, f"polling {label} every {every}s, budget "
                         f"{runlog.fmt_duration(tries * every)}")
    state = "?"
    for i in range(tries):
        r = api.get(f"/v2/jobs/{job_id}/runs/{run_id}?project_id={project_id}")
        if api.ok(r):
            state = r.json().get("entity", {}).get("job_run", {}).get("state", "?")
            if state in _TERMINAL_JOB_STATES:
                progress.detail(SRC, f"{label} finished: {state}  ({i * every}s)",
                                "OK" if state == "Completed" else "WARN")
                return state
        if st is not None:
            st.tick(f"{label} {state}")
        time.sleep(every)
    progress.detail(SRC, f"{label} still {state if state != '?' else 'running'} after "
                         f"{runlog.fmt_duration(tries * every)}", "WARN")
    return state if state not in ("?",) else "Running"


def run_metadata_enrichment(api: CPD, project_id: str, mde_id: str) -> str | None:
    """Start the enrichment job and return its run id.

    A missing job is a warning, not an error: the area exists and can be run
    from the UI, and failing the whole provisioning run over it would throw
    away the import that just succeeded.
    """
    job_id = read_job_id(api, project_id, mde_id, "metadata_enrichment_area")
    if not job_id:
        progress.detail(SRC, "the enrichment has no job attached — run it from "
                             "the UI", "WARN")
        return None
    adopted = _start_or_adopt_run(api, project_id, job_id, "enrichment")
    if adopted:
        return adopted
    rr = api.post(f"/v2/jobs/{job_id}/runs?project_id={project_id}", json={"job_run": {}})
    if api.dry_run:
        return "<run-id>"
    if not api.ok(rr):
        raise CPDError(f"enrichment run failed — {api.why(rr)}")
    run_id = _run_id_of(rr.json())
    progress.detail(SRC, f"enrichment run started  {run_id}", "OK")
    return run_id


# ---------------------------------------------------------------------------
# Scope selection
# ---------------------------------------------------------------------------

def dbt_schema_paths(schema_paths: list[str], *, include_raw: bool) -> list[str]:
    """The dbt build path's schemas (see `use_case_scope`); kept for callers."""
    return use_case_scope(schema_paths, build_use_cases()[0], include_raw=include_raw)


def is_enriched(entity: dict) -> bool:
    """Did the enrichment actually process this asset's columns?

    `entity.data_profile` is NOT the signal — it is present on failed assets too,
    holding only a pointer to a profile that was never filled in. The honest
    marker is per column: a column the profiler reached carries `inferred_type`
    (alongside `data_class` and `column_terms`). A column that was only ever
    touched by our own documentation pass carries just `column_description`.
    """
    cols = (entity.get("column_info") or {}).values()
    return any("inferred_type" in (c or {}) for c in cols)


def unprofiled_assets(api: CPD, project_id: str,
                      use_case: "UseCase | None" = None) -> list[dict]:
    """Assets the enrichment did not manage to profile.

    A profiling failure is not fatal to the run: the asset is *skipped* by term
    assignment and the job still finishes — as `CompletedWithErrors`, which is
    easy to read as success. These are the assets that silently got nothing.
    """
    out = []
    for a in list_data_assets_full(api, project_id, use_case):
        r = api.get(f"/v2/assets/{a['asset_id']}?project_id={project_id}")
        if not api.ok(r):
            continue
        if not is_enriched(r.json().get("entity", {}) or {}):
            out.append(a)
    return out


def selective_enrich(api: CPD, project_id: str, mde_id: str,
                     asset_ids: list[str]) -> str | None:
    """Re-enrich a subset without re-running the whole job.

    Answers `{"job_run_id": …}` rather than the usual v2 job-run envelope.
    """
    if not asset_ids:
        return None
    r = api.post(f"{MDE_BASE}/metadata_enrichment_assets/{mde_id}"
                 f"/start_selective_enrichment?project_id={project_id}",
                 json={"data_asset_selection": {"ids": asset_ids}})
    if api.dry_run:
        return "<run-id>"
    if not api.ok(r):
        raise CPDError(f"selective enrichment failed — {api.why(r)}")
    run_id = r.json().get("job_run_id")
    progress.detail(SRC, f"selective enrichment started for {len(asset_ids)} "
                         f"assets  {run_id}", "OK")
    return run_id


# ---------------------------------------------------------------------------
# Reporting
# ---------------------------------------------------------------------------

def assigned_data_class(column: dict) -> "str | None":
    """The data class actually assigned to a column, or None.

    An UNMATCHED column still carries a `data_class` block: it holds
    `selected_data_class.name == "NoClassDetected"` with the sentinel id "U".
    Counting the truthiness of `data_class` therefore reports 100% coverage on
    a table where nothing matched, which is exactly backwards.
    """
    selected = ((column or {}).get("data_class") or {}).get("selected_data_class") or {}
    name = selected.get("name")
    return None if not name or name == "NoClassDetected" else name


def report_status(api: CPD) -> int:
    """Report what exists and what the enrichment actually assigned.

    The point of the last table is that a green job is not evidence: an
    enrichment over an empty data scope completes successfully and assigns
    nothing. Counting real term assignments is the only honest check.
    """
    print("\n [status]")
    project_id = find_project(api, PROJECT_NAME)
    if not project_id:
        print(f"   project '{PROJECT_NAME}' does not exist — nothing provisioned")
        return 1
    print(f"   project              {PROJECT_NAME}  {project_id}")

    conn = find_connection(api, CONNECTION_NAME, project_id=project_id)
    print(f"   connection           {conn or '(absent)'}")

    for uc in build_use_cases():
        mdi_id = find_asset_by_name(api, project_id, "metadata_import", uc.mdi_name)
        print(f"   [{uc.key}] metadata import      {uc.mdi_name}  {mdi_id or '(absent)'}")
        if mdi_id:
            r = api.get(f"/v2/assets/{mdi_id}?project_id={project_id}")
            if api.ok(r):
                mi = r.json().get("entity", {}).get("metadata_import", {})
                print(f"     scope              {', '.join(mi.get('scope', {}).get('paths', []))}")
                print(f"     runs               {mi.get('number_of_runs')}")

        mde_id = find_metadata_enrichment(api, project_id, uc.mde_name)
        print(f"   [{uc.key}] metadata enrichment  {uc.mde_name}  {mde_id or '(absent)'}")
        if mde_id:
            r = api.get(f"{MDE_BASE}/metadata_enrichment_assets/{mde_id}"
                        f"?project_id={project_id}")
            if api.ok(r):
                obj = r.json().get("objective", {})
                opts = obj.get("enrichment_options", {}).get("structured", {})
                on = [k for k, v in opts.items() if v]
                print(f"     objectives         {', '.join(on)}")
                origins = ((obj.get("data_quality") or {}).get("structured") or {}) \
                    .get("quality_origins") or {}
                print(f"     quality origins    "
                      f"{', '.join(k for k, v in origins.items() if v) or '(none)'}")
                print(f"     categories         {len(obj.get('governance_scope') or [])}")

    r = api.get(f"{MDE_BASE}/settings?project_id={project_id}")
    if api.ok(r):
        s = r.json()
        ta = s.get("term_assignment", {}) or {}
        fk = (s.get("key_analysis", {}) or {}).get("fk_shallow_analysis_config", {}) or {}
        methods = [n for n, k in (("name", "name_matching"),
                                  ("class", "class_based_assignments"),
                                  ("ML", "ml_based_assignments_default"),
                                  ("rule", "rule_based_assignments"),
                                  ("LLM", "llm_based_assignments")) if ta.get(k)]
        print("   project settings")
        print(f"     assignment methods {', '.join(methods)}")
        print(f"     training assets    "
              f"{(ta.get('default_ml_configuration') or {}).get('scope')}")
        print(f"     tuning             "
              f"{ta.get('fine_tuning_parameters_version') if ta.get('fine_tuning_parameters_enabled') else 'off'}")
        print(f"     key relationships  suggest ≥ {fk.get('min_confidence')}, "
              f"auto-assign "
              f"{('≥ ' + str(fk.get('auto_selection_threshold'))) if fk.get('auto_selection') else 'off'}")

    # Latest run state of both jobs.
    r = api.get(f"/v2/jobs?project_id={project_id}")
    if api.ok(r):
        for j in r.json().get("results", []) or r.json().get("resources", []):
            jid = j["metadata"]["asset_id"]
            runs = api.get(f"/v2/jobs/{jid}/runs?project_id={project_id}")
            state = "(never run)"
            if api.ok(runs):
                rows = runs.json().get("results", []) or runs.json().get("resources", [])
                if rows:
                    state = rows[0].get("entity", {}).get("job_run", {}).get("state", "?")
            print(f"   job {j['metadata']['name'][:44]:46} {state}")

    # What the enrichment actually produced.
    assets = api.post(f"/v2/asset_types/data_asset/search"
                      f"?project_id={project_id}&limit=200", json={"query": "*:*"})
    if not api.ok(assets):
        return 0
    rows = assets.json().get("results", [])
    print(f"\n   data assets          {len(rows)}")
    print(f"   {'schema':20} {'asset':34} {'cols':>5} {'terms':>6} {'classes':>8}")
    total_terms = total_cols = total_classes = 0
    for a in sorted(rows, key=lambda x: (asset_schema(x), x["metadata"]["name"])):
        aid, name = a["metadata"]["asset_id"], a["metadata"]["name"]
        d = api.get(f"/v2/assets/{aid}?project_id={project_id}")
        if not api.ok(d):
            continue
        ci = d.json().get("entity", {}).get("column_info", {}) or {}
        terms = sum(1 for v in ci.values() if (v or {}).get("column_terms"))
        classes = sum(1 for v in ci.values() if assigned_data_class(v))
        total_terms += terms
        total_cols += len(ci)
        total_classes += classes
        print(f"   {(asset_schema(a) or '?')[:20]:20} {name[:34]:34} "
              f"{len(ci):>5} {terms:>6} {classes:>8}")
    missing = [f"{asset_schema(a)}.{a['metadata']['name']}" for a in rows
               if not is_enriched(api.get(f"/v2/assets/{a['metadata']['asset_id']}"
                                          f"?project_id={project_id}")
                                  .json().get("entity", {}) or {})]
    if missing:
        print(f"\n   [WARN] {len(missing)} asset(s) were never profiled: "
              f"{', '.join(missing)}")
        print("          recover them with: bin/demo catalog --rerun-unenriched")

    def pct(n: int) -> str:
        """`n` as a share of every column, or "n/a" when nothing was profiled."""
        return f"{(100 * n / total_cols):.0f}%" if total_cols else "n/a"

    print(f"\n   columns                            {total_cols:>5}")
    print(f"   with a business term               {total_terms:>5}  ({pct(total_terms)})")
    print(f"   with a data class                  {total_classes:>5}  ({pct(total_classes)})")
    if total_cols and total_terms < total_cols:
        print(f"   [WARN] {total_cols - total_terms} column(s) carry no business term. On a fresh")
        print("          instance a term reaches a column only through a data class that")
        print("          names it in Related Terms; an unmatched column carries the")
        print("          NoClassDetected sentinel, not a real class.")
    if total_terms == 0:
        print("   [WARN] none — the enrichment ran over an empty scope, has not "
              "finished, or no term matched above the confidence threshold")
    return 0


# ---------------------------------------------------------------------------
# Claiming existing objects (--mark-owned)
# ---------------------------------------------------------------------------

def _with_marker(description: str | None) -> str:
    """The description with this demo's owner marker appended (once)."""
    d = (description or "").rstrip()
    return d if owner_marker() in d else f"{d} {owner_marker()}".strip()


def mark_owned(api: CPD, *, assume_yes: bool = False) -> int:
    """Append the owner marker to this demo's same-named objects that lack it.

    The one-step repair for objects that ARE this demo's but carry no marker —
    created by hand, through an MCP tool, or before the marker existed — which
    ensure_project otherwise refuses and drop_cpd_chain keeps. After it, they
    are ours in every sense, including `--drop` and `bin/demo reset`, which then
    delete them; hence the explicit confirmation (typed MINE, or --yes).

    Contracts (description writes only; nothing else is touched):
      project      PATCH /v2/projects/{guid}  {"description": …}        [unverified]
      catalog      PATCH /v2/catalogs/{guid}  {"description": …}        [unverified]
      connection   PATCH /v2/connections/{id}?catalog_id=  json-patch
                   [{"op": "add", "path": "/description", …}]          [unverified path;
                   the same call with /tags and /properties/* is verified]
      DSD          PATCH /v2/assets/{id}?catalog_id=  json-patch
                   [{"op": "add", "path": "/metadata/description", …}] (verified for
                   project assets; [unverified] in the Platform assets catalog)
    Every write is read back: an object counts as marked only when the lookup
    shows the marker. rc 0 when nothing was left unmarked, else 1.
    """
    print("\n== marking this demo's objects as owned ==")
    try:
        platform_catalog_id = platform_catalog_guid(api)
        found = [
            ("project", PROJECT_NAME, find_project_obj(api, PROJECT_NAME)),
            ("catalog", TARGET_CATALOG_NAME, find_catalog(api, TARGET_CATALOG_NAME)),
        ]
        if platform_catalog_id:
            found += [
                ("platform connection", CONNECTION_NAME,
                 find_connection_obj(api, CONNECTION_NAME, catalog_id=platform_catalog_id)),
                ("data source definition", DSD_NAME,
                 find_dsd_obj(api, DSD_NAME, platform_catalog_id)),
            ]
    except CPDError as exc:
        print(f"   [FAIL] cannot tell what exists — {exc}; nothing was changed")
        return 1

    def owned(kind: str, obj: dict) -> bool:
        if kind == "catalog":
            return catalog_is_ours(obj)
        e = obj.get("entity") or {}
        if kind == "project":
            return is_ours(e.get("description"), generator=e.get("generator"))
        if kind == "data source definition":
            return is_ours((obj.get("metadata") or {}).get("description"))
        return is_ours(e.get("description"))

    def desc_of(kind: str, obj: dict) -> str:
        src = obj.get("metadata") if kind == "data source definition" else obj.get("entity")
        return (src or {}).get("description") or ""

    def oid(kind: str, obj: dict) -> str:
        m = obj.get("metadata") or {}
        return m.get("guid") if kind in ("project", "catalog") else m.get("asset_id")

    todo = []
    for kind, name, obj in found:
        if not obj:
            print(f"   [--]   {kind:22} {name:38} does not exist")
        elif owned(kind, obj):
            print(f"   [OK]   {kind:22} {name:38} already ours")
        else:
            todo.append((kind, name, obj))
            print(f"   [MARK] {kind:22} {name:38} {oid(kind, obj)}")
    if not todo:
        print("   nothing to mark")
        return 0
    print(f"   appends {owner_marker()} to each description above. From then on this demo "
          "treats them as its own:\n   `bin/demo catalog --drop` and `bin/demo reset` will "
          "DELETE them. Only do this when no other demo uses them.")
    if not assume_yes and not api.dry_run:
        if not sys.stdin.isatty():
            print("\n   Refusing to mark non-interactively without --yes.")
            return 1
        if input("\n   Type MINE to mark them (anything else aborts): ").strip() != "MINE":
            print("   Aborted — nothing was changed.")
            return 1

    rc = 0
    for kind, name, obj in todo:
        new = _with_marker(desc_of(kind, obj))
        ident = oid(kind, obj)
        if kind == "project":
            r = api.request("PATCH", f"/v2/projects/{ident}", write=True,
                            json={"description": new})
            again = lambda: find_project_obj(api, name)                  # noqa: E731
        elif kind == "catalog":
            r = api.request("PATCH", f"/v2/catalogs/{ident}", write=True,
                            json={"description": new})
            again = lambda: find_catalog(api, name)                      # noqa: E731
        elif kind == "platform connection":
            r = api.request("PATCH", f"/v2/connections/{ident}?catalog_id={platform_catalog_id}",
                            write=True, headers={"Content-Type": "application/json-patch+json"},
                            json=[{"op": "add", "path": "/description", "value": new}])
            again = lambda: find_connection_obj(api, name, catalog_id=platform_catalog_id)  # noqa: E731
        else:
            r = api.request("PATCH", f"/v2/assets/{ident}?catalog_id={platform_catalog_id}",
                            write=True, headers={"Content-Type": "application/json-patch+json"},
                            json=[{"op": "add", "path": "/metadata/description", "value": new}])
            again = lambda: find_dsd_obj(api, name, platform_catalog_id)  # noqa: E731
        if api.dry_run:
            continue
        if not api.ok(r):
            print(f"   [FAIL] {kind} {name}: {api.why(r)} — add {owner_marker()} to its "
                  "description in the UI instead")
            rc = 1
            continue
        try:
            back = again()
        except CPDError as exc:
            back, why = None, str(exc)
        else:
            why = "the read-back shows no marker"
        if back and owned(kind, back):
            print(f"   [OK]   {kind} {name} marked (verified by read-back)")
        else:
            print(f"   [FAIL] {kind} {name}: the write answered {r.status_code} but {why} — "
                  f"add {owner_marker()} to its description in the UI instead")
            rc = 1
    return rc


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

#: --strict exit codes. 1 is already "hard failure" (CPDError) and 2 is argparse.
EXIT_STILL_RUNNING = 3
EXIT_PROBLEMS = 4


def sampling_percent(value: str) -> int:
    """argparse type for --sampling-percent: an integer 0-100, 0 meaning all.

    The deep key analysis is the LAST thing a `--run` does, three quarters of an
    hour in. A percentage the API refuses is therefore discovered at the worst
    possible moment, and a typo like 500 would otherwise be sent verbatim. The
    check costs nothing here.
    """
    try:
        pct = int(value)
    except (TypeError, ValueError):
        raise argparse.ArgumentTypeError(f"{value!r} is not an integer")
    if not 0 <= pct <= 100:
        raise argparse.ArgumentTypeError(
            f"{pct} is not a percentage — pass 0-100 (0 samples every record)")
    return pct


def build_plan(args: argparse.Namespace) -> list[str]:
    """The numbered steps this invocation will run, in order.

    Decided up front, before any of them starts, so "[4/9]" means the same
    thing at the beginning of a run as at the end. A plan grown as it goes
    renumbers itself halfway through and makes two runs of the same command
    impossible to compare — which is the whole point of printing an index.

    Every mode that returns early gets its own short plan rather than being
    numbered against the full chain it is not going to run.
    """
    if args.status:
        return ["authenticate", "status report"]
    if args.drop:
        return ["authenticate", "drop the cpd chain"]
    if args.mark_owned:
        return ["authenticate", "mark owned objects"]
    if args.settings:
        return ["authenticate", "enrichment settings"]
    if args.relationships:
        return ["authenticate", "enrichment settings", "deep key analysis"]
    if args.rerun_unenriched:
        return ["authenticate", "re-enrich unprofiled"]
    if args.dsd_only:
        return ["authenticate", "catalogs", "data source definition"]

    plan = ["authenticate", "catalogs", "project", "connection"]
    if not args.skip_dsd:
        plan.append("data source definition")
    if args.dry_run:
        # Discovery onwards needs real ids, so a dry run genuinely stops here.
        return plan
    plan += ["discovery", "metadata import", "metadata enrichment"]
    if args.run and not args.no_deep_keys:
        plan.append("deep key analysis")
    if not args.no_document:
        plan.append("documentation")
    if args.publish:
        plan.append("governed catalog")
    return plan


def main() -> int:
    """Build the CPD cataloguing chain, or one part of it, and report honestly.

    The order below is a dependency chain, not a preference: an enrichment can
    only bind assets the import has already created, and the import can only
    discover through a connection that exists in the *project*. Every step
    adopts what it finds by name, so re-running after a failure resumes rather
    than duplicating — which is the documented way to recover.

    Exit codes are deliberately unchanged from before this was instrumented: 0
    for a chain that was built, whatever the job runs reported, and non-zero
    only from the modes that already returned one (--status on a missing
    project, --drop with a survivor). A run whose metadata import dropped assets
    says so in the summary and in the step's WARN, because bin/demo composes
    these commands and a new non-zero here would change what a pipeline does.

    --strict opts in to telling them apart, for a caller (run-all) that records
    the stage: EXIT_STILL_RUNNING (3) when an import or enrichment run was left
    unfinished, EXIT_PROBLEMS (4) for any other line in the problems summary.
    1 stays a hard failure (CPDError).
    """
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dry-run", action="store_true",
                    help="print every write instead of performing it")
    ap.add_argument("--run", action="store_true",
                    help="also start the import and enrichment jobs")
    ap.add_argument("--status", action="store_true",
                    help="report what already exists and change nothing")
    ap.add_argument("--include-raw", action="store_true",
                    help="also import the raw ingestion schema")
    ap.add_argument("--use-case", choices=("all",) + USE_CASE_KEYS, default="all",
                    help="build path to import and enrich: dbt, spark or kafka — each "
                         "has its own metadata import and enrichment. Default: every "
                         "path whose schemas exist (a missing one, Kafka usually, is "
                         "skipped). With --publish only ONE path is published (the "
                         "named one, else dbt): the tables have the same names on "
                         "every path and the catalog overwrites by name.")
    ap.add_argument("--no-document", action="store_true",
                    help="skip pushing the dbt documentation onto the assets")
    ap.add_argument("--publish", action="store_true",
                    help="also publish the connection and assets to the Default catalog")
    ap.add_argument("--catalog", metavar="NAME", type=str,
                    help=f"catalog to publish into (default: {TARGET_CATALOG_NAME!r})")
    ap.add_argument("--drop", action="store_true",
                    help="delete the CPD chain this project created — the governed "
                         "catalog, the project (with its assets, jobs, MDI and MDE) "
                         "and the platform connection — verifying each removal by "
                         "reading it back. Does NOT touch the IKC glossary; that is "
                         "provision_ikc.py --drop.")
    ap.add_argument("--yes", "-y", action="store_true",
                    help="skip the confirmation that --drop (DELETE) and --mark-owned "
                         "(MINE) require.")
    ap.add_argument("--no-deep-keys", action="store_true",
                    help="skip the deep pk/fk analysis that --run performs after "
                         "the enrichment. It is a separate job that spawns a "
                         "wkc_relationship_analysis_flow run per attempt; when it "
                         "fails those runs stay Running and then block "
                         "--recreate-enrichment with 'incomplete job runs'.")
    ap.add_argument("--recreate-enrichment", action="store_true",
                    help="delete the existing metadata enrichment and create it "
                         "fresh. Needed when the objective changed (it is honoured "
                         "at create time only) or when every column should be "
                         "re-assigned against a glossary that has since grown. "
                         "Drops the enrichment's job and result history.")
    ap.add_argument("--rerun-unenriched", action="store_true",
                    help="re-enrich only the assets that have no profile yet")
    ap.add_argument("--skip-dsd", action="store_true",
                    help="skip Data Source Definition creation/adoption (useful "
                         "when the DSD was created manually, or a rerun should "
                         "not touch it)")
    ap.add_argument("--dsd-only", action="store_true",
                    help="create/adopt the Presto Data Source Definition and "
                         "change nothing else — the isolated test for the DSD "
                         "step before running the full chain")
    ap.add_argument("--refresh-credentials", action="store_true",
                    help="rewrite the stored connection credentials from .env "
                         "(needed after the CPD API key was rotated)")
    ap.add_argument("--settings", action="store_true",
                    help="write the project's default enrichment settings "
                         "(Manage ▸ Metadata enrichment) and change nothing else")
    ap.add_argument("--relationships", action="store_true",
                    help="run the deep primary/foreign key analysis over the "
                         "existing enrichment and change nothing else")
    ap.add_argument("--sampling-percent", type=sampling_percent,
                    default=MDE_RELATIONSHIP_SAMPLING_PERCENT, metavar="PCT",
                    help="records sampled by the deep key analysis, 0 = all "
                         f"(default: {MDE_RELATIONSHIP_SAMPLING_PERCENT})")
    ap.add_argument("--auth", default="auto", type=str,
                    choices=["auto", "token", "api-key", "password"],
                    help="credential to use (default: auto — mint a fresh token "
                         "from WXD_CPD_PASSWORD, then WXD_API_KEY; stored bearer "
                         "token last)")
    ap.add_argument("--strict", action="store_true",
                    help=f"exit {EXIT_STILL_RUNNING} when an import/enrichment run "
                         f"was left unfinished and {EXIT_PROBLEMS} when the run "
                         f"finished with problems (default: 0, as before)")
    ap.add_argument("--adopt-foreign", action="store_true",
                    help="write into same-named CPD objects that do not carry this "
                         "demo's owner marker (project, DSD, platform connection "
                         "credential). Default: refuse / leave them unchanged. "
                         "--drop never deletes them either way.")
    ap.add_argument("--mark-owned", action="store_true",
                    help="one-step claim: append this demo's owner marker to the "
                         "same-named project, catalog, platform connection and DSD that "
                         "lack it (created by hand, via MCP, or before the marker "
                         "existed), after a typed confirmation (or --yes). They are then "
                         "this demo's, and --drop / bin/demo reset delete them.")
    args = ap.parse_args()

    env_path = REPO / ".env"
    if load_dotenv and env_path.is_file():
        load_dotenv(env_path, override=False)
    # Rebuild all name constants now that .env is loaded — WXD_CPD_* and
    # WXD_SCHEMA in .env override the module-load defaults.
    _build_names()

    host = _env("WXD_CPD_HOST")
    verify = _ssl_verify()
    plan = build_plan(args)
    # Everything that finished but not cleanly. Nothing here is fatal on its
    # own — the point is that it reaches the closing block instead of scrolling
    # past in the middle of a twenty-minute run.
    problems: list[str] = []

    def stage(label: str) -> progress.Step:
        """This run's step for `label`, numbered against the whole plan.

        An unplanned label is reported without an index rather than raising:
        build_plan() and the branches below have to agree, and if they ever
        drift the run should lose a number, not die halfway through.
        """
        index = plan.index(label) + 1 if label in plan else None
        return progress.step(SRC, label, index=index,
                             total=len(plan) if index else None)

    progress.banner("CPD catalogue provisioning", [
        ("Host", host),
        ("Project", PROJECT_NAME),
        ("Catalog", args.catalog or TARGET_CATALOG_NAME),
        ("Steps", " -> ".join(plan)),
        ("Mode", "DRY-RUN (no writes)" if args.dry_run else "live"),
    ])

    with stage("authenticate"):
        token = resolve_token(
            auth_url=_env("WXD_CPD_AUTH_URL", f"https://{host}/icp4d-api/v1/authorize"),
            cpd_host=host, username=_env("WXD_CPD_USERNAME", "cpadmin"),
            verify=verify, env_path=env_path, method=args.auth,
        )
    api = CPD(host, token, verify, dry_run=args.dry_run)

    if args.status:
        with stage("status report") as st:
            rc = report_status(api)
            if rc:
                st.warn("nothing provisioned")
        return rc

    if args.drop:
        with stage("drop the cpd chain") as st:
            rc = drop_cpd_chain(api, assume_yes=args.yes)
            if rc:
                # Either an object survived its delete or the operator declined
                # the confirmation; drop_cpd_chain has already said which.
                st.fail("the drop did not complete — see above")
        return rc

    if args.mark_owned:
        with stage("mark owned objects") as st:
            rc = mark_owned(api, assume_yes=args.yes)
            if rc:
                st.fail("not every object was marked — see above")
        return rc

    if args.settings:
        project_id = find_project(api, PROJECT_NAME)
        if not project_id:
            raise CPDError(f"project '{PROJECT_NAME}' not found — provision it first")
        with stage("enrichment settings"):
            ensure_enrichment_settings(api, project_id)
        return 0

    wanted_ucs = [uc for uc in build_use_cases()
                  if args.use_case in ("all", uc.key)]

    if args.relationships:
        project_id = find_project(api, PROJECT_NAME)
        found = [(uc, find_metadata_enrichment(api, project_id, uc.mde_name))
                 for uc in wanted_ucs] if project_id else []
        found = [(uc, m) for uc, m in found if m]
        if not found:
            raise CPDError("project or enrichment not found — provision it first")
        with stage("enrichment settings"):
            ensure_enrichment_settings(api, project_id)
            cat_ids = find_category_ids(api, GOVERNANCE_CATEGORIES)
            for uc, mde_id in found:
                reconcile_mde_objective(api, project_id, mde_id, list(cat_ids.values()),
                                        cat_ids.get(PRIMARY_CATEGORY))
        with stage("deep key analysis") as st:
            for uc, mde_id in found:
                progress.detail(SRC, f"[{uc.key}] {uc.mde_name}")
                run_relationship_analyses(api, project_id, mde_id,
                                          args.sampling_percent, st=st)
        return 0

    if args.rerun_unenriched:
        project_id = find_project(api, PROJECT_NAME)
        found = [(uc, find_metadata_enrichment(api, project_id, uc.mde_name))
                 for uc in wanted_ucs] if project_id else []
        found = [(uc, m) for uc, m in found if m]
        if not found:
            raise CPDError("project or enrichment not found — provision it first")
        with stage("re-enrich unprofiled") as st:
            redone = False
            for uc, mde_id in found:
                missing = unprofiled_assets(api, project_id, uc)
                if not missing:
                    continue
                redone = True
                progress.detail(SRC, f"[{uc.key}] {len(missing)} asset(s) without a "
                                     f"profile: {', '.join(a['name'] for a in missing)}",
                                "WARN")
                selective_enrich(api, project_id, mde_id,
                                 [a["asset_id"] for a in missing])
            if not redone:
                st.skip("every asset has a profile — nothing to re-run")
        return 0

    if args.dsd_only:
        with stage("catalogs"):
            cats = check_catalogs(api)
            platform_catalog_id = cats["platform"]["guid"]
        with stage("data source definition") as st:
            dsd_id = ensure_data_source_definition(api, platform_catalog_id,
                                                   env_path=env_path,
                                                   adopt_foreign=args.adopt_foreign)
            if dsd_id is None:
                st.warn("DSD not created — see above")
        return 0 if dsd_id else 1

    with stage("catalogs"):
        cats = check_catalogs(api)
        platform_catalog_id = cats["platform"]["guid"]

    with stage("project"):
        project_id = ensure_project(api, PROJECT_NAME, adopt_foreign=args.adopt_foreign)
        # Before anything is imported or enriched: an enrichment job reads these
        # defaults when it runs, so writing them later means running again.
        ensure_enrichment_settings(api, project_id)

    with stage("connection"):
        dstype = resolve_datasource_type(api, LAKEHOUSE_DATASOURCE_NAME)
        props = build_connection_properties()
        desc = CONNECTION_DESC.format(
            engine=os.getenv("WXD_PRESTO_ENGINE_ID", "presto"),
            catalog=_env("WXD_CATALOG", "iceberg_data"),
            schemas=", ".join(f"{uc.prefix}_*" for uc in build_use_cases()),
            user=_env("WXD_USER"),
        )
        # The platform connection holds the credentials and is the shareable one.
        # The project gets a *reference* to it, not a copy — a metadata import only
        # resolves connections by project, but there is no reason to duplicate an
        # API key to satisfy that.
        platform_conn_id = ensure_connection(
            api, CONNECTION_NAME, dstype, props,
            catalog_id=platform_catalog_id, description=desc,
            refresh=args.refresh_credentials, adopt_foreign=args.adopt_foreign,
            problems=problems)
        # Only an owned platform connection is re-tagged by the documentation
        # pass below — a tag write replaces another demo's whole tag list.
        pconn = (find_connection_obj(api, CONNECTION_NAME, catalog_id=platform_catalog_id)
                 if not args.dry_run else None)
        platform_conn_ours = (args.dry_run or args.adopt_foreign or (
            bool(pconn) and is_ours((pconn.get("entity") or {}).get("description"))))
        # props are passed for the credential check only — `ref` still decides how a
        # missing project connection is created.
        conn_id = ensure_connection(
            api, CONNECTION_NAME, dstype, props, project_id=project_id,
            description=desc, refresh=args.refresh_credentials,
            ref=(platform_catalog_id, platform_conn_id), problems=problems)

    if not args.skip_dsd:
        with stage("data source definition") as st:
            dsd_id = ensure_data_source_definition(api, platform_catalog_id,
                                                   env_path=env_path,
                                                   adopt_foreign=args.adopt_foreign)
            if dsd_id is None:
                st.warn("DSD not created — see above (non-fatal: lineage is optional)")

    if args.dry_run:
        progress.detail(SRC, "dry run — stopping before discovery, which needs "
                             "real ids", "SKIP")
        if problems:
            for p_ in problems:
                progress.detail(SRC, f"problem: {p_}", "WARN")
            if args.strict:
                return EXIT_PROBLEMS
        return 0

    with stage("discovery"):
        # The connector's path tree is /<catalog>/<schema>/<table>, so the top level
        # lists watsonx.data CATALOGS (iceberg_data, hive_data, wxd_system_data) —
        # not schemas. One descent into our Iceberg catalog gets the schemas an
        # import scope is actually written against.
        catalog = _env("WXD_CATALOG", "iceberg_data")
        top = discover_paths(api, conn_id, project_id, "/")
        progress.detail(SRC, f"catalogs visible: {', '.join(top)}")
        if f"/{catalog}" not in top:
            raise CPDError(f"catalog '{catalog}' not visible through the connection")
        schemas = discover_paths(api, conn_id, project_id, f"/{catalog}")
        progress.detail(SRC, f"schemas in {catalog}: {len(schemas)}")
        # One import and one enrichment per build path. A path whose schemas are
        # not on the lakehouse (Kafka is optional) is skipped, never a failure —
        # unless it was asked for by name.
        active: list[UseCase] = []
        scopes: dict[str, list[str]] = {}
        for uc in wanted_ucs:
            sc = use_case_scope(schemas, uc, include_raw=args.include_raw)
            if sc:
                active.append(uc)
                scopes[uc.key] = sc
                progress.detail(SRC, f"[{uc.key}] in scope: {', '.join(sc)}", "OK")
            elif args.use_case == uc.key:
                raise CPDError(
                    f"no {uc.key} schemas found among: {', '.join(schemas[:20])}\n"
                    f"      expected names starting with '{uc.prefix}_0'")
            else:
                progress.detail(SRC, f"[{uc.key}] no '{uc.prefix}_0*' schemas on the "
                                     f"lakehouse — skipped", "SKIP")
        if not active:
            raise CPDError(
                f"no medallion schemas found among: {', '.join(schemas[:20])}\n"
                f"      expected names starting with "
                f"{', '.join(uc.prefix + '_0' for uc in wanted_ucs)}")

    import_unfinished: dict[str, bool] = {}
    mdi_ids: dict[str, str] = {}
    with stage("metadata import") as st:
        for uc in active:
            progress.detail(SRC, f"[{uc.key}] {uc.mdi_name}")
            mdi_ids[uc.key] = ensure_metadata_import(
                api, project_id, conn_id, scopes[uc.key], name=uc.mdi_name,
                description=uc.mdi_desc, problems=problems)
            if args.run:
                # Runs it, reads back what it actually created, and retries once
                # when the run dropped assets. A `CompletedWithErrors` import used
                # to pass straight through here.
                import_problems = run_import_and_verify(api, project_id,
                                                        mdi_ids[uc.key], st)
                import_unfinished[uc.key] = any(p.startswith(STILL_RUNNING_PREFIX)
                                                for p in import_problems)
                problems += import_problems

    mde_ids: dict[str, str] = {}
    mde_states: dict[str, str] = {}
    with stage("metadata enrichment") as st:
        cat_ids = find_category_ids(api, GOVERNANCE_CATEGORIES)
        primary = cat_ids.get(PRIMARY_CATEGORY)
        if not cat_ids:
            # An enrichment scoped to no category assigns no term at all, and
            # still finishes "Completed" — a long job that proves nothing.
            msg = ("no governance categories resolved — the glossary is not "
                   "published; run  bin/demo governance  first")
            progress.detail(SRC, msg, "WARN")
            problems.append(msg)
            st.warn("empty glossary scope")
        for uc in active:
            progress.detail(SRC, f"[{uc.key}] {uc.mde_name}")
            mde_state = "(not run)"
            mde_id = ensure_metadata_enrichment(
                api, project_id, asset_ids=[], category_ids=list(cat_ids.values()),
                mdi_ids=[mdi_ids[uc.key]], primary_category_id=primary,
                recreate=args.recreate_enrichment, name=uc.mde_name,
            )
            mde_ids[uc.key] = mde_id
            # The import must have run before this: the enrichment is bound to the
            # assets the import created, and they do not exist until then. Only
            # this path's schemas — the same table names exist on the others.
            todo = unbound_assets(api, project_id, mde_id,
                                  list_data_assets(api, project_id, uc))
            if todo:
                bind_data_scope(api, project_id, mde_id, todo, st=st)
            else:
                progress.detail(SRC, f"[{uc.key}] data scope already bound", "OK")
            if args.run and not cat_ids:
                mde_state = "(skipped: no glossary scope)"
                progress.detail(SRC, "enrichment run skipped — nothing to assign from",
                                "SKIP")
            elif args.run and import_unfinished.get(uc.key):
                # Binding above is harmless; enriching a half-imported scope is not.
                mde_state = "(skipped: import still running)"
                progress.detail(SRC, "enrichment run skipped — the import has not "
                                     "finished", "SKIP")
            elif args.run:
                mde_job = read_job_id(api, project_id, mde_id, "metadata_enrichment_area")
                run_id = run_metadata_enrichment(api, project_id, mde_id)
                if mde_job and run_id:
                    mde_state = wait_for_job_run(api, project_id, mde_job, run_id,
                                                 "enrichment", st=st)
                    if mde_state not in _TERMINAL_JOB_STATES:
                        problems.append(f"{STILL_RUNNING_PREFIX}{uc.key} enrichment "
                                        f"still {mde_state} — re-run bin/demo catalog "
                                        f"--run to wait on it")
                        st.warn(f"{uc.key} enrichment {mde_state}")
                    elif mde_state != "Completed":
                        # Not fatal and never has been: an asset the profiler could
                        # not read is skipped and the rest of the enrichment stands.
                        # `bin/demo catalog --status` names the assets that got
                        # nothing; --rerun-unenriched repairs them.
                        problems.append(f"{uc.key} enrichment finished {mde_state} — "
                                        f"bin/demo catalog --status names the assets "
                                        f"that got nothing; --rerun-unenriched repairs them")
                        st.warn(f"{uc.key} enrichment {mde_state}")
            mde_states[uc.key] = mde_state

    # Deep key analysis is a separate job and it consumes the enrichment's
    # profiling results, so it only runs once the enrichment has finished.
    if args.run:
        if args.no_deep_keys:
            progress.detail(SRC, "--no-deep-keys: skipping the deep pk/fk analysis",
                            "SKIP")
        else:
            with stage("deep key analysis") as st:
                for uc in active:
                    progress.detail(SRC, f"[{uc.key}] {uc.mde_name}")
                    run_relationship_analyses(api, project_id, mde_ids[uc.key],
                                              args.sampling_percent, st=st)

    documented = ""
    if not args.no_document:
        with stage("documentation") as st:
            # Deliberately after the enrichment, not before: the column patch merges
            # into column_info rather than replacing it, but reading the asset list
            # once here keeps the two passes from racing on the same documents.
            n_assets = n_cols = 0
            for i, uc in enumerate(active):
                progress.detail(SRC, f"[{uc.key}] documenting")
                summary = document_everything(
                    api, project_id,
                    assets=list_data_assets_full(api, project_id, uc),
                    mdi_id=mdi_ids[uc.key], mdi_description=uc.mdi_desc,
                    mde_id=mde_ids[uc.key], mde_description=uc.mde_desc,
                    # Connections and the project are tagged once, not per path.
                    connections=([(conn_id, "project")]
                                 + ([(platform_conn_id, "catalog")]
                                    if platform_conn_ours else [])) if i == 0 else [],
                    catalog_id=platform_catalog_id,
                    use_case=uc.key,
                )
                n_assets += summary["assets_described"]
                n_cols += summary["columns_described"]
                failed_writes = summary.get("failed", 0) + summary.get("tag_failures", 0)
                progress.detail(SRC, f"{summary['assets_described']} assets, "
                                     f"{summary['columns_described']} column "
                                     f"descriptions written",
                                "WARN" if failed_writes else "OK")
                if failed_writes:
                    problems.append(f"[{uc.key}] {failed_writes} documentation write(s) "
                                    f"failed — see the WARN lines; re-run bin/demo catalog")
                    st.warn("writes failed")
                if summary["undocumented"]:
                    progress.detail(SRC, f"{summary['undocumented']} asset(s) had no dbt "
                                         f"documentation to copy — add it to "
                                         f"01-dbt/models/*/schema.yml", "WARN")
                    problems.append(f"[{uc.key}] {summary['undocumented']} asset(s) "
                                    f"have no dbt documentation")
                    st.warn("undocumented assets")
            documented = f"{n_assets} assets, {n_cols} columns"

    published = ""
    if args.publish:
        with stage("governed catalog") as st:
            target_name = args.catalog or TARGET_CATALOG_NAME
            catalog_id, complaints = ensure_governed_catalog(api, target_name)
            problems += [f"governed catalog '{target_name}': {c}" for c in complaints]
            if complaints:
                st.warn("catalog settings differ")
            if any(c.startswith("enforce data protection rules") for c in complaints):
                # is_governed is fixed at creation: publishing into an ungoverned
                # catalog puts the assets where no protection rule applies.
                msg = (f"catalog '{target_name}' is not governed (fixed at creation) "
                       f"— nothing published; recreate it (bin/demo reset, or the UI) "
                       f"or pass --catalog <another>")
                progress.detail(SRC, msg, "WARN")
                problems.append(msg)
                catalog_id = None
                published = "skipped: catalog not governed"
            elif not catalog_id:
                progress.detail(SRC, "nothing published — create the catalog first",
                                "WARN")
                problems.append("the governed catalog does not exist — nothing published")
                st.warn("no catalog")
            else:
                # The three paths share table names and publishing uses
                # `duplicate_action: UPDATE`, so publishing two paths would overwrite
                # one with the other. One path per run: the named one, else dbt.
                publish_key = args.use_case if args.use_case != "all" else "dbt"
                publish_uc = next((u for u in active if u.key == publish_key), None)
                if publish_uc is None:
                    msg = (f"nothing published — the {publish_key} path was not "
                           f"imported in this run")
                    progress.detail(SRC, msg, "WARN")
                    problems.append(msg)
                    st.warn("nothing to publish")
                    everything = []
                else:
                    everything = list_data_assets_full(api, project_id, publish_uc)
                    progress.detail(SRC, f"publishing the {publish_uc.key} path only "
                                         f"(same table names on every path)")
                    if len(active) > 1:
                        progress.detail(SRC, "other paths stay in the project; publish "
                                             "one with  --use-case <spark|kafka>", "SKIP")
                wanted = [a for a in everything
                          if a["name"].startswith(CATALOG_LAYERS)]
                skipped = [a["name"] for a in everything if a not in wanted]
                progress.detail(SRC, f"publishing into '{target_name}'")
                progress.detail(SRC, f"layers: {', '.join(CATALOG_LAYERS)} "
                                     f"({len(wanted)} of {len(everything)} assets)")
                if skipped:
                    progress.detail(SRC, f"not published: {', '.join(sorted(skipped))}",
                                    "SKIP")
                ok, bad = publish_to_catalog(
                    api, project_id, catalog_id, conn_id,
                    [a["asset_id"] for a in wanted])
                published = f"{ok} assets" + (f", {bad} failed" if bad else "")
                progress.detail(SRC, f"published {ok} assets"
                                     + (f" ({bad} failed)" if bad else ""),
                                "WARN" if bad else "OK")
                progress.detail(SRC, f"https://{host}/data/catalogs/{catalog_id}"
                                     f"?context=icp4data")
                if bad:
                    problems.append(f"{bad} asset(s) failed to publish into "
                                    f"'{target_name}'")
                    st.warn(f"{bad} failed to publish")

    ui = f"https://{host}"
    progress.detail(SRC, f"{ui}/projects/{project_id}?context=icp4data")
    for uc in active:
        progress.detail(SRC, f"[{uc.key}] {ui}/gov/metadata-imports/{mdi_ids[uc.key]}"
                             f"?project_id={project_id}")
        progress.detail(SRC, f"[{uc.key}] {ui}/gov/metadata-enrichments/display/"
                             f"{mde_ids[uc.key]}/structured/columns?project_id={project_id}")

    rows = [
        ("project", project_id),
        ("connection", conn_id),
    ]
    for uc in active:
        rows += [
            (f"[{uc.key}] metadata import", mdi_ids[uc.key]),
            (f"[{uc.key}] enrichment", mde_ids[uc.key]),
            (f"[{uc.key}] enrichment run", mde_states[uc.key]),
        ]
    rows.append(("glossary scope", ", ".join(cat_ids) or "(none resolved)"))
    if documented:
        rows.append(("documented", documented))
    if published:
        rows.append(("published", published))
    rows.append(("problems", "; ".join(problems) if problems else "none"))
    progress.summary(SRC, rows, ok=not problems)
    if problems:
        # Loud, but still exit 0: bin/demo composes these commands and a new
        # non-zero here would change what a pipeline does. The line above is
        # the signal; re-running is the repair. --strict is the opt-in for a
        # caller that records the outcome (run-all), so --resume revisits it.
        progress.detail(SRC, "finished with problems — re-run  bin/demo catalog "
                             "--run  once the cause is cleared", "WARN")
        if args.strict:
            if any(p.startswith(STILL_RUNNING_PREFIX) for p in problems):
                return EXIT_STILL_RUNNING
            return EXIT_PROBLEMS
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except CPDError as exc:
        print(f"\n [FAIL] {exc}\n", file=sys.stderr)
        sys.exit(1)
    except requests.exceptions.RequestException as exc:     # TLS / network: a line, not a traceback
        from lib import tls as _tls
        print(f"\n [FAIL] {_tls.explain(exc)}\n", file=sys.stderr)
        sys.exit(1)
