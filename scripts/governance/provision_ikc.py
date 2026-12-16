#!/usr/bin/env python3
# -----------------------------------------------------------------------------
#  provision_ikc.py — build the IKC governance model in dependency order
#
#  Location  : scripts/governance/provision_ikc.py
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : IBM Medallion Lakehouse — dbt + IKC demo
#  Author    : Alexander Seelert
#  Copyright : (c) 2026 Alexander Seelert — demo asset, provided as-is.
# -----------------------------------------------------------------------------
"""Provision the Medallion Lakehouse governance model into IBM Knowledge
Catalog (watsonx.data Intelligence) on Cloud Pak for Data / IBM Software Hub 5.3.

WHAT / WHY
  The governance CSVs in governance/ikc/ describe categories, classifications,
  business terms, data classes, reference data and rules. They cannot be applied
  in arbitrary order: each artifact type resolves references against artifacts
  that already exist AND are already PUBLISHED. Importing everything at once, or
  in the wrong order, fails with GIM00015E ("artifact not found in hierarchy").

  This script drives the full cycle non-interactively, one stage at a time:

      import  →  publish the resulting drafts  →  verify  →  next stage

  It replaces the manual "import in the UI, click through the workflow inbox,
  repeat six times" procedure documented in governance/ikc/README.md.

HOW ARTIFACTS ARE CREATED (--mode)
  per-artifact (default)
      One HTTP call per artifact: the CSV is split into single-artifact CSVs
      (the artifact's own row plus its continuation rows for tags, related
      terms and so on), each is imported on its own, and each is published
      immediately before the next one is sent. That is what "in the right
      sequence" actually requires — inside a single file artifacts already
      depend on each other (a sub-category on its parent category, Personal
      Data on Business Data), and a reference only resolves against something
      already PUBLISHED. It also means a failure names the artifact that
      failed, with the IBM error code for that one artifact, instead of an
      aggregate count for the whole file.
  bulk
      The original behaviour: one multipart import per artifact type, then
      publish everything the file created. Fewer calls, but a rejected row
      only shows up as failed_count with a partially applied file.

  Both modes use the SAME verified endpoint —
  POST /v3/governance_artifact_types/{type}/import?merge_option=all — because
  that is the only artifact-creation contract confirmed to work on this
  cluster. There are native JSON endpoints (POST /v3/glossary_terms,
  /v3/categories, /v3/data_classes), but their request bodies for *software*
  are not attested in IBM's shipped client (its glossary service only ever
  does CSV import) nor in cpdctl, so this script does not guess them: it sends
  one artifact at a time over the contract that is known to be accepted.

DEPENDENCY ORDER (each stage is published before the next one runs)
  1. categories        — everything else addresses categories by '>>' path
  2. classifications   — must be live before terms/data classes reference them
  3. business terms    — must be live before data classes link to them
  4. data classes      — reference published terms via full '>>' paths
  5. reference data    — sets, then their values. Skipped on this instance: the
                         CSV-import contract this script uses for every other
                         type (POST .../governance_artifact_types/{type}/import)
                         genuinely does not recognise "reference_data_set" here
                         (confirmed live: HTTP 400 WKCBG2133E "Unrecognized
                         type"). There IS a working native endpoint though —
                         POST /v3/reference_data accepts a body and requires a
                         "type" field (confirmed live: without it, HTTP 400
                         WKCBG3034E "Invalid type: null"). None of the obvious
                         guesses (value_set, code_set, list, code_table,
                         enumeration, mapping, simple, and their case variants)
                         were accepted. Whoever picks this up next: the fix is
                         almost certainly "find the right string for `type`",
                         not "give up" — try IBM's InfoSphere/IGC reference-data
                         terminology (e.g. representation types from the
                         classic Information Governance Catalog reference data
                         model) or capture a real create call via the browser's
                         network tab while adding one through Governance >
                         Reference data > Add in the UI.
  6. rules             — the glossary rule artifact (06_rules.csv), then the
                         data protection rule that enforces it
                         (06_data_protection_rules.json). The DPR is NOT
                         SaaS-only despite appearances: the DSL->native
                         transform (POST /v4/enforcement-transform/utility/
                         json_to_rule) really is unavailable here (HTTP 405
                         WDPPS9010E, confirmed live), but POST
                         /v3/enforcement/rules accepts the friendly DSL body
                         verbatim on this CPD 5.3 build — no transform needed.
                         The one real constraint: DPR names reject punctuation
                         (confirmed live: '-', ':', '(', ')' all HTTP 400
                         WDPPS9019E "not a valid name" — plain alphanumeric +
                         spaces works), unlike glossary artifact names, which
                         have no such restriction.

GLOSSARY RULE vs DATA PROTECTION RULE
  These are two different artifacts and both are created. 06_rules.csv imports a
  governance *rule artifact*: the documented policy, searchable in the glossary,
  enforcing nothing. Masking is done by a *data protection rule*, which is served
  by POST /v3/enforcement/rules and takes a JSON body, so it is defined in
  governance/ikc/06_data_protection_rules.json using the friendly rule DSL.

  On SaaS that DSL is converted by POST /v4/enforcement-transform/utility/
  json_to_rule first. IBM's own client marks that transform as SaaS-only, and
  on this software instance it is confirmed absent (live probe: HTTP 405
  WDPPS9010E, not a bug here). But the transform turns out to be unnecessary
  on CPD 5.3 software: POST /v3/enforcement/rules itself accepts the friendly
  DSL shape verbatim — confirmed live by creating and deleting a probe rule
  with exactly the 06_data_protection_rules.json shape (HTTP 201, no
  transform). So the script tries the transform (in case a future/other
  instance needs it), and when it is absent, POSTs the DSL directly instead
  of giving up. --dpr-dump-existing / --dpr-native remain available as a
  manual escape hatch if a future CPD version rejects the DSL shape outright.

AUTH (software / on-prem — NOT SaaS)
  Everything is a bearer token in the end: Authorization: Bearer <jwt>. Three
  ways to get one are tried in order (--auth picks one explicitly), the same
  strategy scripts/setup/get_token.py uses:

    1. token    an existing JWT in WXD_CPD_BEARER_TOKEN or WXD_SPARK_BEARER_TOKEN.
                Checked for expiry locally, then probed against the governance
                API — a 401 means stale, and the next method is tried.
    2. api-key  POST /icp4d-api/v1/authorize {"username": …, "api_key": …}
                Non-interactive and long-lived; WXD_API_KEY.
    3. password POST /icp4d-api/v1/authorize {"username": …, "password": …}
                WXD_CPD_PASSWORD, or an interactive prompt when the terminal is
                attached.

  This script never rotates the API key. Rotation invalidates the key for
  every other holder (Metabase, OpenMetadata, MCP servers, other checkouts),
  so it lives in one gated place: `bin/demo setup --rotate-api-key`.
  --save-api-key is accepted for compatibility and only says so — the route it
  used (POST /usermgmt/v1/user/apikey/regenerate) is a hard 404 on CPD 5.3,
  and its .env write was quoted, which would have made the next setup reject
  the key and mint a new one.

  The workflow 'assignee' required when completing publish tasks is the "uid"
  claim decoded from whichever token was obtained — that is how the official IBM
  tooling resolves it on CPD (SaaS uses iam_id instead).

  Config comes from .env: WXD_CPD_HOST, WXD_CPD_AUTH_URL, WXD_CPD_USERNAME
  (default cpadmin), plus one of the credentials above. TLS follows
  WXD_SSL_VERIFY (a CA PEM path, or false to skip verification).

ENDPOINTS
  Every path below was taken from IBM's own shipped client code — the
  ibm-watsonx-data-intelligence-mcp-server package (app/services/constants.py and
  app/services/workflow/), not from the public SaaS API docs, which describe
  different paths for some of these calls.

      POST /icp4d-api/v1/authorize                                        get a token
      POST /v3/governance_artifact_types/{type}/import?merge_option=all   CSV import
      GET  /v3/governance_artifact_types/{type}?sub_string=&limit=N       list + state
      GET  /v3/workflows?artifact_id=..&include_user_tasks=true           find publish task
      GET  /v3/workflow_user_tasks/{task_id}                              read task form
      POST /v3/workflow_user_tasks/{task_id}/actions                      claim / complete
      POST /v3/search                                                     verify published
      POST /v4/enforcement-transform/utility/json_to_rule                 rule DSL -> native
      GET  /v3/enforcement/rules                                          list / dump DPRs
      POST /v3/enforcement/rules                                          create a DPR

IDEMPOTENCY
  Every import uses merge_option=all, which overwrites matching artifacts in
  place, so the script is safe to re-run in either mode. Re-running after a
  partial failure picks up whatever is still in draft and publishes it.

USAGE
    python scripts/governance/provision_ikc.py                  # all stages, one artifact at a time
    python scripts/governance/provision_ikc.py --dry-run        # plan only, no writes
    python scripts/governance/provision_ikc.py --mode bulk      # one import per artifact type
    python scripts/governance/provision_ikc.py --stage terms    # one stage
    python scripts/governance/provision_ikc.py --stage categories --stage terms
    python scripts/governance/provision_ikc.py --auth password  # force password login
    python scripts/governance/provision_ikc.py --no-publish     # import, leave drafts
    python scripts/governance/provision_ikc.py --publish-only   # publish existing drafts
    python scripts/governance/provision_ikc.py --verify-only    # read-only report
    python scripts/governance/provision_ikc.py --keep-going     # do not stop at a failed stage (the publish gate still stops)
    python scripts/governance/provision_ikc.py -v               # verbose HTTP logging
    python scripts/governance/provision_ikc.py --skip-dpr       # governance only, no masking
    python scripts/governance/provision_ikc.py --dpr-dump-existing dpr.json
    python scripts/governance/provision_ikc.py --stage rules --dpr-native dpr.json

EXIT
  0 when every requested stage imported, published and verified. Non-zero on an
  auth failure, a missing CSV, an import error, or an artifact still stuck in
  draft after publishing. IBM error codes (GIM…, WKCBG…) are surfaced verbatim
  because they are the only actionable signal when an import is rejected.
"""

from __future__ import annotations

import argparse
import base64
import csv
import getpass
import io
import json
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

try:
    from dotenv import load_dotenv
except ImportError:
    raise SystemExit("Missing dependency 'python-dotenv'. Run: pip install python-dotenv")

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))    # -> scripts/
from lib import tls  # noqa: E402

tls.init()   # one trust store; must run before requests/urllib3 are imported

try:
    import requests
    from requests.packages.urllib3.exceptions import InsecureRequestWarning
    requests.packages.urllib3.disable_warnings(InsecureRequestWarning)
except ImportError:
    raise SystemExit("Missing dependency 'requests'. Run: pip install requests")


ROOT = Path(__file__).resolve().parents[2]
ENV_FILE = ROOT / ".env"
IKC_DIR = ROOT / "governance" / "ikc"

# The shared progress vocabulary: one step frame, one detail line, one summary
# block, and an expected duration read out of logs/run-history.jsonl. A full
# rebuild here is ~500 requests over half an hour, so "which artifact, how far
# in, how much longer" is the difference between a slow run and a hung one.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))    # -> scripts/
from lib import progress, runlog  # noqa: E402

#: The tag every progress line from this script carries. `catalog` is
#: provision_cpd_catalog.py; keeping them distinct is what makes a merged run
#: log readable when bin/demo runs both.
SRC = "governance"

# progress writes to stderr and the report bodies here write to stdout, and
# bin/demo merges the two into one log file. Python block-buffers stdout as soon
# as it is a pipe rather than a terminal, so without this the two halves of the
# log arrive in the wrong order — a stage's detail lines after the summary that
# followed them. Line buffering costs nothing and makes the merged order the
# real order.
try:
    sys.stdout.reconfigure(line_buffering=True)
except (AttributeError, ValueError):   # pragma: no cover - not a text stream
    pass

# --- Endpoints -------------------------------------------------------------
# Source: ibm-watsonx-data-intelligence-mcp-server, app/services/constants.py
SEARCH_PATH = "/v3/search"
ARTIFACT_TYPES_PATH = "/v3/governance_artifact_types"
CATEGORIES_PATH = "/v3/categories"
GLOSSARY_TERMS_PATH = "/v3/glossary_terms"
DATA_CLASSES_PATH = "/v3/data_classes"
REFERENCE_DATA_PATH = "/v3/reference_data"
WORKFLOWS_PATH = "/v3/workflows"
WORKFLOW_TASKS_PATH = "/v3/workflow_user_tasks"
DPR_RULES_PATH = "/v3/enforcement/rules"
DP_TRANSFORM_PATH = "/v4/enforcement-transform/utility"
AUTHORIZE_PATH = "/icp4d-api/v1/authorize"

# Friendly-DSL definitions for the data protection rules (see the file header).
DPR_JSON = IKC_DIR / "06_data_protection_rules.json"

# Per-artifact-type API roots, for the /{artifact_id}/versions sub-resource.
ARTIFACT_API_PATH = {
    "category": CATEGORIES_PATH,
    "glossary_term": GLOSSARY_TERMS_PATH,
    "data_class": DATA_CLASSES_PATH,
    "reference_data_set": REFERENCE_DATA_PATH,
}

# Form-field values that mean "approve and publish" on a governance workflow
# task. The task's own enum_values are preferred; this is the ranked fallback.
APPROVE_HINTS = ("publish", "approve", "accept", "complete", "yes")

PUBLISH_POLL_SECONDS = 4
PUBLISH_POLL_ATTEMPTS = 15

# Stages whose artifacts later stages reference by name. Their publish must be
# CONFIRMED by the artifact API (not just "no draft listed") before the next
# stage imports: a reference to a draft is dropped silently by IKC.
GATE_STAGES = ("categories", "classifications", "terms")
PUBLISH_WAIT_ENV = "IKC_PUBLISH_WAIT_SECONDS"      # budget of that confirmation
PUBLISH_WAIT_DEFAULT = 300
PUBLISH_GATE_POLL_SECONDS = 5
DROP_VERIFY_MAX_SECONDS = 120   # longest the drop read-back keeps polling for the async delete approvals


# ---------------------------------------------------------------------------
# Stage definitions — the dependency-correct order
# ---------------------------------------------------------------------------

class Stage:
    """One artifact type: its CSV, its API artifact_type, and why it sits here."""

    def __init__(self, key, artifact_type, csv_name, label, depends_on, optional=False,
                 bulk=False):
        """One stage of the dependency chain.

        `optional` is the whole reason this carries more than a filename: an
        optional stage whose CSV or artifact type is missing is skipped and the
        run continues, where a required one is fatal. `depends_on` is prose,
        printed when the stage starts — it is what tells an operator why a
        failure here dooms the stages after it.
        """
        self.key = key
        self.artifact_type = artifact_type
        self.csv_name = csv_name
        self.label = label
        self.depends_on = depends_on
        self.optional = optional
        # bulk: always one CSV request for the whole file, whatever --mode says.
        # For a pass that sets symmetric relationships: importing one term at a
        # time with merge_option=all REPLACES that term's whole relationship set,
        # wiping reverse links an earlier term's import had added.
        self.bulk = bulk

    @property
    def csv_path(self) -> Path:
        """Where the stage's CSV lives. A property, so IKC_DIR stays the one
        place the governance directory is named."""
        return IKC_DIR / self.csv_name


STAGES = [
    Stage(
        "categories", "category", "01_categories.csv",
        "Categories — the root of every '>>' path",
        "nothing — categories are the root of every '>>' path",
    ),
    Stage(
        "classifications", "classification", "03_classifications.csv",
        "Classifications — sensitivity tiers",
        "categories — each classification lives at a '>>' category path",
    ),
    Stage(
        "terms", "glossary_term", "02_business_terms.csv",
        "Business terms — base pass (name, category, description, tags)",
        "categories + classifications",
    ),
    Stage(
        "data_classes", "data_class", "04_data_classes.csv",
        "Data classes — regex + column-name matching, bound to terms",
        "published terms — Related Terms needs the full '>>' path to resolve",
    ),
    Stage(
        # Second term pass. IKC resolves a relationship only against an artifact
        # that is already PUBLISHED, so the relationships cannot ride along with
        # the base term rows — the target term does not exist yet at that point.
        # merge_option=all updates each term in place rather than duplicating it.
        "term_relationships", "glossary_term", "02b_term_relationships.csv",
        "Business terms — relationship pass (Related / Type of / Part of / Synonyms)",
        "published terms — every relationship value is a full '>>' path to a live term",
        optional=True, bulk=True,
    ),
    Stage(
        "reference_data", "reference_data_set", "05_reference_data_sets.csv",
        "Reference data sets",
        "categories",
        optional=True,
    ),
    Stage(
        "rules", "rule", "06_rules.csv",
        "Governance rules — checkable policy statements",
        "published terms + classifications — a rule references what it governs",
        optional=True,
    ),
]


STAGE_BY_KEY = {s.key: s for s in STAGES}


def governance_root_from_csv() -> str | None:
    """Return the first top-level category declared in 01_categories.csv."""
    categories = STAGE_BY_KEY["categories"].csv_path
    if not categories.exists():
        return None
    with categories.open(newline="", encoding="utf-8-sig") as fh:
        for row in csv.DictReader(fh):
            if (row.get("Artifact Type") or "").strip() == "category" and not (row.get("Category") or "").strip():
                name = (row.get("Name") or "").strip()
                return name or None
    return None


# Reference data value files, keyed by the set name in 05_reference_data_sets.csv.
REFERENCE_VALUE_FILES = {
    "Order Status": "05_refvalues_order_status.csv",
    "Payment Method": "05_refvalues_payment_method.csv",
    "Product Category": "05_refvalues_product_category.csv",
    "Country": "05_refvalues_country.csv",
}


# ---------------------------------------------------------------------------
# Environment helpers (same conventions as scripts/setup/get_token.py)
# ---------------------------------------------------------------------------

def _env(name: str, default: str | None = None) -> str:
    """A required setting from the environment, or a fatal, actionable message.

    Exiting here rather than returning "" is deliberate: an empty host or
    username produces a 401 several calls later, and the message that reaches
    the operator then names the wrong problem.
    """
    value = os.getenv(name, default)
    if not value:
        raise SystemExit(
            f"Missing required env var: {name}\n"
            f"  Copy .env.example to .env and fill it in, or run:\n"
            f"    python scripts/setup/prepare_env.py"
        )
    return value.strip()


def _ssl_verify() -> bool | str:
    """What to pass as requests' `verify` — one trust store, see scripts/lib/tls.py.

    The CA bundle is generated, not committed, so a missing file is a normal state
    after `bin/demo reset`: the OS trust store (or, failing that, an unverified
    connection with one warning) takes over instead of an SSLError nobody can act on.
    """
    return tls.verify(label=SRC)


def _decode_jwt(token: str) -> dict:
    """Decode a JWT payload without verifying it (we only read our own claims)."""
    try:
        payload_b64 = token.split(".")[1]
        payload_b64 += "=" * (-len(payload_b64) % 4)
        return json.loads(base64.urlsafe_b64decode(payload_b64).decode("utf-8"))
    except Exception:
        return {}


def _decode_jwt_uid(token: str) -> str | None:
    """Return the 'uid' claim from a CPD bearer token.

    Workflow task actions need an explicit assignee. On CPD that identifier is
    the uid claim inside the bearer token (SaaS uses iam_id instead) — this is
    exactly how IBM's own MCP server resolves it in app/core/auth.py.
    """
    uid = _decode_jwt(token).get("uid") or _decode_jwt(token).get("sub")
    return str(uid) if uid is not None else None


def _token_expired(token: str) -> bool:
    """True when the token's own 'exp' claim is in the past.

    Cheap local check so a stale WXD_SPARK_BEARER_TOKEN costs one comparison
    instead of a confusing 401 halfway through a stage.
    """
    exp = _decode_jwt(token).get("exp")
    try:
        return float(exp) <= time.time()
    except (TypeError, ValueError):
        return False


# ---------------------------------------------------------------------------
# Authentication — password, API key or token
# ---------------------------------------------------------------------------

def _post_authorize(auth_url: str, payload: dict, verify) -> requests.Response:
    """POST the CPD authorize endpoint. One place, so the timeout is one value."""
    return requests.post(auth_url, json=payload, verify=verify, timeout=30)


def auth_with_api_key(auth_url, username, api_key, verify) -> str | None:
    """Bearer token from an API key, or None when the key is rejected (401)."""
    resp = _post_authorize(auth_url, {"username": username, "api_key": api_key}, verify)
    if resp.status_code == 200:
        return resp.json().get("token")
    if resp.status_code in (401, 403):
        return None
    raise SystemExit(f"CPD auth error (HTTP {resp.status_code}): {resp.text[:300]}")


def auth_with_password(auth_url, username, password, verify) -> str:
    """Bearer token from a password login. Exits with a hint on failure."""
    resp = _post_authorize(auth_url, {"username": username, "password": password}, verify)
    if resp.status_code == 200:
        token = resp.json().get("token")
        if token:
            return token
    raise SystemExit(
        f"   Password login failed (HTTP {resp.status_code}): {resp.text[:300]}\n"
        f"   Check WXD_CPD_USERNAME / WXD_CPD_PASSWORD in .env."
    )


def probe_token(cpd_host, token, verify) -> bool:
    """Is this token still accepted by the governance API?

    Uses an endpoint the script already depends on. Only 401 counts as a
    rejection: 403 means the token is valid but this account lacks a privilege,
    which is a different problem and must not trigger a credential fallback.
    """
    try:
        resp = requests.get(
            f"https://{cpd_host}{ARTIFACT_TYPES_PATH}/category",
            headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            params={"sub_string": "", "limit": 1}, verify=verify, timeout=30,
        )
    except requests.RequestException:
        return False
    return resp.status_code != 401


def resolve_token(*, auth_url, cpd_host, username, verify, env_path,
                  method="auto", save_api_key=False, allow_prompt=True) -> str:
    """Obtain a bearer token by whichever means is available.

    ``auto`` deliberately mints a fresh token from durable credentials before it
    ever considers the stored bearer token. JWTs in .env expire; the CPD password
    and API key are the real source of truth for long-running demo tasks.

    ``save_api_key`` is accepted so existing callers keep working, and does
    nothing but point at `bin/demo setup --rotate-api-key` — see AUTH above.
    """
    if save_api_key:
        progress.detail(SRC, "--save-api-key no longer rotates the key here (it broke "
                             "every other holder of it) — use  bin/demo setup "
                             "--rotate-api-key", "WARN")
    if method == "auto":
        order = ("password", "api-key", "token")
    else:
        order = (method,)

    def try_token() -> str | None:
        env_token = (os.getenv("WXD_CPD_BEARER_TOKEN", "")
                     or os.getenv("WXD_SPARK_BEARER_TOKEN", "")).strip()
        if env_token:
            if _token_expired(env_token):
                progress.detail(SRC, "existing bearer token has expired — trying "
                                     "the next method", "WARN")
            elif probe_token(cpd_host, env_token, verify):
                progress.detail(SRC, "using the bearer token from .env", "OK")
                return env_token
            else:
                progress.detail(SRC, "bearer token from .env was rejected — trying "
                                     "the next method", "WARN")
        elif "token" in order and len(order) == 1:
            raise SystemExit(
                "   --auth token needs WXD_CPD_BEARER_TOKEN or WXD_SPARK_BEARER_TOKEN in .env.\n"
                "   Generate one with: python scripts/setup/get_token.py --export"
            )
        return None

    def try_api_key() -> str | None:
        api_key = os.getenv("WXD_API_KEY", "").strip()
        if api_key:
            token = auth_with_api_key(auth_url, username, api_key, verify)
            if token:
                progress.detail(SRC, f"API key accepted for {username}", "OK")
                return token
            progress.detail(SRC, "API key rejected (expired or revoked) — trying "
                                 "password login", "WARN")
        elif "api-key" in order and len(order) == 1:
            raise SystemExit(
                "   --auth api-key needs WXD_API_KEY in .env.\n"
                "   Software Hub UI: avatar > Profile and settings > API key > Regenerate."
            )
        return None

    def try_password() -> str | None:
        password = os.getenv("WXD_CPD_PASSWORD", "").strip()
        if not password and allow_prompt and sys.stdin.isatty():
            progress.detail(SRC, f"password for {username} on {cpd_host}:")
            password = getpass.getpass("     Password: ").strip()
        if password:
            token = auth_with_password(auth_url, username, password, verify)
            progress.detail(SRC, f"password login as {username}", "OK")
            return token
        return None

    attempts = {
        "password": try_password,
        "api-key": try_api_key,
        "token": try_token,
    }
    for auth_method in order:
        token = attempts[auth_method]()
        if token:
            return token

    raise SystemExit(
        "   No usable credential found. Set one of these in .env:\n"
        "     WXD_API_KEY           long-lived, non-interactive (recommended)\n"
        "     WXD_CPD_PASSWORD      password for WXD_CPD_USERNAME (default cpadmin)\n"
        "     WXD_CPD_BEARER_TOKEN  a JWT you already have\n"
        "   Or run: python scripts/setup/get_token.py --export"
    )


# ---------------------------------------------------------------------------
# IKC REST client
# ---------------------------------------------------------------------------

class StageGateError(RuntimeError):
    """A gate stage is not confirmed published: the run must stop, whatever
    --keep-going says, because dependants would import against drafts."""


class IKCError(RuntimeError):
    pass


class IKCClient:
    """Thin REST client for the CPD 5.3 governance artifact APIs."""

    # Transport-level retry. Deliberately small: a wedged cluster should fail
    # the run, not be hammered for an hour.
    RETRIES = 4
    last_delete_error = ""
    RETRY_BACKOFF = 3          # seconds, doubled each attempt: 3, 6, 12

    def __init__(self, host, token, verify, dry_run=False, verbose=False):
        """Hold the session, the TLS setting, and whether writes are real.

        `dry_run` lives on the client rather than being passed to every call,
        because one missed argument would make a "dry" run write to a shared
        cluster. `uid` is decoded once here: every workflow task action needs it
        as an explicit assignee.
        """
        self.host = host
        self.token = token
        self.verify = verify
        self.dry_run = dry_run
        self.verbose = verbose
        self.uid = _decode_jwt_uid(token)
        # Draft scoping (see scoped_drafts). None = unscoped, which is what a
        # library caller gets; main() sets it to the governance root.
        self.governance_root: "str | None" = None
        self.own_names: dict[str, set[str]] = {}    # artifact_type -> CSV names
        self._scope_ids: set[str] = set()           # categories we published this run
        self._scope_cache: "tuple[float, set[str]] | None" = None
        self._known_cats: set[str] = set()          # every category id the last scope saw
        self._root_probe_tried: set[str] = set()    # ids already read by _scope_by_parent_ids
        self._scope_has_root = False
        self.session = requests.Session()
        self.session.headers.update({
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
        })

    def clone(self) -> "IKCClient":
        """Fresh HTTP session with the same auth, for bounded parallel work."""
        c = IKCClient(self.host, self.token, self.verify,
                      dry_run=self.dry_run, verbose=self.verbose)
        c.governance_root = self.governance_root
        c.own_names = self.own_names
        c._scope_ids = self._scope_ids
        c._known_cats = self._known_cats
        c._root_probe_tried = self._root_probe_tried
        return c

    # -- plumbing ----------------------------------------------------------

    def _url(self, path: str) -> str:
        """Absolute URL for a governance path. Every call here passes a path."""
        return f"https://{self.host}{path}"

    def _request(self, method, path, *, write=False, **kwargs):
        """One HTTP call, retried on transport failure only.

        `write=True` marks a call that changes the cluster: it is what --dry-run
        suppresses, answering None instead. Every caller therefore has to cope
        with a None response — that is the dry-run contract, not defensiveness.
        An HTTP error is a real answer and is returned untouched.
        """
        url = self._url(path)
        if write and self.dry_run:
            progress.detail(SRC, f"would {method} {path}", "DRY")
            return None
        if self.verbose:
            params = kwargs.get("params")
            progress.detail(SRC, f"-> {method} {path}"
                                 + (f" params={params}" if params else ""))
        # Reads fail fast (connect 10 s, read 60 s): a dead route used to cost
        # 4 x 180 s per call. Anything that is not a GET (import, publish,
        # workflow actions, the /v3/search POST) keeps the long 180 s.
        kwargs.setdefault("timeout", (10, 60) if method.upper() == "GET" else 180)

        # A full rebuild is ~500 requests over half an hour, and this cluster
        # drops a connection every few hundred. One RemoteDisconnected used to
        # abort the whole run — after the delete phase had already completed,
        # which is the worst possible moment. Retry the transport-level failures
        # only: an HTTP error is a real answer and is returned to the caller.
        last_exc = None
        for attempt in range(self.RETRIES):
            try:
                resp = self.session.request(method, url, verify=self.verify, **kwargs)
            except (requests.exceptions.ConnectionError,
                    requests.exceptions.Timeout,
                    requests.exceptions.ChunkedEncodingError) as exc:
                last_exc = exc
                if attempt == self.RETRIES - 1:
                    break
                delay = self.RETRY_BACKOFF * (2 ** attempt)
                progress.detail(SRC, f"{type(exc).__name__} on {method} {path} — "
                                     f"retry {attempt + 1}/{self.RETRIES - 1} in "
                                     f"{delay}s", "WARN")
                time.sleep(delay)
                continue
            if self.verbose:
                progress.detail(SRC, f"<- HTTP {resp.status_code} "
                                     f"({len(resp.content)} bytes)")
            return resp

        progress.detail(SRC, f"{method} {path} failed after {self.RETRIES} "
                             f"attempts: {type(last_exc).__name__}: {last_exc}",
                        "FAIL")
        return None

    @staticmethod
    def _json(resp) -> dict:
        """The response body as a dict, or {} for anything that is not one.

        A non-JSON answer here is normally an HTML error page from the route,
        and every caller wants "nothing came back" rather than an exception in
        the middle of a stage.
        """
        if resp is None:
            return {}
        ctype = resp.headers.get("Content-Type", "")
        if "application/json" not in ctype:
            return {}
        try:
            body = resp.json()
        except ValueError:
            return {}
        return body if isinstance(body, dict) else {"resources": body}

    @staticmethod
    def describe_error(resp) -> str:
        """Surface the IBM error code — the only actionable part of a failure."""
        if resp is None:
            return "no response"
        try:
            body = resp.json()
        except ValueError:
            return f"HTTP {resp.status_code}: {resp.text[:400]}"
        parts = []
        for key in ("code", "errorCode", "error_code", "trace"):
            if body.get(key):
                parts.append(f"{key}={body[key]}")
        for key in ("message", "error", "errors", "reason", "failed_artifacts"):
            if body.get(key):
                parts.append(f"{key}={json.dumps(body[key])[:400]}")
        return f"HTTP {resp.status_code}: " + ("; ".join(parts) if parts else json.dumps(body)[:400])

    # -- imports -----------------------------------------------------------

    def import_csv(self, artifact_type: str, csv_path: Path, merge: str = "all") -> dict:
        """POST a per-type governance CSV file. Returns the parsed response body.

        merge_option=all overwrites matching artifacts in place, which is what
        makes this whole script re-runnable.
        """
        with csv_path.open("rb") as fh:
            return self.import_csv_bytes(artifact_type, csv_path.name, fh.read(), merge=merge)

    def import_csv_bytes(self, artifact_type: str, filename: str, data: bytes,
                          merge: str = "all") -> dict:
        """POST in-memory CSV bytes for one artifact type.

        Same endpoint as import_csv, just without a file on disk — this is what
        --mode per-artifact uses to send one artifact (plus its continuation
        rows) per call, built in memory by split_csv_by_artifact().
        """
        path = f"{ARTIFACT_TYPES_PATH}/{artifact_type}/import"
        resp = self._request(
            "POST", path, write=True,
            params={"merge_option": merge},
            files={"file": (filename, data, "text/csv")},
        )
        if resp is None:
            return {}
        if resp.status_code not in (200, 201, 202):
            raise IKCError(f"CSV import of {filename} as '{artifact_type}' failed: "
                           f"{self.describe_error(resp)}")
        return self._json(resp)

    def import_supported(self, artifact_type: str) -> bool:
        """Probe whether this artifact type accepts the per-type CSV import.

        Categories, classifications, glossary terms and data classes are known
        to work. Reference data sets and rules are not documented for this
        endpoint, so the script probes instead of assuming.
        """
        resp = self._request("GET", f"{ARTIFACT_TYPES_PATH}/{artifact_type}",
                             params={"sub_string": "", "limit": 1})
        return resp is not None and resp.status_code < 400

    # -- listing / state ---------------------------------------------------

    # Set by every list_artifacts / search_published call: False when the call
    # itself failed (transport or HTTP >= 400), so a caller that must tell
    # "nothing there" from "cannot check" can. The list return type is kept —
    # a dozen callers iterate it.
    last_list_ok = True
    last_search_ok = True
    LIST_PAGE_MAX = 200      # GET /v3/governance_artifact_types/{type}: limit 1..200
    last_walk_ok = True

    def list_artifacts(self, artifact_type: str, limit: int = 200) -> list[dict]:
        """List artifacts of a type, drafts included, with their workflow state.

        On this cluster the listing carries DRAFTS only (read live: it answers
        count 0 once everything is published), each with a flat
        `parent_category.artifact_id`.

        `limit` is capped at 200 by the server — anything above answers 400
        WKCBG2013E "The limit should be between ..." (read live 2026-10-16), which
        used to come back as an empty list and hid every draft from the drop
        plan. Larger requests are therefore paged by offset, 200 at a time.
        """
        page = min(max(int(limit), 1), self.LIST_PAGE_MAX)
        out: list[dict] = []
        offset = 0
        while True:
            resp = self._request("GET", f"{ARTIFACT_TYPES_PATH}/{artifact_type}",
                                 params={"sub_string": "", "limit": page, "offset": offset})
            self.last_list_ok = resp is not None and resp.status_code < 400
            if not self.last_list_ok:
                return out
            rows = self._json(resp).get("resources", []) or []
            out += rows
            if len(rows) < page or len(out) >= limit:
                return out[:limit]
            offset += page

    @staticmethod
    def artifact_id_of(item: dict) -> str | None:
        """The artifact id, wherever this response shape happens to keep it.

        Draft listings and published search rows nest it differently, and
        reading only one shape silently drops half the artifacts from a plan.
        """
        meta = item.get("metadata", {}) or {}
        entity = item.get("entity", {}) or {}
        artifacts = entity.get("artifacts", {}) if isinstance(entity, dict) else {}
        return meta.get("artifact_id") or item.get("artifact_id") or artifacts.get("artifact_id")

    @staticmethod
    def name_of(item: dict) -> str:
        """The artifact name across the same response shapes as artifact_id_of."""
        meta = item.get("metadata", {}) or {}
        entity = item.get("entity", {}) or {}
        return meta.get("name") or entity.get("name") or item.get("name") or "<unnamed>"

    @staticmethod
    def is_draft(item: dict) -> bool:
        """Draft detection mirroring IBM's own is_draft_metadata() helper.

        An artifact counts as draft when its state says DRAFT, when it still has
        a workflow attached, or when draft_mode is set.
        """
        meta = item.get("metadata", {}) or {}
        state = meta.get("state") or item.get("state")
        draft_mode = meta.get("draft_mode") or item.get("draft_mode")
        return (
            (isinstance(state, str) and state.upper() in {"DRAFT", "IMPORT_CREATE", "IMPORT_UPDATE"})
            or meta.get("workflow_id") is not None
            or item.get("workflow_id") is not None
            or draft_mode is True
            or (isinstance(draft_mode, str) and draft_mode.casefold() == "draft")
        )

    def search_published(self, artifact_type: str, limit: int = 200) -> list[dict]:
        """POST /v3/search — returns PUBLISHED artifacts only, so it is the
        independent confirmation that a publish actually took effect."""
        body = {
            "query": {"bool": {"must": [{"match": {"metadata.artifact_type": artifact_type}}]}},
            "size": limit,
        }
        resp = self._request("POST", SEARCH_PATH, json=body,
                             headers={"Content-Type": "application/json"})
        self.last_search_ok = resp is not None and resp.status_code < 400
        if not self.last_search_ok:
            return []
        return self._json(resp).get("rows", []) or self._json(resp).get("resources", []) or []

    # Direct (database-backed) list endpoints. /v3/search and
    # /v3/governance_artifact_types/{type} are served from the search index, so
    # they look empty whenever indexing lags; these are the independent source
    # of truth for "is it really published". Ported from the dbt reference repo.
    DIRECT_LIST_PATHS = {
        "glossary_term": "/v3/glossary_terms",
        "data_class": "/v3/data_classes",
        "classification": "/v3/classifications",
        "category": "/v3/categories",
    }

    # Types whose confirmed name set can be a SUBSET of reality: categories are
    # only discoverable through the artifacts below them when the list is 403.
    LIST_INCOMPLETE = {"category"}

    def published_names_via_api(self, artifact_type: str) -> "set[str] | None":
        """Names of PUBLISHED artifacts per the direct artifact API, not the index.

        Returns None when there is no readable list for this user, so callers can
        tell "nothing there" apart from "cannot check". For categories, a 403 on
        GET /v3/categories falls back to the parent_category chain (see
        category_ids_via_walk), which can only see categories that hold something.
        """
        path = self.DIRECT_LIST_PATHS.get(artifact_type)
        if not path:
            return None
        names: set[str] = set()
        offset, page = 0, 200
        while True:
            resp = self._request("GET", path, params={"limit": page, "offset": offset})
            if resp is None:
                return None
            if resp.status_code == 403 and artifact_type == "category":
                return set(self.category_ids_via_walk()) or None
            if resp.status_code >= 400:
                return None
            items = self._json(resp).get("resources", []) or []
            for i in items:
                meta = i.get("metadata", {}) or {}
                if str(meta.get("state", "PUBLISHED")).upper() == "PUBLISHED":
                    names.add(meta.get("name") or self.name_of(i))
            if len(items) < page:
                return names
            offset += page

    def category_ids_via_walk(self) -> "dict[str, str]":
        """{name: id} of PUBLISHED categories reachable from published artifacts.

        FALLBACK ONLY, for when GET /v3/categories answers 403 (seen on the dbt
        reference cluster even for cpadmin; GET /v3/categories/{id} still works).
        Walks each term / classification / data class up its parent_category
        relationship. A category with nothing below it cannot be seen this way.
        [unverified on this cluster]
        """
        found: dict[str, str] = {}
        self.last_walk_ok = False     # True once any listing answered: empty is then real
        for base in ("/v3/glossary_terms", "/v3/classifications", "/v3/data_classes"):
            resp = self._request("GET", base, params={"limit": 200})
            if resp is None or resp.status_code >= 400:
                continue
            self.last_walk_ok = True
            for t in self._json(resp).get("resources", []) or []:
                m = t.get("metadata", {}) or {}
                pids = []
                direct = _parent_category_id(t)
                if direct:
                    pids.append(direct)
                elif m.get("artifact_id") and m.get("version_id"):
                    r = self._request(
                        "GET", f"{base}/{m['artifact_id']}/versions/{m['version_id']}",
                        params={"include_relationship": "parent_category",
                                "all_parents": "true"})
                    if r is not None and r.status_code < 400:
                        rels = (((self._json(r).get("entity", {}) or {})
                                 .get("parent_category", {}) or {}).get("resources", []) or [])
                        pids += [(rel.get("entity", {}) or {}).get("parent_id") for rel in rels]
                for pid in filter(None, pids):
                    if pid in found.values():
                        continue
                    c = self._request("GET", f"/v3/categories/{pid}")
                    if c is not None and c.status_code < 400:
                        cm = self._json(c).get("metadata", {}) or {}
                        if str(cm.get("state", "")).upper() == "PUBLISHED":
                            found[cm.get("name") or ""] = pid
        return found

    ALL_USERS_GROUP_ID = "10000"   # the built-in "all users" group

    def share_category_with_all_users(self, category_id: str) -> str:
        """Give ALLUSERS the viewer role on a category (what the UI does on create).

        A CSV import adds only the importing user as owner, so other users see
        none of the imported categories. Returns "added", "present", "dry-run" or
        an error text. [unverified on this cluster] — the endpoint and body come
        from the dbt reference repo (commit ed74ada).
        """
        resp = self._request("GET", f"/v3/categories/{category_id}/collaborators")
        if resp is not None and resp.status_code < 400:
            for c in self._json(resp).get("collaborators", []) or []:
                if str(c.get("principal_id")) == self.ALL_USERS_GROUP_ID:
                    return "present"
        if self.dry_run:
            return "dry-run (not written)"
        resp = self._request("POST", f"/v3/categories/{category_id}/collaborators",
                             write=True,
                             json={"role": "viewer",
                                   "principal_id": self.ALL_USERS_GROUP_ID,
                                   "user_type": "GROUP"},
                             headers={"Content-Type": "application/json"})
        if resp is not None and resp.status_code < 400:
            return "added"
        return self.describe_error(resp) if resp is not None else "no response"

    # -- deletion ----------------------------------------------------------
    #
    # The delete contract was established empirically against this cluster, by
    # probing with a syntactically valid but non-existent UUID so that nothing
    # real was ever at risk. RESTEASY003210 ("could not find resource for full
    # path") means the route does not exist; a WKCBG* error means it does and
    # merely rejected the id. What survives that test:
    #
    #   categories   DELETE /v3/categories/{artifact_id}
    #                (no versions sub-resource — WKCBG2431E on a bogus id)
    #   everything   DELETE /v3/{plural}/{artifact_id}/versions/{version_id}
    #   else         (WKCBG2249E on a bogus id, so the route validates versionId)
    #
    # Versions come from GET /v3/{plural}/{artifact_id}/versions. A published
    # artifact normally has exactly one; every version is removed so a partially
    # deleted artifact cannot linger as a draft.

    PLURAL = {
        "category": "categories",
        "classification": "classifications",
        "glossary_term": "glossary_terms",
        "data_class": "data_classes",
        "rule": "rules",
        "reference_data_set": "reference_data",
    }

    def versions_of(self, artifact_type: str, artifact_id: str) -> list[str]:
        """Version ids for one artifact, newest first."""
        plural = self.PLURAL.get(artifact_type, artifact_type + "s")
        resp = self._request("GET", f"/v3/{plural}/{artifact_id}/versions")
        if resp is None or resp.status_code >= 400:
            return []
        rows = self._json(resp).get("resources", []) or []
        out = []
        for r in rows:
            vid = (r.get("metadata", {}) or {}).get("version_id") or r.get("version_id")
            if vid:
                out.append(vid)
        return out

    def delete_artifact(self, artifact_type: str, artifact_id: str, name: str = "") -> bool:
        """Delete one governance artifact, and confirm it is actually gone.

        Deletion is workflow-governed exactly like creation, which is not
        obvious from the status code: DELETE on a published version returns 2xx
        having only created a DELETE DRAFT. The artifact is still live, and a
        second DELETE then fails with WKCBG2118E "Draft already exists". The
        draft has to be approved through the same workflow inbox that publishes
        a new artifact before the delete takes effect.

        So each delete is: DELETE the published version, approve the resulting
        workflow task, then verify the artifact is really gone. Success is only
        reported once the verification passes — a 2xx on its own means nothing.
        """
        plural = self.PLURAL.get(artifact_type, artifact_type + "s")
        label = f"{artifact_type} '{name or artifact_id}'"

        if self.dry_run:
            if artifact_type == "category":
                progress.detail(SRC, f"DELETE /v3/categories/{artifact_id}  ({label})",
                                "DRY")
            else:
                for vid in self.versions_of(artifact_type, artifact_id):
                    progress.detail(SRC, f"DELETE /v3/{plural}/{artifact_id}"
                                         f"/versions/{vid}  ({label}), then approve "
                                         f"the delete draft", "DRY")
            return True

        if artifact_type == "category":
            resp = self._request("DELETE", f"/v3/categories/{artifact_id}", write=True)
            # 404 means the category is already gone — the goal, not a failure.
            # The unwedge pass deletes blockers by id, so a category can legitimately
            # be removed twice in one run.
            ok = resp is not None and (resp.status_code < 400 or resp.status_code == 404)
            detail = "" if ok else self.describe_error(resp)
            self.last_delete_error = detail
            progress.detail(SRC, f"deleted {label}" if ok
                            else f"{label} — {detail}", "OK" if ok else "FAIL")
            return ok

        # An artifact can already carry an unrelated pending draft — from an
        # interrupted run, or an import that was never approved. DELETE then
        # returns 400 WKCBG2118E, and approving that draft only republishes the
        # artifact (version _1 becomes _2); it does NOT delete it. So the cycle
        # has to be: clear whatever draft is in the way, then delete the version
        # that is published NOW, then approve the delete draft. Retry, because
        # the version id moves each time a draft is approved.
        published_first = False
        for attempt in range(4):
            versions = self.versions_of(artifact_type, artifact_id)
            if not versions:
                # Either genuinely gone, or a draft that was never published —
                # a draft has no published version but still blocks its parent
                # category. Publish it once so there is something to delete.
                if not published_first and self.workflow_tasks_for(artifact_id):
                    published_first = True
                    ok, msg = self.publish_artifact(artifact_id, f"{name} (publish draft to delete)")
                    if not ok:
                        progress.detail(SRC, f"{label}: draft could not be published "
                                             f"so it cannot be deleted — {msg}", "FAIL")
                        return False
                    continue
                progress.detail(SRC, f"deleted {label}", "OK")
                return True

            resp = self._request("DELETE", f"/v3/{plural}/{artifact_id}/versions/{versions[0]}",
                                 write=True)
            blocked = (resp is not None and resp.status_code >= 400
                       and "WKCBG2118E" in self.describe_error(resp))
            if resp is not None and resp.status_code < 400:
                ok, msg = self.publish_artifact(artifact_id, f"{name} (delete)")
                if not ok:
                    progress.detail(SRC, f"{label}: delete draft not approved — {msg}",
                                    "FAIL")
                    return False
            elif blocked:
                # Something else is pending. Approve it, then go round again and
                # delete the version that approval just published.
                ok, msg = self.publish_artifact(artifact_id, f"{name} (clear pending draft)")
                if not ok:
                    progress.detail(SRC, f"{label}: a draft blocks deletion and could "
                                         f"not be approved — {msg}", "FAIL")
                    return False
                continue
            else:
                progress.detail(SRC, f"{label} — {self.describe_error(resp)}", "FAIL")
                return False

            check = self._request("GET", f"/v3/{plural}/{artifact_id}/versions")
            gone = check is None or check.status_code == 404 or not (
                self._json(check).get("resources") or [])
            if gone:
                progress.detail(SRC, f"deleted {label}", "OK")
                return True

        progress.detail(SRC, f"{label}: still present after 4 delete attempts", "FAIL")
        return False

    def category_scope(self, root_name: str) -> tuple[str | None, dict[str, str]]:
        """Resolve one category root by name to {id: name} for it and its children.

        Scoping by NAME alone is unsafe on a shared cluster: this instance carries
        two categories called 'Data Governance', one under each demo root. Every
        deletion is therefore scoped by category ID reachable from the named root.
        """
        cats = self.search_published("category", limit=500)
        if not self.last_search_ok:
            # Not "no root": an unreadable index must never read as a clean
            # cluster — that let a reset report the glossary removed while
            # every artifact was still there.
            self.last_scope_roots = None
            progress.detail(SRC, "cannot read /v3/search — cannot tell a clean "
                                 "cluster from an unreachable one", "FAIL")
            return None, {}
        by_id, parent_of, name_of = {}, {}, {}
        for c in cats:
            cid = c.get("artifact_id")
            if not cid:
                continue
            nm = (c.get("metadata", {}) or {}).get("name") or ""
            by_id[cid] = c
            name_of[cid] = nm
            parent_of[cid] = ((c.get("categories") or {}) or {}).get("primary_category_id")

        # REVERTED: do not relax this. An earlier attempt treated a category with
        # a dangling parent as a root so it could be "cleaned up". The category it
        # would have deleted — 'Data Governance' — belongs to the Retail demo
        # under 'Retail Medallion Lakehouse'. Name collisions across demos are the
        # exact thing this one-root rule exists to prevent, and the search below
        # only returns categories reachable in this tenant, so a parent that looks
        # absent may simply be one this query did not fetch.
        roots = [cid for cid, nm in name_of.items()
                 if nm == root_name and not parent_of.get(cid)]
        self.last_scope_roots = len(roots)   # drop_scope tells "none" (clean) from "several" (ambiguous)
        if len(roots) == 0:
            progress.detail(SRC, f"no root category named '{root_name}' in the search "
                                 f"index", "OK")
            return None, {}
        if len(roots) != 1:
            progress.detail(SRC, f"expected exactly one root category named "
                                 f"'{root_name}', found {len(roots)} — refusing "
                                 f"to guess.", "FAIL")
            return None, {}
        root = roots[0]

        scope = {root: name_of[root]}
        changed = True
        while changed:                       # walk down, in case of deeper nesting
            changed = False
            for cid, par in parent_of.items():
                if par in scope and cid not in scope:
                    scope[cid] = name_of[cid]
                    changed = True
        return root, scope

    # -- draft scoping -----------------------------------------------------
    #
    # Drafts are listed per artifact TYPE, instance-wide. This cluster also
    # hosts the Retail demo, and an interrupted run of either demo leaves
    # drafts behind, so "every draft of the type" used to approve other demos'
    # drafts, discard one whose name matched ours, or wait out the poll budget
    # on a draft we never made. Every publish/wait path therefore keeps only
    # drafts under our governance root, resolved by category id.

    #: Seconds a non-category scope is reused. Categories do not change during
    #: the term / class / rule stages, and per-artifact mode asks once per row.
    SCOPE_TTL = 120

    def remember_in_scope(self, artifact_type: str, aid: "str | None") -> None:
        """Keep a category we just published in scope even before the index has it."""
        if artifact_type == "category" and aid:
            self._scope_ids.add(aid)

    def publish_scope(self, fresh: bool = False,
                      hint_parents: "set[str] | None" = None) -> "set[str] | None":
        """Category ids under governance_root, or None when unscoped.

        Built from published categories (/v3/search) AND category drafts (the
        type listing), plus every category this run published itself — so a
        root published a second ago still scopes its children while the index
        catches up. Raises IKCError when /v3/search cannot be read or the root
        name is ambiguous: acting on the whole type is never the fallback.

        `hint_parents` are the parent category ids of the drafts about to be
        scoped. One that no listing knows is resolved by id (see
        _scope_by_parent_ids) — the case of a /v3/search that answers 200 and
        empty while the published tree exists.
        """
        if not self.governance_root:
            return None
        unknown_hints = {h for h in (hint_parents or ()) if h and h not in self._known_cats
                         and h not in self._root_probe_tried}
        # A cached scope that has its root is complete; one without a root is
        # recomputed when drafts point at parents it has not tried to resolve yet.
        if (not fresh and self._scope_cache
                and (self._scope_has_root or not unknown_hints)
                and time.time() - self._scope_cache[0] < self.SCOPE_TTL):
            return self._scope_cache[1] | self._scope_ids
        rows = self.search_published("category", limit=1000)
        if not self.last_search_ok:
            raise IKCError("cannot read /v3/search to scope drafts to "
                           f"'{self.governance_root}' — not touching any draft")
        drafts = self.list_artifacts("category", limit=1000)
        parent_of: dict[str, "str | None"] = {}
        name_of: dict[str, str] = {}
        for r in list(rows) + [d for d in drafts if self.is_draft(d)]:
            cid = r.get("artifact_id") or self.artifact_id_of(r)
            if not cid or cid in name_of:
                continue
            name_of[cid] = self.name_of(r)
            parent_of[cid] = _parent_category_id(r)
        root_norm = _norm_name(self.governance_root)
        # A root is the category named governance_root whose parent is not a category
        # we can see: none at all, or an id outside every listing — the shape of a
        # system sentinel parent, should a root draft carry one [unverified: on a
        # fresh cluster no root draft could be read].
        roots = {cid for cid, nm in name_of.items()
                 if _norm_name(nm) == root_norm and parent_of.get(cid) not in name_of}
        if len(roots) > 1:
            raise IKCError(f"ambiguous governance root: {len(roots)} root categories "
                           f"named '{self.governance_root}' — refusing to guess whose "
                           f"drafts to publish")
        scope = set(roots) | set(self._scope_ids)
        if not roots:
            unknown = {par for par in parent_of.values() if par and par not in name_of}
            unknown |= {h for h in (hint_parents or ()) if h and h not in name_of}
            scope |= self._scope_by_parent_ids(unknown, root_norm)
        changed = True
        while changed:                       # walk down, in case of deeper nesting
            changed = False
            for cid, par in parent_of.items():
                if par in scope and cid not in scope:
                    scope.add(cid)
                    changed = True
        self._scope_cache = (time.time(), scope)
        self._scope_has_root = bool(roots) or bool(scope - set(self._scope_ids))
        self._known_cats = set(name_of) | scope
        return scope | self._scope_ids

    def _scope_by_parent_ids(self, parent_ids: "set[str]", root_norm: str) -> "set[str]":
        """Category ids proven to lie under governance_root, found by id.

        /v3/search can answer 200 and EMPTY while the index is broken (the
        wkc-search shard problem): the published tree is then missing from the
        listings, and every draft below it would fall out of scope and stay
        unpublished. A parent id that no listing knows is read directly with
        GET /v3/categories/{id} (DB-backed; only the list endpoint is 403 for
        cpadmin) and followed upwards, at most 6 levels; when the chain reaches
        the category named governance_root, every id on it is in scope. The
        parent of a category in that body is read with _parent_category_id on
        the body and on its `entity` [unverified shape — a chain that cannot be
        followed proves nothing and adds nothing]. At most 25 ids per run.
        """
        found: set[str] = set()
        for pid in sorted(parent_ids)[:25]:
            if pid in self._root_probe_tried:
                continue
            chain: list[str] = []
            cur: "str | None" = pid
            for _ in range(6):
                if not cur or cur in chain:
                    break
                self._root_probe_tried.add(cur)
                resp = self._request("GET", f"/v3/categories/{cur}")
                if resp is None or resp.status_code >= 400:
                    break
                body = self._json(resp)
                chain.append(cur)
                if _norm_name((body.get("metadata", {}) or {}).get("name") or "") == root_norm:
                    found.update(chain)
                    break
                cur = _parent_category_id(body) or _parent_category_id(body.get("entity") or {})
        if found:
            progress.detail(SRC, f"governance root '{self.governance_root}' found by id "
                                 f"(/v3/search did not list it — index lag?)", "WARN")
        return found

    def draft_in_scope(self, artifact_type: str, item: dict, scope: "set[str] | None") -> bool:
        """Is this draft ours? See the section comment above."""
        if scope is None:
            return True
        aid = self.artifact_id_of(item)
        parent = _parent_category_id(item)
        if artifact_type == "category":
            if aid in scope or (parent and parent in scope):
                return True
            # The root itself on a fresh cluster: no parent (or one no listing knows,
            # i.e. a sentinel), and nothing published yet.
            return ((not parent or parent not in self._known_cats)
                    and self.governance_root is not None
                    and _norm_name(self.name_of(item)) == _norm_name(self.governance_root))
        if parent:
            return parent in scope
        # The listing carried no category for this draft: only a name from
        # this stage's own CSV makes it ours.
        own = self.own_names.get(artifact_type) or set()
        return _norm_name(self.name_of(item)) in own

    def scoped_drafts(self, artifact_type: str, items: "list[dict] | None" = None,
                      quiet: bool = False) -> list[dict]:
        """The drafts of a type that are ours (all drafts when unscoped)."""
        if items is None:
            items = self.list_artifacts(artifact_type)
        drafts = [i for i in items if self.is_draft(i)]
        if not drafts:
            return []
        scope = self.publish_scope(fresh=artifact_type == "category",
                                   hint_parents={_parent_category_id(d) for d in drafts} - {None})
        mine = [d for d in drafts if self.draft_in_scope(artifact_type, d, scope)]
        if len(mine) < len(drafts) and not quiet:
            progress.detail(SRC, f"{len(drafts) - len(mine)} '{artifact_type}' draft(s) "
                                 f"outside '{self.governance_root}' left alone")
        return mine

    # -- publishing --------------------------------------------------------

    def workflow_tasks_for(self, artifact_id: str) -> list[dict]:
        """Active workflow user tasks for one artifact (the publish approvals)."""
        resp = self._request("GET", WORKFLOWS_PATH, params={
            "artifact_id": artifact_id,
            "limit": 50,
            "include_user_tasks": True,
            "return_active_workflows": True,
            "return_completed_workflows": False,
        })
        if resp is None or resp.status_code >= 400:
            return []
        tasks = []
        for wf in self._json(resp).get("resources", []) or []:
            for task in (wf.get("entity", {}) or {}).get("user_tasks", []) or []:
                tasks.append(task)
        return tasks

    def task_details(self, task_id: str) -> dict:
        """One workflow task, read fresh so its form_properties are current.

        The task carried inside a workflow listing does not always include the
        `action` enum, and the approve value is chosen from that enum.
        """
        resp = self._request("GET", f"{WORKFLOW_TASKS_PATH}/{task_id}")
        if resp is None or resp.status_code >= 400:
            return {}
        return self._json(resp)

    def task_action(self, task_id: str, action: str, form_properties: list[dict] | None = None):
        """claim / complete a workflow task.

        Body shape and the /actions sub-path both come from IBM's MCP server
        (app/services/workflow/tools/task_action.py).
        """
        body = {
            "action": action,
            "assignee": self.uid,
            "form_properties": form_properties or [],
        }
        return self._request(
            "POST", f"{WORKFLOW_TASKS_PATH}/{task_id}/actions", write=True, json=body,
            headers={"Content-Type": "application/json"},
        )

    @staticmethod
    def _approve_value(task: dict) -> str:
        """Pick the enum value on the task's 'action' field that means approve.

        The publish form is instance-configurable, so read its own enum_values
        rather than hardcoding a verb. Reject options are conventionally prefixed
        with '-' and are filtered out.
        """
        props = (task.get("entity", {}) or {}).get("form_properties", []) or []
        action_prop = next((p for p in props if isinstance(p, dict) and p.get("id") == "action"), None)
        choices: list[str] = []
        if action_prop:
            for ev in action_prop.get("enum_values", []) or []:
                if isinstance(ev, dict) and "id" in ev:
                    choices.append(str(ev["id"]))
                elif isinstance(ev, str):
                    choices.append(ev)
        positive = [c for c in choices if not c.startswith("-")]
        for hint in APPROVE_HINTS:
            for choice in positive:
                if hint in choice.casefold():
                    return choice
        if positive:
            return positive[0]
        return "approve"

    def publish_artifact(self, artifact_id: str, name: str) -> tuple[bool, str]:
        """Claim and approve every active workflow task for one artifact.

        Returns (progressed, detail). progressed is True when at least one task
        was completed, or when there was nothing to do because the artifact is
        already published.
        """
        tasks = self.workflow_tasks_for(artifact_id)
        if not tasks:
            return True, "no active workflow task (already published, or workflows disabled)"
        return self._complete_tasks(tasks)

    def _complete_tasks(self, tasks: list[dict]) -> tuple[bool, str]:
        """Claim and approve the given workflow user tasks (shared by both publish paths)."""
        completed = 0
        for task in tasks:
            task_id = (task.get("metadata", {}) or {}).get("task_id")
            if not task_id:
                continue

            # Claim first — an unclaimed task cannot be completed. A task already
            # claimed by us returns a non-2xx here, which is harmless.
            self.task_action(task_id, "claim")

            fresh = self.task_details(task_id) or task
            value = self._approve_value(fresh)
            resp = self.task_action(task_id, "complete", [{"id": "action", "value": value}])
            if self.dry_run:
                completed += 1
                continue
            if resp is not None and resp.status_code < 400:
                completed += 1
            else:
                detail = self.describe_error(resp)
                if "action_config" in detail:
                    detail += (
                        " — this matches a known CPD 5.3.4 workflow-template bug where "
                        "REST publish rejects the completed form; publish this one via "
                        "the UI workflow inbox (Governance > My tasks) instead."
                    )
                return False, f"task {task_id} complete(action={value}) → {detail}"

        return (completed > 0), f"completed {completed}/{len(tasks)} task(s)"

    def pending_publish_workflows(self, artifact_type: str) -> list[dict]:
        """Active publish approvals of one type that belong to the governance root.

        Found through the workflow listing, NOT the draft listing: the draft list (and the
        search index) lag behind the workflows, so an artifact can be waiting for approval
        while `scoped_drafts` still says there is nothing to publish (seen: 4 terms, 5 min).
        Never touches a deletion workflow (draft_mode `marked_for_deletion`), another demo's
        artifact, or a type other than `artifact_type`. Returns
        [{"artifact_id", "name", "tasks": [...]}]; raises IKCError when the listing cannot be
        read, because "nothing pending" must never be inferred from a failed read.
        """
        scope = self.publish_scope(fresh=artifact_type == "category")
        own = self.own_names.get(artifact_type) or set()
        out: list[dict] = []
        offset, page = 0, 200
        while True:
            resp = self._request("GET", WORKFLOWS_PATH, params={
                "limit": page, "offset": offset, "include_user_tasks": True,
                "return_active_workflows": True, "return_completed_workflows": False})
            if resp is None or resp.status_code >= 400:
                raise IKCError("cannot read the active workflows - not deciding what is pending")
            rows = self._json(resp).get("resources", []) or []
            for wf in rows:
                ent = wf.get("entity", {}) or {}
                for art in ent.get("artifacts", []) or []:
                    am = art.get("metadata", {}) or {}
                    if am.get("artifact_type") != artifact_type:
                        continue
                    if (art.get("workflow_data") or {}).get("draft_mode") == "marked_for_deletion":
                        continue
                    pc = am.get("primary_category") or {}
                    roots = {_norm_name(c.get("name", "")) for c in pc.get("context", []) or []}
                    ours = (scope is None or pc.get("id") in scope
                            or (self.governance_root and _norm_name(self.governance_root) in roots)
                            or _norm_name(am.get("name", "")) in own)
                    if not ours:
                        continue
                    tasks = [t for t in ent.get("user_tasks", []) or []
                             if (t.get("metadata", {}) or {}).get("task_id")]
                    if tasks:
                        out.append({"artifact_id": am.get("artifact_id"),
                                    "name": am.get("name", ""), "tasks": tasks})
            if len(rows) < page:
                return out
            offset += page

    def publish_pending_workflows(self, artifact_type: str) -> tuple[int, int, list[str]]:
        """Approve every pending publish workflow of a type. Returns (published, total, failures)."""
        pending = self.pending_publish_workflows(artifact_type)
        failures: list[str] = []
        published = 0
        for item in pending:
            ok, detail = self._complete_tasks(item["tasks"])
            if ok:
                progress.detail(SRC, f"{item['name']} - {detail} (via the workflow)", "OK")
                if item["artifact_id"]:
                    self.remember_in_scope(artifact_type, item["artifact_id"])
                published += 1
            else:
                progress.detail(SRC, f"{item['name']} - {detail}", "FAIL")
                failures.append(f"{item['name']}: {detail}")
        return published, len(pending), failures

    def publish_all_drafts(self, artifact_type: str) -> tuple[int, int, list[str]]:
        """Publish every draft of a type under the governance root.

        Returns (published, total, failures). Scoped (scoped_drafts): another
        demo's draft on this shared instance is neither approved nor
        discarded here — that is someone else's workflow.
        """
        drafts = self.scoped_drafts(artifact_type)
        failures: list[str] = []
        published = 0
        if drafts:
            progress.detail(SRC, f"{len(drafts)} draft(s) to publish")
        for item in drafts:
            aid = self.artifact_id_of(item)
            name = self.name_of(item)
            if not aid:
                failures.append(f"{name}: no artifact_id in response")
                continue
            ok, detail = self.publish_artifact(aid, name)
            if ok:
                progress.detail(SRC, f"{name} — {detail}", "OK")
                self.remember_in_scope(artifact_type, aid)
                published += 1
                continue
            # A draft whose ancestor moved can never publish; if the artifact is
            # already published the draft is redundant, so discard it rather
            # than failing the stage and blocking every later reference to it.
            if self.ANCESTOR_CONFLICT in detail and self.discard_wedged_draft(
                    artifact_type, item, name):
                published += 1
                continue
            progress.detail(SRC, f"{name} — {detail}", "FAIL")
            failures.append(f"{name}: {detail}")
        # The draft listing lags behind the workflows: approve what is still waiting there.
        wf_pub, wf_tot, wf_fail = (0, 0, []) if self.dry_run else \
            self.publish_pending_workflows(artifact_type)
        if not drafts and not wf_tot:
            progress.detail(SRC, f"no drafts pending for '{artifact_type}'", "SKIP")
        return published + wf_pub, len(drafts) + wf_tot, failures + wf_fail

    # -- wedged drafts -----------------------------------------------------

    ANCESTOR_CONFLICT = "was modified in the meantime"

    @staticmethod
    def version_id_of(item: dict) -> "str | None":
        """The version id of one draft — what a version-scoped DELETE needs."""
        meta = item.get("metadata", {}) or {}
        return meta.get("version_id") or item.get("version_id")

    def discard_wedged_draft(self, artifact_type: str, item: dict, name: str) -> bool:
        """Delete a draft that can never publish because its ancestor moved.

        WKCBG5003E "Ancestor published version revision ... was modified in the
        meantime" means an import made a second draft of an artifact that is
        already published, and the published version then changed underneath it.
        Re-publishing re-runs the same doomed task forever: verified on CPD 5.3
        that a re-run reproduces the identical failure against the identical
        workflow task id.

        The artifact itself is fine — it stays PUBLISHED and resolvable. Only
        the redundant draft is stuck. Cancelling its workflow is refused
        (DELETE /v3/workflows/{id}?cause=cancelled -> WFM10314E "Access to this
        method is restricted"), but deleting that one draft VERSION is allowed
        and clears it: DELETE /v3/{plural}/{artifact_id}/versions/{version_id}.

        Guarded so this can only ever remove a redundant draft: it refuses
        unless the SAME artifact (by artifact_id — a wedged draft is a second
        version of it) is already published. A name match is not enough: names
        collide across the demos on this instance.
        """
        aid = self.artifact_id_of(item)
        published = {i.get("artifact_id") or self.artifact_id_of(i)
                      for i in self.search_published(artifact_type, limit=1000)}
        if not aid or aid not in published:
            progress.detail(SRC, f"{name}: no published copy — not discarding the "
                                 f"draft", "WARN")
            return False

        vid = self.version_id_of(item)
        if not (aid and vid):
            progress.detail(SRC, f"{name}: draft has no artifact/version id to "
                                 f"delete", "WARN")
            return False

        plural = self.PLURAL.get(artifact_type, artifact_type + "s")
        path = f"/v3/{plural}/{aid}/versions/{vid}"
        if self.dry_run:
            progress.detail(SRC, f"DELETE {path}  (wedged draft of '{name}')", "DRY")
            return True
        resp = self._request("DELETE", path, write=True)
        ok = resp is not None and resp.status_code < 400
        if ok:
            progress.detail(SRC, f"{name} — published copy kept; discarded the "
                                 f"wedged draft that could not publish", "OK")
        else:
            progress.detail(SRC, f"{name} — could not discard wedged draft: "
                                 f"{self.describe_error(resp)}", "FAIL")
        return ok

    def wait_until_published(self, artifact_type: str,
                             st: "progress.Step | None" = None) -> tuple[int, int]:
        """Poll until no drafts remain. Returns (remaining_drafts, total).

        Publishing is asynchronous: the workflow task completes and the artifact
        stays DRAFT for a few seconds afterwards, and the next stage cannot
        resolve a reference to a draft. This is the wait that makes the stages
        safe to chain — and it used to be silent, which is indistinguishable
        from a hung request. `st` makes each poll visible with its budget.
        """
        if self.dry_run:
            return 0, 0
        budget = PUBLISH_POLL_ATTEMPTS * PUBLISH_POLL_SECONDS
        progress.detail(SRC, f"waiting for '{artifact_type}' drafts to clear, "
                             f"budget {runlog.fmt_duration(budget)}")
        for attempt in range(1, PUBLISH_POLL_ATTEMPTS + 1):
            items = self.list_artifacts(artifact_type)
            drafts = self.scoped_drafts(artifact_type, items, quiet=True)
            if not drafts:
                return 0, len(items)
            if attempt < PUBLISH_POLL_ATTEMPTS:
                if st is not None:
                    st.tick(f"{len(drafts)} still draft "
                            f"({attempt}/{PUBLISH_POLL_ATTEMPTS})")
                elif self.verbose:
                    progress.detail(SRC, f"{len(drafts)} still draft — retry "
                                         f"{attempt}/{PUBLISH_POLL_ATTEMPTS}")
                time.sleep(PUBLISH_POLL_SECONDS)
        items = self.list_artifacts(artifact_type)
        return len(self.scoped_drafts(artifact_type, items, quiet=True)), len(items)

    # -- data protection rules --------------------------------------------

    def dpr_list(self) -> list[dict]:
        """Existing data protection rules, for idempotency and shape inspection."""
        resp = self._request("GET", DPR_RULES_PATH, params={"limit": 200})
        if resp is None or resp.status_code >= 400:
            return []
        body = self._json(resp)
        for key in ("rules", "resources", "results", "items"):
            if isinstance(body.get(key), list):
                return body[key]
        return []

    @staticmethod
    def dpr_name_of(rule: dict) -> str:
        """A data protection rule's name across the shapes this API returns."""
        return (rule.get("name")
                or rule.get("metadata", {}).get("name")
                or rule.get("entity", {}).get("name")
                or "")

    def dpr_transform(self, dsl: dict) -> dict | None:
        """Convert the friendly rule DSL into the native enforcement payload.

        IBM's own client marks this transform service as SaaS-only, so on
        software it may simply not be routed. Returns None in that case (the
        caller then reports it instead of POSTing a guessed body), and raises
        IKCError when the service is present but rejects the DSL.
        """
        resp = self._request(
            "POST", f"{DP_TRANSFORM_PATH}/json_to_rule", write=True,
            json={"json": json.dumps(dsl)},          # value must be a STRING
            headers={"Content-Type": "application/json"},
        )
        if resp is None:                              # dry run
            return {}
        if resp.status_code in (400, 404, 405, 501, 502, 503):
            if self.verbose:
                progress.detail(SRC, f"transform unavailable: "
                                     f"{self.describe_error(resp)}")
            return None
        if resp.status_code >= 400:
            raise IKCError(f"rule DSL transform failed: {self.describe_error(resp)}")
        body = self._json(resp)
        status = str(body.get("status", ""))
        if "failed" in status or "error" in status:
            raise IKCError(f"rule DSL rejected: {body.get('message')}")
        # rule_map_json is the native body POST /v3/enforcement/rules expects;
        # rule_json is the validated-but-still-friendly echo of the input.
        return body.get("rule_map_json") or body.get("rule_json") or None

    def dpr_create(self, payload: dict) -> tuple[bool, str]:
        """Create one data protection rule. Returns (created, guid-or-reason).

        A 2xx without `metadata.guid` counts as a failure: the enforcement API
        has answered success for a rule that was not stored, and reporting that
        as created is how a demo ends up with no masking at all.
        """
        resp = self._request(
            "POST", DPR_RULES_PATH, write=True, json=payload,
            headers={"Content-Type": "application/json"},
        )
        if resp is None:
            return True, "dry-run"
        if resp.status_code >= 400:
            return False, self.describe_error(resp)
        guid = self._json(resp).get("metadata", {}).get("guid", "")
        return bool(guid), guid or f"HTTP {resp.status_code} but no metadata.guid"


# ---------------------------------------------------------------------------
# Per-artifact CSV splitting (--mode per-artifact)
# ---------------------------------------------------------------------------

def split_csv_by_artifact(csv_path: Path) -> list[tuple[str, bytes]]:
    """Split a governance CSV into one single-artifact CSV per primary row.

    Every governance CSV in this repo puts the artifact's Name in column 0 and
    leaves it blank on continuation rows that add a second Tag / Classification
    / Related Term value to the row above. So "one artifact" = one row with a
    non-empty column 0, plus every immediately-following row that has an empty
    column 0. That is the only structural fact this needs — it works unchanged
    across categories/classifications/terms/data_classes/rules because they all
    share that convention (verified against every CSV in governance/ikc/).

    Returns [(label, csv_bytes), ...] in file order, so publishing artifact N
    before importing artifact N+1 reproduces the same dependency-respecting
    sequence the whole multi-stage script already applies at the file level —
    just one row deep instead of one file deep.
    """
    with csv_path.open(newline="", encoding="utf-8-sig") as fh:
        rows = list(csv.reader(fh))
    if not rows:
        return []
    header, body = rows[0], rows[1:]

    groups: list[list[list[str]]] = []
    for row in body:
        if not row or all(not cell.strip() for cell in row):
            continue
        if row[0].strip():
            groups.append([row])
        elif groups:
            groups[-1].append(row)
        # a continuation row with no primary row yet is malformed input — drop it

    out = []
    for group in groups:
        buf = io.StringIO()
        writer = csv.writer(buf, lineterminator="\r\n")
        writer.writerow(header)
        writer.writerows(group)
        out.append((group[0][0].strip(), buf.getvalue().encode("utf-8")))
    return out


# ---------------------------------------------------------------------------
# Reference data values (no CSV import contract — driven over JSON REST)
# ---------------------------------------------------------------------------

def read_reference_values(csv_path: Path) -> list[dict]:
    """Read a 05_refvalues_*.csv into IKC reference-value dicts."""
    values = []
    with csv_path.open(newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            code = (row.get("value") or "").strip()
            if not code:
                continue
            values.append({
                "code": code,
                "value": code,
                "description": (row.get("description") or "").strip(),
            })
    return values


def load_reference_sets() -> list[tuple[str, list[dict]]]:
    """Pair each reference data set name with the values file that backs it.

    The sets are declared by 05_reference_data_sets.csv. A repo without that file (this one)
    has no reference data, so there is nothing to look up and nothing to warn about: the old
    hard-coded names (Order Status, Payment Method, ...) belong to the Retail demo.
    """
    if not (IKC_DIR / "05_reference_data_sets.csv").exists():
        return []
    sets = []
    for name, filename in REFERENCE_VALUE_FILES.items():
        path = IKC_DIR / filename
        if not path.exists():
            progress.detail(SRC, f"value file missing for '{name}': {filename}",
                            "WARN")
            continue
        sets.append((name, read_reference_values(path)))
    return sets


# ---------------------------------------------------------------------------
# Stage runner
# ---------------------------------------------------------------------------

def _publish_by_name(client: IKCClient, artifact_type: str, name: str) -> tuple[bool, str]:
    """Publish the single draft artifact of this type matching `name`.

    Used by --mode per-artifact right after importing one artifact, so the
    next artifact in the CSV can reference it while it is already live —
    without touching any other draft of the same type that might be mid-import
    from a concurrent stage. Candidates are scoped (scoped_drafts), so another
    demo's same-named draft is never the one picked.
    """
    match = next((i for i in client.scoped_drafts(artifact_type, quiet=True)
                  if client.name_of(i) == name), None)
    if match is None:
        # Either already published (nothing to do) or the response shape
        # didn't carry a name we recognise — fall back to publishing every
        # draft of this type, which is still correct, just less targeted.
        return _publish_all_named(client, artifact_type, name)
    aid = client.artifact_id_of(match)
    if not aid:
        return False, f"draft found but no artifact_id in response for '{name}'"
    ok, detail = client.publish_artifact(aid, name)
    if ok:
        client.remember_in_scope(artifact_type, aid)
    return ok, detail


def _publish_all_named(client: IKCClient, artifact_type: str, name: str) -> tuple[bool, str]:
    """Fallback for _publish_by_name when no draft matched the name.

    Publishes every draft of the type under the governance root — only those:
    merge_option=all governs how the import merges, not what else sits in
    draft on a shared instance. Less targeted than a name match, so the reason
    is carried back to the caller rather than hidden.
    """
    published, total, failures = client.publish_all_drafts(artifact_type)
    if failures:
        # A real problem: publishing the remaining drafts failed. This one stays loud.
        progress.detail(SRC, f"no '{artifact_type}' draft named '{name}' and publishing the "
                             f"drafts under the governance root failed: "
                             f"{'; '.join(failures[:2])}", "WARN")
        return False, "; ".join(failures[:2])
    if total:
        # Drafts existed that did not carry this name (response shape, or a draft of another
        # artifact): publishing them is correct but worth a trace.
        progress.detail(SRC, f"no '{artifact_type}' draft named '{name}'; published {total} "
                             f"other draft(s) under the governance root", "INFO")
    # total == 0: the import already published it (the common case) - nothing to report.
    return True, f"published via publish_all_drafts fallback (no draft matched '{name}' by name)"


def check_stage_published(client: IKCClient, stage: "Stage", wanted: list[str],
                          search_names: "set[str]") -> dict:
    """Compare the CSV's names with the cluster: artifact API first, index second.

    Returns {"mode", "missing", "unconfirmable", "api_count", "lag"}.
    mode is "api" when the direct list could be read, else "search".
    The search index is only the secondary check: an index that lags the API is a
    warning (`lag`), never a failure. For LIST_INCOMPLETE types (categories read
    through the parent_category chain) a name not seen is "unconfirmable", not
    missing, because the chain cannot see a category with nothing below it.
    """
    api_names = client.published_names_via_api(stage.artifact_type)
    if api_names is None:
        missing = [n for n in wanted if _norm_name(n) not in search_names]
        return {"mode": "search", "missing": missing, "unconfirmable": [],
                "api_count": None, "lag": []}
    api_norm = {_norm_name(n) for n in api_names}
    absent = [n for n in wanted if _norm_name(n) not in api_norm]
    unconfirmable: list[str] = []
    if absent and stage.artifact_type in client.LIST_INCOMPLETE:
        unconfirmable, absent = absent, []
    lag = [n for n in wanted if _norm_name(n) in api_norm
           and _norm_name(n) not in search_names]
    return {"mode": "api", "missing": absent, "unconfirmable": unconfirmable,
            "api_count": len(wanted) - len(absent) - len(unconfirmable), "lag": lag}


def publish_wait_budget() -> int:
    """Seconds to wait for a gate stage to be confirmed published (env override)."""
    try:
        return max(0, int(os.getenv(PUBLISH_WAIT_ENV, "") or PUBLISH_WAIT_DEFAULT))
    except ValueError:
        return PUBLISH_WAIT_DEFAULT


def wait_stage_confirmed(client: IKCClient, stage: "Stage", wanted: list[str],
                         search_names: "set[str]", chk: dict,
                         st: "progress.Step | None" = None) -> dict:
    """Poll the artifact API until every artifact of `stage` is PUBLISHED.

    Publishing is eventually consistent: a draft can be missing from the draft
    listing (so wait_until_published sees nothing to wait for) while the artifact
    API still reports it unpublished - observed 76 s for 4 classifications. A
    stage that later stages reference must not be left until this clears, or
    IKC drops the reference silently. Returns the last check_stage_published
    result; the caller decides what a non-empty `missing` means.
    """
    budget = publish_wait_budget()
    deadline = time.monotonic() + budget          # wall clock: reads take time too
    if chk["mode"] != "api":
        why = "the artifact API cannot be read (not deciding from the search index)"
    else:
        why = f"{len(chk['missing'])} not yet PUBLISHED per the artifact API"
    progress.detail(SRC, f"'{stage.artifact_type}': {why} - waiting up to "
                         f"{runlog.fmt_duration(budget)} (${PUBLISH_WAIT_ENV})", "WARN")
    start = time.monotonic()
    while (chk["mode"] != "api" or chk["missing"]) and time.monotonic() < deadline:
        if chk["mode"] == "api" and chk["missing"]:
            # Still unpublished: look for approvals waiting in the workflow list (the draft
            # list lags) and complete them, instead of only watching them not publish.
            try:
                n, _tot, _fail = client.publish_pending_workflows(stage.artifact_type)
                if n:
                    progress.detail(SRC, f"'{stage.artifact_type}': approved {n} waiting "
                                         f"workflow(s)", "INFO")
            except IKCError as exc:
                progress.detail(SRC, f"'{stage.artifact_type}': {exc}", "WARN")
        time.sleep(PUBLISH_GATE_POLL_SECONDS)
        chk = check_stage_published(client, stage, wanted, search_names)
        left = max(0, int(deadline - time.monotonic()))
        if chk["mode"] != "api":
            msg = f"artifact API unreadable, retrying ({left}s left)"
        else:
            msg = f"{len(chk['missing'])} not published yet ({left}s left)"
        progress.detail(SRC, f"'{stage.artifact_type}': {msg}")
        if st is not None:
            st.tick(msg)
    if chk["mode"] == "api" and not chk["missing"]:
        progress.detail(SRC, f"'{stage.artifact_type}' confirmed PUBLISHED after "
                             f"{int(time.monotonic() - start)}s", "OK")
    return chk


def _link_leaves(values: list[str]) -> list[str]:
    """Leaf names of '>>' paths / comma lists, as check_ikc_sources compares them."""
    out: list[str] = []
    for v in values:
        out += [x.split(">>")[-1].strip() for x in (v or "").split(",") if x.strip()]
    return out


def expected_class_links(stage: "Stage") -> "dict[str, dict[str, list[str]]]":
    """{data class name: {"classifications": [...], "terms": [...]}} from the CSV."""
    path = stage.csv_path
    if not path.is_file():
        return {}
    with path.open(newline="", encoding="utf-8-sig") as fh:
        rows = list(csv.reader(fh))
    if not rows:
        return {}
    header = rows[0]
    ci = header.index("Classifications") if "Classifications" in header else None
    ti = header.index("Related Terms") if "Related Terms" in header else None
    out: dict = {}
    cur = None
    for row in rows[1:]:
        if not row or all(not c.strip() for c in row):
            continue
        row = row + [""] * (len(header) - len(row))
        if row[0].strip():
            cur = out.setdefault(row[0].strip(), {"classifications": [], "terms": []})
        if cur is None:
            continue
        if ci is not None:
            cur["classifications"] += _link_leaves([row[ci]])
        if ti is not None:
            cur["terms"] += _link_leaves([row[ti]])
    return out


def _linked_names(detail: dict, key: str) -> list[str]:
    """Names on one relationship of a version detail (same keys as check_ikc_sources)."""
    rs = ((detail.get("entity", {}) or {}).get(key, {}) or {}).get("resources", []) or []
    out = []
    for r in rs:
        e = r.get("entity", {}) or {}
        out.append(e.get("target_name") or e.get("parent_name")
                   or e.get("child_name") or e.get("source_name") or "")
    return [n for n in out if n]


class LinkListingError(IKCError):
    """The data class listing could not be read: links are unverifiable, not missing."""


def data_class_link_gaps(client: IKCClient, stage: "Stage",
                         only: "set[str] | None" = None,
                         deadline: "float | None" = None) -> "dict[str, str]":
    """{data class name: what is missing} for classes whose links did not land.

    `only` restricts the detail reads to those class names (re-check after a
    repair); `deadline` (time.monotonic()) is checked per class, the rest being
    reported as not read. A failed listing raises LinkListingError: without it
    every class would look unreadable and be re-imported for nothing.

    Reads GET /v3/data_classes/{id}/versions/{vid}?include_relationship=all, the
    call check_ikc_sources.Cluster.detail makes. A class that cannot be read is
    reported as a gap too: unverifiable is not verified.
    """
    expected = expected_class_links(stage)
    metas: dict[str, dict] = {}
    offset = 0
    while True:
        resp = client._request("GET", "/v3/data_classes",
                               params={"limit": 200, "offset": offset})
        if resp is None or resp.status_code >= 400:
            raise LinkListingError(
                "GET /v3/data_classes failed: "
                + (client.describe_error(resp) if resp is not None else "no response"))
        items = client._json(resp).get("resources", []) or []
        for it in items:
            m = it.get("metadata", {}) or {}
            if m.get("name") in expected:
                metas.setdefault(m["name"], m)      # published listing first wins
        if len(items) < 200:
            break
        offset += 200
    gaps: dict[str, str] = {}
    for name, want in expected.items():
        if not (want["classifications"] or want["terms"]):
            continue
        if only is not None and name not in only:
            continue
        if deadline is not None and time.monotonic() >= deadline:
            gaps[name] = "not read before the wait budget ran out"
            continue
        meta = metas.get(name)
        if not meta or not meta.get("artifact_id") or not meta.get("version_id"):
            gaps[name] = "class not readable"
            continue
        resp = client._request(
            "GET", f"/v3/data_classes/{meta['artifact_id']}/versions/{meta['version_id']}",
            params={"include_relationship": "all", "all_parents": "true"})
        if resp is None or resp.status_code >= 400:
            gaps[name] = "detail not readable"
            continue
        d = client._json(resp)
        miss = []
        for key, label in (("classifications", "classifications"), ("terms", "terms")):
            got = {_norm_name(n) for n in _linked_names(d, key)}
            lost = [n for n in want[key] if _norm_name(n) not in got]
            if lost:
                miss.append(f"{label} {lost}")
        if miss:
            gaps[name] = "; ".join(miss)
    return gaps


def verify_repair_data_class_links(client: IKCClient, stage: "Stage",
                                   do_publish: bool = True) -> dict:
    """Check every data class's Classifications / Related Terms links; re-import
    (merge_option=all, idempotent) only the classes with a gap, once, and re-check.

    IKC drops a reference to a not-yet-published artifact silently, so a class
    imported while its classification was still draft is PUBLISHED but unlinked.
    Returns {"checked", "gaps", "repaired", "still_missing"}.
    """
    expected = expected_class_links(stage)
    result = {"checked": len(expected), "gaps": {}, "repaired": [], "still_missing": {},
              "unverifiable": None, "publish_failed": []}
    if client.dry_run or not expected:
        return result

    def unverifiable(exc):
        result["unverifiable"] = str(exc)
        progress.detail(SRC, f"data class links cannot be verified (nothing re-imported): "
                             f"{exc}", "FAIL")
        return result
    try:
        gaps = data_class_link_gaps(client, stage)
    except LinkListingError as exc:
        return unverifiable(exc)
    result["gaps"] = dict(gaps)
    if not gaps:
        progress.detail(SRC, f"data class links: all {len(expected)} class(es) carry their "
                             f"Classifications and Related Terms", "OK")
        return result
    for n, why in sorted(gaps.items()):
        progress.detail(SRC, f"data class links missing: {n}: {why}", "WARN")
    parts = {label: data for label, data in split_csv_by_artifact(stage.csv_path)}
    for name in sorted(gaps):
        data = parts.get(name)
        if data is None:
            continue
        try:
            body = client.import_csv_bytes("data_class", "data_class.csv", data)
        except IKCError as exc:
            progress.detail(SRC, f"{name} - repair import failed: {exc}", "FAIL")
            continue
        if (body.get("failed_count", 0) or 0):
            progress.detail(SRC, f"{name} - repair import rejected", "FAIL")
            continue
        if do_publish:
            ok, why = _publish_by_name(client, "data_class", name)
            if not ok:
                result["publish_failed"].append(name)
                progress.detail(SRC, f"{name} - repair publish failed: {why}", "WARN")
    budget = publish_wait_budget()
    deadline = time.monotonic() + budget           # wall clock, reads included
    remaining = dict(gaps)
    while True:
        try:
            remaining = data_class_link_gaps(client, stage, only=set(remaining),
                                             deadline=deadline)
        except LinkListingError as exc:
            unverifiable(exc)
            break
        left = deadline - time.monotonic()
        progress.detail(SRC, f"data class links: {len(remaining)} of {len(gaps)} repaired "
                             f"class(es) still unlinked ({max(0, int(left))}s left)")
        if not remaining or left <= 0:
            break
        time.sleep(min(PUBLISH_GATE_POLL_SECONDS, left))
    result["repaired"] = sorted(set(gaps) - set(remaining))
    result["still_missing"] = remaining
    if result["repaired"]:
        progress.detail(SRC, f"data class links repaired by re-import: "
                             f"{len(result['repaired'])} class(es)", "OK")
    for n, why in sorted(remaining.items()):
        progress.detail(SRC, f"data class links STILL missing: {n}: {why}", "FAIL")
    if result["publish_failed"]:
        progress.detail(SRC, f"{len(result['publish_failed'])} repair publish(es) failed: "
                             f"{', '.join(result['publish_failed'][:5])}", "WARN")
    return result


def run_stage(client: IKCClient, stage: Stage, *, do_import: bool, do_publish: bool,
             mode: str = "per-artifact",
             st: "progress.Step | None" = None) -> dict:
    """Import, publish and verify one stage. Returns a summary dict.

    `st` is the caller's step handle. It is used for the publish poll, which is
    the only part of a stage that can sit silent for a minute; everything else
    here reports per artifact as it goes.
    """
    if stage.bulk and mode != "bulk":
        mode = "bulk"
    progress.detail(SRC, f"{stage.label}  [mode={mode}]")
    progress.detail(SRC, f"depends on: {stage.depends_on}")

    summary = {"stage": stage.key, "imported": None, "published": None,
               "drafts_left": None, "published_total": None, "failures": []}
    # A draft the listing gives no category for is ours only by a CSV name.
    client.own_names[stage.artifact_type] = {_norm_name(n) for n in csv_artifact_names(stage)}

    if not stage.csv_path.exists():
        msg = f"CSV not found: {stage.csv_path.relative_to(ROOT)}"
        if stage.optional:
            if st is not None:
                st.skip(msg)
            else:
                progress.detail(SRC, msg, "SKIP")
            summary["failures"].append(f"skipped: {msg}")
            return summary
        raise IKCError(msg)

    # --- import ---
    if do_import:
        if not client.import_supported(stage.artifact_type):
            msg = (f"artifact type '{stage.artifact_type}' is not served by "
                   f"{ARTIFACT_TYPES_PATH} on this instance — CSV import unavailable")
            if stage.optional:
                if st is not None:
                    st.skip(msg)
                else:
                    progress.detail(SRC, msg, "SKIP")
                summary["failures"].append(f"skipped: {msg}")
                return summary
            raise IKCError(msg)

        if mode == "bulk":
            progress.detail(SRC, f"import {stage.csv_path.name} (merge_option=all)")
            body = client.import_csv(stage.artifact_type, stage.csv_path)
            created = body.get("created_count", body.get("total_count"))
            failed = body.get("failed_count", 0)
            summary["imported"] = created
            progress.detail(SRC, f"created={created} failed={failed}",
                            "WARN" if failed else "OK")
            for err in (body.get("errors") or body.get("failed_artifacts") or [])[:8]:
                progress.detail(SRC, json.dumps(err)[:300], "WARN")
                summary["failures"].append(f"import: {json.dumps(err)[:200]}")
        else:
            artifacts = split_csv_by_artifact(stage.csv_path)
            progress.detail(SRC, f"import + publish {len(artifacts)} artifact(s) "
                                 f"from {stage.csv_path.name}, one at a time")
            created = 0
            for n, (label, data) in enumerate(artifacts, 1):
                if st is not None:
                    # One tick per artifact: on a 100-artifact CSV this is the
                    # only thing that says whether the run is at row 3 or row 90.
                    st.tick(f"{n}/{len(artifacts)} {label[:40]}")
                try:
                    body = client.import_csv_bytes(
                        stage.artifact_type, f"{stage.artifact_type}.csv", data,
                    )
                except IKCError as exc:
                    progress.detail(SRC, f"{label} — {exc}", "FAIL")
                    summary["failures"].append(f"{label}: {exc}")
                    continue
                failed = body.get("failed_count", 0) or 0
                if failed:
                    for err in (body.get("errors") or body.get("failed_artifacts") or [])[:3]:
                        progress.detail(SRC, f"{label} — {json.dumps(err)[:300]}",
                                        "FAIL")
                        summary["failures"].append(f"{label}: {json.dumps(err)[:200]}")
                    continue
                created += 1
                if do_publish:
                    # Publish this one artifact now, before the next artifact in
                    # the file (which may reference it by name) gets imported.
                    ok, detail = _publish_by_name(client, stage.artifact_type, label)
                    progress.detail(SRC, f"{label} — imported + {detail}",
                                    "OK" if ok else "FAIL")
                    if not ok:
                        summary["failures"].append(f"{label}: {detail}")
                else:
                    progress.detail(SRC, f"{label} — imported (left in draft, "
                                         f"--no-publish)", "OK")
            summary["imported"] = created

    # --- publish ---
    # In per-artifact mode each artifact was already published right after its
    # own import, above — UNLESS this is --publish-only (do_import is False),
    # in which case there is nothing to do inline and this is the only publish
    # pass, same as bulk mode.
    if do_publish and (mode == "bulk" or not do_import):
        progress.detail(SRC, "publish drafts")
        published, total, failures = client.publish_all_drafts(stage.artifact_type)
        summary["published"] = published
        summary["failures"].extend(failures)

        left, all_count = client.wait_until_published(stage.artifact_type, st=st)
        summary["drafts_left"] = left
        if left:
            summary["failures"].append(
                f"{left} artifact(s) still in draft after publishing — the next "
                f"stage will fail to resolve references to them"
            )
            progress.detail(SRC, f"{left} still in draft", "WARN")
        else:
            progress.detail(SRC, f"all drafts cleared ({all_count} artifact(s) of "
                                 f"this type)", "OK")
    elif do_publish and mode == "per-artifact":
        left, all_count = client.wait_until_published(stage.artifact_type, st=st)
        summary["drafts_left"] = left
        summary["published"] = summary["imported"]
        if left:
            summary["failures"].append(
                f"{left} artifact(s) still in draft after publishing — the next "
                f"stage will fail to resolve references to them"
            )
            progress.detail(SRC, f"{left} still in draft", "WARN")

    # --- verify ---
    published_rows = client.search_published(stage.artifact_type, limit=1000)
    summary["published_total"] = len(published_rows)
    wanted = csv_artifact_names(stage)
    search_names = {_norm_name(client.name_of(r)) for r in published_rows}
    chk = check_stage_published(client, stage, wanted, search_names) if wanted else None
    gated = bool(chk and do_publish and not client.dry_run and stage.key in GATE_STAGES)
    if gated and (chk["mode"] != "api" or chk["missing"]):
        chk = wait_stage_confirmed(client, stage, wanted, search_names, chk, st=st)
        if chk["mode"] != "api":
            # The search index lags; it never decides a gate. Unverifiable = stop.
            summary["gate_failed"] = True
            msg = (f"'{stage.artifact_type}' cannot be verified: the artifact API could "
                   f"not be read within the wait budget")
            progress.detail(SRC, f"verify: {msg}", "FAIL")
            summary["failures"].append(msg)
        elif chk["missing"]:
            summary["gate_failed"] = True
    if gated and chk["mode"] != "api":
        pass                                   # gate failure already reported above
    elif chk is None or chk["mode"] == "search":
        progress.detail(SRC, f"verify: artifact API cannot list "
                             f"'{stage.artifact_type}'; search index shows "
                             f"{len(published_rows)} published", "OK")
    else:
        if chk["missing"]:
            msg = (f"{len(chk['missing'])} of {len(wanted)} '{stage.artifact_type}' "
                   f"artifact(s) are NOT published per the artifact API: "
                   f"{', '.join(chk['missing'][:5])}")
            progress.detail(SRC, f"verify: {msg}", "FAIL")
            summary["failures"].append(msg)
        elif chk["unconfirmable"]:
            progress.detail(SRC, f"verify: {chk['api_count']}/{len(wanted)} "
                                 f"'{stage.artifact_type}' confirmed PUBLISHED via the "
                                 f"parent_category chain; not confirmable (nothing "
                                 f"below them yet): {', '.join(chk['unconfirmable'][:5])}",
                            "INFO")
        else:
            progress.detail(SRC, f"verify: all {len(wanted)} expected "
                                 f"'{stage.artifact_type}' artifact(s) are PUBLISHED "
                                 f"(artifact API)", "OK")
        if chk["lag"] and not chk["missing"]:
            note = (f"warn: '{stage.artifact_type}': {chk['api_count']} PUBLISHED per "
                    f"the artifact API but {len(chk['lag'])} of them missing from "
                    f"the search index (/v3/search). The artifacts exist, but UI "
                    f"lists and search are built from that index and look incomplete "
                    f"until governance search indexing catches up")
            progress.detail(SRC, f"verify: {note[6:]}", "INFO")
            summary["index_lag"] = len(chk["lag"])

    return summary


def run_reference_values(client: IKCClient) -> None:
    """Attach values to the reference data sets, once the sets are published."""
    sets = load_reference_sets()
    if not sets:
        progress.detail(SRC, "no 05_reference_data_sets.csv - this repo has no reference data", "INFO")
        return
    for name, values in sets:
        progress.detail(SRC, f"{name}: {len(values)} value(s) from CSV")
        if client.dry_run:
            progress.detail(SRC, f"would attach {len(values)} value(s)", "DRY")
            continue
        # Resolve the published set by name, then post its values.
        match = next((r for r in client.search_published("reference_data_set")
                      if client.name_of(r) == name), None)
        if not match:
            progress.detail(SRC, f"'{name}' is not published yet", "SKIP")
            continue
        aid = client.artifact_id_of(match)
        resp = client._request(
            "POST", f"{REFERENCE_DATA_PATH}/{aid}/values", write=True,
            json={"values": values}, headers={"Content-Type": "application/json"},
        )
        if resp is not None and resp.status_code < 400:
            progress.detail(SRC, f"{len(values)} value(s) attached", "OK")
        else:
            progress.detail(SRC, client.describe_error(resp), "FAIL")


def run_data_protection_rules(client: IKCClient, *, native_path: Path | None = None) -> dict:
    """Create the enforcement rules that actually mask data.

    06_rules.csv only documents the policy in the glossary. Enforcement lives in
    a data protection rule, which has a JSON body rather than a CSV row, so it is
    driven from 06_data_protection_rules.json (or a pre-built native payload
    passed with --dpr-native).
    """
    summary = {"stage": "data_protection_rules", "imported": None, "published": None,
               "drafts_left": None, "published_total": None, "failures": []}
    progress.detail(SRC, "enforcement rules (the actual masking)")
    progress.detail(SRC, "depends on: published data classes + terms; the rule "
                         "references them by name")

    if native_path is not None:
        if not native_path.exists():
            summary["failures"].append(f"--dpr-native file not found: {native_path}")
            progress.detail(SRC, f"not found: {native_path}", "FAIL")
            return summary
        payload = json.loads(native_path.read_text())
        rules = payload if isinstance(payload, list) else [payload]
        progress.detail(SRC, f"using pre-built native payload(s) from "
                             f"{native_path.name} — no DSL transform")
        dsl_rules = []
    else:
        if not DPR_JSON.exists():
            summary["failures"].append(f"skipped: {DPR_JSON.name} not found")
            progress.detail(SRC, f"{DPR_JSON.name} not found", "SKIP")
            return summary
        dsl_rules = json.loads(DPR_JSON.read_text()).get("rules", [])
        rules = []
        if not dsl_rules:
            summary["failures"].append(f"skipped: no rules defined in {DPR_JSON.name}")
            progress.detail(SRC, f"no rules in {DPR_JSON.name}", "SKIP")
            return summary

    existing = {client.dpr_name_of(r) for r in client.dpr_list()}
    if existing:
        progress.detail(SRC, f"{len(existing)} data protection rule(s) already on "
                             f"this instance")

    created = 0
    for dsl in dsl_rules:
        name = dsl.get("name", "<unnamed>")
        if name in existing:
            progress.detail(SRC, f"{name} — already exists, left untouched", "OK")
            created += 1
            continue
        native = client.dpr_transform(dsl)
        if native is None:
            # The DSL transform (POST /v4/enforcement-transform/utility/json_to_rule)
            # is unavailable on this instance (confirmed live: HTTP 405 WDPPS9010E —
            # a real platform gap, not a bug here). But POST /v3/enforcement/rules
            # itself accepts the friendly DSL shape verbatim on this CPD 5.3 build —
            # confirmed live: a probe rule created with 201 using exactly the DSL
            # shape from 06_data_protection_rules.json, no transform step needed.
            # So: skip the transform, POST the DSL as-is.
            progress.detail(SRC, "transform endpoint unavailable — POSTing the DSL "
                                 "directly instead (confirmed native on this "
                                 "instance, no transform needed).")
            native = dsl
        rules.append(native)

    for payload in rules:
        name = client.dpr_name_of(payload) or "<unnamed>"
        ok, detail = client.dpr_create(payload)
        if ok:
            created += 1
            progress.detail(SRC, f"created {name} ({detail})", "OK")
        else:
            progress.detail(SRC, f"{name}: {detail}", "FAIL")
            summary["failures"].append(f"{name}: {detail}")

    summary["imported"] = created
    if not client.dry_run:
        live = client.dpr_list()
        summary["published_total"] = len(live)
        progress.detail(SRC, f"verify: {len(live)} data protection rule(s) now "
                             f"defined", "OK")
    return summary


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

# Reverse of the creation order: nothing may be removed while something that
# references it is still live.
DELETE_ORDER = ["rule", "data_class", "glossary_term", "classification", "category"]
PARALLEL_DROP_TYPES = {"data_class", "glossary_term"}


# IKC names the blocker in the refusal, e.g.
#   ... but there exists a DRAFT relationship "parent_category" from
#       rule:6028f089-4f01-4bd7-8fe3-977cfd02b3dc.
# That is more reliable than enumerating drafts: this cluster's
# /v3/governance_artifact_types/{type} listing is intermittent — the same call
# returns one draft and then none, seconds apart — so a plan built from it can
# silently miss the very artifact that is blocking the delete.
_BLOCKER_RE = re.compile(
    r'relationship\s+\\?"?[a-z_]+\\?"?\s+from\s+([a-z_]+):([0-9a-f-]{36})')


def _blockers_in(message: str) -> "list[tuple[str, str]]":
    """[(artifact_type, artifact_id)] named as blocking a delete."""
    return [(t, i) for t, i in _BLOCKER_RE.findall(message or "")]


def _parent_category_id(item: dict) -> "str | None":
    """The category an artifact lives in, across both shapes IKC returns.

    A PUBLISHED artifact comes back from /v3/search nested:
        {"categories": {"primary_category_id": "..."}}
    A DRAFT comes back from /v3/governance_artifact_types/{type} flat, with no
    'categories' object at all and the parent under its own key:
        {"parent_category": {"artifact_id": "...", "name": "Fertigung"}}
    Reading only the first shape silently drops every draft from the deletion
    plan — and a draft still blocks its parent category from being deleted.
    """
    cats = item.get("categories") or {}
    if isinstance(cats, dict) and cats.get("primary_category_id"):
        return cats["primary_category_id"]
    parent = item.get("parent_category") or {}
    if isinstance(parent, dict):
        return parent.get("artifact_id")
    return None


def root_absent_verified(api, root_name: str) -> "tuple[bool, str]":
    """Confirm against the artifact API that no root category `root_name` exists.

    Called only after /v3/search answered and showed no such root. Two
    independent reads have to agree before that is believed:
      published  published_names_via_api('category') — GET /v3/categories,
                 or the parent_category walk when that is 403 (it is on this
                 cluster); a walk that could read its listings but found
                 nothing is a real empty set, not "unknown"
      draft      list_artifacts('category') — the drafts listing — must be
                 readable and hold no draft named `root_name`
    Returns (clean, message).
    """
    names = api.published_names_via_api("category")
    if names is None and getattr(api, "last_walk_ok", False):
        names = set()
    if names is None:
        return False, ("no root in /v3/search, and the artifact API could not "
                       "confirm it — reported as unverified, not clean")
    if _norm_name(root_name) in {_norm_name(n) for n in names}:
        return False, (f"root '{root_name}' exists but /v3/search does not show it — "
                       f"the search index is stale or broken; retry, or recycle "
                       f"wkc-search (drop its old indices first)")
    drafts = api.list_artifacts("category", limit=1000)
    if not getattr(api, "last_list_ok", True):
        return False, ("no published root, but the category drafts cannot be "
                       "listed — reported as unverified, not clean")
    if any(api.is_draft(d) and _norm_name(api.name_of(d)) == _norm_name(root_name)
           for d in drafts):
        return False, (f"root '{root_name}' exists only as an unpublished draft — "
                       f"publish or discard it (bin/demo governance --publish-only), "
                       f"then drop again")
    return True, f"no root category '{root_name}' (search + artifact API agree) — already clean"


def drop_scope(api, root_name: str, dry_run: bool, drop_workers: int = 1,
               st: "progress.Step | None" = None) -> int:
    """Delete every governance artifact belonging to one category root.

    Scope is resolved by category ID, never by name and never by artifact-name
    prefix. That protects the two things sharing this instance: IBM's ~165
    built-in data classes (which sit in '[uncategorized]') and the Retail
    Medallion Lakehouse demo, whose categories hang off a different root and
    include its own category also called 'Data Governance'.
    """
    root, scope = api.category_scope(root_name)
    if not root:
        # No root in the search index is "clean" only when the database agrees:
        # the index can be empty because wkc-search lost it, and a root left as
        # an unpublished draft by an interrupted run is never in it at all.
        if getattr(api, "last_scope_roots", None) != 0:
            return 1
        clean, why = root_absent_verified(api, root_name)
        progress.detail(SRC, why, "OK" if clean else "FAIL")
        return 0 if clean else 1
    progress.detail(SRC, f"scope: category root '{root_name}' ({root})")
    for cid, nm in sorted(scope.items(), key=lambda kv: kv[1]):
        progress.detail(SRC, f"in scope: {nm}  ({cid})")

    # Published artifacts AND drafts. A draft left behind by an interrupted run
    # does not appear in search_published, but IKC still counts it as a live
    # reference: a category cannot be deleted while a DRAFT rule names it as
    # parent, which is exactly how a rebuild gets wedged.
    planned, seen = [], set()
    for artifact_type in DELETE_ORDER:
        rows = list(api.search_published(artifact_type, limit=1000))
        drafts = [d for d in api.list_artifacts(artifact_type, limit=1000)
                  if api.is_draft(d)]
        for r in rows + drafts:
            aid = r.get("artifact_id") or api.artifact_id_of(r)
            nm = (r.get("metadata", {}) or {}).get("name") or api.name_of(r)
            if not aid or (artifact_type, aid) in seen:
                continue
            if artifact_type == "category":
                in_scope = aid in scope
            else:
                in_scope = _parent_category_id(r) in scope
            if in_scope:
                seen.add((artifact_type, aid))
                # Carry the owning category so the delete can report progress by
                # domain — a drop of ~200 artifacts is otherwise several silent
                # minutes with no sign it is doing anything.
                cat = scope.get(aid) if artifact_type == "category" else \
                    scope.get(_parent_category_id(r), "")
                planned.append((artifact_type, aid, nm, cat or "—"))

    if not planned:
        progress.detail(SRC, "nothing in scope — already clean.", "OK")
        return 0

    progress.detail(SRC, f"{len(planned)} artifact(s) in scope:")
    for artifact_type in DELETE_ORDER:
        names = sorted(n for t, _, n, _c in planned if t == artifact_type)
        if names:
            progress.detail(SRC, f"{artifact_type:16s} {len(names):3d}  "
                                 f"{', '.join(names[:6])}"
                                 f"{' ...' if len(names) > 6 else ''}")

    failures = 0
    failed: set[tuple[str, str]] = set()
    done = 0
    for artifact_type in DELETE_ORDER:
        batch = [(t, a, n, c) for t, a, n, c in planned if t == artifact_type]
        if not batch:
            continue
        if artifact_type != "category":
            # Group by domain for readable progress. Safe for everything except
            # categories, whose order is load-bearing (children before root).
            batch.sort(key=lambda b: (b[3], b[2]))
        if artifact_type == "category":
            # A category cannot be removed while it still has a subcategory, so
            # take the children before the root. `scope` is keyed by id and the
            # root is the only entry with no parent inside it.
            batch.sort(key=lambda b: (1 if b[1] == root else 0, b[3], b[2]))
        progress.detail(SRC, f"removing {len(batch)} {artifact_type}(s)")
        total = len(batch)

        if (drop_workers > 1 and not dry_run
                and artifact_type in PARALLEL_DROP_TYPES):
            workers = min(drop_workers, total)
            progress.detail(SRC, f"parallel delete enabled for {artifact_type}: "
                                 f"{workers} worker(s)")

            def delete_one(item: tuple[str, str, str, str]) -> tuple[str, str, str, bool, str]:
                _t, aid_, nm_, cat_ = item
                local_api = api.clone()
                ok_ = local_api.delete_artifact(artifact_type, aid_, nm_)
                return aid_, nm_, cat_, ok_, local_api.last_delete_error

            with ThreadPoolExecutor(max_workers=workers) as pool:
                future_to_item = {pool.submit(delete_one, item): item for item in batch}
                for idx, future in enumerate(as_completed(future_to_item), 1):
                    _t, aid, nm, cat = future_to_item[future]
                    try:
                        _aid, nm, cat, ok, detail = future.result()
                    except Exception as exc:  # pragma: no cover - defensive guard
                        ok = False
                        detail = f"{type(exc).__name__}: {exc}"
                    if not ok:
                        failed.add((artifact_type, aid))
                        if detail:
                            progress.detail(SRC, f"{nm}: {detail}", "FAIL")
                    done += 1
                    if st is not None:
                        st.tick(f"{done}/{len(planned)} {nm[:36]}")
                    progress.detail(SRC, f"[{idx:3d}/{total}] {nm[:52]:52}",
                                    "OK" if ok else "FAIL")
            continue

        current_domain = None
        # Iterate `batch` AS SORTED ABOVE. Re-sorting here by domain looked
        # tidier and moved the root category ahead of its children, which is
        # exactly the order that wedges the delete.
        for idx, (_, aid, nm, cat) in enumerate(batch, 1):
            if cat != current_domain:
                current_domain = cat
                n_in = sum(1 for b in batch if b[3] == cat)
                progress.detail(SRC, f"── {cat}  ({n_in})")
            ok = api.delete_artifact(artifact_type, aid, nm)
            if not ok:
                failed.add((artifact_type, aid))
            done += 1
            if st is not None:
                # A drop of ~200 artifacts is several minutes; without this the
                # only sign of life is the per-artifact line, which says nothing
                # about how far through the whole scope the run is.
                st.tick(f"{done}/{len(planned)} {nm[:36]}")
            progress.detail(SRC, f"[{idx:3d}/{total}] {nm[:52]:52}",
                            "OK" if ok else "FAIL")
    # Second pass: a category refusal names the artifact holding it. Delete that
    # and retry — usually a draft the listing never showed us.
    if failed:
        stuck = [(t, a, n) for t, a, n, _c in planned if t == "category"]
        for round_no in range(3):
            retried = 0
            for _, aid, nm in stuck:
                # No existence pre-check: a category has no /versions
                # sub-resource, so probing it always 404s and would skip every
                # category. Attempt the delete — a second delete of something
                # already gone is harmless.
                api.last_delete_error = ""
                if api.delete_artifact("category", aid, nm):
                    # only clears THIS artifact's failure, never someone else's
                    failed.discard(("category", aid))
                    retried += 1
                    continue
                for btype, bid in _blockers_in(api.last_delete_error):
                    progress.detail(SRC, f"unwedging: {btype} {bid} blocks '{nm}'",
                                    "WARN")
                    if api.delete_artifact(btype, bid, f"{btype} blocking {nm}"):
                        retried += 1
            if retried == 0:
                break

    failures = len(failed)

    progress.detail(SRC, f"drop complete — {len(planned) - failures} removed, "
                         f"{failures} failed.", "WARN" if failures else "OK")

    # Read it back. A delete here is workflow-governed: DELETE on a published
    # version answers 2xx having only created a delete DRAFT, and the artifact
    # is still live until that draft is approved. Counting successful DELETEs
    # therefore reports a clean drop over a glossary that is still there.
    if not dry_run:
        def _read_back():
            """({type: [names still published]}, [types whose read failed])."""
            left, bad = {}, []
            for artifact_type in DELETE_ORDER:
                rows = list(api.search_published(artifact_type, limit=1000))
                if not api.last_search_ok:
                    bad.append(artifact_type)
                    continue
                # Names are not unique on a shared cluster. This instance can have
                # several categories called "Data Governance" under different demo
                # roots, so verify the exact artifact IDs we planned to delete.
                wanted = {p_[1] for p_ in planned if p_[0] == artifact_type}
                mine = [api.name_of(r) for r in rows
                        if (r.get("artifact_id") or api.artifact_id_of(r)) in wanted]
                if mine:
                    left[artifact_type] = mine
            return left, bad

        # The delete approval is asynchronous and /v3/search follows it with a lag, so a
        # read-back taken seconds after the last delete can still list artifacts that are
        # already gone (seen: 2 categories 3 s after the last delete, none a minute later).
        # Poll until the wall-clock deadline instead of failing on the first read; only
        # what is STILL listed at the deadline is a failure.
        deadline = time.monotonic() + min(publish_wait_budget(), DROP_VERIFY_MAX_SECONDS)
        remaining, unreadable = _read_back()
        while (remaining or unreadable) and time.monotonic() < deadline:
            progress.detail(SRC, "read-back still lists "
                                 + ", ".join(f"{len(v)} {k}" for k, v in remaining.items())
                                 + (f"; unreadable: {', '.join(unreadable)}" if unreadable else "")
                                 + f" - re-checking ({int(deadline - time.monotonic())}s left)")
            time.sleep(PUBLISH_GATE_POLL_SECONDS)
            remaining, unreadable = _read_back()
        if unreadable:
            # Not a pass: an unanswered read-back proves nothing either way.
            progress.detail(SRC, f"read-back unavailable for {', '.join(unreadable)} "
                                 f"(/v3/search failed) — the drop is unverified", "FAIL")
            return 1
        if remaining:
            progress.detail(SRC, "still published after the drop:", "FAIL")
            for t, names in remaining.items():
                progress.detail(SRC, f"{t}: {len(names)}  e.g. "
                                     f"{', '.join(names[:5])}", "FAIL")
            progress.detail(SRC, "A 2xx DELETE only creates a delete draft — the "
                                 "approval did not go through. Re-run: "
                                 "bin/demo governance --drop-only", "FAIL")
            return 1
        progress.detail(SRC, "verified: none of the dropped artifacts is still "
                             "published", "OK")
    return 1 if failures else 0


def verify_csvs_published(client, stages,
                          st: "progress.Step | None" = None) -> int:
    """Every NAME in every stage CSV must be published. Returns 0 or 1.

    The plain published/draft counts are INSTANCE-WIDE — this cluster also hosts
    the Retail demo, so "200 data classes" says nothing about whether this
    project's 77 landed. An import that dies half way therefore leaves a
    plausible-looking total, no error, and a glossary that silently does not
    match the CSVs. This is the check that catches it.
    """
    rc = 0
    index_lagging = False   # set once an API-verified type is missing from the index
    progress.detail(SRC, "every artifact in the CSVs is published (per-name check)")
    for stage in stages:
        wanted = csv_artifact_names(stage)
        if not wanted:
            continue
        if st is not None:
            st.tick(stage.artifact_type)
        # limit must exceed the instance-wide total or the page truncates and
        # every unlisted artifact looks missing.
        search_names = {_norm_name(n) for n in
                        (client.name_of(r) for r in
                         client.search_published(stage.artifact_type, limit=1000))
                        if n}
        chk = check_stage_published(client, stage, wanted, search_names)
        missing = sorted(chk["missing"])
        if chk["lag"]:
            index_lagging = True
        if missing and chk["mode"] != "api" and index_lagging:
            # No direct list exists for this type (rules) and the search index is
            # demonstrably behind (other types are published per the API but absent
            # from it), so "not in the index" proves nothing. Warn, don't fail.
            progress.detail(SRC, f"warn: {len(missing)} '{stage.artifact_type}' "
                                 f"artifact(s) cannot be confirmed — no direct list "
                                 f"endpoint and the search index is lagging; the import "
                                 f"stage already reported them published. Re-check with "
                                 f"--verify-only once indexing catches up", "WARN")
            continue
        src = "artifact API" if chk["mode"] == "api" else "search index"
        progress.detail(SRC, f"{stage.artifact_type:20s} "
                             f"{len(wanted) - len(missing) - len(chk['unconfirmable']):3d}"
                             f"/{len(wanted):3d} published ({src})",
                        "OK" if not missing else "FAIL")
        if chk["unconfirmable"]:
            progress.detail(SRC, f"{len(chk['unconfirmable'])} not confirmable "
                                 f"(GET /v3/categories is 403 and nothing sits below "
                                 f"them): {', '.join(chk['unconfirmable'][:5])}", "INFO")
        if chk["lag"] and not missing:
            progress.detail(SRC, f"{len(chk['lag'])} '{stage.artifact_type}' "
                                 f"artifact(s) PUBLISHED per the artifact API but absent "
                                 f"from the search index - UI lists/search look "
                                 f"incomplete until indexing catches up", "INFO")
        for n in missing[:20]:
            progress.detail(SRC, f"missing: {n}", "FAIL")
        if len(missing) > 20:
            progress.detail(SRC, f"… and {len(missing) - 20} more", "FAIL")
        if missing:
            rc = 1
    if rc:
        progress.detail(SRC, "the glossary on the cluster does not match the CSVs. "
                             "Re-run:  bin/demo governance --stage <name>", "FAIL")
    else:
        progress.detail(SRC, "cluster matches the CSVs.", "OK")
    return rc


def _norm_name(name: str) -> str:
    """Compare artifact names the way IKC does: case- and whitespace-insensitive."""
    return " ".join((name or "").split()).casefold()


def csv_artifact_names(stage: "Stage") -> list[str]:
    """Every artifact NAME the stage's CSV declares.

    Continuation rows (multi-value tags / related terms) carry an empty Name and
    are not separate artifacts, so they are skipped — counting them would make a
    complete import look short.
    """
    path = stage.csv_path   # a property, not a method
    if not path.is_file():
        return []
    names, seen = [], set()
    with path.open(newline="", encoding="utf-8-sig") as fh:
        for row in csv.DictReader(fh):
            name = (row.get("Name") or "").strip()
            if not name or name in seen:
                continue
            seen.add(name)
            names.append(name)
    return names


def existing_file(value: str) -> str:
    """argparse type for a path that must already be readable.

    A missing --env-file or --dpr-native is otherwise discovered after the
    authentication round trip, or — worse for --dpr-native — after the whole
    glossary has been rebuilt, since the rules stage runs last.
    """
    path = Path(value).expanduser()
    if not path.is_file():
        raise argparse.ArgumentTypeError(f"no such file: {path}")
    return str(path)


def writable_path(value: str) -> str:
    """argparse type for a path this script is going to write.

    Only the parent directory has to exist; the file itself is created. Checking
    here means a typo in a directory name fails before the rules are read off
    the cluster rather than after.
    """
    path = Path(value).expanduser()
    if not path.parent.is_dir():
        raise argparse.ArgumentTypeError(f"no such directory: {path.parent}")
    return str(path)


def build_plan(args, stages: list["Stage"]) -> list[str]:
    """The numbered steps this invocation will run, in order.

    Decided up front, before any of them starts, so "[4/9]" means the same thing
    at the beginning of a run as at the end. A plan grown as it goes renumbers
    itself halfway through and makes two runs of the same command impossible to
    compare — which is the whole point of printing an index.

    Every mode that returns early gets its own short plan rather than being
    numbered against the full chain it is not going to run.
    """
    if args.dpr_dump_existing:
        return ["authenticate", "dump rules"]

    plan = ["authenticate"]
    # The order below mirrors main()'s branches exactly. It has to: a label
    # main() reaches that is not in the plan has no number to print, and
    # `--drop --verify-only` drops before it reports.
    if args.drop or args.drop_only:
        plan.append("drop")
    if args.drop_only:
        return plan
    if args.verify_only:
        return plan + ["inventory", "verify"]
    plan += [stage.key for stage in stages]
    if any(s.key == "reference_data" for s in stages) and not args.no_publish:
        plan.append("reference values")
    if any(s.key == "rules" for s in stages) and not args.skip_dpr:
        plan.append("data protection rules")
    if share_wanted(args, stages):
        plan.append("share categories")
    if not args.dry_run:
        plan.append("verify")
    return plan


def main() -> int:
    """Build the governance model, one artifact type at a time, in order.

    The order is a dependency chain, not a preference: a data class resolves its
    Related Terms only against a term that is already PUBLISHED, so each stage
    publishes before the next one imports. That is why this exists at all
    instead of six CSV uploads in the UI.

    Exit codes are unchanged by the progress instrumentation: 0 when every
    requested stage imported, published and verified per name against the CSVs,
    1 for an import error, an unpublished draft, a failed drop or a glossary
    that does not match the CSVs, and 0 for any dry run. IBM's error codes are
    surfaced verbatim because they are the only actionable part of a rejection.
    """
    parser = argparse.ArgumentParser(
        description="Provision the Medallion Lakehouse governance model into "
                    "IBM Knowledge Catalog on CPD 5.3, in dependency order.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--stage", action="append", choices=[s.key for s in STAGES],
                        help="Run only this stage (repeatable). Default: all stages in order.")
    parser.add_argument("--mode", choices=["per-artifact", "bulk"], default="per-artifact",
                        help="per-artifact (default): split each CSV and import+publish one "
                             "artifact at a time, for precise error attribution. bulk: one "
                             "CSV import per artifact type, then publish everything it created.")
    parser.add_argument("--auth", choices=["auto", "token", "api-key", "password"], default="auto",
                        help="Credential to use (default: auto — mint a fresh token from "
                             "WXD_CPD_PASSWORD, then WXD_API_KEY; stored bearer token last).")
    parser.add_argument("--save-api-key", action="store_true",
                        help="Deprecated, does nothing: rotating the API key is "
                             "bin/demo setup --rotate-api-key.")
    parser.add_argument("--drop", action="store_true",
                        help="Delete every governance artifact under the --drop-root "
                             "category before provisioning. Scoped by category ID, so "
                             "IBM built-in data classes and any other demo sharing the "
                             "instance are never touched. Combine with --dry-run first.")
    parser.add_argument("--drop-only", action="store_true",
                        help="Delete the artifacts under --drop-root and stop, without "
                             "re-importing anything.")
    parser.add_argument("--drop-root",
                        default=None,
                        metavar="NAME",
                        type=str,
                        help="Root category whose subtree --drop removes "
                             "(default: DEMO_GOVERNANCE_ROOT, otherwise the first "
                             "top-level category in 01_categories.csv, otherwise "
                             "DEMO_NAME or 'Medallion Lakehouse').")
    parser.add_argument("--drop-workers", type=int, default=1, metavar="N",
                        help="Parallel delete workers for independent data classes and "
                             "business terms. Default: 1, the original sequential mode. "
                             "Use a small value such as 4 on the demo cluster.")
    parser.add_argument("--dry-run", action="store_true",
                        help="Show every write that would happen, without performing it.")
    parser.add_argument("--yes", "-y", action="store_true",
                        help="Skip the confirmation prompt that --drop / --drop-only "
                             "otherwise require (for CI and bin/demo reset).")
    parser.add_argument("--confirm-delete-all", dest="yes", action="store_true",
                        help="Explicit alias for --yes.")
    parser.add_argument("--no-publish", action="store_true",
                        help="Import only, leave artifacts in draft.")
    parser.add_argument("--publish-only", action="store_true",
                        help="Publish existing drafts without re-importing.")
    parser.add_argument("--verify-only", action="store_true",
                        help="Read-only: report what is published per artifact type.")
    parser.add_argument("--no-share-categories", action="store_true",
                        help="do not add the ALLUSERS group as viewer on each category "
                             "after import (endpoint [unverified] on this cluster)")
    parser.add_argument("--keep-going", action="store_true",
                        help="Continue to the next stage after one fails, instead of stopping "
                             "(later stages that reference the failed one will likely also fail). "
                             "The publish gate (categories, classifications, terms not confirmed "
                             "PUBLISHED, or the artifact API unreadable) still stops the run.")
    parser.add_argument("--skip-dpr", action="store_true",
                        help="Do not create the data protection (masking) rules.")
    parser.add_argument("--dpr-native", metavar="PATH", type=existing_file,
                        help="Skip the DSL transform and POST this pre-built native "
                             "enforcement payload (object or array) verbatim.")
    parser.add_argument("--dpr-dump-existing", metavar="PATH", type=writable_path,
                        help="Write the instance's current data protection rules to "
                             "PATH as JSON and exit — the way to capture the native "
                             "body shape from a rule built once in the UI.")
    parser.add_argument("--env-file", default=str(ENV_FILE), type=existing_file,
                        help="Path to .env (default: repo root .env).")
    parser.add_argument("-v", "--verbose", action="store_true",
                        help="Log every HTTP request and response status.")
    args = parser.parse_args()

    if args.no_publish and args.publish_only:
        raise SystemExit("--no-publish and --publish-only are mutually exclusive.")
    if args.drop_workers < 1:
        raise SystemExit("--drop-workers must be >= 1.")

    env_path = Path(args.env_file).expanduser()
    if not env_path.exists():
        raise SystemExit(f".env not found at {env_path}\n  cp .env.example .env && chmod 600 .env  then fill it in (or: bin/demo setup).")
    load_dotenv(env_path)

    if not args.drop_root:
        args.drop_root = (
            os.getenv("DEMO_GOVERNANCE_ROOT", "").strip()
            or governance_root_from_csv()
            or os.getenv("DEMO_NAME", "").strip()
            or "Medallion Lakehouse"
        )

    cpd_host = _env("WXD_CPD_HOST")
    auth_url = os.getenv("WXD_CPD_AUTH_URL", "").strip() or f"https://{cpd_host}{AUTHORIZE_PATH}"
    username = _env("WXD_CPD_USERNAME", "cpadmin")
    verify = _ssl_verify()

    # Fail here, not 100 artifacts into a half-hour run. WXD_SSL_VERIFY points at
    # a generated file (certs/watsonxdata-ca.pem) that bin/demo reset removes, so
    # a missing bundle is a normal state to land in — and requests only notices
    # on the first call that uses it, which may be minutes and one completed
    # delete phase later.
    if isinstance(verify, str) and not Path(verify).exists():
        raise SystemExit(
            f"WXD_SSL_VERIFY points at a CA bundle that does not exist:\n"
            f"    {verify}\n"
            f"  It is generated, not committed. Recreate it with:\n"
            f"    .venv/bin/python scripts/setup/prepare_env.py\n"
            f"  or run  bin/demo setup.  To skip verification instead, set "
            f"WXD_SSL_VERIFY=false in .env."
        )

    stages = [STAGE_BY_KEY[k] for k in args.stage] if args.stage else list(STAGES)
    plan = build_plan(args, stages)

    def step(label: str) -> progress.Step:
        """This run's step for `label`, numbered against the whole plan.

        An unplanned label is reported without an index rather than raising:
        build_plan() and the branches below have to agree, and if they ever
        drift the run should lose a number, not die halfway through a rebuild.
        """
        index = plan.index(label) + 1 if label in plan else None
        return progress.step(SRC, label, index=index,
                             total=len(plan) if index else None)

    progress.banner("Medallion Lakehouse — IKC governance provisioning", [
        ("CPD host", cpd_host),
        ("User", username),
        ("CSV dir", IKC_DIR.relative_to(ROOT)),
        ("Import", args.mode),
        ("Steps", " -> ".join(plan)),
        ("Mode", "DRY-RUN (no writes)" if args.dry_run else "live"),
    ])

    # --- authenticate ---
    with step("authenticate"):
        token = resolve_token(
            auth_url=auth_url, cpd_host=cpd_host, username=username, verify=verify,
            env_path=env_path, method=args.auth, save_api_key=args.save_api_key,
        )
        client = IKCClient(cpd_host, token, verify, dry_run=args.dry_run,
                           verbose=args.verbose)
        # Publish, wait and draft counts act only under this root (scoped_drafts).
        client.governance_root = args.drop_root
        progress.detail(SRC, f"token {token[:12]}…  uid={client.uid}", "OK")
        if not client.uid:
            progress.detail(SRC, "could not decode uid from the token — publishing "
                                 "may be rejected because workflow tasks require "
                                 "an explicit assignee.", "WARN")

    # --- dump-existing short circuit ---
    if args.dpr_dump_existing:
        with step("dump rules"):
            dump_path = Path(args.dpr_dump_existing).expanduser()
            rules = client.dpr_list()
            dump_path.write_text(json.dumps(rules, indent=2))
            progress.detail(SRC, f"wrote {len(rules)} data protection rule(s) to "
                                 f"{dump_path}", "OK")
            progress.detail(SRC, "edit it down to the rule(s) you want, then replay "
                                 "with: python scripts/governance/provision_ikc.py "
                                 f"--stage rules --dpr-native {dump_path}")
        return 0

    # --- drop: remove the existing model before rebuilding it ---
    if (args.drop or args.drop_only) and not args.dry_run and not args.yes:
        # --drop removes published governance artifacts from a shared cluster.
        # They are not recoverable from this repo — the CSVs can be re-imported,
        # but artifact IDs, workflow history and any hand-edits are gone.
        print(f"\nThis deletes every governance artifact under '{args.drop_root}':")
        print("  categories, business terms, classifications, data classes and rules")
        print(f"  on {os.getenv('WXD_CPD_HOST', '(WXD_CPD_HOST unset)')}")
        print("\n  Preview it first with: --dry-run")
        if not sys.stdin.isatty():
            raise SystemExit(
                "\nRefusing to drop non-interactively without --yes "
                "(or --confirm-delete-all)."
            )
        if input("\n  Type DELETE to proceed (anything else aborts): ").strip() != "DELETE":
            raise SystemExit("\nAborted — nothing was deleted.")

    if args.drop or args.drop_only:
        with step("drop") as st:
            progress.detail(SRC, f"dropping artifacts under category root "
                                 f"'{args.drop_root}'")
            rc = drop_scope(client, args.drop_root, args.dry_run,
                            drop_workers=args.drop_workers, st=st)
            if rc:
                st.fail("some artifacts refused to be removed")
        if args.drop_only:
            return rc
        if rc:
            progress.detail(SRC, "drop reported failures — not continuing to "
                                 "import. Re-run with --drop-only -v to see which "
                                 "artifacts refused.", "FAIL")
            return rc

    # --- verify-only short circuit ---
    if args.verify_only:
        with step("inventory"):
            for stage in stages:
                rows = client.search_published(stage.artifact_type)
                client.own_names[stage.artifact_type] = {
                    _norm_name(n) for n in csv_artifact_names(stage)}
                drafts = client.scoped_drafts(stage.artifact_type, quiet=True)
                expected = csv_artifact_names(stage)
                api_names = client.published_names_via_api(stage.artifact_type)
                api_norm = {_norm_name(n) for n in api_names or ()}
                via_api = ("n/a" if api_names is None else
                           f"{sum(1 for n in expected if _norm_name(n) in api_norm)}"
                           f"/{len(expected)}")
                idx = {_norm_name(client.name_of(r)) for r in rows}
                lags = (api_names is not None and expected
                        and all(_norm_name(n) in api_norm for n in expected)
                        and not all(_norm_name(n) in idx for n in expected))
                progress.detail(SRC, f"{stage.artifact_type:20s} "
                                     f"published(api)={via_api:>7s}  "
                                     f"in-search-index={len(rows):3d}  "
                                     f"draft={len(drafts):3d}"
                                     + ("  <-- search index lags the artifact API"
                                        if lags else ""))
            dprs = client.dpr_list()
            progress.detail(SRC, f"{'data_protection_rule':20s} defined={len(dprs):3d}")
            for rule in dprs:
                progress.detail(SRC, f"- {client.dpr_name_of(rule)}")

        with step("verify") as st:
            rc = verify_csvs_published(client, stages, st=st)
            if rc:
                st.fail("the cluster does not match the CSVs")
        return rc

    # --- run stages ---
    summaries = []
    for stage in stages:
        st = step(stage.key).start()
        try:
            result = run_stage(
                client, stage,
                do_import=not args.publish_only,
                do_publish=not args.no_publish,
                mode=args.mode,
                st=st,
            )
            if stage.key == "data_classes" and not args.dry_run and not args.no_publish:
                links = verify_repair_data_class_links(client, stage)
                for n, why in links["still_missing"].items():
                    result["failures"].append(f"data class '{n}' links not landed: {why}")
                if links["unverifiable"]:
                    result["failures"].append(
                        f"data class links unverifiable: {links['unverifiable']}")
            summaries.append(result)
            hard = [f for f in result["failures"]
                    if not f.startswith(("skipped:", "warn:"))]
            if result.get("gate_failed"):
                st.fail(f"'{stage.key}' not confirmed published")
                progress.detail(SRC, f"stopping before the next stage: '{stage.key}' is still "
                                     f"not PUBLISHED per the artifact API, and later stages "
                                     f"reference it (a reference to a draft is dropped "
                                     f"silently). Wait, then re-run:  bin/demo governance "
                                     f"--stage {stage.key}  (and the stages after it). Budget: "
                                     f"${PUBLISH_WAIT_ENV}.", "FAIL")
                _print_summary(summaries, args)
                return 1
            if hard:
                st.warn(f"{len(hard)} problem(s)")
            else:
                st.ok()
        except IKCError as exc:
            st.fail(str(exc)[:120])
            summaries.append({"stage": stage.key, "failures": [str(exc)],
                              "imported": None, "published": None,
                              "drafts_left": None, "published_total": None})
            if args.keep_going:
                progress.detail(SRC, "--keep-going set — continuing to the next "
                                     "stage.", "WARN")
                continue
            progress.detail(SRC, "stopping — later stages reference this one and "
                                 "would fail too. Pass --keep-going to continue "
                                 "anyway.", "FAIL")
            _print_summary(summaries, args)
            return 1

    if any(s.key == "reference_data" for s in stages) and not args.no_publish:
        with step("reference values"):
            run_reference_values(client)

    if any(s.key == "rules" for s in stages) and not args.skip_dpr:
        with step("data protection rules") as st:
            dpr_summary = run_data_protection_rules(
                client,
                native_path=Path(args.dpr_native).expanduser() if args.dpr_native else None,
            )
            summaries.append(dpr_summary)
            if [f for f in dpr_summary["failures"] if not f.startswith("skipped:")]:
                st.warn("some rules were not created")

    if share_wanted(args, stages):
        with step("share categories") as st:
            problems = share_categories(client)
            if problems:
                st.warn(f"{problems} categor(ies) not shared (non-fatal)")

    rc = _print_summary(summaries, args)
    # A stage can report SUCCEEDED per artifact and still leave the cluster
    # short — the import is per-artifact and a killed run stops silently.
    # Never claim the glossary is in place without reading it back.
    if not args.dry_run:
        with step("verify") as st:
            verified = verify_csvs_published(client, stages, st=st)
            if verified:
                st.fail("the cluster does not match the CSVs")
        rc = verified or rc
    return rc


def share_wanted(args, stages: list["Stage"]) -> bool:
    """Whether this run shares the categories with all users (gated, opt-out)."""
    return (any(s.key == "categories" for s in stages)
            and not args.no_publish and not args.no_share_categories)


def share_categories(client: IKCClient) -> int:
    """Give ALLUSERS the viewer role on every provisioned category. Returns the
    number that could not be shared; never raises (sharing is non-fatal).

    The UI does this when a category is created; the CSV import does not, so
    without it only the importing user can see the imported categories. The
    collaborators endpoint is [unverified] on this cluster. Category ids come
    from the published-category search, else (GET /v3/categories being 403) the
    parent_category walk, which needs the term/class stages to have run.
    """
    problems = 0
    try:
        wanted = csv_artifact_names(STAGE_BY_KEY["categories"])
        ids = {}
        for c in client.search_published("category", limit=1000):
            cid = client.artifact_id_of(c) or c.get("artifact_id")
            nm = client.name_of(c)
            if cid and nm:
                ids[_norm_name(nm)] = cid
        if not all(_norm_name(n) in ids for n in wanted):
            ids.update({_norm_name(k): v for k, v in client.category_ids_via_walk().items()})
        for name in wanted:
            cid = ids.get(_norm_name(name))
            if not cid:
                progress.detail(SRC, f"{name}: category id not discoverable "
                                     f"(nothing below it yet) — not shared", "WARN")
                problems += 1
                continue
            result = client.share_category_with_all_users(cid)
            ok = result in ("added", "present") or result.startswith("dry-run")
            progress.detail(SRC, f"{name}: ALLUSERS viewer {result}",
                            "OK" if ok else "WARN")
            problems += 0 if ok else 1
    except Exception as exc:   # noqa: BLE001 - optional nicety, must not fail the run
        progress.detail(SRC, f"sharing categories failed: {exc}", "WARN")
        problems += 1
    return problems


def _print_summary(summaries: list[dict], args) -> int:
    """The closing block, and the exit code that goes with it.

    The per-stage table stays a set of aligned detail lines rather than summary
    rows: the columns are what make a short import obvious at a glance, and a
    stage that imported 3 of 40 artifacts is the failure this table exists to
    show. The summary block underneath carries only the verdict.

    Exit code is unchanged from before this was instrumented — 1 for any failure
    that is not a deliberate skip, and 0 for a dry run whatever it found.
    """
    progress.detail(SRC, f"{'stage':16s} {'imported':>8s} {'published':>9s} "
                         f"{'draft left':>10s} {'live':>5s}")
    for s in summaries:
        imported = "-" if s["imported"] is None else str(s["imported"])
        published = "-" if s["published"] is None else str(s["published"])
        left = "-" if s["drafts_left"] is None else str(s["drafts_left"])
        live = "-" if s["published_total"] is None else str(s["published_total"])
        # A stage whose only "failure" is a deliberate skip is not a warning —
        # the optional stages skip on every run of this repo.
        hard = [f for f in s["failures"] if not f.startswith(("skipped:", "warn:"))]
        progress.detail(SRC, f"{s['stage']:16s} {imported:>8s} {published:>9s} "
                             f"{left:>10s} {live:>5s}",
                        "FAIL" if hard else
                        ("WARN" if any(f.startswith("warn:") for f in s["failures"])
                         else ("SKIP" if s["failures"] else "OK")))
    hard_failures = [f for s in summaries for f in s["failures"]
                     if not f.startswith(("skipped:", "warn:"))]
    warnings = [f for s in summaries for f in s["failures"] if f.startswith("warn:")]
    skipped = [f for s in summaries for f in s["failures"] if f.startswith("skipped:")]

    rows: list[tuple[str, object]] = [
        ("stages", len(summaries)),
        ("problems", len(hard_failures) or "none"),
    ]
    if skipped:
        rows.append(("skipped", len(skipped)))
    if warnings:
        rows.append(("warnings", len(warnings)))
    if args.dry_run:
        rows.append(("verdict", "dry run — nothing was written"))
    elif hard_failures:
        rows.append(("verdict", "finished with problems"))
    elif warnings:
        rows.append(("verdict", "imported and published (artifact API), but the "
                                "search index lags — see warnings"))
    else:
        rows.append(("verdict", "imported, published and verified"))
    progress.summary(SRC, rows, ok=not hard_failures)

    if hard_failures:
        for f in hard_failures:
            progress.detail(SRC, f, "FAIL")
    for f in skipped:
        progress.detail(SRC, f[9:], "SKIP")
    for f in warnings:
        progress.detail(SRC, f[6:], "WARN")

    if args.dry_run:
        return 0
    if hard_failures:
        # Most failures clear on a re-run, because merge_option=all overwrites
        # in place. One class does NOT, so do not promise that unconditionally:
        #
        #   WKCBG5003E "Ancestor published version revision ... was modified in
        #   the meantime"
        #
        # means an import created a second draft of an artifact that is already
        # published, and the draft's ancestor moved underneath it. Re-running
        # reproduces the identical failure against the identical workflow task
        # (verified twice on CPD 5.3) because the wedged draft is re-published,
        # not recreated. The artifact itself is fine — it stays PUBLISHED and
        # usable; what is stuck is an orphaned workflow holding a redundant draft.
        #
        # publish_all_drafts now recovers from this automatically by discarding
        # the redundant draft version (guarded on a published copy existing).
        # It only reaches here when that guard refused, i.e. nothing is published
        # under that name, which needs a human. Cancelling the workflow over REST
        # stays unavailable: DELETE /v3/workflows/{id}?cause=cancelled is refused
        # with WFM10314E "Access to this method is restricted", even as cpadmin.
        if any("was modified in the meantime" in str(f) for f in hard_failures):
            progress.detail(SRC, "an 'ancestor modified' publish conflict survived "
                                 "automatic recovery. That happens only when no "
                                 "published copy of the artifact exists, so the "
                                 "draft was kept rather than discarded. Re-running "
                                 "will NOT clear it: cancel the task in the IKC UI "
                                 "(Governance -> workflow inbox). The REST workflow "
                                 "delete is restricted (WFM10314E).", "WARN")
        else:
            progress.detail(SRC, "re-running is safe (merge_option=all overwrites "
                                 "in place).")
        return 1
    progress.detail(SRC, "next: run metadata enrichment on the Gold tables so the "
                         "data-class column filters get applied — "
                         "gold_production_quality_kpi · gold_complaint_analysis · "
                         "gold_machine_availability")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        print("\nInterrupted.", file=sys.stderr)
        sys.exit(130)
