#!/usr/bin/env python3
"""Emit OpenLineage events for a finished dbt run, for an adapter dbt-ol refuses.

WHY THIS SCRIPT EXISTS AT ALL
    The supported path is the ``dbt-ol`` wrapper from ``openlineage-dbt``. Up to
    1.53.0 it does not know the ``watsonx_presto`` adapter: openlineage-common's
    Adapter enum is a closed list matched exactly against the dbt profile
    ``type``, and anything outside it raises NotImplementedError halfway through
    processing the run artifacts. That is fixed upstream (OpenLineage #4969 adds
    ``presto``, #4978 adds ``watsonx_presto``; merged into main, not yet released).
    On a library without those, this script teaches it three things at runtime
    and then calls it:

      1. ``Adapter.WATSONX_PRESTO`` is added to the enum.
      2. ``extract_adapter_type`` falls back to TRINO for it (defensive: with the
         enum member from 1 the fallback does not fire in practice).
      3. ``extract_namespace`` returns the namespace prefix for it, chosen by
         whether OPENLINEAGE_MANTA_URL is set (the variable, not --backend):
           - set:   ``presto://<host>:<port>``  (IBM Manta Data Lineage, CPD)
           - unset: ``trino://<host>:<port>``   (Marquez-only setups)
         Manta's namespace_mapping table has a predefined entry for
         ``presto://`` (mapped to the Presto/Dataset technology template) but
         NOT for ``trino://``.

    The patches are applied to the module objects before
    ``openlineage.dbt`` is imported, which is why the import lives inside
    :func:`main` and not at the top of the file.

    None of that is applied when the installed library already resolves
    ``watsonx_presto`` (a build with OpenLineage PR #4978): :func:`patch_openlineage`
    asks the library first and returns early, so this script degrades to a thin
    caller of ``consume_local_artifacts`` and can be deleted once a release ships it.

THE TARGET PATH IS THE PART THAT ACTUALLY BREAKS
    ``DbtLocalArtifactProcessor`` joins ``project_dir`` with ``target_path``. dbt
    here is configured with DBT_TARGET_PATH pointing at the REPO ROOT ``target/``
    while ``project_dir`` is ``01-dbt``, so a relative target path resolves to
    ``01-dbt/target/run_results.json`` — which does not exist. An absolute path
    wins that join outright (``os.path.join("/a", "/b")`` is ``/b``), so the path
    is made absolute here before the library ever sees it. Getting this wrong
    produces "did not find run_result file", never a wrong-directory message.

USAGE
    Called by ``scripts/setup/dbt_env.sh`` after a successful ``dbt run``/``build``:

        python3 scripts/lineage/emit_openlineage.py \\
            --project-dir 01-dbt --target-path /repo/target

OUTCOME
    Printed as one ``lineage: manta=ok(26 events) marquez=skipped`` line and
    recorded per backend in ``.state/lineage.json``. Exit 0 ok, 1 artifacts or
    library missing, 2 a backend did not receive the events, 3 Manta skipped
    because the Presto DSD does not exist yet (re-emit after ``bin/demo catalog``).

ENVIRONMENT
    OPENLINEAGE_MANTA_URL      When set, emit to IBM Manta Data Lineage (CPD)
                               instead of Marquez.  Takes priority over
                               OPENLINEAGE_URL.  Verified endpoint (HTTP 201):
                               https://cpd-cpd-instance.apps.cluster.example.com
                               When unset (default) Manta is not used; Marquez
                               or no backend applies.
    OPENLINEAGE_MANTA_ENDPOINT Path override for the Manta ingest endpoint.
                               Default: /gov_lineage/v2/lineage_events/openlineage
    OPENLINEAGE_URL            Marquez API base (used only when MANTA_URL is unset).
                               Defaults to http://localhost:5020 (docker-compose).
                               OCP route: https://marquez-api.apps.cluster.example.com
                               In-cluster: http://marquez.lakehouse-marquez.svc.cluster.local:5000
    OPENLINEAGE_NAMESPACE      Namespace label (default: derived from WXD_SCHEMA env var,
                               falls back to "dbt_lh")
    WXD_CPD_USERNAME           CPD username for ZenApiKey derivation (default: cpadmin)
    WXD_API_KEY                CPD API key; used to build ZenApiKey when MANTA_URL is set
    WXD_SSL_VERIFY             TLS trust via scripts/lib/tls.py (CA bundle / certs/ /
                               OS store). Without any trust anchor Manta is NOT sent to,
                               unless this is explicitly ``false``.
    WXD_CPD_DSD                Name of the Presto DSD Manta needs (default
                               ibmas-watsonx-data-presto-dsd); missing -> Manta skipped
    DBT_TARGET_PATH          Fallback when --target-path is not passed
    DBT_PROFILES_DIR           Path to profiles/ (set by dbt_env.sh)
"""
from __future__ import annotations

import argparse
import logging
import os
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # -> scripts/

from lib import progress, tls  # noqa: E402

tls.init()   # before openlineage/requests/urllib3 are imported (truststore injects first)

# ---------------------------------------------------------------------------
# Load .env BEFORE reading any environment variables.
# emit_openlineage.py is called as a subprocess by dbt_env.sh,
# which does NOT export its own `export` statements into the child process.
# Using python-dotenv here ensures OPENLINEAGE_URL, OPENLINEAGE_NAMESPACE, and
# other vars from .env are available even when the script is invoked directly.
# ---------------------------------------------------------------------------
try:
    from dotenv import load_dotenv as _load_dotenv
    # scripts/lineage/<file>.py -> repo root is two levels up, not one.
    _env_file = Path(__file__).resolve().parents[2] / ".env"
    if _env_file.exists():
        _load_dotenv(_env_file, override=False)   # override=False: real env vars win
except ImportError:
    pass   # python-dotenv not installed; rely on the shell environment

SRC = "lineage"
DEFAULT_URL = "http://localhost:5020"
# the dbt profile/project name (01-dbt/dbt_project.yml), independent of the schema prefix WXD_SCHEMA
DEFAULT_PROFILE = "lakehouse_demo"
IN_CLUSTER_HINT = "http://marquez.lakehouse-marquez.svc.cluster.local:5000"   # default MARQUEZ_NAMESPACE

# IBM Manta Data Lineage (CPD) — scanner-service lives under the main CPD route.
# Verified live on cpd-cpd-instance.apps.cluster.example.com:
#   POST /gov_lineage/v2/lineage_events/openlineage  -> HTTP 201 (success)
# Namespace prefixes from the live namespace_mappings API:
#   presto://              -> Presto / Dataset template  (dataset nodes)
#   watsonx.data-presto:// -> Presto / Job template      (job nodes)
MANTA_DEFAULT_ENDPOINT = "/gov_lineage/v2/lineage_events/openlineage"
MANTA_DATASET_NS_PREFIX = "presto"   # replaces "trino" when targeting Manta


def _existing_dir(value: str) -> Path:
    """argparse type for a directory that must already exist.

    The dbt project directory is joined into the artifact path; a typo produces
    a "run_results.json not found" three steps later that points at a path
    nobody typed.
    """
    path = Path(value).expanduser()
    if not path.is_dir():
        raise argparse.ArgumentTypeError(f"not a directory: {path}")
    return path


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the subset of dbt's own flags this emitter needs.

    The names mirror ``dbt-ol`` so ``dbt_env.sh`` can call either one with the
    same arguments. ``--target-path`` is optional because it is more reliably
    read from DBT_TARGET_PATH, which dbt_env.sh always exports.
    """
    parser = argparse.ArgumentParser(
        description="Emit OpenLineage events for a completed dbt run.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--project-dir",
        type=_existing_dir,
        default=Path("./"),
        metavar="DIR",
        help="dbt project directory containing dbt_project.yml (default: ./).",
    )
    parser.add_argument(
        "--target-path",
        type=Path,
        default=None,
        metavar="DIR",
        help="dbt target/ directory holding run_results.json "
             "(default: $DBT_TARGET_PATH, else a sibling target/).",
    )
    parser.add_argument(
        "-t", "--target",
        type=str,
        default=None,
        metavar="NAME",
        help="dbt target name from profiles.yml (default: dev).",
    )
    parser.add_argument(
        "--profile",
        type=str,
        default=None,
        metavar="NAME",
        help="dbt profile name (default: read from dbt_project.yml).",
    )
    parser.add_argument(
        "--backend",
        choices=["manta", "marquez", "auto"],
        default="auto",
        help=(
            "Which lineage backend to emit to. "
            "'manta' forces IBM Manta (requires OPENLINEAGE_MANTA_URL). "
            "'marquez' forces Marquez (requires OPENLINEAGE_URL). "
            "'auto' (default) tries Manta first, falls back to Marquez."
        ),
    )
    parser.add_argument(
        "--no-dsd-check",
        action="store_true",
        help="Send to Manta even when the Presto DSD does not exist yet "
             "(the nodes then carry no technology association).",
    )
    return parser.parse_args(argv)


def resolve_target_path(project_dir: Path, explicit: Path | None) -> str | None:
    """Find the ``target/`` directory holding run_results.json, as an ABSOLUTE path.

    Absolute is not a preference — see the module docstring. The order is
    explicit flag, then DBT_TARGET_PATH, then the repo-root convention of a
    ``target/`` beside the project directory; the last is only accepted when
    run_results.json is actually in it, so a stale empty directory does not win
    over the environment.
    """
    if explicit:
        return os.path.abspath(str(explicit))

    env_target = os.environ.get("DBT_TARGET_PATH", "").strip()
    if env_target:
        return os.path.abspath(env_target)

    sibling = os.path.abspath(os.path.join(str(project_dir), "..", "target"))
    if os.path.isfile(os.path.join(sibling, "run_results.json")):
        return sibling
    return None


def resolve_profile_name(project_dir: Path, explicit: str | None) -> str:
    """The dbt profile name, read from dbt_project.yml when not given.

    Read with a regex rather than a YAML parser so this stays importable without
    PyYAML; the key is a plain top-level scalar. The hard-coded fallback keeps
    the emitter working from an odd working directory instead of failing on
    something the library only uses to look up connection details.
    """
    if explicit:
        return explicit
    project_yml = os.path.join(str(project_dir), "dbt_project.yml")
    try:
        with open(project_yml) as fh:
            for line in fh:
                match = re.match(r"^profile:\s*['\"]?([^'\"#\s]+)", line)
                if match:
                    return match.group(1)
    except OSError:
        pass
    return DEFAULT_PROFILE


def _library_resolves_watsonx_presto(processor_cls) -> bool:
    """True when the UNPATCHED library already maps ``watsonx_presto`` to a namespace.

    A behavioural check, not a version or enum-name compare: it asks the library
    the same two questions ``parse()`` asks (``extract_adapter_type``, then
    ``extract_namespace``) on a throwaway subclass, so it stays right whether
    upstream implements this as an enum member (OpenLineage PR #4978) or as an
    alias. Must be called before anything is patched. The namespace must come
    back as ``presto://`` — that is the scheme Manta maps — so a library that
    accepts the type but answers differently still gets the patch.
    """
    probe_cls = type("_WatsonxPrestoProbe", (processor_cls,), {})
    probe_cls.__abstractmethods__ = frozenset()
    probe = object.__new__(probe_cls)
    profile = {"type": "watsonx_presto", "host": "probe-host", "port": 1}
    try:
        probe.extract_adapter_type(profile)
        return probe.extract_namespace(profile) == "presto://probe-host:1"
    except Exception:  # noqa: BLE001 — NotImplementedError, KeyError…: any failure means "not supported"
        return False


def patch_openlineage() -> None:
    """Make openlineage-common accept ``watsonx_presto`` — unless it already does.

    When the installed library resolves ``watsonx_presto`` itself (a build with
    OpenLineage PR #4978), this returns without touching anything and the
    library's own ``presto://`` namespace is used for every backend. Otherwise
    the runtime patch below is applied.

    Must run before ``openlineage.dbt`` is imported. Exits 1 with the install
    hint when the library is absent — the emitter is a post-run hook, and a
    traceback here would look like the dbt run itself failed.
    """
    try:
        from openlineage.common.provider.dbt.processor import Adapter, DbtArtifactProcessor
        from openlineage.common.provider.dbt.local import DbtLocalArtifactProcessor  # noqa: F401
    except ImportError as exc:
        progress.detail(
            SRC,
            f"openlineage-dbt not installed: {exc} — "
            f"fix: pip install -r requirements.txt "
            f"(or: pip install 'openlineage-dbt>=1.18,<2.0')",
            "FAIL",
        )
        sys.exit(1)

    if _library_resolves_watsonx_presto(DbtArtifactProcessor):
        progress.detail(
            SRC,
            "openlineage-common resolves watsonx_presto natively "
            "— runtime patch skipped (namespace presto://)",
            "OK",
        )
        return

    # ── 1. Extend the Adapter enum ──────────────────────────────────────────
    # Python enums are mutable via their internal maps; adding a new member
    # here means Adapter["WATSONX_PRESTO"] and Adapter("watsonx_presto") work.
    if "WATSONX_PRESTO" not in Adapter._member_names_:
        new_member         = object.__new__(Adapter)
        new_member._name_  = "WATSONX_PRESTO"
        new_member._value_ = "watsonx_presto"
        Adapter._member_map_["WATSONX_PRESTO"]       = new_member
        Adapter._value2member_map_["watsonx_presto"] = new_member
        Adapter._member_names_.append("WATSONX_PRESTO")
        progress.detail(SRC, "patched Adapter enum: WATSONX_PRESTO added", "OK")

    # ── 2. Patch extract_adapter_type ───────────────────────────────────────
    # The original method does Adapter[profile["type"].upper()] which now
    # succeeds for WATSONX_PRESTO, but we keep the TRINO fallback in case
    # the enum extension races or a subclass overrides things.
    _orig_extract_type = DbtArtifactProcessor.extract_adapter_type

    def _patched_extract_type(self, profile: dict) -> None:
        try:
            _orig_extract_type(self, profile)
        except NotImplementedError:
            progress.detail(
                SRC,
                f"adapter type {profile.get('type')!r} not natively supported; "
                f"treating as TRINO",
            )
            self.adapter_type = Adapter.TRINO

    DbtArtifactProcessor.extract_adapter_type = _patched_extract_type

    # ── 3. Patch extract_namespace ──────────────────────────────────────────
    # extract_namespace has a long elif chain that does NOT cover the new
    # WATSONX_PRESTO member and falls through to raise NotImplementedError.
    # We intercept before the original call for WATSONX_PRESTO, delegate
    # everything else to the original implementation.
    _orig_extract_ns = DbtArtifactProcessor.extract_namespace

    def _patched_extract_ns(self, profile: dict) -> str:
        if (
            self.adapter_type is not None
            and getattr(self.adapter_type, "_value_", None) == "watsonx_presto"
        ):
            host = profile.get("host", "localhost")
            port = profile.get("port", 443)
            # Manta's namespace_mappings table maps "presto://" to the
            # Presto/Dataset technology template; "trino://" has no entry and
            # events would be silently accepted but unresolvable to IKC assets.
            # When OPENLINEAGE_MANTA_URL is set switch the scheme accordingly.
            ns_scheme = (
                MANTA_DATASET_NS_PREFIX
                if os.environ.get("OPENLINEAGE_MANTA_URL", "").strip()
                else "trino"
            )
            progress.detail(SRC, f"resolved namespace: {ns_scheme}://{host}:{port}")
            return f"{ns_scheme}://{host}:{port}"
        return _orig_extract_ns(self, profile)

    DbtArtifactProcessor.extract_namespace = _patched_extract_ns
    progress.detail(SRC, "patched DbtArtifactProcessor: extract_adapter_type "
                         "+ extract_namespace", "OK")


class _ProgressLogHandler(logging.Handler):
    """Route openlineage-dbt's own log records through progress.detail().

    Without a handler attached, a bare ``logger.warning(...)`` call inside the
    library (e.g. "Sending events for the last run without running the job")
    hits Python's default "lastResort" handler and prints unmarked, unindented
    text that breaks the ``[HH:MM:SS] [src] ...`` frame every other line here
    keeps to. This makes the library's own lines look like the rest of the run
    instead of like a leak from underneath it.

    It also COUNTS, as the fallback. ``consume_local_artifacts`` swallows every
    per-event exception (a 401, a TLS error, a 5xx) into one WARNING line and
    still returns 0. The primary count is _EmitCounter (the client's own emit,
    independent of wording); these two log lines — verified in openlineage-dbt
    1.53 / upstream 843a4302 — are used only when that patch could not apply:
    "OpenLineage client failed to emit event ..." per rejected event, and
    "Emitted N OpenLineage events" once at the end.
    """

    _MARKERS = {logging.WARNING: "WARN", logging.ERROR: "FAIL", logging.CRITICAL: "FAIL"}
    _EMITTED = re.compile(r"Emitted (\d+) OpenLineage events")

    def __init__(self) -> None:
        super().__init__()
        self.reset()

    def reset(self) -> None:
        self.failed = 0
        self.emitted: int | None = None

    def emit(self, record: logging.LogRecord) -> None:
        message = record.getMessage()
        if str(record.msg).startswith("OpenLineage client failed to emit event"):
            self.failed += 1
        elif m := self._EMITTED.match(message):
            self.emitted = int(m.group(1))
        progress.detail(SRC, message, self._MARKERS.get(record.levelno))


_LOG_COUNTER = _ProgressLogHandler()


class _EmitCounter:
    """Count delivered / rejected events at the client, not in the library's log text.

    The log lines above are wording ("Emitted %d OpenLineage events", "OpenLineage
    client failed to emit event") that a release can change, and every emission would
    then read as failed. This wraps ``OpenLineageClient.emit`` for the duration of one
    send instead: a return is a delivered event (HttpTransport.emit raises on a non-2xx
    answer — raise_for_status — and on every transport error), an exception a rejected
    one; the exception is re-raised so the library's own handling is unchanged.
    ``active`` is False when the class could not be patched — then the log counts are
    the only source, as before.
    """

    def __init__(self) -> None:
        self.ok = self.failed = 0
        self.active = False
        self._cls = self._orig = None

    def __enter__(self) -> "_EmitCounter":
        try:
            from openlineage.client.client import OpenLineageClient as cls
            orig = cls.emit
        except (ImportError, AttributeError):
            return self
        counter = self

        def emit(client, event, *a, **kw):
            try:
                result = orig(client, event, *a, **kw)
            except Exception:
                counter.failed += 1
                raise
            counter.ok += 1
            return result

        cls.emit = emit
        self._cls, self._orig, self.active = cls, orig, True
        return self

    def __exit__(self, *exc) -> None:
        if self._cls is not None:
            self._cls.emit = self._orig


def _delivery_counts(counter: "_EmitCounter", log: "_ProgressLogHandler") -> tuple[int, int]:
    """(sent, rejected) for one send: the client-side counts when the patch was active
    and saw any event, else the library's log lines (sent None = no summary line)."""
    if counter.active and (counter.ok or counter.failed):
        return counter.ok, counter.failed
    return log.emitted or 0, log.failed


def patch_logging() -> None:
    """Route the openlineage-dbt logger into this script's output frame.

    ``propagate = False`` so the root logger's own lastResort handler does not
    ALSO print the record — one line per record, not two.
    """
    lg = logging.getLogger("openlineage.dbt")
    lg.handlers.clear()
    lg.addHandler(_LOG_COUNTER)
    lg.propagate = False
    lg.setLevel(logging.INFO)


def derived_ocp_marquez_url() -> str:
    """The OpenShift Marquez API route: OPENLINEAGE_OCP_URL, else marquez-api.<apps domain> taken
    from WXD_CPD_HOST (cpd-cpd-instance.apps.X -> https://marquez-api.apps.X). '' when unknown.
    Installed by docker/ocp/install-marquez-ocp.sh; used only when it answers."""
    url = os.environ.get("OPENLINEAGE_OCP_URL", "").strip().rstrip("/")
    if url:
        return url
    host = os.environ.get("WXD_CPD_HOST", "").strip()
    return "https://marquez-api." + host.split(".", 1)[1] if "." in host else ""


def resolve_marquez_url() -> str:
    """Decide where the events go, and write it back into the environment.

    ``openlineage-dbt`` reads OPENLINEAGE_URL from the environment rather than
    from an argument, so the resolved value has to be put back there — otherwise
    the URL reported here and the URL used are allowed to differ.
    """
    url = os.environ.get("OPENLINEAGE_URL", "").strip()
    if not url:
        url = DEFAULT_URL
        progress.detail(
            SRC,
            f"OPENLINEAGE_URL not set — using local default: {url} "
            f"(set OPENLINEAGE_URL=https://marquez-api.<app-domain> for the OCP route, "
            f"or {IN_CLUSTER_HINT} in-cluster)",
            "WARN",
        )
    else:
        progress.detail(SRC, f"emitting OpenLineage events to: {url}")

    os.environ["OPENLINEAGE_URL"] = url
    os.environ.setdefault("OPENLINEAGE_NAMESPACE", os.environ.get("WXD_SCHEMA", "dbt_lh"))
    return url


# ---------------------------------------------------------------------------
# Manta: trust, credential and DSD checks before anything is sent
# ---------------------------------------------------------------------------
MANTA_PROBE_PATH = "/gov_lineage/v2/scanner-service/api/docs/static/index.html"
PLATFORM_CATALOG_UID = "ibm-global-catalog"   # fixed uid of the Platform assets catalog
DEFAULT_DSD_NAME = "ibmas-watsonx-data-presto-dsd"
REEMIT_HINT = ("bin/demo catalog --dsd-only, then: .venv/bin/python "
               "scripts/lineage/emit_openlineage.py --project-dir 01-dbt "
               "--target-path target --backend manta")


def _manta_auth_header() -> str:
    """``ZenApiKey base64(username:api_key)`` — never printed, never logged."""
    import base64 as _b64
    username = os.environ.get("WXD_CPD_USERNAME", "cpadmin").strip()
    api_key = os.environ.get("WXD_API_KEY", "").strip()
    return "ZenApiKey " + _b64.b64encode(f"{username}:{api_key}".encode()).decode()


def manta_verify() -> tuple[bool | str | None, str]:
    """(verify value, '') or (None, reason) when Manta must not be contacted.

    Trust comes from scripts/lib/tls.py like every other script. False is only
    accepted as the documented explicit opt-out (WXD_SSL_VERIFY=false); any other
    way of ending up without a trust anchor refuses to send the durable API key
    unverified.
    """
    verify = tls.verify(label="Manta")
    if verify is False and os.environ.get("WXD_SSL_VERIFY", "").strip().lower() not in {
            "0", "false", "no"}:
        return None, ("no CA bundle and no OS trust store — run bin/demo setup "
                      "(writes certs/watsonxdata-ca.pem), or set WXD_SSL_VERIFY=false "
                      "to opt out explicitly")
    progress.detail(SRC, f"Manta TLS: {tls.describe(verify)}")
    return verify, ""


def manta_preflight(manta_url: str, verify: bool | str, *,
                    check_dsd: bool = True) -> tuple[str, str]:
    """(outcome, reason) before sending: 'ok', 'unreachable', 'failed' or 'skipped'.

    Three questions, each of which otherwise surfaces as 26 identical WARN lines
    or — worse — as a green run whose events never arrived:

      1. Is the scanner-service there? (the swagger page, no credential)
      2. Is the credential accepted?   (GET /v2/catalogs with the ZenApiKey —
         read-only; NOT /usermgmt/v1/user/apiKey, which mints a new key)
      3. Does the Presto DSD exist?    Manta resolves ``presto://host:port`` to a
         technology only through it, and it is created by ``bin/demo catalog``,
         which runs AFTER dbt on a fresh cluster. Events sent before it exists
         land as unassociated nodes, so they are not sent at all: 'skipped',
         with the re-emit command.

    An answer that cannot be classified (a 5xx from the catalog list, a search
    error) does not block the emission — only a clear "no" does.
    """
    import requests

    base = manta_url.rstrip("/")
    try:
        r = requests.get(base + MANTA_PROBE_PATH, timeout=5, verify=verify)
        if r.status_code != 200:
            return "unreachable", f"scanner-service probe answered HTTP {r.status_code}"
        headers = {"Authorization": _manta_auth_header(), "Accept": "application/json"}
        r = requests.get(f"{base}/v2/catalogs?limit=100", headers=headers, timeout=20,
                         verify=verify)
    except requests.exceptions.SSLError as exc:
        return "failed", (f"TLS verification failed ({type(exc).__name__}) — "
                          f"bin/demo setup re-fetches certs/watsonxdata-ca.pem")
    except requests.RequestException as exc:
        return "unreachable", f"{type(exc).__name__}: {str(exc)[:160]}"
    if r.status_code in (401, 403):
        return "failed", (f"credential rejected (HTTP {r.status_code}) — WXD_API_KEY no "
                          f"longer authenticates; fix: bin/demo rotate, then bin/demo dbt run")
    if not check_dsd:
        return "ok", "DSD check skipped (--no-dsd-check)"
    if not r.ok:
        return "ok", f"DSD check skipped: catalog list answered HTTP {r.status_code}"
    body = r.json() if r.content else {}
    platform = next((c.get("metadata", {}).get("guid")
                     for c in (body.get("catalogs") or body.get("resources") or [])
                     if c.get("entity", {}).get("uid") == PLATFORM_CATALOG_UID), None)
    if not platform:
        return "ok", "DSD check skipped: Platform assets catalog not found"
    name = os.environ.get("WXD_CPD_DSD", "").strip() or DEFAULT_DSD_NAME
    try:
        # Same search as provision_cpd_catalog.find_dsd: the key is `results`, and
        # the query is fuzzy, so only an exact name match counts.
        r = requests.post(f"{base}/v2/asset_types/ibm_data_source/search?catalog_id={platform}",
                          headers=headers, json={"query": f'asset.name:"{name}"'},
                          timeout=20, verify=verify)
    except requests.RequestException as exc:
        return "ok", f"DSD check skipped: {type(exc).__name__}"
    if not r.ok:
        return "ok", f"DSD check skipped: DSD search answered HTTP {r.status_code}"
    if any(a.get("metadata", {}).get("name") == name for a in r.json().get("results", [])):
        return "ok", f"Presto DSD '{name}' present"
    # An empty search is not proof: the search index can answer 200 and empty while
    # the asset exists (a wkc-search index problem). provision_cpd_catalog writes the
    # DSD's id into .env (WXD_DSD_ID) — a direct read of it does not go through the index.
    dsd_id = os.environ.get("WXD_DSD_ID", "").strip().strip("'\"")
    if dsd_id:
        try:
            g = requests.get(f"{base}/v2/assets/{dsd_id}?catalog_id={platform}",
                             headers=headers, timeout=20, verify=verify)
        except requests.RequestException as exc:
            return "ok", f"DSD check skipped: search empty, direct read {type(exc).__name__}"
        if g.ok and (g.json().get("metadata") or {}).get("name") == name:
            return "ok", (f"Presto DSD '{name}' present (read by WXD_DSD_ID; the search "
                          f"index returned nothing)")
        if g.status_code not in (404, 200):
            return "ok", f"DSD check skipped: search empty, direct read answered HTTP {g.status_code}"
    return "skipped", (f"Presto DSD '{name}' does not exist yet — the catalog stage creates "
                       f"it; events sent now would land without a technology association. "
                       f"Re-emit once it exists: {REEMIT_HINT}")


def resolve_manta_transport(verify: bool | str) -> bool:
    """Configure the HTTP transport for IBM Manta Data Lineage (CPD) if requested.

    When ``OPENLINEAGE_MANTA_URL`` is set in the environment this function
    overrides ``OPENLINEAGE_URL`` and ``OPENLINEAGE_ENDPOINT`` so that the
    ``openlineage-dbt`` HTTP transport posts events to Manta's scanner-service
    instead of (or in addition to) Marquez.

    Auth: ``ZenApiKey base64(username:api_key)`` using the existing
    ``WXD_CPD_USERNAME`` and ``WXD_API_KEY`` values already in .env.
    Manta responds HTTP 201 with an empty body on success.

    Endpoint (verified live, HTTP 201):
        POST https://cpd-cpd-instance.apps.cluster.example.com
             /gov_lineage/v2/lineage_events/openlineage

    Returns True when Manta transport is configured, False otherwise.
    """
    manta_url = os.environ.get("OPENLINEAGE_MANTA_URL", "").strip()
    if not manta_url:
        return False

    endpoint = os.environ.get(
        "OPENLINEAGE_MANTA_ENDPOINT", MANTA_DEFAULT_ENDPOINT
    )

    if not os.environ.get("WXD_API_KEY", "").strip():
        progress.detail(
            SRC,
            "OPENLINEAGE_MANTA_URL is set but WXD_API_KEY is empty — "
            "Manta requests will fail authentication. Run: bin/demo token",
            "WARN",
        )

    # openlineage-python transport configuration.
    #
    # The simple env-var path (OPENLINEAGE_URL / _API_KEY / _ENDPOINT) is
    # handled by _http_transport_from_env_variables() which constructs an
    # HttpConfig.from_dict() without a 'verify' key — defaulting to True and
    # ignoring any structured OPENLINEAGE__* env vars.
    #
    # The only way to pass the cluster CA through the library's public interface
    # is via an OPENLINEAGE_CONFIG yaml file, which is written to a temp file
    # here and pointed at by OPENLINEAGE_CONFIG for the duration of this process.
    import atexit
    import json as _json
    import tempfile

    ol_config = {
        "transport": {
            "type": "http",
            "url": manta_url,
            "endpoint": endpoint,
            "verify": verify,
            "auth": {
                "type": "api_key",
                "apiKey": _manta_auth_header(),
            },
        }
    }
    # Write to a temp file; OPENLINEAGE_CONFIG tells the library to read it.
    # delete=False so the file survives until the process exits (the library
    # reads it lazily when the first event is emitted) — and atexit removes it
    # then: it carries the never-expiring API key (mkstemp keeps it 0600).
    _cfg_file = tempfile.NamedTemporaryFile(
        mode="w", suffix=".yaml", prefix="ol_manta_", delete=False
    )
    atexit.register(lambda p=_cfg_file.name: os.path.exists(p) and os.unlink(p))
    try:
        import yaml as _yaml
        _yaml.dump(ol_config, _cfg_file)
    except ImportError:
        # PyYAML not available — fall back to a hand-rolled YAML subset. JSON
        # scalars are valid YAML, which keeps true/false/paths unambiguous.
        _cfg_file.write("transport:\n")
        _cfg_file.write("  type: http\n")
        _cfg_file.write(f"  url: {_json.dumps(manta_url)}\n")
        _cfg_file.write(f"  endpoint: {_json.dumps(endpoint)}\n")
        _cfg_file.write(f"  verify: {_json.dumps(verify)}\n")
        _cfg_file.write("  auth:\n")
        _cfg_file.write("    type: api_key\n")
        _cfg_file.write(f"    apiKey: {_json.dumps(_manta_auth_header())}\n")
    _cfg_file.close()
    os.environ["OPENLINEAGE_CONFIG"] = _cfg_file.name
    # Clear simple env vars so the library uses the config file instead of the
    # env-var fast path (_http_transport_from_env_variables) which ignores verify.
    for _k in ("OPENLINEAGE_URL", "OPENLINEAGE_ENDPOINT", "OPENLINEAGE_API_KEY"):
        os.environ.pop(_k, None)

    progress.detail(SRC, f"Manta transport: {manta_url}{endpoint} (ZenApiKey ***)")
    return True


def _send_events(
    args: argparse.Namespace,
    project_dir: str,
    target_path: str | None,
    profile_name: str,
    backend_label: str,
) -> tuple[int, int, int]:
    """Call consume_local_artifacts once with the current transport env already set.

    The transport env vars (OPENLINEAGE_CONFIG or OPENLINEAGE_URL) must be
    configured by the caller before invoking this function. Returns
    (rc, events sent, events rejected); rc is 2 when any event was rejected or
    none was sent at all — the library's own return code is always 0 for
    ``send-events``, so it is not what decides.
    """
    import openlineage.dbt as _ol_dbt  # noqa: E402
    from openlineage.dbt import consume_local_artifacts  # noqa: E402

    # openlineage-dbt wraps its emit loop in tqdm with no `disable=` kwarg, so
    # it renders a live progress bar with \r-driven redraws — harmless in an
    # interactive terminal, but every redraw becomes its own line once stderr
    # is piped through `tee`/captured into logs/, which is how bin/demo always
    # runs it. 12 models is 26 events and ~2s; a bar buys nothing a single
    # before/after progress.step() line (already wrapping this call) does not
    # already say. Patch the name `openlineage.dbt` bound at import time —
    # same technique patch_openlineage() already uses for the adapter enum.
    _ol_dbt.tqdm = lambda iterable, *a, **kw: iterable

    _LOG_COUNTER.reset()
    with progress.step(SRC, f"send-events [{backend_label}]",
                       history_step=f"lineage/emit/{backend_label}") as step, \
            _EmitCounter() as counter:
        rc = consume_local_artifacts(
            args=["send-events"],
            target=args.target or "dev",
            target_path=target_path,
            project_dir=project_dir,
            profile_name=profile_name,
            model_selector="",
            models=[],
            openlineage_job_name=None,
        )
        sent, failed = _delivery_counts(counter, _LOG_COUNTER)
        if rc:
            step.fail(f"exit {rc}")
        elif failed or not sent:
            step.fail(f"{failed} of {sent + failed} events rejected")
            rc = 2
        else:
            step.ok(f"{sent} events")
    return (rc or 0), sent, failed


def _clean_manta_transport_env() -> None:
    """Remove the Manta-specific transport vars written by resolve_manta_transport().

    Only clears the keys that resolve_manta_transport() itself sets so that
    OPENLINEAGE_URL (belonging to the Marquez path) is preserved for the Marquez
    branch that may run next in 'auto' mode.
    """
    for _k in ("OPENLINEAGE_ENDPOINT", "OPENLINEAGE_API_KEY", "OPENLINEAGE_CONFIG"):
        os.environ.pop(_k, None)


# ---------------------------------------------------------------------------
# Outcome: one line in the log, one record in .state/lineage.json
# ---------------------------------------------------------------------------
#: Per-backend result of the last emission, for `bin/demo status` / preflight.
LINEAGE_STATE = Path(__file__).resolve().parents[2] / ".state" / "lineage.json"
#: Outcomes that mean "events were meant to go out and did not".
FAILED_OUTCOMES = {"failed", "unreachable", "error"}


def _outcome(outcome: str, reason: str = "", url: str = "",
             sent: int = 0, failed: int = 0) -> dict:
    return {"outcome": outcome, "reason": reason, "url": url,
            "events_ok": sent, "events_failed": failed}


def record_outcomes(outcomes: dict[str, dict]) -> None:
    """Merge this run's per-backend outcomes into .state/lineage.json (atomic).

    Merged, not replaced: dbt_env.sh may call this script once per backend, and
    the record for the other one must survive. A write failure is reported and
    otherwise ignored — the state file is a report, not a precondition.
    """
    import json as _json
    import time as _time

    if not outcomes:
        return
    try:
        state = _json.loads(LINEAGE_STATE.read_text())
        if not isinstance(state, dict):
            state = {}
    except (OSError, ValueError):
        state = {}
    now = int(_time.time())
    backends = state.get("backends") if isinstance(state.get("backends"), dict) else {}
    for name, rec in outcomes.items():
        backends[name] = {**rec, "ts": now}
    state.update(ts=now, backends=backends)
    try:
        LINEAGE_STATE.parent.mkdir(parents=True, exist_ok=True)
        tmp = LINEAGE_STATE.with_suffix(".json.tmp")
        tmp.write_text(_json.dumps(state, indent=2) + "\n")
        os.replace(tmp, LINEAGE_STATE)
    except OSError as exc:
        progress.detail(SRC, f"could not write {LINEAGE_STATE}: {exc}", "WARN")


def _emit_manta(args, project_dir, target_path, profile_name) -> dict | None:
    """Manta branch. None when OPENLINEAGE_MANTA_URL is unset and not forced."""
    manta_url = os.environ.get("OPENLINEAGE_MANTA_URL", "").strip()
    if not manta_url:
        if args.backend == "manta":
            progress.detail(SRC, "OPENLINEAGE_MANTA_URL not set — cannot emit to Manta", "FAIL")
            return _outcome("error", "OPENLINEAGE_MANTA_URL not set")
        return None
    verify, why = manta_verify()
    if verify is None:
        progress.detail(SRC, f"Manta: not sending — {why}", "FAIL")
        return _outcome("failed", why, manta_url)
    outcome, reason = manta_preflight(manta_url, verify, check_dsd=not args.no_dsd_check)
    if outcome != "ok":
        progress.detail(SRC, f"Manta: not sending — {reason}",
                        "SKIP" if outcome == "skipped" else "FAIL")
        return _outcome(outcome, reason, manta_url)
    progress.detail(SRC, f"Manta preflight: {reason}", "OK")
    if not resolve_manta_transport(verify):
        return None
    try:
        rc, sent, failed = _send_events(args, project_dir, target_path, profile_name, "manta")
    finally:
        _clean_manta_transport_env()   # clear OPENLINEAGE_CONFIG etc.
    if rc:
        return _outcome("failed", f"{failed} of {sent + failed} events rejected (exit {rc})",
                        manta_url, sent, failed)
    return _outcome("ok", "", manta_url, sent, failed)


def _emit_marquez(args, project_dir, target_path, profile_name, *,
                  url_override: str = "", label: str = "marquez") -> dict | None:
    """Marquez branch. None when no URL is configured and it is not forced.

    Two instances, each used only when it answers (dbt runs on the workstation, so it can reach
    both): the local Docker one (OPENLINEAGE_URL, label "marquez") and the OpenShift one
    (derived_ocp_marquez_url(), label "marquez-ocp"). An unreachable Marquez is reported but is not a
    failure: the local one is an optional Docker stack (`bin/demo docker up`), the OpenShift one is
    installed by docker/ocp/install-marquez-ocp.sh.
    """
    marquez_url = url_override or os.environ.get("OPENLINEAGE_URL", "").strip()
    if not marquez_url and args.backend != "marquez":
        progress.detail(SRC, "OPENLINEAGE_URL not set — skipping Marquez", "SKIP")
        return None
    if url_override:
        os.environ["OPENLINEAGE_URL"] = url_override       # the library reads the target from here
        progress.detail(SRC, f"emitting OpenLineage events to: {url_override}")
        url = url_override
    else:
        url = resolve_marquez_url()
    import requests
    try:
        r = requests.get(f"{url.rstrip('/')}/api/v1/namespaces", timeout=5,
                         verify=tls.verify(label="Marquez"))
        reachable = r.ok
    except requests.RequestException:
        reachable = False
    if not reachable:
        hint = ("bin/demo docker up" if label == "marquez"
                else "docker/ocp/install-marquez-ocp.sh, or set OPENLINEAGE_OCP_URL")
        progress.detail(SRC, f"{label} not reachable at {url} — {hint}", "SKIP")
        return _outcome("skipped", "not reachable", url)
    rc, sent, failed = _send_events(args, project_dir, target_path, profile_name, label)
    if rc:
        return _outcome("failed", f"{failed} of {sent + failed} events rejected (exit {rc})",
                        url, sent, failed)
    return _outcome("ok", "", url, sent, failed)


def main(argv: list[str] | None = None) -> int:
    """Send the events for the dbt run whose artifacts are on disk.

    Each configured backend receives the events independently, so a Marquez
    outage does not block a Manta emission (and vice versa). The outcome is
    printed as one ``lineage: manta=… marquez=…`` line and recorded per backend
    in ``.state/lineage.json``.

    Exit codes: 0 every configured backend that was tried succeeded (or none
    is configured); 1 run_results.json or openlineage-dbt is missing; 2 a
    backend that should have received the events did not (rejected events,
    rejected credential, unreachable Manta, no TLS trust); 3 nothing failed but
    Manta was skipped because the Presto DSD does not exist yet.
    """
    args = parse_args(argv)

    project_dir = str(args.project_dir)
    target_path = resolve_target_path(args.project_dir, args.target_path)
    profile_name = resolve_profile_name(args.project_dir, args.profile)

    progress.banner("OpenLineage emission", [
        ("Project", project_dir),
        ("Target path", target_path or "(unresolved)"),
        ("Profile", profile_name),
        ("Namespace", os.environ.get("OPENLINEAGE_NAMESPACE",
                                     os.environ.get("WXD_SCHEMA", "dbt_lh"))),
        ("Backend", args.backend),
    ])

    patch_openlineage()
    patch_logging()

    # Verify artifacts exist once — shared across both backends.
    run_results = (
        os.path.join(target_path, "run_results.json")
        if target_path
        else os.path.join(project_dir, "target", "run_results.json")
    )
    if not os.path.isfile(run_results):
        progress.detail(
            SRC,
            f"run_results.json not found at {run_results} — fix: "
            f"(1) run dbt first: bin/demo dbt run, "
            f"(2) pass --target-path /absolute/path/to/target, or "
            f"(3) set DBT_TARGET_PATH in .env",
            "FAIL",
        )
        return 1

    outcomes: dict[str, dict] = {}

    # ── Manta ────────────────────────────────────────────────────────────────
    if args.backend in ("manta", "auto"):
        # resolve_manta_transport() removes OPENLINEAGE_URL to prevent the library's
        # env-var fast-path from overriding the YAML config file.  Save it first so
        # the Marquez branch (which runs next in 'auto' mode) can still read it.
        _saved_ol_url = os.environ.get("OPENLINEAGE_URL", "")
        _clean_manta_transport_env()
        if rec := _emit_manta(args, project_dir, target_path, profile_name):
            outcomes["manta"] = rec
        # Restore OPENLINEAGE_URL for the Marquez branch.
        if _saved_ol_url:
            os.environ["OPENLINEAGE_URL"] = _saved_ol_url

    # ── Marquez ───────────────────────────────────────────────────────────────
    if args.backend in ("marquez", "auto"):
        local_url = os.environ.get("OPENLINEAGE_URL", "").strip()
        if rec := _emit_marquez(args, project_dir, target_path, profile_name):
            outcomes["marquez"] = rec
        # the OpenShift Marquez too: skipped (not failed) when it is not installed / not reachable
        ocp_url = derived_ocp_marquez_url()
        if args.backend == "auto" and ocp_url and ocp_url.rstrip("/") != (local_url or "").rstrip("/"):
            if rec := _emit_marquez(args, project_dir, target_path, profile_name,
                                    url_override=ocp_url, label="marquez-ocp"):
                outcomes["marquez-ocp"] = rec
            if local_url:
                os.environ["OPENLINEAGE_URL"] = local_url

    record_outcomes(outcomes)
    failed = [n for n, r in outcomes.items() if r["outcome"] in FAILED_OUTCOMES]
    line = " ".join(f"{n}={r['outcome']}"
                    + (f"({r['events_ok']} events)" if r["outcome"] == "ok" else "")
                    for n, r in outcomes.items()) or "no backend configured"
    progress.detail(SRC, f"lineage: {line}", "FAIL" if failed else "OK")
    for n in failed:
        progress.detail(SRC, f"  {n}: {outcomes[n]['reason']}", "FAIL")
    if failed:
        return 2
    if outcomes.get("manta", {}).get("outcome") == "skipped":
        return 3
    return 0


if __name__ == "__main__":
    sys.exit(main())
