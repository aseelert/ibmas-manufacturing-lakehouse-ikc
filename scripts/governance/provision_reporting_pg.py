#!/usr/bin/env python3
"""Optional reporting PostgreSQL for CPD: deploy it, register it, grant the roles.

What it does, in order — every step is idempotent:

  1. deploy      PostgreSQL 18 into namespace `cpd-postgres`, or — when it is
                 already running — re-sync its Secret, role password and schemas
                 (scripts/governance/deploy_reporting_postgres.sh; plain
                 Deployment, no operator)
  2. connection  a PostgreSQL connection in the Platform assets catalog, plus a
                 reference to it in the demo project — the same shape as the
                 watsonx.data Presto connection
  3. DSD         a Data Source Definition for the same host:port
  4. permissions give `cpadmin` the roles the reporting / data-quality features
                 need, additively through a user group (see grant_roles)
  5. reporting   register the connection as the IKC reporting data mart, with a
                 zone for the demo project and governed catalog — re-registered
                 when an existing zone no longer names them

Names follow the Presto ones: WXD_CPD_PG_CONNECTION=ibmas-reporting-postgres-con,
WXD_CPD_PG_DSD=ibmas-reporting-postgres-dsd.

Password: WXD_REPORTING_PG_PASSWORD. When it is empty a random one is generated,
written to .env and synced into the database role and the CPD connection — it is
never the CPD admin password.

This database is an extra. A failed step is printed as an error and the other
steps still run; the script then exits 1 (--strict is accepted for compatibility
and changes nothing). `bin/demo run-all` records that as a warning and carries
on — never-fatal is decided there, not here.
"""
from __future__ import annotations

import argparse
import json
import os
import secrets
import shutil
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "scripts"))
sys.path.insert(0, str(REPO / "scripts" / "governance"))

try:
    from dotenv import load_dotenv
    load_dotenv(REPO / ".env", override=False)
except ImportError:  # pragma: no cover
    pass

import provision_cpd_catalog as pcc  # noqa: E402
from lib import oc_env  # noqa: E402
from provision_ikc import resolve_token, _env, _ssl_verify  # noqa: E402

progress = pcc.progress
SRC = "reporting-pg"
NS = "cpd-postgres"

# What the reporting and data-quality features check for. Chosen from the roles the
# instance actually lists (GET /usermgmt/v1/roles). Anything not listed here is not
# granted: this is not "all roles".
GROUP_NAME = "ibmas-demo-reporting"
GROUP_ROLES = [
    "wkc_reporting_administrator",      # Reporting UI / reporting queries (IKCBI2019E)
    "wkc_data_quality_analyst_role",    # data quality rules and their output
    "wkc_data_steward_role",            # governance artifacts and assets
]


#: The label postgres.yaml puts on the namespace. Nothing is applied into, or
#: deleted with, a `cpd-postgres` namespace that does not carry it.
NS_OWNER_LABEL = "app.kubernetes.io/part-of"
NS_OWNER_VALUE = "ibmas-lakehouse-demo"

#: How our PostgreSQL connection and DSD were recognised before they carried
#: pcc.owner_marker(): both descriptions have always named this repo's files.
#: The sibling demo's reporting objects (Crunchy PG in cpd-instance) do not.
PG_LEGACY_MARKERS = ("scripts/governance/provision_reporting_pg.py",
                     "docs/operations/reporting-database.md")


def names() -> dict:
    return {
        "connection": os.getenv("WXD_CPD_PG_CONNECTION", "").strip() or "ibmas-reporting-postgres-con",
        "dsd": os.getenv("WXD_CPD_PG_DSD", "").strip() or "ibmas-reporting-postgres-dsd",
        "host": os.getenv("WXD_REPORTING_PG_HOST", "").strip() or f"reporting-postgres.{NS}.svc.cluster.local",
        "port": os.getenv("WXD_REPORTING_PG_PORT", "").strip() or "5432",
        "db": os.getenv("WXD_REPORTING_PG_DB", "").strip() or "ibmas_reporting",
        "user": os.getenv("WXD_REPORTING_PG_USER", "").strip() or "ibmas_reporting_user",
        "schema": os.getenv("WXD_REPORTING_PG_SCHEMA", "").strip() or "ibmas_reporting",
        # The same variable deploy_reporting_postgres.sh creates the schema from.
        "zone": os.getenv("WXD_REPORTING_PG_ZONE_SCHEMA", "").strip() or "manufacturing",
        # Its own secret — never the CPD admin password (ensure_password).
        "password": os.getenv("WXD_REPORTING_PG_PASSWORD", "").strip(),
    }


def ensure_password(dry_run: bool, can_sync: bool) -> bool:
    """Make WXD_REPORTING_PG_PASSWORD exist. Returns True when it was generated now.

    It used to default to WXD_CPD_PASSWORD, which put the CPD platform admin
    password into a Kubernetes Secret, a PostgreSQL role, a CPD connection
    asset (ssl off) and a remote exec command line. A generated one is written
    to .env (unquoted, so every reader sees the same value) and to os.environ,
    so names() and the deploy subprocess both see it in this same run.

    `can_sync` is False under --skip-deploy: a new password nobody pushes into
    the database role would only break the connection, so that is refused.
    """
    if os.getenv("WXD_REPORTING_PG_PASSWORD", "").strip():
        return False
    if not can_sync:
        raise RuntimeError("WXD_REPORTING_PG_PASSWORD is not set and --skip-deploy "
                           "cannot sync a new one into the database — set it in .env "
                           "to the role's current password")
    if dry_run:
        progress.detail(SRC, "[dry-run] would generate WXD_REPORTING_PG_PASSWORD "
                             "into .env")
        return False
    pw = secrets.token_urlsafe(24)
    env_path = REPO / ".env"
    try:
        from dotenv import set_key
        # token_urlsafe is [A-Za-z0-9_-]: unquoted reads back identically everywhere
        set_key(str(env_path), "WXD_REPORTING_PG_PASSWORD", pw, quote_mode="never")
        os.chmod(env_path, 0o600)   # dotenv rewrites via a temp file; .env holds secrets
    except Exception as exc:                          # noqa: BLE001
        raise RuntimeError(f"could not write WXD_REPORTING_PG_PASSWORD to "
                           f"{env_path.name}: {type(exc).__name__}") from None
    os.environ["WXD_REPORTING_PG_PASSWORD"] = pw
    progress.detail(SRC, f"generated a reporting database password into "
                         f"{env_path.name} (WXD_REPORTING_PG_PASSWORD)", "OK")
    return True


_OC_STATE: dict = {}


def _use_oc(login: bool = True) -> str:
    """Point oc at the .env login (.state/kubeconfig) — once, on first use, never at import.

    Importing this module (bin/demo's flag check runs `--help`, reset's verify
    probe reads PG_LEGACY_MARKERS) must not log in or rewrite .state/kubeconfig.
    login=False (dry runs) uses the private kubeconfig as it is: no OAuth round
    trip, no file written; an expired login then reads as "not logged in".
    Returns "" or the reason oc is unusable.
    """
    if "why" not in _OC_STATE:
        if login:
            _OC_STATE["why"] = oc_env.use()
        else:
            path = oc_env.use_existing()
            _OC_STATE["why"] = "" if path == str(oc_env.KUBECONFIG) else \
                "no .env oc login yet (.state/kubeconfig) — a real run logs in"
    return _OC_STATE["why"]


def _oc_ready(login: bool = True) -> str:
    """"" when oc can be used with the .env credentials, else the reason."""
    if not shutil.which("oc"):
        return "`oc` not found"
    why = _use_oc(login)
    if why:
        return f"oc: {why}"
    try:
        who = subprocess.run(["oc", "--request-timeout=15s", "whoami"],
                             capture_output=True, text=True, timeout=30)
    except subprocess.TimeoutExpired:
        return "oc whoami timed out after 30s (check VPN / WXD_OPENSHIFT_API)"
    if who.returncode != 0:
        return "oc is not logged in (check WXD_OPENSHIFT_API / WXD_OC_USER / WXD_OC_PASSWORD)"
    return ""


def namespace_owner() -> str | None:
    """The namespace's part-of label; None when the namespace does not exist.

    Raises when the namespace cannot be read for another reason — "cannot
    tell" must never be treated as "absent".
    """
    r = subprocess.run(["oc", "get", "namespace", NS, "-o",
                        "jsonpath={.metadata.labels.app\\.kubernetes\\.io/part-of}"],
                       capture_output=True, text=True, timeout=60)
    if r.returncode != 0:
        if "NotFound" in (r.stderr or "") or "not found" in (r.stderr or ""):
            return None
        raise RuntimeError(f"cannot read namespace {NS}: {(r.stderr or '').strip()[-200:]}")
    return r.stdout.strip()


# --------------------------------------------------------------------------- 1
def deploy(dry_run: bool) -> bool:
    """Deploy the database, or re-sync it when it already runs. True when synced.

    Always runs deploy_reporting_postgres.sh, which is idempotent: it applies
    the manifest and the Secret, waits for the rollout, and sets the role
    password and CREATE SCHEMA IF NOT EXISTS for both schemas. It used to be
    skipped whenever the pod was ready — and with it every repair: a password
    changed in .env never reached the role, and a namespace deployed before the
    zone schema existed never got it.
    """
    why = _oc_ready(login=not dry_run)
    if why and dry_run:
        # A dry run never logs in (that writes .state/kubeconfig); say what it skipped.
        progress.detail(SRC, f"[dry-run] {why} — namespace check skipped; a real run "
                             f"logs in and deploys / re-syncs {NS}", "SKIP")
        return False
    if why:
        raise RuntimeError(f"{why} — cannot check or deploy the database "
                           f"(pass --skip-deploy if it already exists)")
    owner = namespace_owner()
    if owner is not None and owner != NS_OWNER_VALUE:
        raise RuntimeError(f"namespace {NS} exists but is not this demo's "
                           f"({NS_OWNER_LABEL}={owner or '<unset>'}) — not deploying into it")
    probe = subprocess.run(["oc", "-n", NS, "get", "deploy", "reporting-postgres",
                            "-o", "jsonpath={.status.readyReplicas}"],
                           capture_output=True, text=True, timeout=60)
    running = probe.returncode == 0 and probe.stdout.strip() not in ("", "0")
    if running:
        progress.detail(SRC, f"PostgreSQL already running in {NS} — re-syncing the "
                             f"role password and schemas", "OK")
    if dry_run:
        progress.detail(SRC, f"[dry-run] would run deploy_reporting_postgres.sh "
                             f"({'re-sync' if running else 'deploy'} into {NS})")
        return False
    if not running:
        progress.detail(SRC, f"deploying PostgreSQL into {NS} (first start takes a minute)")
    script = REPO / "scripts" / "governance" / "deploy_reporting_postgres.sh"
    res = subprocess.run(["bash", str(script)], capture_output=True, text=True, timeout=600)
    tail = (res.stderr or res.stdout).strip().splitlines()[-3:]
    if res.returncode != 0:
        raise RuntimeError("deploy failed: " + " | ".join(tail))
    progress.detail(SRC, tail[-1] if tail else "deployed", "OK")
    return True


# --------------------------------------------------------------------------- 2
def connection_props(n: dict) -> dict:
    """PostgreSQL connector properties (contract read from the registry:
    host, port, database, username, password required; ssl defaults false).
    The in-cluster service has no TLS, so ssl stays off."""
    return {
        "host": n["host"], "port": n["port"], "database": n["db"],
        "username": n["user"], "password": n["password"], "ssl": "false",
        "query_timeout": "300",
    }


def _connection_is_ours(api, n: dict, platform_id: str) -> bool:
    c = pcc.find_connection_obj(api, n["connection"], catalog_id=platform_id)
    return bool(c) and pcc.is_ours((c.get("entity") or {}).get("description"),
                                   legacy=PG_LEGACY_MARKERS)


def push_password(api, conn_id: str, platform_id: str, password: str) -> None:
    """Rewrite the platform connection's stored password from .env.

    Same contract as provision_cpd_catalog.check_connection_credentials: a
    json-patch array (a merge body is 415), `add` doubling as replace. The
    password is never compared — CPD does not return it — so this is only sent
    when the role was just synced to a new one, or the connection test failed.
    """
    r = api.request("PATCH", f"/v2/connections/{conn_id}?catalog_id={platform_id}",
                    write=True,
                    json=[{"op": "add", "path": "/properties/password", "value": password}],
                    headers={"Content-Type": "application/json-patch+json"})
    if api.dry_run:
        return
    if not api.ok(r):
        raise RuntimeError(f"updating the connection password failed — {api.why(r)}")
    progress.detail(SRC, "connection password updated from .env", "OK")


def ensure_connections(api, n: dict, platform_id: str, *, role_synced: bool = False,
                       new_password: bool = False) -> str:
    """Platform connection + project reference, then a real connection test.

    `role_synced` says the database role holds n["password"] as of this run
    (deploy() succeeded). Only then may the connection's stored password be
    rewritten: right away when `new_password`, or once after a failed test —
    that is the leftover-namespace case, where the role and the connection
    drifted apart. A connection that is not ours is never rewritten.
    """
    # A dry run without one is the run that would generate it (ensure_password
    # already refused the --skip-deploy case), so it is not a problem there.
    if not n["password"] and not api.dry_run:
        raise RuntimeError("no password: set WXD_REPORTING_PG_PASSWORD in .env "
                           "(or run without --skip-deploy to generate one)")
    dstype = pcc.resolve_datasource_type(api, "postgresql")
    desc = (f"Reporting PostgreSQL 18 on OpenShift ({n['host']}:{n['port']}), database "
            f"{n['db']}, schema {n['schema']}. Created by scripts/governance/provision_reporting_pg.py. "
            f"{pcc.owner_marker()}")
    conn_id = pcc.ensure_connection(api, n["connection"], dstype, connection_props(n),
                                    catalog_id=platform_id, description=desc,
                                    legacy_markers=PG_LEGACY_MARKERS,
                                    owner_env="WXD_CPD_PG_CONNECTION")
    ours = api.dry_run or _connection_is_ours(api, n, platform_id)
    if role_synced and new_password and ours:
        push_password(api, conn_id, platform_id, n["password"])
    # Same shape as the Presto connection: the credential lives once in the platform
    # catalog, the project holds a reference to it.
    project_id = pcc.find_project(api, pcc.PROJECT_NAME)
    if not project_id:
        progress.detail(SRC, f"project '{pcc.PROJECT_NAME}' does not exist yet — the "
                             f"project reference is created on the next run "
                             f"(after `bin/demo catalog`)", "WARN")
    else:
        ref_id = pcc.ensure_connection(api, n["connection"], dstype, None, project_id=project_id,
                                       description=desc, ref=(platform_id, conn_id))
        if not api.dry_run:
            # Discovery is the connection test: it makes CPD itself open a session to
            # the database, so wrong credentials or a blocked network fail here.
            try:
                top = pcc.discover_paths(api, ref_id, project_id, "/")
            except pcc.CPDError as exc:
                if not (role_synced and ours):
                    raise
                progress.detail(SRC, f"connection test failed ({str(exc)[:120]}) — the "
                                     f"stored password may predate the role's; "
                                     f"rewriting it once", "WARN")
                push_password(api, conn_id, platform_id, n["password"])
                top = pcc.discover_paths(api, ref_id, project_id, "/")
            progress.detail(SRC, f"CPD reaches the database: {', '.join(top[:5]) or '(no paths)'}", "OK")
            # Discovery paths are /schema/table, so the top level lists schemas.
            if f"/{n['schema']}" in top:
                tables = pcc.discover_paths(api, ref_id, project_id, f"/{n['schema']}")
                progress.detail(SRC, f"schema {n['schema']} visible, {len(tables)} table(s)", "OK")
            else:
                raise RuntimeError(f"CPD connects but schema '{n['schema']}' is not visible")
    return conn_id


# --------------------------------------------------------------------------- 3
def ensure_dsd(api, n: dict, platform_id: str) -> str | None:
    obj = pcc.find_dsd_obj(api, n["dsd"], platform_id)
    existing = obj["metadata"]["asset_id"] if obj else None
    if existing:
        progress.detail(SRC, f"DSD '{n['dsd']}' already exists  {existing}", "OK")
        if not pcc.is_ours((obj.get("metadata") or {}).get("description"),
                           legacy=PG_LEGACY_MARKERS):
            progress.detail(SRC, pcc.foreign_hint("DSD", n["dsd"], "WXD_CPD_PG_DSD"), "WARN")
        return existing
    dstype = pcc.resolve_datasource_type(api, "postgresql")
    payload = {
        "metadata": {
            "name": n["dsd"],
            "description": f"Reporting PostgreSQL ({n['host']}:{n['port']}) — see "
                           f"docs/operations/reporting-database.md {pcc.owner_marker()}",
            "asset_type": "ibm_data_source",
            "origin_country": "us",
            "rov": {"mode": 0},
        },
        "entity": {"ibm_data_source": {
            "data_source_state": "ACTIVE",
            "data_source_type_id": dstype,
            # port is a NUMBER here (unlike the connection's string properties)
            "data_source_endpoints": {"values": [{"host": n["host"], "port": int(n["port"])}]},
        }},
    }
    r = api.post(f"/v2/assets?catalog_id={platform_id}", json=payload)
    if api.dry_run:
        return "<dsd-id>"
    if not api.ok(r):
        msg = api.why(r)
        if "already exist" in msg.lower() or "ReservedValue" in msg:
            for _ in range(5):          # CAMS search lags a DSD created moments ago
                time.sleep(3)
                existing = pcc.find_dsd(api, n["dsd"], platform_id)
                if existing:
                    progress.detail(SRC, f"DSD '{n['dsd']}' adopted  {existing}", "OK")
                    return existing
        raise RuntimeError(f"DSD create failed — {msg}")
    dsd_id = r.json()["metadata"]["asset_id"]
    progress.detail(SRC, f"DSD '{n['dsd']}' created  {dsd_id}", "OK")
    return dsd_id


# --------------------------------------------------------------------------- 4
def grant_roles(api, username: str) -> None:
    """Give `username` the reporting roles through a group — additive.

    Deliberately NOT `PUT /icp4d-api/v1/users/<user>`: that call replaces the whole
    role list, so a wrong body on a single-admin cluster removes admin. A group's
    roles are added to the user's own and nothing is replaced.
    """
    r = api.get("/usermgmt/v1/roles")
    if not api.ok(r):
        raise RuntimeError(f"cannot list roles — {api.why(r)}")
    available = {x.get("id") for x in r.json().get("rows", [])}
    wanted = [x for x in GROUP_ROLES if x in available]
    missing = [x for x in GROUP_ROLES if x not in available]
    if missing:
        progress.detail(SRC, f"roles not present on this instance, skipped: {missing}", "WARN")
    if not wanted:
        raise RuntimeError("none of the wanted roles exist on this instance")

    # find or create the group
    gid = None
    g = api.get("/usermgmt/v2/groups?limit=200")
    if api.ok(g):
        for row in g.json().get("results", []) or g.json().get("groups", []) or []:
            if row.get("name") == GROUP_NAME:
                gid = row.get("group_id") or row.get("id")
    if not gid:
        c = api.post("/usermgmt/v2/groups", json={
            "name": GROUP_NAME,
            "description": "Roles for the Manufacturing Lakehouse demo: reporting, data quality, stewardship",
            "role_identifiers": wanted,
        })
        if api.dry_run:
            return
        if not api.ok(c):
            raise RuntimeError(f"group create failed — {api.why(c)}")
        gid = (c.json().get("group_id") or c.json().get("id")
               or (c.json().get("_messageCode_") and None))
        progress.detail(SRC, f"group '{GROUP_NAME}' created  roles: {', '.join(wanted)}", "OK")
    else:
        progress.detail(SRC, f"group '{GROUP_NAME}' exists  {gid}", "OK")
    if not gid:
        raise RuntimeError("group id not returned — add the user in Manage > Access control")

    # The group API identifies members by numeric uid, not by username.
    ur = api.get(f"/usermgmt/v1/user/{username}")
    body = ur.json() if api.ok(ur) else {}
    uid = str(body.get("uid") or (body.get("UserInfo") or {}).get("uid") or "")
    if not uid:
        raise RuntimeError(f"cannot resolve the uid of '{username}' — {api.why(ur)}")
    # The group-members body is not published on this build (HTTP 400 "failed schema
    # validation" for user_identifiers with a uid or a username), so the roles are
    # added to the user directly, with a read-back and a restore.
    if api.dry_run:
        progress.detail(SRC, f"[dry-run] would add {', '.join(wanted)} to {username} (uid {uid})")
        return
    grant_roles_direct(api, username, wanted)
    progress.detail(SRC, "the new roles are inside the JWT: existing tokens (MCP servers, "
                         "open sessions) need a fresh login to see them", "WARN")


def grant_roles_direct(api, username: str, wanted: list[str]) -> None:
    """Add the missing roles to the user's own role list, with a safety net.

    `PUT /icp4d-api/v1/users/<user>` REPLACES user_roles, so: read the current list
    first, send current + missing (never less), read it back, and if the original
    roles are not all still there put the original list back. A second Admin user
    (kubeadmin) exists on this cluster, so a bad write is recoverable.
    """
    ur = api.get(f"/usermgmt/v1/user/{username}")
    if not api.ok(ur):
        raise RuntimeError(f"cannot read roles of {username} — {api.why(ur)}")
    current = ur.json().get("user_roles")
    if not isinstance(current, list) or not current:
        raise RuntimeError(f"unexpected role list for {username} ({current!r}); refusing to write")
    missing = [r for r in wanted if r not in current]
    if not missing:
        progress.detail(SRC, f"{username} already holds: {', '.join(wanted)}", "OK")
        return
    w = api.request("PUT", f"/icp4d-api/v1/users/{username}", write=True,
                    json={"user_roles": current + missing})
    if not api.ok(w):
        raise RuntimeError(f"role update refused — {api.why(w)}")
    back = api.get(f"/usermgmt/v1/user/{username}")
    after = (back.json().get("user_roles") if api.ok(back) else None) or []
    if all(r in after for r in current) and all(r in after for r in missing):
        progress.detail(SRC, f"{username} roles +{', '.join(missing)}  (verified by read-back)", "OK")
        return
    api.request("PUT", f"/icp4d-api/v1/users/{username}", write=True, json={"user_roles": current})
    raise RuntimeError(f"role read-back did not match (now {after}); original roles restored")


# --------------------------------------------------------------------------- 5
TENANT = os.getenv("WXD_REPORTING_TENANT_ID", "").strip() or "999"   # CPD's single tenant


def _zone_ids(body: dict, zone_name: str) -> tuple[set, set] | None:
    """(project ids, catalog ids) the registration's zone `zone_name` covers.

    GET /v3/reporting/{tenant}/register answers (read live 2026-10-16)
        "schema_zone_mapping": {"active": [{"schema_name": "manufacturing",
            "projects": [{"id": "...", "status": "ACTIVE", ...}],
            "catalogs": [], "categories": []}], "awating_commit": []}
    — not the {"project_ids": [...]} shape the register POST takes. Entries
    still "awating_commit" (sic) count as covered. None when the field is not
    there at all, so a caller can tell "cannot compare" from "zone missing".
    """
    m = body.get("schema_zone_mapping")
    if not isinstance(m, dict):
        return None
    projects, catalogs = set(), set()
    for bucket in ("active", "awating_commit", "awaiting_commit"):
        for z in m.get(bucket) or []:
            if not isinstance(z, dict) or z.get("schema_name") != zone_name:
                continue
            projects |= {p.get("id") for p in z.get("projects") or [] if isinstance(p, dict)}
            projects |= set(z.get("project_ids") or [])
            catalogs |= {c.get("id") for c in z.get("catalogs") or [] if isinstance(c, dict)}
            catalogs |= set(z.get("catalog_ids") or [])
    return projects, catalogs


def _wait_unregistered(api, base: str, budget: int = 60) -> None:
    """Poll GET /register until the reset has taken (non-2xx), bounded."""
    deadline = time.time() + budget
    while time.time() < deadline:
        if not api.ok(api.get(f"{base}/register")):
            return
        time.sleep(3)
    progress.detail(SRC, f"the registration still answers after {budget}s — "
                         f"registering anyway", "WARN")


def register_reporting(api, n: dict, platform_id: str, conn_id: str, reset: bool = False) -> None:
    """Set up the reporting data mart: register the connection, then start the sync.

    This is what "Configuration and settings > Setup reporting" does in the UI. The
    IKC BiData Reporting Service (wkc-bi-data-service, /v3/reporting) copies IKC data
    (assets, glossary, workflows, ...) into a PostgreSQL database that the tenant
    registers by platform catalog id + connection id. Until a tenant is registered,
    every reporting call answers IKCBI2008E "Tenant not registered" and the
    "Reporting queries" page stays disabled. Needs manage_reporting in the token.

    schema_zone_mapping is the UI's "Add schemas": one zone that reports on this
    demo's project and governed catalog.

    An existing registration is reconciled, not just accepted: its zone is only
    written at register time, so a project recreated by `catalog --drop` + `--run`
    (new GUID), or a governed catalog created after the first registration
    (`catalog --publish`), would never be reported on. When the current project,
    or a catalog that exists, is missing from the zone, the tenant is reset and
    registered again. A catalog that does not exist yet is not drift.

    The reset and the register are two calls: when the register fails after an
    automatic reset, the tenant is left unregistered (reporting off, data kept)
    until a rerun; the error says so and names the rerun. The previous
    registration body is not replayed — its GET shape is not the POST shape.
    """
    base = f"/v3/reporting/{TENANT}"
    project_id = pcc.find_project(api, pcc.PROJECT_NAME)
    cat = pcc.find_catalog(api, pcc.TARGET_CATALOG_NAME)
    cat_id = ((cat or {}).get("metadata") or {}).get("guid")

    cur = api.get(f"{base}/register")
    if api.ok(cur) and not reset:
        body = cur.json()
        used = body.get("platform_asset_connection_id")
        if used not in (None, conn_id):
            raise RuntimeError(f"the tenant is registered with another connection ({used}); "
                               f"reset it first: bin/demo reporting-db --register-only --reset")
        covered = _zone_ids(body, n["zone"])
        if covered is None:
            progress.detail(SRC, f"tenant {TENANT} is already registered; its zone mapping "
                                 f"is not readable here — if reports miss the project or "
                                 f"catalog: bin/demo reporting-db --register-only --reset",
                            "WARN")
        else:
            have_p, have_c = covered
            drift = []
            if project_id and project_id not in have_p:
                drift.append(f"project {project_id} (zone has: {', '.join(sorted(have_p)) or 'none'})")
            if cat_id and cat_id not in have_c:
                drift.append(f"catalog {cat_id} (zone has: {', '.join(sorted(have_c)) or 'none'})")
            if drift:
                progress.detail(SRC, f"zone '{n['zone']}' does not cover: {'; '.join(drift)} — "
                                     f"re-registering", "WARN")
                reset = True
            else:
                progress.detail(SRC, f"tenant {TENANT} is already registered for reporting, "
                                     f"zone up to date", "OK")
    was_reset = False
    if reset:
        # Stops the sync and deletes the registration (not the data in the database).
        # From here until the register POST below succeeds, the tenant has NO
        # reporting registration — a failure is reported as exactly that.
        was_reset = api.ok(cur)
        rr = api.post(f"{base}/reset")
        if not api.dry_run:
            progress.detail(SRC, "registration reset" if api.ok(rr)
                            else f"reset answered {api.why(rr)} (continuing)", "OK" if api.ok(rr) else "WARN")
            _wait_unregistered(api, base)
        cur = None
    if cur is None or not api.ok(cur):
        zone: dict = {"schema_name": n["zone"]}
        if project_id:
            zone["project_ids"] = [project_id]
        if cat_id:
            zone["catalog_ids"] = [cat_id]
        body = {
            "global_schema_name": n["schema"],
            "platform_asset_catalog_id": platform_id,
            "platform_asset_connection_id": conn_id,
            "data_protection_rules": {"enabled": True},
            "workflows": {"enabled": True},
            "user_profiles": {"enabled": False},
        }
        if project_id or cat_id:
            body["schema_zone_mapping"] = [zone]
        r = api.post(f"{base}/register", json=body)
        if api.dry_run:
            return
        if not api.ok(r):
            if was_reset:
                raise RuntimeError(
                    f"register failed — {api.why(r)}. The previous registration was reset "
                    f"just before, so IKC reporting is OFF until a register succeeds "
                    f"(the data already in the database is kept): fix the cause, then "
                    f"bin/demo reporting-db --register-only")
            raise RuntimeError(f"register failed — {api.why(r)}")
        progress.detail(SRC, f"tenant {TENANT} registered: schema {n['schema']} on "
                             f"'{n['connection']}', zone '{n['zone']}'"
                             f"{' re-registered' if reset else ''}", "OK")
    s = api.post(f"{base}/start")
    if api.dry_run:
        return
    if not api.ok(s) and "already" not in (s.text or "").lower():
        raise RuntimeError(f"start of the synchronisation failed — {api.why(s)}")
    progress.detail(SRC, "synchronisation of IKC data into the reporting database started", "OK")
    st = api.get(f"{base}/register")
    if api.ok(st):
        # Only the state fields: the registration body also carries user_apikey,
        # and a slice of the whole JSON once printed it.
        b = st.json()
        state = {k: b.get(k) for k in ("status", "sync_state") if k in b}
        progress.detail(SRC, f"status: {json.dumps(state)[:260]}")


# --------------------------------------------------------------------------- drop
def _registration(api) -> dict | None:
    """The tenant's reporting registration, None when there is none.

    "Not registered" answers IKCBI2008E; anything else that is not 2xx is
    "cannot tell" and raises — a drop must not read an outage as "nothing
    registered", and must not reset a registration it cannot see.
    """
    r = api.get(f"/v3/reporting/{TENANT}/register")
    if api.ok(r):
        return r.json()
    if r is not None and (r.status_code == 404 or "IKCBI2008E" in (r.text or "")
                          or "not registered" in (r.text or "").lower()):
        return None
    raise RuntimeError(f"cannot read the reporting registration — {api.why(r)}")


def drop_reporting(dry_run: bool, assume_yes: bool) -> int:
    """Remove everything this module created, in reverse order of creation.

    reporting registration -> project connection reference -> platform connection
    -> DSD -> the cpd-postgres namespace (pod, PVC, Secret). The user group
    ibmas-demo-reporting and the roles added to cpadmin are listed as kept, never
    removed (see step 5 below). Each CPD object is read
    back until gone. The project reference goes first because CPD refuses to delete
    a platform connection that something still points at. Idempotent: a missing
    object is skipped. Run it BEFORE `provision_cpd_catalog.py --drop` is not needed
    - it handles the project reference itself - but both orders end clean.

    Only what is ours goes. The registration is cluster-wide (one tenant), so it
    is reset only when it points at OUR PostgreSQL connection; the connection and
    DSD only when they carry our owner marker (or the legacy descriptions); the
    namespace only when it carries postgres.yaml's part-of label. Anything else
    is listed as kept. A lookup that fails is a failure (rc 1), never "absent".
    """
    n = names()
    rc = 0
    progress.banner("Drop reporting PostgreSQL", [
        ("Connection", n["connection"]), ("DSD", n["dsd"]), ("Namespace", NS),
        ("Mode", "DRY-RUN" if dry_run else "live"),
    ])
    if not assume_yes and not dry_run:
        if not sys.stdin.isatty():
            print("  Refusing to drop non-interactively without --yes.", file=sys.stderr)
            return 1
        if input("  Type DELETE to proceed (anything else aborts): ").strip() != "DELETE":
            print("  Aborted - nothing was deleted.", file=sys.stderr)
            return 1

    host = _env("WXD_CPD_HOST")
    token = resolve_token(
        auth_url=_env("WXD_CPD_AUTH_URL", f"https://{host}/icp4d-api/v1/authorize"),
        cpd_host=host, username=_env("WXD_CPD_USERNAME", "cpadmin"),
        verify=_ssl_verify(), env_path=REPO / ".env", method="auto")
    api = pcc.CPD(host, token, _ssl_verify(), dry_run=dry_run)
    try:
        platform_id = pcc.platform_catalog_guid(api)
        conn_obj = (pcc.find_connection_obj(api, n["connection"], catalog_id=platform_id)
                    if platform_id else None)
        dsd_obj = pcc.find_dsd_obj(api, n["dsd"], platform_id) if platform_id else None
        reg = _registration(api)
    except (pcc.CPDError, RuntimeError) as exc:
        progress.detail(SRC, f"cannot tell what exists — {exc}; nothing was deleted", "FAIL")
        return 1
    if not platform_id:
        progress.detail(SRC, "platform catalog not found - CPD objects skipped", "WARN")
    conn = conn_obj["metadata"]["asset_id"] if conn_obj else None
    conn_ours = bool(conn_obj) and pcc.is_ours(
        (conn_obj.get("entity") or {}).get("description"), legacy=PG_LEGACY_MARKERS)
    dsd = dsd_obj["metadata"]["asset_id"] if dsd_obj else None
    dsd_ours = bool(dsd_obj) and pcc.is_ours(
        (dsd_obj.get("metadata") or {}).get("description"), legacy=PG_LEGACY_MARKERS)

    # 1. reporting registration (stops the sync, deletes the registration)
    if reg is None:
        progress.detail(SRC, "no reporting registration", "OK")
    elif not conn or not conn_ours or reg.get("platform_asset_connection_id") != conn:
        progress.detail(SRC, f"reporting registration KEPT — it uses connection "
                             f"{reg.get('platform_asset_connection_id')}, not this demo's "
                             f"'{n['connection']}' ({conn or 'absent'})", "WARN")
    else:
        rs = api.post(f"/v3/reporting/{TENANT}/reset")
        progress.detail(SRC, "reporting registration reset" if dry_run or api.ok(rs)
                        else f"registration reset answered {api.why(rs)}",
                        "OK" if dry_run or api.ok(rs) else "WARN")
        if not dry_run:
            time.sleep(5)

    if platform_id:
        # 2. project reference, 3. platform connection
        if conn and not conn_ours:
            progress.detail(SRC, "KEPT  " + pcc.foreign_hint(
                "connection", n["connection"], "WXD_CPD_PG_CONNECTION"), "WARN")
        elif conn:
            try:
                project_id = pcc.find_project(api, pcc.PROJECT_NAME)
                ref = (pcc.find_connection(api, n["connection"], project_id=project_id)
                       if project_id else None)
            except pcc.CPDError as exc:
                progress.detail(SRC, f"cannot read the project reference — {exc}", "FAIL")
                return 1
            if ref:
                d = api.delete(f"/v2/connections/{ref}?project_id={project_id}")
                progress.detail(SRC, f"project connection reference {ref} deleted"
                                if dry_run or api.ok(d) else f"reference delete: {api.why(d)}",
                                "OK" if dry_run or api.ok(d) else "WARN")
            d = api.delete(f"/v2/connections/{conn}?catalog_id={platform_id}")
            if not dry_run and (not api.ok(d) or not pcc._confirm_gone(
                    f"connection {conn}",
                    lambda: pcc.find_connection(api, n["connection"], catalog_id=platform_id) is not None)):
                progress.detail(SRC, f"connection delete failed - {api.why(d)}", "FAIL")
                rc = 1
            else:
                progress.detail(SRC, f"platform connection '{n['connection']}' removed", "OK")
        else:
            progress.detail(SRC, "no platform connection", "OK")
        # 4. DSD
        if dsd and not dsd_ours:
            progress.detail(SRC, "KEPT  " + pcc.foreign_hint(
                "DSD", n["dsd"], "WXD_CPD_PG_DSD"), "WARN")
        elif dsd:
            d = api.delete(f"/v2/assets/{dsd}?catalog_id={platform_id}")
            if not dry_run and (not api.ok(d) or not pcc._confirm_gone(
                    f"DSD {dsd}", lambda: pcc.find_dsd(api, n["dsd"], platform_id) is not None)):
                progress.detail(SRC, f"DSD delete failed - {api.why(d)}", "FAIL")
                rc = 1
            else:
                progress.detail(SRC, f"DSD '{n['dsd']}' removed", "OK")
        else:
            progress.detail(SRC, "no DSD", "OK")

    # 5. the user group and cpadmin's roles — reported, never removed here.
    # [unverified] DELETE /usermgmt/v2/groups/{id}: the group API's write contract is not
    # verified on this build (its member body already answers 400 "failed schema
    # validation", see grant_roles), and a read-only check cannot prove a delete. The
    # roles went onto cpadmin directly (grant_roles_direct), and taking roles away from
    # the only admin is never automated. So both are listed with the manual way out.
    try:
        g = api.get("/usermgmt/v2/groups?limit=200")
        rows = (g.json().get("results", []) or g.json().get("groups", []) or []) if api.ok(g) else []
        gid = next((r.get("group_id") or r.get("id") for r in rows if r.get("name") == GROUP_NAME), None)
    except Exception:                                 # noqa: BLE001 — a report line only
        gid = None
    progress.detail(SRC, f"KEPT  user group '{GROUP_NAME}'" + (f" ({gid})" if gid else "")
                    + " and the roles added to cpadmin (" + ", ".join(GROUP_ROLES) + ") — "
                    "remove by hand if wanted: Administration > Access control "
                    "(User groups; Users > cpadmin > Roles)", "SKIP")

    # 6. the pod and everything in its namespace
    why = _oc_ready(login=not dry_run)
    if why and dry_run:
        progress.detail(SRC, f"[dry-run] {why} — namespace {NS} not checked", "SKIP")
        return rc
    if why:
        progress.detail(SRC, f"{why} - namespace {NS} left; run: oc delete namespace {NS}", "WARN")
        return 1
    try:
        owner = namespace_owner()
    except RuntimeError as exc:
        progress.detail(SRC, f"{exc} - namespace left", "FAIL")
        return 1
    if owner is None:
        progress.detail(SRC, f"namespace {NS} does not exist", "OK")
    elif owner != NS_OWNER_VALUE:
        # `oc apply` of postgres.yaml would have set it; without it this is
        # somebody else's namespace, PVCs included.
        progress.detail(SRC, f"namespace {NS} KEPT - it is not this demo's "
                             f"({NS_OWNER_LABEL}={owner or '<unset>'})", "WARN")
        rc = 1
    elif dry_run:
        progress.detail(SRC, f"[dry-run] would delete namespace {NS}")
    else:
        d = subprocess.run(["oc", "delete", "namespace", NS, "--wait=true", "--timeout=300s"],
                           capture_output=True, text=True, timeout=400)
        gone = subprocess.run(["oc", "get", "namespace", NS, "-o", "name"],
                              capture_output=True, text=True, timeout=60).returncode != 0
        if d.returncode == 0 and gone:
            progress.detail(SRC, f"namespace {NS} deleted (pod, PVC, Secret)", "OK")
        else:
            progress.detail(SRC, f"namespace delete failed: {(d.stderr or d.stdout).strip()[-200:]}", "FAIL")
            rc = 1
    return rc


# --------------------------------------------------------------------------- main
def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dry-run", action="store_true", help="print writes instead of doing them")
    ap.add_argument("--skip-deploy", action="store_true", help="the database already exists")
    ap.add_argument("--skip-roles", action="store_true", help="do not touch cpadmin's roles")
    ap.add_argument("--roles-only", action="store_true", help="only grant the roles")
    ap.add_argument("--reset", action="store_true",
                    help="reset the reporting registration first (use after a FAILED sync)")
    ap.add_argument("--skip-register", action="store_true",
                    help="do not set up the IKC reporting data mart")
    ap.add_argument("--register-only", action="store_true",
                    help="only register the connection with the reporting service and start the sync")
    ap.add_argument("--strict", action="store_true",
                    help="kept for compatibility: the script now always exits 1 when a step failed")
    ap.add_argument("--drop", action="store_true",
                    help="remove the registration, connection, DSD and the cpd-postgres namespace")
    ap.add_argument("--yes", "-y", action="store_true", help="skip the DELETE confirmation of --drop")
    args = ap.parse_args()

    pcc._build_names()
    if args.drop:
        return drop_reporting(args.dry_run, args.yes)
    n = names()
    problems: list[str] = []

    def attempt(label: str, fn):
        try:
            return fn()
        except Exception as exc:                      # noqa: BLE001 — optional feature
            msg = f"{label}: {exc}"
            problems.append(msg)
            progress.detail(SRC, f"ERROR {msg}", "FAIL")
            return None

    progress.banner("Reporting PostgreSQL (optional)", [
        ("Database", f"{n['db']} / schema {n['schema']} / user {n['user']}"),
        ("Service", f"{n['host']}:{n['port']}"),
        ("Connection", n["connection"]), ("DSD", n["dsd"]),
        ("Mode", "DRY-RUN" if args.dry_run else "live"),
    ])

    generated = role_synced = False
    if not args.roles_only and not args.register_only:
        generated = bool(attempt("password", lambda: ensure_password(
            args.dry_run, can_sync=not args.skip_deploy)))
        n = names()
    # Not under --register-only: deploy() always re-syncs now (it used to return
    # early when the pod was ready), and that needs the password this mode
    # never sets up — `catalog` points users here after every project rebuild.
    if not args.skip_deploy and not args.roles_only and not args.register_only:
        role_synced = bool(attempt("deploy", lambda: deploy(args.dry_run)))

    host = _env("WXD_CPD_HOST")
    token = attempt("authenticate", lambda: resolve_token(
        auth_url=_env("WXD_CPD_AUTH_URL", f"https://{host}/icp4d-api/v1/authorize"),
        cpd_host=host, username=_env("WXD_CPD_USERNAME", "cpadmin"),
        verify=_ssl_verify(), env_path=REPO / ".env", method="auto"))
    if token:
        api = pcc.CPD(host, token, _ssl_verify(), dry_run=args.dry_run)
        platform_id = conn_id = None
        if not args.roles_only or not args.skip_register:
            platform_id = attempt("catalogs", lambda: pcc.check_catalogs(api)["platform"]["guid"])
        if not args.roles_only and not args.register_only and platform_id:
            conn_id = attempt("connection", lambda: ensure_connections(
                api, n, platform_id, role_synced=role_synced, new_password=generated))
            attempt("data source definition", lambda: ensure_dsd(api, n, platform_id))
        if not args.skip_roles and not args.register_only:
            attempt("permissions", lambda: grant_roles(api, _env("WXD_CPD_USERNAME", "cpadmin")))
        if not args.skip_register and not args.roles_only and platform_id:
            if not conn_id:      # --register-only: look the platform connection up
                conn_id = attempt("connection lookup", lambda: pcc.find_connection(
                    api, n["connection"], catalog_id=platform_id))
            if conn_id:
                # Roles live inside the token: log in again so the reporting API sees
                # manage_reporting.
                fresh = attempt("re-authenticate", lambda: resolve_token(
                    auth_url=_env("WXD_CPD_AUTH_URL", f"https://{host}/icp4d-api/v1/authorize"),
                    cpd_host=host, username=_env("WXD_CPD_USERNAME", "cpadmin"),
                    verify=_ssl_verify(), env_path=REPO / ".env", method="auto"))
                if fresh:
                    api2 = pcc.CPD(host, fresh, _ssl_verify(), dry_run=args.dry_run)
                    attempt("reporting setup",
                            lambda: register_reporting(api2, n, platform_id, conn_id,
                                                       reset=args.reset))
            else:
                problems.append("reporting setup: the platform connection does not exist")
                progress.detail(SRC, "ERROR reporting setup: no platform connection", "FAIL")

    print("", file=sys.stderr)
    if problems:
        # Non-zero, so `bin/demo status` and run-all --resume see it; run-all
        # records the optional stage as a warning and carries on.
        print(f"  [reporting-pg] finished with {len(problems)} problem(s) — optional feature, "
              f"re-run  bin/demo reporting-db  once the cause is cleared:", file=sys.stderr)
        for p in problems:
            print(f"    - {p}", file=sys.stderr)
        return 1
    print("  [reporting-pg] done — see docs/operations/reporting-database.md", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
