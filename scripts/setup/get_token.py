#!/usr/bin/env python3
# -----------------------------------------------------------------------------
#  get_token.py — fetch a CPD bearer token, self-heal the API key, validate the instance
#
#  Location  : scripts/setup/get_token.py
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : Manufacturing Lakehouse — dbt + IKC demo
#  Author    : Alexander Seelert
#  Copyright : (c) 2026 Alexander Seelert — demo asset, provided as-is.
# -----------------------------------------------------------------------------
"""Fetch a CPD bearer token and validate the watsonx.data connection.

WHAT / WHY
  This is the connectivity smoke-test for the demo. It authenticates against
  Cloud Pak for Data (CPD), obtains a short-lived bearer token, and confirms
  the configured watsonx.data instance id is reachable. It rotates the
  long-lived API key only when explicitly told to (see API KEY ROTATION). Run it after prepare_watsonx_env.py and before any
  dbt / Presto / Spark step so that a broken credential surfaces here — with a
  clear message — instead of deep inside a dbt run.

AUTH STRATEGY
  WXD_API_KEY → POST /icp4d-api/v1/authorize with api_key → bearer token.
  The API key itself is never touched by a plain run.

API KEY ROTATION (opt-in only)
  On CPD 5.3 the only way to obtain a key, GET /usermgmt/v1/user/apiKey, MINTS
  a new one and invalidates the old one for every holder (Metabase,
  OpenMetadata, MCP servers, other checkouts, the CPD connection asset's stored
  credential → 561). So:
  - key rejected (401) or not set: stop with a hint — unless --allow-rotate,
    then password login (WXD_CPD_PASSWORD or a prompt) and a new key in .env.
    `bin/demo rotate` passes --allow-rotate after its own confirmation.
  - --refresh-key: rotate even though the key works; asks first (or --yes /
    DEMO_ASSUME_YES=1), refuses non-interactively without it.

WHEN TO RUN IT / PREREQUISITES
  Run after prepare_watsonx_env.py has populated .env. No oc login or cpdctl is
  required — only network access to the CPD host. python-dotenv and requests
  must be installed (the script exits with an install hint if they are not).

ENV VARS IT READS (from .env via python-dotenv)
  WXD_CPD_AUTH_URL (required), WXD_CPD_USERNAME (default "cpadmin"),
  WXD_CPD_HOST (required), WXD_INSTANCE_ID (required), WXD_API_KEY (optional —
  primary credential), WXD_CPD_PASSWORD (optional — fallback credential),
  WXD_SSL_VERIFY (True/False, or a path to a CA PEM; missing file → verify off
  with a warning). Writes WXD_API_KEY (on rotation) and, with --export,
  WXD_SPARK_BEARER_TOKEN back into .env.

USAGE
    python scripts/setup/get_token.py               # validate + print token
    python scripts/setup/get_token.py --export      # also write bearer token to .env
    python scripts/setup/get_token.py --allow-rotate   # 401/no key: mint a new API key
    python scripts/setup/get_token.py --refresh-key    # force a new API key (asks first)
    python scripts/setup/get_token.py --env-file /path/to/.env

How to get a fresh API key from the UI (if you prefer):
  1. Open https://<WXD_CPD_HOST>
  2. Log in as cpadmin with your password.
  3. Click your avatar (top-right) → Profile and settings → API key tab.
  4. Click "Regenerate API key" → copy the key.
  5. Paste it into .env as WXD_API_KEY=<new-key>.

SIDE EFFECTS / EXIT
  May rewrite WXD_API_KEY / WXD_SPARK_BEARER_TOKEN in .env, may prompt
  interactively for a password, and prints the bearer token to stdout. Returns
  0 on success; raises SystemExit (non-zero) on a missing .env, a missing
  required env var, a rejected API key without --allow-rotate, a refused
  --refresh-key confirmation, a hard CPD auth error, a failed password login,
  or a not-found / unauthorized instance. Transient instance-endpoint outages
  (5xx, no answer) are tolerated with a warning.
"""

from __future__ import annotations

import argparse
import getpass
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # -> scripts/

from lib import progress, tls  # noqa: E402

tls.init()   # before requests/urllib3 are imported

try:
    from dotenv import load_dotenv, set_key
except ImportError:
    raise SystemExit("Missing dependency 'python-dotenv'. Run: pip install python-dotenv")

try:
    import requests
    from requests.packages.urllib3.exceptions import InsecureRequestWarning
    requests.packages.urllib3.disable_warnings(InsecureRequestWarning)
except ImportError:
    raise SystemExit("Missing dependency 'requests'. Run: pip install requests")


ROOT = Path(__file__).resolve().parents[2]
ENV_FILE = ROOT / ".env"
SRC = "token"

# Progress goes to stderr (progress.py enforces that); the bearer token is the
# one thing that stays on stdout, because callers capture it. Nothing else may
# be added there — `--export` output is consumed by shell that evaluates it.


def _env(name: str, default: str | None = None) -> str:
    """Read a required setting, naming the variable that is missing.

    Every one of these lives in .env, and the failure they cause otherwise is a
    401 or a connection error that says nothing about which value was blank.
    """
    value = os.getenv(name, default)
    if not value:
        raise SystemExit(
            f"Missing required env var: {name}\n"
            f"Copy .env.example to .env and fill in your values."
        )
    return value


def _ssl_verify() -> bool | str:
    """What to pass requests as ``verify`` — see scripts/lib/tls.py."""
    return tls.verify(label="token")


def _post_authorize(auth_url: str, payload: dict, verify: bool | str) -> requests.Response:
    """One POST to /icp4d-api/v1/authorize — the only auth endpoint used here.

    Both credential shapes (api_key and password) go to the same route with the
    same shape of body, so keeping it in one place means the timeout and the TLS
    decision cannot drift between them.
    """
    return requests.post(auth_url, json=payload, verify=verify, timeout=30)


def auth_with_api_key(auth_url: str, username: str, api_key: str, verify: bool | str) -> str | None:
    """Return bearer token or None if the API key is rejected."""
    resp = _post_authorize(auth_url, {"username": username, "api_key": api_key}, verify)
    if resp.status_code == 200:
        return resp.json().get("token")
    if resp.status_code == 401:
        return None
    raise SystemExit(f"CPD auth error ({resp.status_code}): {resp.text}")


def auth_with_password(auth_url: str, username: str, password: str, verify: bool | str) -> str:
    """Return bearer token or exit on failure."""
    resp = _post_authorize(auth_url, {"username": username, "password": password}, verify)
    if resp.status_code == 200:
        token = resp.json().get("token")
        if token:
            return token
    raise SystemExit(
        f"Password login failed ({resp.status_code}): {resp.text}\n"
        f"  Check WXD_CPD_USERNAME and WXD_CPD_PASSWORD."
    )


def regenerate_api_key(
    cpd_host: str,
    auth_url: str,
    username: str,
    password: str,
    cert_path: Path,
    verify: bool | str,
) -> str | None:
    """Fetch/rotate the current user's API key.

    CPD 5.3.0 (this cluster) does not expose the classic
    `POST /usermgmt/v1/user/apikey/regenerate` route this function used to call
    directly — confirmed as a hard 404 here, not a permissions error. Delegate
    to prepare_watsonx_env.py's `_cpd_fetch_tokens()`, which already carries a
    verified multi-endpoint candidate cascade for this (the working one on
    this cluster is `GET /usermgmt/v1/user/apiKey` with a `ZenApiKey <bearer>`
    auth header, per IBM's CPD 5.3.0 spec) — keeping one source of truth for
    "how do we actually get an API key on this CPD version" instead of two
    scripts drifting apart.
    """
    import importlib.util

    _spec = importlib.util.spec_from_file_location(
        "prepare_watsonx_env",
        Path(__file__).resolve().parent / "prepare_env.py",
    )
    pwe = importlib.util.module_from_spec(_spec)
    sys.modules['prepare_watsonx_env'] = pwe   # py3.14: dataclasses look the module up
    _spec.loader.exec_module(pwe)

    api_key, _bearer = pwe._cpd_fetch_tokens(
        cpd_host=cpd_host,
        auth_url=auth_url,
        username=username,
        password=password,
        cert_path=cert_path,
        dry_run=False,
    )
    if not api_key:
        progress.detail(
            SRC,
            "could not obtain an API key from any known CPD endpoint (see "
            "prepare_env.py's _cpd_fetch_tokens for the full candidate list) — "
            "fall back to the manual UI path in this script's module docstring",
            "WARN",
        )
    return api_key


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------

def validate_instance(cpd_host: str, instance_id: str, token: str, verify: bool | str) -> None:
    """Confirm WXD_INSTANCE_ID actually resolves on this cluster.

    A stale instance id authenticates perfectly and then fails much later inside
    a dbt run as an opaque Presto error, so it is checked here, in two reads:

      GET /zen-data/v3/service_instances/{id}   200 + addon_type watsonx-data = it
          exists; 404 record_not_found = stale id.
      GET /lakehouse/api/v3/presto_engines  (AuthInstanceId: {id})  200 = this user
          can use it; a made-up id answers 403 here, so 400/401/403/404 all mean
          "instance id rejected" — not "rotate the key".

    (/lakehouse/api/v2/lhinstances/{id} answers 502 on every call on this CPD 5.3
    build, so it validated nothing.) A 5xx or no answer is tolerated with a warning.
    """
    headers = {"Authorization": f"Bearer {token}"}
    stale = ("  WXD_INSTANCE_ID may be stale — re-sync it from the cluster:\n"
             "    bin/demo setup        (or: python scripts/setup/build_presto_json.py --all)")
    try:
        resp = requests.get(f"https://{cpd_host}/zen-data/v3/service_instances/{instance_id}",
                            headers=headers, verify=verify, timeout=30)
    except requests.RequestException as exc:
        progress.detail(SRC, f"instance check not possible ({type(exc).__name__})", "WARN")
        return
    if resp.status_code == 404:
        raise SystemExit(f"Instance ID not found: {instance_id}\n{stale}")
    if resp.status_code in (401, 403):
        raise SystemExit(
            f"Access denied to instance {instance_id} (HTTP {resp.status_code}) — token is valid."
        )
    if resp.status_code != 200:
        progress.detail(SRC, f"instance endpoint answered {resp.status_code} — not validated", "WARN")
        return
    try:
        si = resp.json().get("service_instance") or {}
    except ValueError:
        si = {}
    addon = si.get("addon_type")
    if addon and addon != "watsonx-data":
        raise SystemExit(f"WXD_INSTANCE_ID {instance_id} is a '{addon}' instance, not watsonx.data\n{stale}")
    name = si.get("display_name") or instance_id

    try:
        eng = requests.get(f"https://{cpd_host}/lakehouse/api/v3/presto_engines",
                           headers={**headers, "AuthInstanceId": instance_id},
                           verify=verify, timeout=30)
    except requests.RequestException as exc:
        progress.detail(SRC, f"instance: {name} ({instance_id}); engines not checked "
                             f"({type(exc).__name__})", "WARN")
        return
    if eng.status_code in (400, 401, 403, 404):
        raise SystemExit(
            f"The lakehouse API rejects instance {instance_id} for this user "
            f"(HTTP {eng.status_code}).\n{stale}"
        )
    if eng.status_code != 200:
        progress.detail(SRC, f"instance: {name} ({instance_id}); presto_engines answered "
                             f"{eng.status_code} — engines not checked", "WARN")
        return
    try:
        ids = [e.get("id") for e in eng.json().get("presto_engines", [])]
    except ValueError:
        ids = []
    want = os.getenv("WXD_PRESTO_ENGINE_ID", "").strip()
    if want and ids and want not in ids:
        progress.detail(SRC, f"WXD_PRESTO_ENGINE_ID {want} is not an engine of this instance "
                             f"(have: {', '.join(i for i in ids if i)}) — bin/demo setup re-syncs it",
                        "WARN")
    progress.detail(SRC, f"instance: {name} ({instance_id})", "OK")


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def _env_file_arg(value: str) -> Path:
    """argparse type for the .env path: it must already exist.

    This script never creates .env — prepare_env.py does. Pointed at a path that
    is not there, it would otherwise read the ambient environment, authenticate
    against whatever cluster that describes, and write the rotated key into a
    file nobody asked for.
    """
    path = Path(value).expanduser()
    if not path.exists():
        raise argparse.ArgumentTypeError(
            f".env not found at {path} — cp .env.example .env && chmod 600 .env, then fill it in"
        )
    return path


def _set_env_key(path: Path, key: str, value: str) -> None:
    """set_key(quote_mode="never") — see the WXD_API_KEY call in main() — and keep .env 0600.

    python-dotenv rewrites the file through a temp file; depending on its version the
    result can come back with the umask's mode instead of the 0600 setup gave .env.
    """
    set_key(str(path), key, value, quote_mode="never")
    try:
        os.chmod(path, 0o600)
    except OSError:
        pass


def _backup_env(path: Path) -> None:
    """Timestamped 0600 copy of .env before the first write (keep newest 5).

    Same naming/pruning as prepare_env.py and scripts/cli/common.sh. Skipped
    when identical to the newest backup, on --no-backup or DEMO_NO_ENV_BACKUP=1.
    Prints only the path, never content. Never raises.
    """
    try:
        if os.environ.get("DEMO_NO_ENV_BACKUP") == "1" or not path.is_file():
            return
        existing = sorted(path.parent.glob(path.name + ".backup.[0-9]*"))
        data = path.read_bytes()
        if existing and existing[-1].read_bytes() == data:
            return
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
        for old in sorted(path.parent.glob(path.name + ".backup.[0-9]*"))[:-5]:
            try:
                old.unlink()
            except OSError:
                pass
        print(f"  .env backup: {dest}", file=sys.stderr)
    except OSError as exc:
        print(f"  .env backup skipped: {exc}", file=sys.stderr)


def main(argv: list[str] | None = None) -> int:
    """Authenticate, keep .env's credentials working, and print the bearer token.

    The token goes to stdout and everything else to stderr, because callers
    capture the token — ``bin/demo`` runs this with ``--export`` and other
    tooling reads the last line. Adding narration to stdout breaks both.
    """
    parser = argparse.ArgumentParser(
        description="Fetch a CPD bearer token and validate the watsonx.data connection.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="The bearer token is printed on stdout; progress goes to stderr.",
    )
    parser.add_argument(
        "--export",
        action="store_true",
        help="Write bearer token to WXD_SPARK_BEARER_TOKEN in .env.",
    )
    parser.add_argument(
        "--refresh-key",
        action="store_true",
        help="Force password login and a NEW API key in .env, even though the current one "
             "works. The old key stops working for every holder; asks first (see --yes).",
    )
    parser.add_argument(
        "--allow-rotate",
        action="store_true",
        help="When WXD_API_KEY is rejected (401) or not set, log in with the password and mint "
             "a new key. Without it the run stops with a hint instead (bin/demo rotate passes it).",
    )
    parser.add_argument(
        "--yes", "-y",
        action="store_true",
        help="Do not ask before --refresh-key rotates the key (also: DEMO_ASSUME_YES=1).",
    )
    parser.add_argument(
        "--env-file",
        type=_env_file_arg,
        default=ENV_FILE,
        metavar="PATH",
        help="Path to .env (default: repo root .env).",
    )
    parser.add_argument(
        "--no-backup",
        action="store_true",
        help="Do not write a timestamped .env.backup.<ts> before changing .env "
             "(also: DEMO_NO_ENV_BACKUP=1).",
    )
    args = parser.parse_args(argv)
    backed_up = args.no_backup

    env_path: Path = args.env_file
    if not env_path.exists():
        raise SystemExit(
            f".env not found at {env_path}\n"
            f"  cp .env.example .env && chmod 600 .env  then fill in your values."
        )

    load_dotenv(env_path)

    auth_url    = _env("WXD_CPD_AUTH_URL")
    username    = _env("WXD_CPD_USERNAME", "cpadmin")
    api_key     = os.getenv("WXD_API_KEY", "").strip()
    cpd_host    = _env("WXD_CPD_HOST")
    instance_id = _env("WXD_INSTANCE_ID")
    verify      = _ssl_verify()

    progress.banner("CPD token", [
        ("Auth URL", auth_url),
        ("CPD host", cpd_host),
        ("Username", username),
        ("Instance", instance_id),
        ("Env file", env_path),
    ])

    token: str | None = None
    used_password = False
    assume_yes = args.yes or os.environ.get("DEMO_ASSUME_YES") == "1"

    # --- --refresh-key rotates a WORKING key: never without a yes ---
    if args.refresh_key and not assume_yes:
        if not sys.stdin.isatty():
            raise SystemExit("--refresh-key mints a new API key and invalidates the current one "
                             "everywhere; refusing non-interactively — re-run with --yes.")
        # stderr + bare input(): stdout carries only the token (callers capture it)
        print("  --refresh-key: the current WXD_API_KEY stops working immediately for every holder\n"
              "  (Metabase, OpenMetadata, MCP servers, other checkouts, the CPD connection asset).\n"
              "  Mint a new API key? [y/N]: ", end="", file=sys.stderr, flush=True)
        if input().strip().lower() not in {"y", "yes"}:
            raise SystemExit("aborted — nothing changed.")

    # --- Step 1: try API key unless --refresh-key is forced ---
    if api_key and not args.refresh_key:
        step = progress.step(SRC, "api key auth", index=1, total=3,
                             history_step="token/auth").start()
        token = auth_with_api_key(auth_url, username, api_key, verify)
        if token:
            step.ok("API key valid")
        elif args.allow_rotate:
            step.warn("API key rejected (expired or revoked) — "
                      "falling back to password login (--allow-rotate)")
        else:
            step.fail("API key rejected (401)")

    # A missing or rejected key is NOT healed by default: the only way to get a
    # key on CPD 5.3 mints a new one and kills the old one for every holder.
    if token is None and not args.refresh_key and not args.allow_rotate:
        raise SystemExit(
            ("WXD_API_KEY rejected (401)." if api_key else "WXD_API_KEY is not set in .env.")
            + " No new key is minted: that would invalidate the key for every other holder.\n"
            "  - another checkout rotated it?  copy that key into .env as WXD_API_KEY\n"
            "  - otherwise:  bin/demo rotate  (mints a new key, repairs Metabase/OpenMetadata)\n"
            "                or  python scripts/setup/get_token.py --export --allow-rotate"
        )

    # --- Step 2: fall back to password ---
    if token is None:
        password = os.getenv("WXD_CPD_PASSWORD", "").strip()
        if not password:
            # The prompt itself goes to stderr with everything else; getpass
            # writes to /dev/tty, so an interactive run is unaffected.
            progress.detail(SRC, f"enter password for {username} on {cpd_host}")
            password = getpass.getpass("  Password: ")
        step = progress.step(SRC, "password auth", index=1, total=3,
                             history_step="token/auth").start()
        token = auth_with_password(auth_url, username, password, verify)
        step.ok("password login")
        used_password = True

    short = token[:12] + "..." if len(token) > 12 else token
    progress.detail(SRC, f"token: {short}", "OK")

    # --- Step 3: regenerate API key after password login ---
    if used_password or args.refresh_key:
        key_step = progress.step(SRC, "regenerate api key", index=2, total=3,
                                 history_step="token/apikey").start()
        _ssl_val = os.getenv("WXD_SSL_VERIFY", "").strip()
        cert_path = Path(_ssl_val) if _ssl_val else (Path(__file__).resolve().parents[2] / "certs" / "watsonxdata-ca.pem")
        if not cert_path.is_absolute():
            cert_path = Path(__file__).resolve().parents[2] / cert_path
        new_key = regenerate_api_key(cpd_host, auth_url, username, password, cert_path, verify)
        if new_key:
            # quote_mode="never": python-dotenv's default wraps the value in
            # single quotes. The repo's own readers unwrap quotes now
            # (prepare_env._read_env, preflight.load_env), but older copies and
            # hand-written readers elsewhere only trim whitespace, and a quoted
            # value with the quote characters still attached silently breaks any
            # bearer-token auth built on it ("Bearer '<token>'"). Keys and tokens
            # are plain [A-Za-z0-9._-], so unquoted is exact for every reader.
            if not backed_up:
                _backup_env(env_path)
                backed_up = True
            _set_env_key(env_path, "WXD_API_KEY", new_key)
            os.environ["WXD_API_KEY"] = new_key
            key_step.ok(f"new API key (len {len(new_key)}) saved to {env_path.name}")
        else:
            key_step.warn("no API key obtained — the existing one is unchanged")

    # --- Step 4: validate instance ---
    with progress.step(SRC, "validate instance", index=3, total=3,
                       history_step="token/instance"):
        validate_instance(cpd_host, instance_id, token, verify)

    if args.export:
        # quote_mode="never" — see the WXD_API_KEY set_key() call above for why.
        if not backed_up:
            _backup_env(env_path)
            backed_up = True
        _set_env_key(env_path, "WXD_SPARK_BEARER_TOKEN", token)
        progress.detail(SRC, f"wrote WXD_SPARK_BEARER_TOKEN to {env_path.name}", "OK")

    progress.summary(SRC, [
        ("Instance", instance_id),
        ("Token", "printed on stdout"),
        ("Next", "bin/demo dbt run"),
    ], ok=True)

    # stdout, deliberately and exclusively: this is what callers capture.
    print(token)

    return 0


if __name__ == "__main__":
    sys.exit(main())
