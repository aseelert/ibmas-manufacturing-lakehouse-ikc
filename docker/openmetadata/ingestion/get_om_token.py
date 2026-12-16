#!/usr/bin/env python3
# -----------------------------------------------------------------------------
#  get_om_token.py — mint a short-lived OpenMetadata ingestion-bot JWT to stdout
#
#  Location  : docker/openmetadata/ingestion/get_om_token.py
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : Medallion Lakehouse — dbt + IKC demo
#  Author    : Alexander Seelert
#
#  Adapted from ibmas-watsonxdata-dbt reference project (proven against OM 1.13.0; targets OM 2.0.5).
#  OM_BASE defaults to localhost:8595 (host-mapped port).
#  Override with OM_BASE env var if calling from inside the Docker network
#  (e.g. OM_BASE=http://openmetadata-server:8585).
#
#  Logs in as admin@open-metadata.org (password base-64 encoded per OM 1.13+),
#  looks up the ingestion-bot user, generates a 1-hour JWT, and prints it to
#  stdout. All progress lines go to stderr so the token is the only stdout output.
#
#  OM 2.0.5: the bot-JWT path is the default again. OM 1.3.4 generated a bot JWT
#  the server did not recognise (authenticationMechanism not persisted), so this
#  script used the admin accessToken. That workaround is now a FALLBACK: if the
#  bot path fails, the admin accessToken is printed instead (with a warning).
#  OM_TOKEN_MODE=admin forces the old behaviour. [unverified] on 2.0.5.
#
#  Usage:
#    TOKEN="$(python3 docker/openmetadata/ingestion/get_om_token.py)"
# -----------------------------------------------------------------------------
import base64
import os
import sys

import requests

# This project's OM server is on remapped host port 8595.
OM_BASE = os.environ.get("OM_BASE", "http://localhost:8595")
HTTP_TIMEOUT = 30
# "bot" (default; falls back to admin on failure) or "admin" (OM 1.3.4 workaround)
TOKEN_MODE = os.environ.get("OM_TOKEN_MODE", "bot").lower()


def log(msg):
    print(f"[get_om_token] {msg}", file=sys.stderr)


try:
    log(f"Logging in to OpenMetadata at {OM_BASE} as admin...")
    password_b64 = base64.b64encode(b"admin").decode()
    resp = requests.post(
        f"{OM_BASE}/api/v1/users/login",
        json={"email": "admin@open-metadata.org", "password": password_b64},
        timeout=HTTP_TIMEOUT,
    )
    resp.raise_for_status()
    admin_token = resp.json()["accessToken"]
    log("Admin login succeeded [OK]")
except Exception as e:
    log(f"Error logging in: {e} [FAIL]")
    sys.exit(1)

if TOKEN_MODE == "admin":
    log("OM_TOKEN_MODE=admin: using admin accessToken for ingestion [OK]")
    print(admin_token)
    sys.exit(0)

try:
    log("Looking up the 'ingestion-bot' user id...")
    resp = requests.get(
        f"{OM_BASE}/api/v1/bots/name/ingestion-bot",
        headers={"Authorization": f"Bearer {admin_token}"},
        timeout=HTTP_TIMEOUT,
    )
    resp.raise_for_status()
    bot_user_id = resp.json()["botUser"]["id"]

    log("Generating a JWT token for the ingestion-bot...")
    resp2 = requests.put(
        f"{OM_BASE}/api/v1/users/generateToken/{bot_user_id}",
        headers={"Authorization": f"Bearer {admin_token}", "Content-Type": "application/json"},
        json={"JWTTokenExpiry": "OneHour"},
        timeout=HTTP_TIMEOUT,
    )
    resp2.raise_for_status()
    token_data = resp2.json()
    token = token_data.get("JWTToken") or token_data.get("jwtToken") or token_data.get("token")
    if not token:
        raise KeyError(f"No token key found in response: {list(token_data.keys())}")
    log("Ingestion-bot JWT generated [OK]")
    print(token)
except Exception as e:
    log(f"WARNING: ingestion-bot token failed ({e}); falling back to the admin "
        "accessToken (OM 1.3.4-era workaround) [WARN]")
    print(admin_token)
