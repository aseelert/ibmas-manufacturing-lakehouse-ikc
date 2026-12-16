# Credentials — the API key is the durable one

This page explains the two credentials that reach the cluster, the long-lived API key and the short-lived bearer token: what each one is for, which command renews which, and what breaks when the key is rotated. It is for anyone who sees a 401 or plans to rotate a key. Settings are on [Configure](../configure.md); symptoms are on [Troubleshooting](../troubleshooting.md).

The settings used on this page live in `.env`; the complete file is in the [Full .env example](../configure.md#full-env-example).

| | `WXD_API_KEY` | `WXD_SPARK_BEARER_TOKEN` |
|---|---|---|
| What it is | CPD user API key | JWT from `/icp4d-api/v1/authorize` |
| Lifetime | **until deliberately rotated** | hours — it expires |
| Header | `ZenApiKey base64(user:key)` | `Bearer <jwt>` |
| Derived from | nothing — it is the root credential | the API key, or the password |

Everything in this repo prefers the API key and treats the bearer token as a
derived, disposable value. A run that needs a token mints a fresh one from the
key; a run that has a working key never touches the key at all.

---

## Setup keeps an existing key

`bin/demo setup` (and `scripts/setup/prepare_env.py`) fetch tokens by default.
Before doing anything, they check whether the `WXD_API_KEY` already in `.env`
still authenticates:

```text
[fetch-tokens] WXD_API_KEY already set — validating before doing anything ...
[fetch-tokens] Existing API key authenticates — KEEPING it. Only the bearer token is
               refreshed. (Use --rotate-api-key to mint a new key instead.)
```

A new key is minted only when there is none, when the one present no longer
authenticates, or when `--rotate-api-key` asks for one.

```bash
bin/demo setup                          # keeps a working key (default)
bin/demo setup --rotate-api-key         # mint a new one — prompts first
bin/demo setup --rotate-api-key --yes   # mint a new one, no prompt (CI)
bin/demo setup --no-fetch-tokens        # touch neither key nor token
```

When setup wrote `.env` but obtained no working key it exits **4**, so a run-all stops
there instead of failing later in upload, ingest or [dbt](https://docs.getdbt.com/). A second `bin/demo` run that holds
the lock makes setup exit **75** instead — "busy", never "no key". `bin/demo env` behaves
the same way (4 / 75).

## `bin/demo token` never mints by itself

`bin/demo token` (`scripts/setup/get_token.py`) refreshes `WXD_SPARK_BEARER_TOKEN` with the
current key and checks the instance (`GET /zen-data/v3/service_instances/{id}`, then
`GET /lakehouse/api/v3/presto_engines` with `AuthInstanceId`). When the key is rejected
(401) or missing it **stops** with a hint and leaves `.env` alone (before it first writes, it backs `.env` up to `.env.backup.<ts>`, newest 5
kept; `--no-backup` / `DEMO_NO_ENV_BACKUP=1` skips that):

```bash
bin/demo token                          # token only; a dead key stops here
bin/demo token --allow-rotate           # dead key: password login + a NEW key into .env
bin/demo token --refresh-key            # a NEW key although the current one works — asks first
bin/demo token --refresh-key --yes      # the same without the prompt (refused non-interactively otherwise)
```

`bin/demo rotate` is the repair command: it asks (`--yes` or `DEMO_ASSUME_YES=1` skips the
question; non-interactive runs without either are refused), backs up `.env`, mints a new key only
when the current one is rejected (it passes `--allow-rotate` to the token step), and re-pushes the
credentials into [Metabase](https://www.metabase.com/docs/latest/) and [OpenMetadata](https://docs.open-metadata.org/). `rotate --dry-run` prints the plan, `rotate
--status-only` the read-only status table.
Before minting on a 401, check whether another checkout rotated the key — copying that key
into `.env` breaks nothing.

!!! danger "Rotating breaks every other holder of the key"
    The key is stored in Metabase's [Presto](https://www.ibm.com/docs/en/watsonx/watsonxdata) connection, OpenMetadata's service
    connection, other checkouts of this repo, and any running MCP server that
    has already read `.env`, plus the CPD connection asset (every import then
    answers 561). Rotating invalidates all of them at once. That is what
    `bin/demo rotate` exists to repair — it re-pushes the current credentials
    into Metabase and OpenMetadata; `bin/demo catalog --refresh-credentials`
    rewrites the connection — but a colleague's checkout is beyond its reach.

---

## `GET /usermgmt/v1/user/apiKey` is not a read

Verified against CPD 5.3 on 4 September 2026:

```text
GET /usermgmt/v1/user/apiKey     →  200 {"apiKey": "…"}
```

The key it returns is **not** the key you already had. Despite being a GET, the
endpoint mints a new key and invalidates the previous one — a `POST
/icp4d-api/v1/authorize` with the old key returns 401 immediately afterwards.

There is no read-only "show me my current API key" endpoint on this release.
The consequence shapes the whole design: the only way to preserve a key is to
never call any of these endpoints, which is why `_cpd_fetch_tokens()` returns
early the moment the existing key validates. Everything past that point in the
candidate ladder is destructive, and `/apikey/regenerate` — which is destructive
by name as well as behaviour — is only in the list when `--rotate-api-key` was
given.

---

## Which component reads what

| Component | Credential | Refreshed by |
|---|---|---|
| dbt (`bin/demo dbt`) | `WXD_API_KEY` as `ibmlhapikey_<cpd-admin-user>` password | reads `.env` live |
| Lakehouse MCP server | `WXD_API_KEY` → ZenApiKey; token only as fallback | reads `.env` live |
| Intelligence MCP server | `WXD_API_KEY` → `DI_APIKEY` | reads `.env` at launch |
| Governance + catalog scripts | `--auth auto` ladder: a token minted from `WXD_CPD_PASSWORD`, then one minted from `WXD_API_KEY`, the stored bearer token last | `.env` |
| Spark submit / status | `WXD_ZEN_API_KEY`, else `ZenApiKey` built from `WXD_CPD_USERNAME` + `WXD_CPD_API_KEY`/`WXD_API_KEY`; the stored bearer token only when no key exists | reads `.env` live |
| Metabase | stored copy of the key | `bin/demo rotate` |
| OpenMetadata | stored copy of the key | `bin/demo rotate` |
| CPD platform connection (metadata import, profiling, deep key analysis) | stored copy of the key | `bin/demo catalog --refresh-credentials` (the `run-all` catalog stage passes it) |

The two MCP servers and dbt read `.env` at run time, so they pick up a rotation
with no further action. Metabase and OpenMetadata hold their own copies and need
`bin/demo rotate` to be pushed the new value.

---

## Symptoms

| Symptom | Cause | Fix |
|---|---|---|
| Every lakehouse MCP tool returns `401 The ZenApiKey is invalid or expired` | the key in `.env` was rotated out from under you | copy the current key from the checkout that rotated it, else `bin/demo rotate` |
| Spark submit / status 401s | the key is dead, or `.env` holds neither a key nor a live bearer token (the stored token is only the fallback) | as above; `bin/demo token` refreshes the token |
| `bin/demo token` stops with "WXD_API_KEY rejected (401)" | the key is dead | as above; `bin/demo rotate`, then `bin/demo catalog --refresh-credentials` |
| Imports / profiling finish "with errors", 561 | the CPD connection holds the old key | `bin/demo catalog --refresh-credentials` |
| Metabase "password error" after a rotation | Metabase holds the old key | `bin/demo rotate` |
| A colleague's checkout starts failing after your setup run | you minted a new key | share the new key, or stop passing `--rotate-api-key` |
| `setup` / `env` exits 4 | `.env` written, but no working `WXD_API_KEY` — the CPD login failed | check `WXD_CPD_PASSWORD` / `WXD_CPD_HOST`, re-run `bin/demo setup --skip-pip` |
| `setup` / `env` / `rotate` exits 75, "another bin/demo … is running" | the run lock (`.state/demo.lock`) is held (`token` takes no lock) | wait; `bin/demo status` shows the holder |

Product documentation: [Apache Spark](https://spark.apache.org/docs/latest/).
