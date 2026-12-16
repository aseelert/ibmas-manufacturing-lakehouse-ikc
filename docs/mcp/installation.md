# Installing the MCP servers

Two runtimes, because the two servers cannot share one. The lakehouse server is
pure standard library and runs on whatever `python3` is on `PATH`; the
intelligence server needs Python 3.12 exactly and pulls a dependency tree that
conflicts with the main `.venv`.

The settings used on this page live in `.env`; the complete file is in the [Full .env example](../configure.md#full-env-example).

---

## Prerequisites

| Requirement | Version | Why | Install |
|---|---|---|---|
| `python3` | ≥ 3.10 | lakehouse server (uses `str \| None` syntax) | ships with macOS 14+, or `uv python install 3.12` |
| Python 3.12 | **exactly 3.12** | intelligence server | `uv python install 3.12` |
| `uv` | any recent | builds `.venv-intelligence` | `curl -LsSf https://astral.sh/uv/install.sh \| sh` |
| CA bundle | — | CPD uses a self-signed chain | `certs/watsonxdata-ca.pem`, created by `bin/demo setup` |

!!! warning "Python 3.12 is not a suggestion"
    On 3.13/3.14 the intelligence server's dependency resolution picks builds
    whose C extensions have no wheels, and `install-intelligence-venv` pins
    `--python 3.12` for that reason. The lakehouse server has no such
    constraint — it imports nothing outside the standard library.

---

## 1. Main `.venv` — dbt, the pipeline scripts, `uv`

```bash
bin/demo setup          # creates .venv, installs requirements.txt, bootstraps .env
```

The lakehouse MCP server does **not** need this venv. It is listed here only
because `install-intelligence-venv` looks for `.venv/bin/uv` first and falls
back to a system `uv`.

## 2. `.venv-intelligence` — the IBM intelligence server

```bash
scripts/mcp/install-intelligence-venv
```

Idempotent; safe to re-run. It:

1. creates `.venv-intelligence/` pinned to Python 3.12
2. installs `ibm-watsonx-data-intelligence-mcp-server` plus `httpx`
   (a transitive dependency the package does not declare)
3. applies **three source patches** to the installed package — without them the
   server starts, lists all 87 tools, and then fails on real calls. Each patch
   is described in [Intelligence server → the three patches](intelligence-server.md#the-three-compatibility-patches).
4. verifies the patched modules import

Expected output:

```text
==> Applying McpError compatibility patch (mcp>=2.x rename + constructor change)...
    patched: McpError shim accepts ErrorData and (code, message)
==> Applying client_params compatibility patch (mcp>=2.x renamed clientInfo/protocolVersion)...
    patched: client_params.clientInfo -> .client_info, .protocolVersion -> .protocol_version
==> Applying FastMCPValidationError patch (it has no .errors(), unlike pydantic's)...
    patched: FastMCPValidationError now reports its own message

==> Verifying...
  middleware:       OK
  client_detection: OK
  FastMCP:          OK
```

Versions this was verified against:

```text
ibm-watsonx-data-intelligence-mcp-server==1.4.0
mcp==2.1.1
fastmcp==4.0.2
httpx==0.28.1
pydantic==2.13.5
```

## 3. The lakehouse server — nothing to install

```bash
scripts/mcp/launch-mcp ibm-watsonx-data-lakehouse
```

That is the whole installation. It imports `base64`, `json`, `os`, `pathlib`,
`re`, `ssl`, `sys`, `time` and `urllib` and nothing else, so it needs no venv
and no packages.

!!! warning "Go through `launch-mcp`, not a bare `python3`"
    Needing no venv is not the same as accepting any interpreter. `python3` is
    whatever `PATH` resolves to in the environment the MCP client happens to
    spawn with — which is not your shell's `PATH`. On macOS a client started
    outside a terminal commonly resolves `/usr/bin/python3`, which is 3.9.6.

    `launch-mcp` picks deterministically and version-checks the result, in this
    order:

    | Order | Candidate | Why |
    |---|---|---|
    | 1 | `$WXD_PYTHON` | explicit override, set it in `.env` |
    | 2 | `.venv/bin/python` | this project's own interpreter when it exists |
    | 3 | `.venv-intelligence/bin/python3` | guaranteed 3.12 if the main venv is gone |
    | 4 | `python3.13` … `python3.9` | a numbered name beats a bare one |
    | 5 | `python3` | last resort, so a wiped `.venv` still starts |

    Each candidate must report ≥ 3.9 — the release that added
    `str.removeprefix()`, the newest stdlib call the server makes. If none
    qualifies it exits with the list it tried and how to fix it, rather than
    failing at import time inside a client that shows you nothing.

---

## 4. `.env` keys

Both servers read the project `.env`. `bin/demo setup` populates all of these
from the cluster.

| Key | Used by | Purpose |
|---|---|---|
| `WXD_CPD_HOST` | both | CPD hostname — decides which cluster is active |
| `WXD_CPD_USERNAME` | both | `<cpd-admin-user>` (**not** `ibmlhapikey_<cpd-admin-user>` — that prefix is dbt/JDBC-only) |
| `WXD_API_KEY` | both | CPD API key → `DI_APIKEY` / `ZenApiKey` |
| `WXD_SSL_VERIFY` | both | absolute path to `certs/watsonxdata-ca.pem` |
| `WXD_INSTANCE_ID` | lakehouse | `AuthInstanceId` header — every `/lakehouse/api/v3` call 401s without it |
| `WXD_SPARK_BEARER_TOKEN` | lakehouse | optional fallback only — used when no API key is set |
| `WXD_CPD_PASSWORD` | launcher | only for the `ibm-agentic-data-integration` target |

!!! info "The API key is preferred, and it is durable"
    `_authorization()` builds a `ZenApiKey` header from `WXD_API_KEY` and only
    falls back to `Bearer WXD_SPARK_BEARER_TOKEN` when no API key is set. The
    API key does not expire; the bearer token is a JWT that does. ZenApiKey is
    accepted on every `/lakehouse/api/v3` endpoint this server calls, so the
    fallback reaches nothing the primary path does not.

    This precedence used to be the other way round, which meant every tool
    started returning 401 some hours after the last `bin/demo rotate` with a
    perfectly good API key sitting unused in the same `.env`.

---

## 5. Register with a client

### Claude Code — `.mcp.json` **at the repo root**

!!! danger "Not `.claude/.mcp.json`"
    Claude Code reads `<repo>/.mcp.json`. It does not read `.claude/.mcp.json`,
    despite the name — a config placed there loads in Bob, passes
    `bin/demo mcp-check`, and never appears in Claude Code at all. `claude mcp
    list` showing no `ibm-watsonx-data-*` entries is the symptom.

    Bootstrap: `cp .mcp.json.example .mcp.json`, then replace
    `/ABSOLUTE/PATH/TO/REPO` with this checkout's path.

```json
{
  "mcpServers": {
    "ibm-watsonx-data-intelligence-example": {
      "command": "/absolute/path/to/repo/scripts/mcp/launch-mcp",
      "args": ["ibm-watsonx-data-intelligence"]
    },
    "ibm-watsonx-data-lakehouse-example": {
      "command": "/absolute/path/to/repo/scripts/mcp/launch-mcp",
      "args": ["ibm-watsonx-data-lakehouse"]
    }
  }
}
```

Note the empty `env` on both: credentials are **not** duplicated into the
client config. `launch-mcp` sources `.env` itself, and the validator reads it
directly. This is what makes them immune to credential drift.

Only the `-example` pair belongs in the live file. Claude Code has no
`disabled` flag — unlike Bob — so a `-toronto` or `-dach` placeholder listed
here spawns a server that fails on every session start. Those entries sit under
`_placeholders_not_active` in `.mcp.json.example`; move one into `mcpServers`
only when you actually target that site.

A project `.mcp.json` needs approving once per project. Claude Code prompts on
the next session start; `/mcp` shows the servers and their connection state.

### Bob — `.bob/mcp.json`

Same shape, plus an `alwaysAllow` array. Copy from `.bob/mcp.json.example`.

### Codex — `.codex/config.toml`

```toml
[mcp_servers.ibm-watsonx-data-intelligence-example]
command = "/bin/zsh"
args = ["scripts/mcp/launch-mcp", "ibm-watsonx-data-intelligence"]
cwd = "/absolute/path/to/repo"
enabled = true
startup_timeout_sec = 30
tool_timeout_sec = 180

[mcp_servers.ibm-watsonx-data-lakehouse-example]
command = "/bin/zsh"
args = ["scripts/mcp/launch-mcp", "ibm-watsonx-data-lakehouse"]
cwd = "/absolute/path/to/repo"
enabled = true
startup_timeout_sec = 15
tool_timeout_sec = 120
```

The live configs are gitignored; the `*.example` files are tracked and carry
all three sites.

---

## 6. Verify

```bash
bin/demo mcp-check
```

Each config is printed with the client that reads it, so a file the intended
client ignores is visible rather than silently inert:

```text
   .bob/mcp.json          (Bob)
   .claude/.mcp.json      (not read by Claude Code — see .mcp.json)
   .mcp.json              (Claude Code)
```

```text
 [OK] active server(s): ibm-watsonx-data-intelligence-example,
                        ibm-watsonx-data-lakehouse-example
                        → cpd-cpd-instance.apps.cluster.example.com
      also configured, not used here: toronto
```

`launch-mcp` also verifies `.venv-intelligence` before starting the
intelligence server: Python 3.12, and all three compatibility patches present
by marker. An unpatched venv is refused by name —

```text
ERROR: .venv-intelligence is missing the 'client_params rename' patch.
       Unpatched, the server lists all 87 tools and then returns
       success:false inside 200 responses — it looks healthy and is not.
       Fix: scripts/mcp/install-intelligence-venv   (idempotent)
```

— which is the one failure mode no MCP client surfaces as an error.

Then a real handshake, which is the only thing that proves a server works —
[a server listing tools is not evidence it works](verification.md#a-tool-list-is-not-a-working-server):

```bash
# lakehouse — should print 33 tool names
python3 - <<'PY'
import json, subprocess
p = subprocess.Popen(["python3", "scripts/mcp/watsonxdata-validator-mcp.py"],
                     stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
for m in ['{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","clientInfo":{"name":"p","version":"1"},"capabilities":{}}}',
          '{"jsonrpc":"2.0","method":"notifications/initialized","params":{}}',
          '{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}']:
    p.stdin.write(m + "\n")
p.stdin.flush()
while True:
    d = json.loads(p.stdout.readline())
    if d.get("id") == 2:
        print(len(d["result"]["tools"]), "tools"); break
p.terminate()
PY
```

Then call one tool for real — `validate_lakehouse` for the lakehouse server,
`list_containers` for the intelligence server.

---

## Upgrading the intelligence server

```bash
.venv/bin/uv pip install --python .venv-intelligence \
  "ibm-watsonx-data-intelligence-mcp-server" --upgrade
scripts/mcp/install-intelligence-venv     # re-applies the three patches
```

Each patch is guarded by its own marker and reports `already patched — skipping`
when it has nothing to do. If a patch reports an assertion failure after an
upgrade, IBM has changed that source file — read the new version before
adjusting the patch, and check whether the underlying bug is simply fixed.

Product documentation: [dbt](https://docs.getdbt.com/).
