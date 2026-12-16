# scripts/mcp — MCP server launchers

Full reference: **`docs/mcp/`** (published in the site under *MCP servers*).
This file is the short operator note.

| File | Purpose |
|---|---|
| `watsonxdata-validator-mcp.py` | The lakehouse MCP server — **this repo's own code**, 33 tools, stdlib only, no install |
| `launch-mcp` | Launcher for every stdio server (`ibm-watsonx-data-lakehouse`, `ibm-watsonx-data-intelligence`, `ibm-agentic-data-integration`) - sources `.env`, picks/version-checks the interpreter, exports `DI_*` for the intelligence server, `exec`s it |
| `install-intelligence-venv` | One-shot `.venv-intelligence` build (Python 3.12) + three compatibility patches |

## Setup

```bash
scripts/mcp/install-intelligence-venv   # once, and after every package upgrade
bin/demo mcp-check                      # confirm the active server matches .env
```

The lakehouse server needs no setup, but launch it through the launcher —
`scripts/mcp/launch-mcp ibm-watsonx-data-lakehouse` — not a bare `python3`.
It is stdlib-only, so it needs no venv; the launcher still picks a
version-checked interpreter rather than whatever `PATH` gives the MCP client
(on macOS that is often `/usr/bin/python3`, which is 3.9.6). It also refuses to
start the intelligence server on an unpatched `.venv-intelligence`.

## `.env` keys

`WXD_CPD_HOST` · `WXD_CPD_USERNAME` · `WXD_API_KEY` · `WXD_SSL_VERIFY` ·
`WXD_INSTANCE_ID` (lakehouse only) · `WXD_SPARK_BEARER_TOKEN` (optional fallback,
used only when no API key is set — the API key is durable, the token expires).

Neither server stores credentials in a client config; both read `.env` at
launch. That is why the `-chemnitz` entries carry an empty `env`, and why they
cannot drift.

## Which client reads which file

| Client | Config | Bootstrap |
|---|---|---|
| **Claude Code** | `.mcp.json` — **repo root** | `cp .mcp.json.example .mcp.json` |
| Bob | `.bob/mcp.json` | `cp .bob/mcp.json.example .bob/mcp.json` |
| Codex | `.codex/config.toml` | tracked |

`.claude/.mcp.json` is read by **nothing** — Claude Code uses the repo-root
`.mcp.json`. A config left only in `.claude/` loads in Bob, passes
`bin/demo mcp-check`, and never appears in Claude Code. `mcp-check` now prints
the owning client next to each file so that stays visible.

## Servers

| Name | Tools | Origin |
|---|---|---|
| `ibm-watsonx-data-lakehouse-chemnitz` | 33 | written here — engines, catalogs, schemas, tables, SQL, Spark, Milvus, health |
| `ibm-watsonx-data-intelligence-chemnitz` | 87 | IBM `ibm-watsonx-data-intelligence-mcp-server` 1.4.0 — glossary, MDI, MDE, DQ, workflow |

Verified tool-by-tool against the live cluster on 4 September 2026 —
see `docs/mcp/verification.md`.
