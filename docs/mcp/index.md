# MCP servers

Two MCP servers are wired into this repo. One is an IBM package; the other is
written here, in this repository, and maintained as project source.

The settings used on this page live in `.env`; the complete file is in the [Full .env example](../configure.md#full-env-example).

| Server | Origin | Tools | Runtime |
|---|---|---|---|
| [`ibm-watsonx-data-lakehouse-example`](lakehouse-server.md) | **written here** — `scripts/mcp/watsonxdata-validator-mcp.py` | 33 | system `python3`, stdlib only |
| [`ibm-watsonx-data-intelligence-example`](intelligence-server.md) | IBM package `ibm-watsonx-data-intelligence-mcp-server` | 87 | `.venv-intelligence` (Python 3.12) |

Both speak stdio JSON-RPC and work with Claude Code, Bob, Claude Desktop and
Codex. Both were exercised against the live cluster on 4 September 2026 — the
tool-by-tool results are in [Verification](verification.md).

---

## The two servers do different jobs

**The lakehouse server talks to the engine.** `/lakehouse/api/v3` — Presto and
[Spark](https://spark.apache.org/docs/latest/) engines, [Iceberg](https://iceberg.apache.org/docs/latest/) catalogs, schemas, tables, columns, SQL, Milvus,
integrations. It is the one to reach for when the question is *what is in the
lakehouse and is it healthy*.

**The intelligence server talks to the catalogue.** [IBM Knowledge Catalog](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog) —
glossary, data classes, metadata import, metadata enrichment, data quality,
workflow inbox, data protection rules. It is the one to reach for when the
question is *what does the governance layer know about it*.

They share nothing but a cluster and a set of `.env` keys.

---

## Every cluster-bound server carries a site suffix

Several CPD instances are configured in this repo at once, so a server name
always ends in the site it talks to:

| Suffix | Cluster |
|---|---|
| `-example` | CPD on `example.com` — **this repo** |
| `-toronto` | watsonx.data Intelligence SaaS, ca-tor |
| `-dach` | CPD on the DACH TechZone cluster |

An MCP server holds its own endpoint and its own credentials. Nothing links a
server's config to `.env`, so the wrong one writes artifacts to another cluster
without ever complaining. The suffix makes the target readable in the tool name
itself, and `bin/demo mcp-check` enforces that the active one agrees with `.env`.

```text
bin/demo mcp-check          # verify; run this before using any MCP tool
bin/demo mcp-check --fix    # sync the active server's credentials from .env
```

`.env` (`WXD_CPD_HOST`) is the source of truth for which cluster this repo uses.
Fix the MCP config to match it, never the reverse.

!!! note "Both `-example` servers read `.env` at launch"
    Neither carries a copy of the endpoint or the API key: the validator reads
    `.env` directly, and `scripts/mcp/launch-mcp` sources it before `exec`.
    They therefore cannot hold a stale credential and cannot point at another
    cluster — but the `-example` label is only *true* while `.env` points at
    your site, which is what `mcp-check` verifies.

---

## Where things live

```text
scripts/mcp/
├── launch-mcp                    # sources .env, exports DI_*, execs the server
├── install-intelligence-venv     # one-shot .venv-intelligence build + 3 patches
├── watsonxdata-validator-mcp.py  # the lakehouse server (this repo's own code)
└── README.md                     # short operator note; this section is the reference

.mcp.json                         # Claude Code  ← repo ROOT (gitignored; .example tracked)
.bob/mcp.json                     # Bob                     (gitignored; .example tracked)
.claude/.mcp.json                 # read by nothing — Claude Code uses .mcp.json
.codex/config.toml                # Codex
```

Each client reads its own path and only its own. `bin/demo mcp-check` prints the
owning client next to each file, because a config in the wrong place is silent:
it passes every check and the servers simply never load.

Continue with [Installation](installation.md).

Product documentation: [IBM watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata).
