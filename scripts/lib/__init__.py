"""Shared building blocks for the scripts under `scripts/`.

Only two things live here, and both exist because the same rule had to hold in
more than one place:

    runlog    — where a step's duration is recorded and how the next run's
                estimate is derived from it
    progress  — how a step announces starting / running / finished / failed

`scripts/mcp/watsonxdata-validator-mcp.py` deliberately does NOT import either
of them: an MCP server speaks JSON-RPC on stdout, and CLAUDE.md pins it as
stdlib-only and self-contained so it can be launched by absolute path from any
client. Adding a package import there would make the server depend on the repo
layout it is supposed to be independent of.
"""
