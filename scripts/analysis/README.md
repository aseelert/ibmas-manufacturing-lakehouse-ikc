# Analysis Scripts

Scripts for profiling the raw source data that feeds the medallion pipeline.

## Scripts

| Script | Purpose | Usage |
|--------|---------|-------|
| `profile_seeds.py` | Profile the four raw seed CSVs | Direct invocation |
| `export_ikc_graph.py` | Export the live IKC governance graph as JSON | Direct invocation |
| `build_ikc_explorer.py` | Render that graph as a self-contained explorer page | Direct invocation |

## Why Profile the Seeds

The four raw extracts — SAP order headers, SAP operations, Babtec complaints and
OPC-UA component states — are the input to every Bronze, Silver and Gold model.
Before charts are built on them, three questions have to be answered:

- Which extracts actually **join**, and at what coverage?
- Which columns carry **signal** worth modelling?
- Which columns carry **defects** that would silently produce wrong numbers?

`profile_seeds.py` answers all three in one pass.

## Usage

```bash
.venv/bin/python scripts/analysis/profile_seeds.py
```

Re-run it after changing any file in `01-dbt/seeds/`.

## Output

`seed_profile.json` — a single JSON document containing:

| Section | Contents |
|---------|----------|
| `overview` | Row counts and column counts per extract |
| `master` | Join coverage between the four extracts |
| `plant`, `order_type` | Per-dimension rollups |
| `failure_pareto`, `failure_tail` | Failure-mode frequency distribution |
| *(trends, correlations)* | Time series and cross-column relationships |
| *(quality register)* | Known data defects per column |

## export_ikc_graph.py

Reads the **published** governance model out of IKC and writes it as a node/edge
graph.

### Why read the cluster instead of the CSVs

The CSVs say what was *requested*. The cluster says what *exists* — including
the reciprocal relationships IBM generates itself (`has_type_of`, `has_part_of`),
which appear in no import file. A graph drawn from the CSVs would show half the
edges and none of IBM's own inferences.

### Scope

The subtree is selected by **category id**, never by name. This instance is
shared and carries two categories called `Data Governance`, one under each demo
root — a name filter would pull the other demo's artifacts into the graph.

### Options

| Option | Meaning |
|--------|---------|
| `--root ROOT` | Root category whose subtree is exported |
| `--out OUT` | Output path (default: `scripts/analysis/ikc_graph.json`) |

### Usage

```bash
.venv/bin/python scripts/analysis/export_ikc_graph.py
```

Reads the same `.env` credentials as the rest of the governance tooling.

### Output

`ikc_graph.json` — `{nodes: [...], edges: [...]}`

| Element | Shape |
|---------|-------|
| node | `{id, name, type, cat, desc}` |
| edge | `{s, t, kind}` |

`kind` is one of `in_category`, `classifies`, `related`, `is_type_of`,
`has_type_of`, `is_part_of`, `has_part_of`, `synonym`.

### Prerequisites

- `.env` with `WXD_CPD_HOST` and one of `WXD_SPARK_BEARER_TOKEN` /
  `WXD_API_KEY` / `WXD_CPD_PASSWORD`
- The governance model already provisioned — see
  [scripts/governance](../governance/README.md)

---

## build_ikc_explorer.py

Turns `ikc_graph.json` into `docs/assets/dashboards/ikc-explorer.html` — a
single self-contained page with the graph embedded and a force layout, so a
reader can filter by type, search, and follow one node's neighbourhood.

```bash
.venv/bin/python scripts/analysis/export_ikc_graph.py     # refresh the data
.venv/bin/python scripts/analysis/build_ikc_explorer.py   # re-render the page
```

Run both after any governance change, in that order — the renderer reads the
JSON and does not talk to the cluster itself. Surfaced at
[Governance → IKC integration](../../docs/governance/ikc.md#relationship-explorer).

---

## Consumers

The JSON is the data source for:

- `docs/assets/dashboards/source-data-profile.html` — the interactive dashboard. The script
  rewrites the copy of the JSON embedded in this page, so it picks up new numbers automatically.
- `docs/consume/source-data-profile.md` — the rendered profile page. Its charts come from the
  embedded dashboard above, but **its prose figures are hand-written** — check them against the
  refreshed dashboard after a seed change.
