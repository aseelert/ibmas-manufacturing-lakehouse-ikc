# Governance — building and provisioning the IKC model

Everything under `governance/` is validated and pushed to IBM Knowledge Catalog by
a few scripts. Nothing is edited in the IKC UI: the CSVs in `governance/ikc/` are the
source of truth (**edited by hand, reviewed in git**), and a reset + `bin/demo governance`
rebuilds the model so a run always lands in the same state.

The model: **7 categories** (root `Manufacturing Lakehouse` + 6), **4 classifications**,
**100 business terms**, **96 data classes**, **19 rules**, plus 105 rows of term
relationships (70 terms). Counts per file and per category: [`ikc/README.md`](ikc/README.md).

## The pipeline

```
governance/design/*.json                    original design inputs (HISTORIC and PARTIAL: 18 of 96 classes, 75 of 100 terms)
        │
        │  scripts/governance/build_artifacts.py            validate only - see below
        ▼
governance/ikc/*.csv                        the artifact set (committed, EDITED BY HAND)
        │
        │  scripts/governance/validate_dataclasses.py       GATE      (offline)
        ▼
        │  scripts/governance/provision_ikc.py              PROVISION (API)
        ▼
                    IBM Knowledge Catalog
```

`build_artifacts.py` no longer writes the CSVs: it refuses unless `--force-overwrite`
(which would drop everything added since, so it is a deliberate reset), and `--check`
only validates the design JSON. Edit the CSVs directly, then `validate_dataclasses.py`.

Only `provision_ikc.py` talks to the cluster, and it only ever sends CSV, over
`POST /v3/governance_artifact_types/{type}/import?merge_option=all`. The native
JSON endpoints exist but their request bodies are not attested for CPD software,
so nothing guesses them.

## What you need before running

Everything comes from `.env` in the repo root. `bin/demo setup` fills all of it in
from the three values in the REQUIRED block of `.env.example`; these are the ones this pipeline reads.

| Variable | Required | What it is | Where it comes from |
|---|---|---|---|
| `WXD_CPD_HOST` | **yes** | CPD hostname, no scheme — e.g. `cpd-cpd-instance.apps.<cluster>` | auto-derived from the Presto connection JSON |
| `WXD_CPD_USERNAME` | no | CPD account the artifacts are created as. Defaults to `cpadmin` | set only if your instance uses another admin |
| `WXD_API_KEY` | one of these three | CPD API key — the normal non-interactive path | `bin/demo rotate`, or CPD UI → Profile → API key |
| `WXD_CPD_PASSWORD` | " | CPD account password — used to log in for a token (never to mint an API key) | read from the platform secret by `bin/demo setup` |
| `WXD_CPD_BEARER_TOKEN` | " | Short-lived token. Tried first, falls through when expired | `scripts/setup/get_token.py --export` |
| `WXD_CPD_AUTH_URL` | no | Defaults to `https://<host>/icp4d-api/v1/authorize` | auto-derived |
| `WXD_SSL_VERIFY` | no | Path to the cluster CA (`certs/watsonxdata-ca.pem`), or `false` to skip | written by `bin/demo setup` |

Under `--auth auto` (the default) a token is minted from the durable credentials first:
**password → API key → stored bearer token** (the token expires, so it goes last); `--auth` pins one. `--save-api-key` is deprecated and does nothing: minting a key is
`bin/demo setup --rotate-api-key` (it breaks every other holder of the old one).

The account needs permission to create and publish governance artifacts. Publishing
goes through the workflow inbox, so it must be able to complete its own approval
tasks; the script assigns each task to the uid decoded from the token.

## Running it

```bash
# 1. edit governance/ikc/*.csv directly. build_artifacts.py covers only the original core
#    (18 of 96 data classes, 75 of 100 terms) and refuses to overwrite the CSVs; --check
#    validates the design inputs. --force-overwrite would DROP everything added since.
.venv/bin/python scripts/governance/build_artifacts.py --check

# 2. gate: every data-class regex against the real seed values
.venv/bin/python scripts/governance/validate_dataclasses.py

# 3. see exactly what a rebuild would delete, without deleting it
.venv/bin/python scripts/governance/provision_ikc.py --drop-only --dry-run

# 4. import + publish (day to day; update in place)
bin/demo governance
# 4b. or wipe and rebuild (asks for the word DELETE; refused non-interactively without --yes)
.venv/bin/python scripts/governance/provision_ikc.py --drop

# 5. read-only diff of the CSVs against the cluster - must end with 0 differences
bin/demo governance check
```

`--drop` is the only destructive step, which is why step 3 exists. In day-to-day use
`bin/demo governance` imports and publishes without dropping.

### The proven sequence

Measured on the Chemnitz cluster (2026-11-10), from a populated system:

| Step | Command | Result |
|---|---|---|
| 1 | `bin/demo reset` (IKC + CPD scope; keeps lakehouse tables, Docker, `.env`) | 6m30s, "Remote clean" |
| 2 | `bin/demo governance` | 12/12 stages OK, exit 0, 16m22s |
| 3 | `bin/demo governance check` | 0 differences |
| 4 | `bin/demo catalog --run --no-deep-keys` | 44m10s, exit 0, `problems: none` |

End state: 35 assets / **684 of 684 columns** with a data class, a business term and a
description; 3 metadata imports + 3 enrichments `Completed`. Timings of the reference
runs: [`docs/reference/durations.md`](../docs/reference/durations.md).

## How it works end to end

1. **CSVs are the source of truth.** Add or change a term, class or rule in
   `governance/ikc/*.csv` (see [`ikc/README.md`](ikc/README.md) for the format and the two
   traps), run `validate_dataclasses.py`, commit.
2. **`bin/demo governance`** (= `provision_ikc.py`) imports and publishes in the stage
   order below. Each stage is published before the next starts.
3. **Publish gate.** After `categories`, `classifications` and `terms` the run waits until
   every artifact of that stage is PUBLISHED according to the artifact API (poll every
   5 s, budget `IKC_PUBLISH_WAIT_SECONDS`, default 300). If that cannot be confirmed it
   **stops with exit 1 before the next stage** (also with `--keep-going`) and names the stage
   to re-run: `bin/demo governance --stage <name>`. A category the API cannot list is
   reported as "not confirmable", not as missing.
4. **Bulk relationships.** `term_relationships` always imports the whole
   `02b_term_relationships.csv` in ONE request, whatever `--mode` says (see below).
5. **Data class link repair.** After `data_classes`, every class is read back
   (`GET /v3/data_classes/{id}/versions/{vid}?include_relationship=all&all_parents=true`) and
   its `Classifications` and `Related Terms` are compared with the CSV. A class with a gap is
   re-imported once and re-checked; still missing means the stage fails. The log line is
   `data class links: all 96 class(es) carry ...`.
6. **`bin/demo governance check`** (`check_ikc_sources.py`, read-only) diffs the CSVs against
   the cluster. Exit 0 = the cluster matches the CSVs.
7. **`bin/demo catalog --run`** then applies the vocabulary to the columns (metadata import +
   enrichment). Terms reach columns **only through data classes**; see
   [`docs/governance/cpd-demo.md`](../docs/governance/cpd-demo.md).

### `governance check` semantics

| Finding | Meaning | Effect |
|---|---|---|
| `missing related term X` (or a missing classification link) | the CSV states a link the cluster lacks | **difference**, exit 1 |
| an extra Related Term / Synonym no CSV row explains | IKC stores both relationships symmetrically, so the reverse side of a stated link is expected; a truly unexplained extra is a low-severity **note** | note only, never changes the exit code |
| Type of / Part of | only the stated direction is compared; IBM creates `has_type_of` / `has_part_of` itself | - |

### Exit codes

`0` every stage OK (a dry run is always 0). `1` any failed stage, an unconfirmed publish
gate, or `governance check` finding a difference. `130` Ctrl-C. Optional stages that skip
on every run of this repo (reference data, data protection rules) are not failures.

### Reset / drop

`--drop-only` (and `bin/demo reset`) removes **226 artifacts** (19 rules, 96 data classes,
100 terms, 4 classifications, 7 categories) under the governance root only. The Retail demo
artifacts on the shared instance (15 `RML` data classes, 15 terms, 2 classifications, 1
enforcement rule) are never touched. A stale workflow from 2026-10-26 (state `Discarding`,
for an old copy of the term `Ungeplante Ausschussquote`) can linger; it is an inert
leftover and does not interfere. Deleting a published artifact only creates a delete draft;
the script approves it and reads back. One category once needed a second `--drop-only`
pass; the last full reset needed none.

### Useful variants

| Command | Effect |
|---|---|
| `--verify-only` | Read-only inventory of what is published (`/v3/search`, which can lag by one artifact; the direct artifact API is the truth) |
| `--dry-run` | Print every write without performing it |
| `--drop-only` | Delete the model and stop |
| `--stage terms --stage data_classes` | Run only those stages, in order |
| `--no-publish` | Import and leave everything in draft |
| `--publish-only` | Approve drafts left by an interrupted run |
| `--keep-going` | Continue past a failing stage (not past a failed publish gate) |
| `-y`, `--yes` | Skip the typed `DELETE` of `--drop` / `--drop-only` (alias `--confirm-delete-all`) |
| `-v` | Log every HTTP request and status |

Environment: `IKC_PUBLISH_WAIT_SECONDS` (default 300) is the publish-gate budget.

## Order, and why it is not negotiable

IKC resolves a reference only against an artifact that already exists **and is
published**. A bad `>>` path is not rejected — the artifact imports and the
reference is silently dropped, so a wrong order produces a model that looks
published and is inert. Each stage is therefore published before the next starts.

```
categories          nothing - the root of every '>>' path          } publish gate
classifications     categories                                     } after each of
terms               categories + classifications                   } these three
data_classes        published terms (Related Terms is a full '>>' path); link repair after
term_relationships  published terms - the second term pass (ONE bulk request)
reference_data      categories (optional; no CSV here, skipped)
rules               published terms + classifications
reference values / data protection rules / share categories / verify
                    (DPR held back: 06_data_protection_rules.json absent)
```

Deletion runs the exact reverse, and takes child categories before their parent:
a category cannot be removed while it still has a subcategory or an artifact.

### Why terms are imported twice

A relationship value is a full path to another term, so the target must already be
published - which it is not while the base rows are still being created. So:

| Pass | File | Carries |
|---|---|---|
| A | `02_business_terms.csv` | the 100 terms themselves |
| B | `02b_term_relationships.csv` | 105 rows covering 70 terms: Related 60, Type of 26, Part of 13, Synonyms 6 |

In pass B the rows for one term are a **primary row followed by continuation rows
with an empty Name**. That is load-bearing: `merge_option=all` replaces all values,
and the per-artifact splitter groups on a non-empty first column - repeating the
name on every row would import each relationship as its own artifact and each one
would wipe the previous.

!!! warning "Related Terms are symmetric - never import them one term at a time"
    IKC stores `Related Terms` and `Synonyms` on **both** terms. Importing term by term
    with `merge_option=all` replaces each term's whole set, which deletes the reverse
    links written by the previous term: 23 links were lost that way and the run took
    ~4m45s. The stage now sends the whole 02b CSV in **one bulk request** (15 s) and all
    105 links land.

IBM accepts only the "Is a ..." half of a hierarchy. The narrower term's row names
the broader term; the part's row names the whole. The reciprocals
(`has_type_of`, `has_part_of`) are created automatically.

## Overwrite semantics

`merge_option=all` **replaces** an artifact's values rather than merging, so
re-running without `--drop` updates every artifact in place and is safe. Use
`--drop` when you want a guaranteed-clean rebuild: it removes the previous model
first, so nothing renamed or retired can survive.

Deletion is scoped by **category ID** reachable from `--drop-root`
(default `DEMO_GOVERNANCE_ROOT`, else the first top-level category of `01_categories.csv` = `Manufacturing Lakehouse`) — never by name and never by an artifact-name prefix.
This instance is shared: it carries IBM's ~165 built-in data classes under
`[uncategorized]`, and a second demo whose categories hang off a different root
and include its own category also called `Data Governance`. Name-based scoping
would delete the wrong one.

Deletion is workflow-governed like creation: `DELETE` on a published version
returns 2xx having only created a *delete draft*, which must then be approved.
The script does that and verifies the artifact is actually gone before reporting
success.

## Not automated

**Data protection rules.** The accepted body for `POST /v3/enforcement/rules` is
not attested on this cluster, and inventing one would produce exactly the
silent-inert artifact this pipeline exists to prevent. Capture the real shape
once from a rule built by hand in the UI:

```bash
.venv/bin/python scripts/governance/provision_ikc.py --dpr-dump-existing dpr.json
```

then trim it to the rule you want and replay it with `--dpr-native dpr.json`.
