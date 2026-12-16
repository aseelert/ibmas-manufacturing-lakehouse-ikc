# Step durations and estimates

Every step that finishes writes one JSON line to `logs/run-history.jsonl`.
The next run reads those lines back and shows an expectation next to the
elapsed time — see [Progress output](progress-output.md) for what that
looks like on screen. This page is about where the numbers come from.

The settings used on this page live in `.env`; the complete file is in the [Full .env example](../configure.md#full-env-example).

## Where history lives, and why

```text
logs/run-history.jsonl
```

At the repo root — deliberately not under `target/` or `01-dbt/logs/`.
`bin/demo reset` deletes both of those, and an estimate that is wiped by
every clean run is an estimate that never exists when it is most wanted:
the clean run is exactly the run the documentation walks a new operator
through. `logs/` is outside reset's target list: reset never deletes the run history (there
is no flag for it — delete `logs/run-history.jsonl` yourself to start the estimates from the
seeds). The file is capped at 5000 records (`MAX_RECORDS`); the oldest go first.

## The record schema

One JSON object per line:

```json
{"ts": 1788763672.1, "step": "raw_component_state", "sub": "table",
 "argsig": "--table", "seconds": 394.2, "ok": true, "kind": "step",
 "host": "cpd-cpd-instance.apps.cluster.example.com",
 "run_id": ""}
```

| Field | Meaning |
|---|---|
| `ts` | Unix timestamp the step finished |
| `step` | The history bucket — see below, this is the *label*, not the CLI command name |
| `sub` | An optional sub-bucket; ingestion tables share `sub="table"` so all four tables train one estimate |
| `argsig` | The reduced argument signature — see below |
| `seconds` | How long the step took |
| `ok` | Whether it succeeded — failed steps are recorded but excluded from the estimate |
| `kind` | `"step"` for every row `bin/demo` writes today; `"run"` is reserved for a run-level total |
| `host` | The cluster this ran against, recorded but not part of the lookup key |
| `run_id` | Optional correlation id |

## The lookup key

An estimate is looked up by **label + sub + argument signature**, never by
the bare CLI command name. This matters because the same command means very
different amounts of work depending on its flags: `bin/demo dbt run` takes
about a minute, `bin/demo dbt debug` about three seconds; `catalog
--settings` takes seconds, `catalog --run` took about 44 minutes (three
build paths) on the run that measured these seeds. Keying on the command name alone would
collapse all of those into one median that is wrong for every one of them.

`arg_signature()` reduces a command line to the part that actually predicts
duration:

- Positional values are dropped — `--table raw_sap_operations` and
  `--table raw_component_state` share a bucket, since both are "ingest one
  table."
- Cosmetic flags are dropped — `--yes`, `--quiet`, `--verbose`, `--status`,
  and similar do not change how long the work takes.
- Flags whose *value* changes the shape of the work are kept with their
  value — `--parallel 4` and `--parallel 2` are genuinely different
  workloads and get separate buckets.
- Everything else is kept as a bare flag, sorted, so flag order doesn't
  fork the history.

## `run-all` stage rows

`run-all` records every stage it runs under the label `stage:<name>` (`stage:setup`,
`stage:upload`, … `stage:reporting`), plus one `run-all` row for a complete run (a partial run
is not recorded, so it cannot skew the next full run's estimate). These rows feed:

- the **state** and **age** columns of the plan table, `run-all --list-stages` and
  `bin/demo status`: `ok`, `failed` (newest row not ok — also written when a stage is
  interrupted), `stale` (ok but older than `--max-age` / `WXD_RA_FRESH_HOURS`, or older than
  the `.state/reset.json` marker and not covered by what `reset` kept) or `never`;
- `--resume`, which skips a stage only while it is `ok` (and its inputs and upstream stages
  are unchanged — see the run-all section of the [Command Reference](commands.md));
- the **est** column and the summed estimate: the median of real runs only — the seed table
  below has no `stage:*` entries, so a stage with no history shows `-` / `?`.

A stage that finished with nothing to do (`upload`/`ingest` reporting `ok-unchanged`) is filed
under `sub="unchanged"`: it still counts as fresh, but cannot drag a real run's estimate toward
zero. A `warn` stage (docker, reporting, catalog exit 3/4) is recorded as not ok, so `--resume`
revisits it.

## Host is recorded, but not part of the key

`bin/demo reset` rewrites `.env` to a minimal one (logins, cluster, API key, object names), and
a hand-made fresh `.env` has no host at all until setup has run. If the host were part of the
lookup key, every estimate on the first run after that would silently fall back to the seed
table even though real history exists for that exact step. Instead: records from the *current*
host are preferred when available, and records from any other host are used as a fallback —
with the fallback disclosed in the label rather than presented as if it were local history.

## The four estimate sources

The label printed at the start of a step always says where the number came
from, so a reader can tell a measurement from a guess:

| Source | Label | Meaning |
|---|---|---|
| `history` | `median of 5` | Real measurements from this host |
| `other-host` | `median of 5 on another cluster` | Real measurements, but from a different host — used as a fallback |
| `seed` | `seeded, no history yet` | No matching records anywhere; the built-in table below is used |
| `none` | `no estimate yet` | Not even a seed exists for this step |

A record older than 90 days (`MAX_AGE_DAYS`) is dropped from the pool before
computing the median — a cluster that was resized months ago should not
still be setting today's expectation. If every match is stale, the estimate
is still returned rather than discarded, flagged with `· stale` so the
number is visible but its limits are too.

## The seed table

Measured on `cpd-cpd-instance.apps.cluster.example.com`. `ingest`, `dbt`,
`spark`, `kafka`, `governance`, `catalog` and `reset` were re-measured between 2026-11-06 and 2026-11-10
(see [Reference runs](#reference-runs-2026-11)); `setup`, `upload`, `rotate`, `docker`, `om-ingest`,
`excel`, `mcp-check` and `ingest/table` are still the 2026-09-07 post-reset rebuild values.
`scripts/lib/test_runlog_seeds.py` fails when this table and `SEED_DURATIONS` disagree. They exist purely so the first
run ever says "about twenty minutes" instead of nothing — the moment one
real run completes, its measurement starts contributing to the median and
the seed stops mattering for that bucket.

| Step | Seed |
|---|---|
| `setup` | 110s |
| `upload` | 25s |
| `ingest` | 590s |
| `dbt` | 70s |
| `governance` | 980s |
| `catalog` | 2650s |
| `reset` | 470s |
| `rotate` | 90s |
| `docker` | 60s |
| `om-ingest` | 300s |
| `excel` | 10s |
| `mcp-check` | 15s |
| `spark` | 580s |
| `kafka` | 420s |
| `ingest/table` (sub-bucket) | 400s |

Every value is the whole step's wall clock, never a sum of its parts —
`ingest` runs four [Spark](https://spark.apache.org/docs/latest/) jobs concurrently, so its stage duration is
whichever job finishes last, not the total of all four.

## Reference runs (2026-11)

The sequence below ran between 2026-11-06 and 2026-11-10 (dates in the last column) on `cpd-cpd-instance.apps.cluster.example.com`, from a `.env`
holding only the three bootstrap values (`WXD_OPENSHIFT_API`, `WXD_OC_USER`, `WXD_OC_PASSWORD`).
Wall clock per step, taken from `logs/run-history.jsonl` and the run logs; use these as the
reference when a run looks slow.

| Step | Time | Note | Date |
|---|---|---|---|
| `setup` | 10-13 s | with an existing `.venv`; a first run adds package installs and the cpdctl download | 11-09 |
| `upload` | 1-2 s | unchanged files are skipped | 11-09 |
| `ingest` | 9m47s | 4 Spark jobs in parallel, slowest sets the time; 4 s when nothing changed | 11-09 |
| `dbt` | 49-66 s | 12 models | 11-09 |
| `spark` | 9m39s | raw to gold, then the lineage relay | 11-09 |
| `kafka` | 7m00s | landing, produce, deploy, verify, MERGE (a first start adds image pulls) | 11-09 |
| `reset` (IKC + CPD scope) | 6m30s | IKC drop 5m11s (226 artifacts), CPD drop 1m14s | 11-10 |
| `reset` (full, with Docker) | 7m47s | schemas, IKC, CPD, Docker, local files | 11-06 |
| `governance` (reload from zero) | 16m22s | categories 1m06s, classifications 22 s, terms 5m10s, data classes 6m46s, term relationships 15 s (one request), rules 1m06s, verify 1m32s | 11-10 |
| `catalog --run --no-deep-keys` | 44m10s | 3 imports 2m58s, 3 enrichments 40m12s (runs: dbt 15m30s, Spark 11m15s, Kafka 11m45s), documentation 47 s | 11-10 |

Two things move these numbers more than the cluster does: `catalog` scales with the number of build
paths (each path is its own import and enrichment, one after the other), and `governance` is
dominated by the per-artifact publish waits for terms and data classes. The relationship stage
dropped from about 4m45s to 15 s when it moved to a single bulk request.

## Disabling recording for a non-real run

```bash
DEMO_NO_HISTORY=1 bin/demo catalog --status
```

A dry run, a `--check`, or a `--help` invocation measures nothing real (`bin/demo` sets
`DEMO_NO_HISTORY=1` itself for every read-only form).
Recording it anyway would drop a sub-second row into a bucket whose true
value is minutes, dragging the median toward zero and making the very next
real run look overdue from the moment it starts. `runlog.record()` checks
this variable and silently no-ops when it is set — this is how the docs
site's own verification runs (`--help`, offline smoke tests) avoid
polluting the shared history file.

## Drift

A finished step whose duration is more than `DRIFT_FACTOR` (2.0×) away from
its estimate gets a one-line callout on the finish line:

```text
(13m02s · expected ~6m40s)  ⚠ 2.0x slower than usual
(1m40s · expected ~6m40s)  ⚠ 4.0x faster than usual
```

Drift is judged only against a `history` or `other-host` estimate — never
against a `seed`, since the seed values are deliberately coarse and would
flag drift on nearly every first real run. It is informational only: a
drifted step is still recorded and still folded into the next median, so a
genuine change (a bigger dataset, a resized cluster) is absorbed within a
few runs rather than requiring manual intervention.

Product documentation: [dbt](https://docs.getdbt.com/), [cpdctl](https://github.com/IBM/cpdctl), [Apache Kafka](https://kafka.apache.org/documentation/), [IBM Knowledge Catalog](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog).
