# Plan: parallel stages in the full run

**Status: plan, not implemented.** Today `bin/demo run-all` runs its six stages
one after another (`scripts/cli/run_all.sh`). Several of them wait on the
cluster, not on each other, so the full run can overlap them. Only the full run
(`run-all`) changes; every single command keeps working exactly as now.

The settings used on this page live in `.env`; the complete file is in the [Full .env example](../configure.md#full-env-example).

## Where the time goes

From the recorded step durations (`docs/reference/durations.md`):

| Stage | Typical | Needs |
|---|---|---|
| `setup` | short | nothing |
| `upload` | ~25 s | `.env`, MinIO |
| `ingest` | ~590 s | `upload` |
| `dbt` | ~70 s | `ingest` (raw tables) |
| `governance` | ~980 s | CPD only. **Does not need the data.** |
| `catalog` | ~2650 s (three build paths) | `dbt` (tables to import) **and** `governance` (terms to assign) |

`upload` alone is too short to be worth overlapping. The useful overlap is the
whole data chain against governance.

```text
setup ─┬─ upload → ingest → dbt ──┬─ catalog
       └─ governance ─────────────┘
```

Serial: about 1,665 s before `catalog` (685 s data chain + 980 s governance). Overlapped:
about 980 s (the slower branch), saving roughly **11 minutes** per full run. `catalog` stays last and
alone because it needs both branches.

## Design

| Topic | Decision |
|---|---|
| Scope | `run-all` only, behind `--parallel` (default off at first, default on once proven). `--serial` always forces today's behaviour. Partial runs (`--from/--until/--only`) stay serial. |
| Branches | A = `upload → ingest → dbt`, B = `governance`. Started together after `setup`; `catalog` starts when both exit 0. |
| Output | Each branch writes its own log (`logs/…-run-all-A.log`, `-B.log`) and one status line per step to the terminal, prefixed `[data]` / `[gov]`. The shared progress UI is not interleaved. |
| Failure | Fail fast: if one branch fails, signal the other to stop and stop the run, so a broken branch does not burn another ten minutes. `--keep-going` lets the other branch finish. |
| History | Per-stage timings still go to `run-history` (they stay valid); the run total records wall time, and the estimate for a parallel run must not mix with serial ones (separate bucket). |
| Resume | `--from <stage>` after a failure re-runs the failed branch's stages and skips the finished ones, as today. |

## Risks to settle before building

1. **Shared state.** Both branches call `_load_env` and write `logs/last-status.json`; give each branch its own status file and merge at the join. `.env` must not change while they run (only `setup` writes it, and it runs first).
2. **Cluster load.** `ingest` runs four [Spark](https://spark.apache.org/docs/latest/) jobs and governance issues many REST calls against the same CPD. Measure that governance slows by less than the time saved. **[unverified]**
3. **Search side effects.** Governance import triggers global-search indexing; with the 2026-10-16 search issue (see [Known issues](../troubleshooting.md)) the parallel run needs the search service healthy first. Add a pre-flight check for `GET /v3/search/heartbeat`.
4. **Credentials.** The API key can be rotated by a failing `setup`; run `setup` strictly before the fork and never in a branch.
5. **Output of `step_start/step_ok`.** `scripts/lib/progress` assumes one active step; the parallel mode needs a per-branch prefix or a separate progress sink.

## Other long actions that can overlap (later)

| Pair | Why it is safe | Gain |
|---|---|---|
| `docker up` (image pulls) with `upload`/`ingest` | Local containers vs cluster work | the first-time pull of OpenMetadata/Elasticsearch images |
| `om-ingest` with `catalog` enrichment | Needs only the dbt artifacts, not the catalog | about 300 s |

## Build steps

1. Extract the stage bodies in `run_all.sh` into functions callable from a subshell (`_stage_upload`, …).
2. Add `--parallel/--serial/--keep-going` parsing and the dependency table (stage → needs) so the branches come from data, not hard-coded.
3. Run the branches as background jobs with per-branch logs; wait on both; propagate the first non-zero exit.
4. Rework the progress prefix and the run-history bucket.
5. Verify on a clean run: serial vs parallel wall time, same final state (`bin/demo status`, `bin/demo governance check`).

Product documentation: [MinIO](https://min.io/docs/minio/linux/index.html), [dbt](https://docs.getdbt.com/), [OpenMetadata](https://docs.open-metadata.org/), [Elasticsearch](https://www.elastic.co/docs/solutions/search).
