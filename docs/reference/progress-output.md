# Progress output

Every script under `scripts/`, and `bin/demo` itself, report what they are
doing through one shared vocabulary: `scripts/lib/progress.py` for Python,
`scripts/lib/progress.sh` for bash. It is not a new invention — it is
`scripts/ingest/cpdctl_ingest.py`'s existing output (`[i/n]` prefixes, a
padded status column, trailing `[OK]`) extracted so every script speaks it,
plus the three things that output was missing: an expected duration, an
explicit `starting`/`finished` pair, and a source tag so a merged log reads
as one program instead of several.

This exists because of a specific failure: after a reset, `bin/demo dbt run`
finished its models in 50 seconds and then sat silently for 234 more seconds
retrying an [OpenLineage](https://openlineage.io/docs/) endpoint that reset had stopped. Nothing in the
output distinguished "still working" from "stuck," so the stall was
indistinguishable from progress until someone timed it by hand.

## The two line kinds

Only two line shapes exist.

**STEP** — every state transition:

```text
  [ingest] [1/4] ⏳ starting     raw_sap_operations             (expect ~6m40s · seeded, no history yet)
  [ingest] [1/4] ⏳ running      raw_sap_operations             (0s · expected ~6m40s · 0%)  submitted
  [ingest] [1/4] ✅ finished     raw_sap_operations             (0s · expected ~6m40s)  [OK]
```

**DETAIL** — everything a step says in between, indented one level deeper:

```text
      [ingest] DROP TABLE IF EXISTS iceberg_data.dbt_lh_01_raw.raw_sap_operations  [OK]
```

A step line is `  [{src}] [{i}/{n}] {icon} {state:<12} {label:<30} {timing}`.
A detail line is `      [{src}] {text}  [{marker}]`, where the marker is
optional.

## The closed set of states

```text
starting   the step is beginning; the estimate is shown here so an operator
           knows what to expect before waiting for it
running    an in-progress tick, shown during a poll loop — carries elapsed,
           expected, and percent-of-expected
finished   completed successfully
failed     did not complete; the exception or error text is on the same line
warning    completed, but not cleanly — the work happened, so its duration
           is still a valid measurement
skipped    did not run at all — NOT recorded to history (a skip took no
           time and would drag every future estimate toward zero)
retrying   a failed attempt is being retried under a new attempt number
```

Anything outside this set is a bug, not a new state — `progress.STATES` is
the source of truth both renderers read from.

## Icons

| State | Emoji | ASCII |
|---|---|---|
| starting / running | ⏳ | `[..]` / `[>>]` |
| finished | ✅ | `[OK]` |
| failed | ❌ | `[XX]` |
| warning | ⚠️ | `[!!]` |
| skipped | ⊘ | `[--]` |
| retrying | ↻ | `[<>]` |

`DEMO_ASCII` picks the mode: `1`/`true`/`yes`/`always` forces ASCII, `0`/
`false`/`no`/`never` forces emoji, and the default `auto` decides by whether
the output stream is a terminal — a non-TTY (a CI log, a file redirect)
gets ASCII automatically, because wide emoji glyphs and non-UTF-8 terminals
don't mix well and the padded state column already carries the meaning.

Emoji occupy two terminal cells but one string position. `progress.py`
tracks which glyphs render narrow (`⊘`, `↻`) and pads them explicitly rather
than relying on `str.ljust`, which would only see one character and under-pad.

## Color, timestamps and DEBUG

Three more knobs, all following the same "auto" shape as `DEMO_ASCII` and all
independent of it — a piped log (not a tty) still gets ASCII markers *and*
can still be colorized later by whatever reads it back (`less -R`):

**`DEMO_COLOR`** (default `auto`) colors the state word on a STEP line and the
`[MARKER]` on a DETAIL line: green `finished`/`OK`, red `failed`/`FAIL`,
yellow `warning`/`WARN`, gray `skipped`/`SKIP`/`DEBUG`, cyan
`starting`/`running`/`INFO`/`DRY`. `auto` colors when the stream is a tty and
[`NO_COLOR`](https://no-color.org/) is unset (any value, including empty,
disables color under `auto`); `1`/`true`/`yes`/`always` and `0`/`false`/`no`/
`never` force it either way regardless of `NO_COLOR`.

Padding is always applied to the plain text **before** the ANSI escape is
added — an escape sequence is invisible on screen but not to a width format,
so coloring first would misalign every column after the first colored one.
Both `progress.py`'s `_colorize()` and `progress.sh`'s `_demo_colorize()`
carry this as an explicit contract, not just a convention.

**`DEMO_TIMESTAMPS`** (default on; `0`/`false`/`no` turns it off — `bin/demo --no-timestamps`;
`elapsed` adds `+MM:SS` since the run started, as `[HH:MM:SS +MM:SS]`) prefixes
every STEP and DETAIL line with `[HH:MM:SS]`. The per-step timing already
says *how long* something took; this is the only thing that says *when* —
useful once a run has been going long enough that "how long ago was that"
stops being answerable by eye, and essential for correlating a bash-side line
against a Python-side line in a merged log.

**`DEMO_DEBUG`** (default off) gates a third kind of detail line:
`progress.debug(src, text)` in Python, `debug <src> <text>` in bash. Both are
plain `detail()`/`detail` calls with marker `DEBUG` that simply don't reach
the stream unless `DEMO_DEBUG=1`/`true`/`yes` — a `--debug`-style run adds
more of the two line kinds that already exist rather than introducing a third,
differently-shaped kind of output to learn.

```text
DEMO_COLOR=always DEMO_TIMESTAMPS=1 DEMO_DEBUG=1 bin/demo dbt run
```

## Reading the timing field

The parenthesised text after the label changes shape depending on where the
step is in its life.

**On start** — what to expect, and where the number came from:

```text
(expect ~6m40s · median of 5)
(expect ~6m40s · median of 5 on another cluster)
(expect ~6m40s · seeded, no history yet)
(no estimate yet)
```

See [Step durations and estimates](durations.md) for what each of those
four provenance tags means.

**On a tick** — elapsed against expected, as a percentage:

```text
(2m20s · expected ~6m40s · 35%)
```

A step sitting at 300% of its expected time is not slow — it is hung. That
distinction is the entire point of carrying an estimate at all.

**On finish** — elapsed against expected, plus a drift flag when the
finished duration is far enough from the estimate to be worth a second look:

```text
(6m32s · expected ~6m40s)
(13m02s · expected ~6m40s)  ⚠ 2.0x slower than usual
```

Drift is only judged against a real estimate (`history` or `other-host`) —
comparing a measurement against a coarse seed and calling it drift would cry
wolf on every first run. See [`DRIFT_FACTOR`](durations.md#drift) for the
threshold.

## Everything goes to stderr

Progress output is written to stderr in both renderers, without exception.
This matters because some of these scripts have real data on stdout:

- `scripts/setup/get_token.py --export` emits shell to be `eval`'d — a stray
  progress line on stdout would corrupt the eval.
- `scripts/mcp/watsonxdata-validator-mcp.py` speaks JSON-RPC on stdout to
  whatever MCP client launched it.
- `scripts/spark/submit_job.py`'s dry-run payload, and
  `scripts/spark/check_status.py`'s response JSON, are meant to be piped or
  redirected.

`bin/demo` already wrote all of its own output to stderr before this
existed; the Python side now agrees, so a merged `run-all` log reads as one
stream. `bin/demo` now captures every run itself: stderr goes to
`logs/demo-<time>-<command>.log` (colours stripped, secrets masked) and
`logs/last-status.json` records how it ended — see
[Command Reference](commands.md). To capture stdout as well, redirect it
yourself; it is deliberately not logged because it can carry data.

## Adopting it in a new script

```python
import sys
from pathlib import Path
# Scripts are launched by absolute path, so Python only puts their own
# directory on sys.path — `lib` lives one level up and needs help to import.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lib import progress, runlog

SRC = "myscript"

progress.banner("My Script — one-line purpose", [
    ("Config", "value"),
])

with progress.step(SRC, "the thing being done", index=1, total=3) as st:
    progress.detail(SRC, "did a sub-thing", "OK")
    st.tick()
# .ok() is called automatically on a clean exit from the `with` block;
# an exception inside it calls .fail() with the exception text and re-raises.
```

**A step is an object, not module state.** This is the rule that matters
most. `cpdctl_ingest.py` runs several ingestion jobs concurrently inside a
`ThreadPoolExecutor`. Module-level "current step" bookkeeping would
attribute every tick to whichever thread started last and record the wrong
duration against the wrong table. `progress.step(...)` returns a handle;
each concurrent caller must hold and use its own — never a shared or global
one.

Use the context-manager form (`with progress.step(...) as st:`) whenever
the control flow allows it, since it guarantees the step closes — and
therefore gets recorded — even when the body raises. Where a function has
several early-return paths, call `.start()` and close explicitly with
`.ok()` / `.fail()` / `.warn()` / `.skip()`, wrapped in
`try/except BaseException: st.fail(...); raise` so an unexpected error
still closes the step.

### The bash equivalent

`scripts/lib/progress.sh`, sourced by `bin/demo`, renders identical output
from bash. Bash has no objects, so a step is three globals scoped by a
caller-chosen handle name instead of a `Step` instance:

```bash
source "${REPO_ROOT}/scripts/lib/progress.sh"

step_start setup_step demo "setup" 1 6
detail setup "cpdctl 1.8.233 already installed" OK
step_ok setup_step
```

Every bash step in `bin/demo` is sequential — the only concurrency in this
project is inside `cpdctl_ingest.py`, which uses the Python renderer — so a
named-handle model is sufficient and a full object model was not built for
bash.

## The exempt script

`scripts/mcp/watsonxdata-validator-mcp.py` deliberately does **not** import
`scripts/lib`. It speaks JSON-RPC on stdout to whatever MCP client launched
it, and CLAUDE.md pins it as stdlib-only and self-contained so any client
can launch it by absolute path without a dependency on this repo's layout.
Its reporting goes through its JSON-RPC results, not through this
vocabulary — the module docstring says so explicitly.

## The parity test

`scripts/lib/progress.sh` re-implements the duration formatter and the icon
table because bash cannot import Python. That duplication is a real
liability — this repo already carries one silently diverged bash/Python
pair (the slug rule in `bin/demo` versus `scripts/data/excel_to_csv.py`),
and letting a second one drift unnoticed was not acceptable.

`scripts/lib/test_progress_parity.py` runs both implementations over a
fixed matrix — duration boundaries (0, 59/60, 3599/3600, …), every state's
icon in both ASCII and emoji mode, the column widths, and a fully assembled
step line and detail line — and fails on any character-level disagreement.
Run it directly, or under pytest:

```text
.venv/bin/python scripts/lib/test_progress_parity.py
```

```text
  duration format      ok
  unknown duration     ok
  icon table           ok
  column widths        ok
  step line shape      ok
  detail line shape    ok
  color and timestamps ok

progress.sh and progress.py agree on every case.
```

Product documentation: [dbt](https://docs.getdbt.com/), [cpdctl](https://github.com/IBM/cpdctl).
