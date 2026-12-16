"""Run history: how long each step took, and what to expect next time.

Every step that finishes appends one JSON line to ``logs/run-history.jsonl``.
The next run reads those lines back and prints an expectation next to the
elapsed time, so an operator can tell a slow step from a stuck one without
knowing the pipeline by heart. That distinction is the whole point: a dbt stage
that sat for four minutes retrying a dead Marquez looked exactly like a dbt
stage doing work.

Four decisions here are not obvious, and a future reader will otherwise undo
them.

**The history file lives at the repo root, not under ``target/`` or
``01-dbt/logs/``.** ``bin/demo reset`` removes both of those, and an estimate
that is wiped by every clean run is an estimate that never exists when it is
most wanted — the clean run is exactly the run the documentation tells people
to make. ``logs/`` is not in reset's target list, and reset only touches it
when explicitly asked with ``--wipe-history``.

**The lookup key includes the arguments, not just the step name.** ``bin/demo
dbt run`` takes about a minute and ``bin/demo dbt debug`` about three seconds;
``catalog --settings`` takes seconds and ``catalog --run`` takes eleven
minutes. Keying on the step name alone collapses those into one median that is
wrong for both. :func:`arg_signature` reduces a command line to the flags that
change the shape of the work and drops the ones that do not.

**The host is recorded but is not part of the key.** ``reset`` rewrites
``.env`` down to three bootstrap variables, so on the first run afterwards the
cluster host is not yet known. Making it part of the key would mean every
estimate on that run silently falls back to the built-in seed even though real
history exists. Instead, records from the current host are preferred and
records from other hosts are used as a fallback, with the fallback disclosed in
the label.

**Failed steps are recorded but excluded from the estimate.** A step that fails
fast would otherwise drag the median down and make the next run look overdue
when it is merely working. They are still written, because the failure rate
over time is what the history (``bin/demo status``) reports.
"""

from __future__ import annotations

import json
import os
import re
import statistics
import time
from pathlib import Path
from typing import Any, Iterable, Sequence

# --------------------------------------------------------------------------
# Location
# --------------------------------------------------------------------------
REPO_ROOT = Path(__file__).resolve().parents[2]
HISTORY_DIR = REPO_ROOT / "logs"
HISTORY_PATH = HISTORY_DIR / "run-history.jsonl"

#: How many matching records the estimate is drawn from.
SAMPLE_SIZE = 5

#: Records older than this are ignored. A cluster that was resized six months
#: ago should not still be setting expectations for today's run.
MAX_AGE_DAYS = 90

#: A finished step whose duration differs from the estimate by more than this
#: factor is called out as drift rather than silently folded into the median.
DRIFT_FACTOR = 2.0

#: Cap on the history file, enforced on append. Roughly a year of daily runs.
MAX_RECORDS = 5000


# --------------------------------------------------------------------------
# Built-in seeds — what to say before any history exists
# --------------------------------------------------------------------------
# Measured on cpd-cpd-instance.apps.cluster.example.com: re-measured between
# 2026-11-06 and 2026-11-10 for ingest, dbt, spark, kafka, governance, catalog and reset; the rest
# (setup, upload, rotate, docker, om-ingest, excel, mcp-check, ingest/table) are still
# the 2026-09-07 values. docs/reference/durations.md carries the same table and
# scripts/lib/test_runlog_seeds.py fails when the two disagree. They are deliberately
# coarse: they exist so the first run says "about twenty minutes" instead of nothing, and they are
# replaced by real history as soon as one run completes. Every value is wall
# clock for the whole step, NOT a sum of its parts — ingest runs four Spark jobs
# concurrently, so its stage time is the slowest job, not the total.
SEED_DURATIONS: dict[str, float] = {
    "setup": 110,
    "upload": 25,
    "ingest": 590,
    "dbt": 70,
    "governance": 980,
    "catalog": 2650,
    "reset": 470,
    "rotate": 90,
    "docker": 60,
    "om-ingest": 300,
    "excel": 10,
    "mcp-check": 15,
    "spark": 580,
    "kafka": 420,
    # Sub-steps: one ingestion job on its own. Four in parallel finish in about
    # the same wall clock as one, which is why the stage seed is not 4x this.
    "ingest/table": 400,
}


def fmt_duration(seconds: float | None) -> str:
    """Render a duration the one way this project renders durations.

    ``48s`` / ``2m48s`` / ``1h04m``. Mirrored by ``_fmt_duration`` in
    ``scripts/lib/progress.sh``; ``scripts/lib/test_progress_parity.py`` asserts
    the two agree, because this repo already carries one silently diverging
    bash/Python pair (the slug rule in ``bin/demo`` versus ``excel_to_csv.py``)
    and one is enough.
    """
    if seconds is None:
        return "?"
    seconds = max(0, int(round(seconds)))
    if seconds < 60:
        return f"{seconds}s"
    if seconds < 3600:
        return f"{seconds // 60}m{seconds % 60:02d}s"
    return f"{seconds // 3600}h{(seconds % 3600) // 60:02d}m"


# --------------------------------------------------------------------------
# Argument signatures
# --------------------------------------------------------------------------
# Flags that change how long a step takes are part of the identity of that
# step; flags that only change what it prints are not. Keeping the list
# explicit means an unknown flag is preserved (safe: it makes its own bucket)
# rather than silently merged into an existing one.
_NOISE_FLAGS = {
    "--yes", "-y", "--confirm-delete-all", "--quiet", "-q", "--verbose", "-v",
    "--no-color", "--json", "--status",
}


def arg_signature(args: Sequence[str] | None) -> str:
    """Reduce a command line to the part that predicts its duration.

    Positional values are dropped (``--table raw_sap_operations`` and
    ``--table raw_component_state`` should share one bucket), option values are
    dropped unless the option is numeric-bearing, and cosmetic flags are
    removed. The result is sorted so flag order does not fork the history.
    """
    if not args:
        return ""
    keep: list[str] = []
    i = 0
    args = list(args)
    while i < len(args):
        token = args[i]
        if not token.startswith("-"):
            i += 1
            continue
        if token in _NOISE_FLAGS:
            i += 1
            continue
        # `--parallel 4` genuinely predicts duration; `--table foo` does not.
        if token in ("--parallel", "--threads") and i + 1 < len(args):
            keep.append(f"{token}={args[i + 1]}")
            i += 2
            continue
        keep.append(token.split("=", 1)[0])
        i += 1
    return " ".join(sorted(set(keep)))


def _norm_key(step: str, sub: str | None, argsig: str) -> str:
    # \x1f (unit separator) cannot occur in a step name, a sub-key or a
    # flag, so joining on it makes the key unambiguous where a space would
    # not be: an argsig is itself space-separated.
    return "\x1f".join((step, sub or "", argsig or ""))


# --------------------------------------------------------------------------
# Reading and writing
# --------------------------------------------------------------------------
def _now() -> float:
    return time.time()


def read_records(path: Path | None = None) -> list[dict[str, Any]]:
    """Load every usable record. A corrupt line is skipped, never fatal.

    History is a convenience, so a truncated write (a killed run, a full disk)
    must degrade to a worse estimate rather than take the pipeline down with it.
    """
    path = path or HISTORY_PATH
    if not path.exists():
        return []
    out: list[dict[str, Any]] = []
    try:
        with path.open("r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except (ValueError, TypeError):
                    continue
                if isinstance(rec, dict) and "step" in rec and "seconds" in rec:
                    out.append(rec)
    except OSError:
        return []
    return out


def record(
    step: str,
    seconds: float,
    *,
    ok: bool = True,
    sub: str | None = None,
    args: Sequence[str] | None = None,
    host: str | None = None,
    run_id: str | None = None,
    kind: str = "step",
    extra: dict[str, Any] | None = None,
    path: Path | None = None,
) -> None:
    """Append one finished step. Never raises — history must not break a run.

    ``kind`` separates a stage that ran inside ``run-all`` (``"step"``) from the
    run-level total (``"run"``), so ``bin/demo history`` can report a real total
    instead of summing rows and assuming there were no gaps between them.
    """
    path = path or HISTORY_PATH
    # A dry run, a --check or a --help measures nothing real. Recording it
    # would put a sub-second row into a bucket whose true value is minutes and
    # drag the median toward zero, so the next real run reads as overdue from
    # the moment it starts. bin/demo sets this for every non-executing mode.
    if os.getenv("DEMO_NO_HISTORY", "").strip().lower() in ("1", "true", "yes"):
        return
    entry = {
        "ts": round(_now(), 3),
        "step": step,
        "sub": sub,
        "argsig": arg_signature(args),
        "seconds": round(float(seconds), 2),
        "ok": bool(ok),
        "kind": kind,
        "host": host or os.getenv("WXD_CPD_HOST", "") or "",
        "run_id": run_id or os.getenv("DEMO_RUN_ID", "") or "",
    }
    if extra:
        entry["extra"] = extra
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(entry, separators=(",", ":")) + "\n")
    except OSError:
        return
    _trim(path)


def _trim(path: Path) -> None:
    """Keep the file bounded. Cheap because it only rewrites when over cap."""
    try:
        if not path.exists():
            return
        with path.open("r", encoding="utf-8") as fh:
            lines = fh.readlines()
        if len(lines) <= MAX_RECORDS:
            return
        with path.open("w", encoding="utf-8") as fh:
            fh.writelines(lines[-MAX_RECORDS:])
    except OSError:
        return


# --------------------------------------------------------------------------
# Estimates
# --------------------------------------------------------------------------
class Estimate:
    """What a step is expected to take, and how much to trust it.

    ``source`` is one of:

    ``history``    median of matching records from this host
    ``other-host`` matching records exist, but only from a different cluster
    ``seed``       no records matched; the built-in measurement is used
    ``none``       nothing known — the step is new and unseeded
    """

    __slots__ = ("seconds", "source", "samples", "stale")

    def __init__(self, seconds: float | None, source: str, samples: int = 0,
                 stale: bool = False) -> None:
        self.seconds = seconds
        self.source = source
        self.samples = samples
        self.stale = stale

    def __bool__(self) -> bool:
        return self.seconds is not None

    def label(self) -> str:
        """The parenthesised text shown when a step starts.

        It always says where the number came from. An estimate presented
        without its provenance is indistinguishable from a measurement, and the
        seed values are deliberately coarse.
        """
        if self.seconds is None:
            return "no estimate yet"
        base = f"expect ~{fmt_duration(self.seconds)}"
        if self.source == "history":
            base += f" · median of {self.samples}"
        elif self.source == "other-host":
            base += f" · median of {self.samples} on another cluster"
        elif self.source == "seed":
            base += " · seeded, no history yet"
        if self.stale:
            base += " · stale"
        return base


def estimate(
    step: str,
    *,
    sub: str | None = None,
    args: Sequence[str] | None = None,
    host: str | None = None,
    records: Iterable[dict[str, Any]] | None = None,
) -> Estimate:
    """Best guess at how long ``step`` will take.

    Successful records only, most recent :data:`SAMPLE_SIZE` first, preferring
    this host but falling back to any host rather than pretending to know
    nothing. Records older than :data:`MAX_AGE_DAYS` are dropped; if that
    leaves nothing but every match was old, the estimate is still returned and
    flagged ``stale`` — an old number with a warning beats no number.
    """
    recs = list(records) if records is not None else read_records()
    host = host if host is not None else (os.getenv("WXD_CPD_HOST", "") or "")
    want = _norm_key(step, sub, arg_signature(args))

    matches = [
        r for r in recs
        if r.get("ok")
        and _norm_key(r.get("step", ""), r.get("sub"), r.get("argsig", "")) == want
    ]
    if not matches:
        seed = SEED_DURATIONS.get(f"{step}/{sub}" if sub else step)
        if seed is None:
            seed = SEED_DURATIONS.get(step)
        return Estimate(seed, "seed" if seed is not None else "none")

    cutoff = _now() - MAX_AGE_DAYS * 86400
    fresh = [r for r in matches if r.get("ts", 0) >= cutoff]
    stale = not fresh
    pool = fresh or matches

    same_host = [r for r in pool if (r.get("host") or "") == host] if host else []
    if same_host:
        chosen, source = same_host, "history"
    else:
        chosen, source = pool, "other-host" if host else "history"

    chosen = sorted(chosen, key=lambda r: r.get("ts", 0))[-SAMPLE_SIZE:]
    seconds = statistics.median(float(r["seconds"]) for r in chosen)
    return Estimate(seconds, source, samples=len(chosen), stale=stale)


def drifted(actual: float, est: Estimate) -> str | None:
    """Say whether a finished step is far enough off its estimate to mention.

    Returns a short phrase, or ``None`` when the run was within band. Only
    real estimates are judged — comparing against a coarse seed and calling it
    drift would cry wolf on every first run.
    """
    if est.seconds is None or est.source not in ("history", "other-host"):
        return None
    if est.seconds <= 0:
        return None
    ratio = actual / est.seconds
    if ratio >= DRIFT_FACTOR:
        return f"{ratio:.1f}x slower than usual"
    if ratio <= 1.0 / DRIFT_FACTOR:
        return f"{1 / ratio:.1f}x faster than usual"
    return None


def summarise(records: Iterable[dict[str, Any]] | None = None) -> list[dict[str, Any]]:
    """Per-step rollup for ``bin/demo history``.

    Reports the failure rate over *all* records and the median over the
    successful ones, because those answer different questions: "is this step
    reliable" and "how long should I wait".
    """
    recs = list(records) if records is not None else read_records()
    by_step: dict[str, list[dict[str, Any]]] = {}
    for r in recs:
        if r.get("kind") not in (None, "step", "run"):
            continue
        key = r.get("step", "?")
        if r.get("sub"):
            key = f"{key}/{r['sub']}"
        by_step.setdefault(key, []).append(r)

    rows: list[dict[str, Any]] = []
    for key, items in sorted(by_step.items()):
        good = [float(r["seconds"]) for r in items if r.get("ok")]
        rows.append({
            "step": key,
            "runs": len(items),
            "failures": sum(1 for r in items if not r.get("ok")),
            "median": statistics.median(good) if good else None,
            "last": max(r.get("ts", 0) for r in items),
        })
    return rows


# --------------------------------------------------------------------------
# Per-stage state — what `run-all --resume`, the plan table and `status` read
# --------------------------------------------------------------------------
STATE_DIR = REPO_ROOT / ".state"

#: A reset marker's ``kept`` entry that keeps a stage's earlier ok record valid
#: (reset wiped the remote, but left what that stage produced in place).
_KEPT_COVERS = {"upload": "upload", "ingest": "data"}


def _parse_ts(value: Any) -> float | None:
    """Epoch seconds from a number or an ISO-ish string; ``None`` if unreadable."""
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str) and value.strip():
        text = value.strip()
        if re.fullmatch(r"\d+(\.\d+)?", text):
            return float(text)
        import datetime as _dt
        try:
            return _dt.datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()
        except ValueError:
            pass
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y%m%d-%H%M%S", "%Y-%m-%dT%H:%M:%S%z"):
            try:
                return _dt.datetime.strptime(text, fmt).timestamp()
            except ValueError:
                continue
    return None


def read_reset_marker(state_dir: Path | None = None) -> dict[str, Any] | None:
    """``.state/reset.json`` as ``{"ts": float|None, "kept": [...]}``.

    ``None`` when there is no marker. A marker that exists but cannot be parsed
    comes back with ``ts=None``: callers must then treat every ok record as
    unverifiable (stale) — "unknown" never means "safe to skip".
    """
    path = (state_dir or STATE_DIR) / "reset.json"
    if not path.is_file():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {"ts": None, "kept": []}
    if not isinstance(data, dict):
        return {"ts": None, "kept": []}
    kept = data.get("kept")
    return {"ts": _parse_ts(data.get("ts")),
            "kept": [str(k) for k in kept] if isinstance(kept, list) else []}


def last_stage_record(stage: str, records: Iterable[dict[str, Any]] | None = None) -> dict[str, Any] | None:
    """The newest ``stage:<name>`` record (ok or not), or ``None``."""
    recs = list(records) if records is not None else read_records()
    want = f"stage:{stage}"
    rows = [r for r in recs if r.get("step") == want]
    return max(rows, key=lambda r: r.get("ts", 0)) if rows else None


def stage_state(
    stage: str,
    *,
    max_age_hours: float = 24.0,
    records: list[dict[str, Any]] | None = None,
    marker: dict[str, Any] | None = None,
    use_marker: bool = True,
    now: float | None = None,
) -> tuple[str, int | None, int | None]:
    """``(state, age_seconds, est_seconds)`` for one run-all stage.

    ``state``: ``never`` (no record), ``failed`` (the newest record is not ok),
    ``stale`` (newest is ok but older than ``max_age_hours`` or older than a
    reset marker that does not cover it), else ``ok``. ``age_seconds`` is the
    age of that newest record. ``est_seconds`` is the median of real ok runs
    (``None`` without history).
    """
    recs = records if records is not None else read_records()
    now = now if now is not None else _now()
    last = last_stage_record(stage, recs)
    est = estimate(f"stage:{stage}", records=recs)
    est_s = int(est.seconds) if est and est.source in ("history", "other-host") and est.seconds else None
    if last is None:
        return "never", None, est_s
    ts = float(last.get("ts", 0) or 0)
    age = max(0, int(now - ts))
    if not last.get("ok"):
        return "failed", age, est_s
    if max_age_hours > 0 and age > max_age_hours * 3600:
        return "stale", age, est_s
    if use_marker:
        mk = marker if marker is not None else read_reset_marker()
        if mk is not None:
            covered = _KEPT_COVERS.get(stage)
            if not (covered and covered in mk.get("kept", [])):
                if mk.get("ts") is None or ts < float(mk["ts"]):
                    return "stale", age, est_s
    return "ok", age, est_s


def stage_states(stages: Sequence[str], max_age_hours: float = 24.0) -> dict[str, tuple[str, int | None, int | None]]:
    """:func:`stage_state` for several stages, reading history and marker once."""
    recs = read_records()
    marker = read_reset_marker()
    return {s: stage_state(s, max_age_hours=max_age_hours, records=recs, marker=marker)
            for s in stages}


def _main(argv: Sequence[str]) -> int:
    """``runlog.py stage-states [--max-age HOURS] stage...`` -> TSV for bash.

    One line per stage: ``name<TAB>state<TAB>age_seconds<TAB>est_seconds``
    (empty fields when unknown). Never fails: an unreadable history prints
    ``never`` for everything, which is the "do not skip" answer.
    """
    args = list(argv)
    if not args or args[0] != "stage-states":
        print("usage: runlog.py stage-states [--max-age HOURS] stage...", file=__import__("sys").stderr)
        return 2
    args = args[1:]
    max_age = 24.0
    if args and args[0] == "--max-age":
        try:
            max_age = float(args[1])
        except (IndexError, ValueError):
            max_age = 24.0
        args = args[2:]
    try:
        states = stage_states(args, max_age)
    except Exception:  # noqa: BLE001 — a convenience reader must not break a run
        states = {s: ("never", None, None) for s in args}
    for name in args:
        st, age, est = states[name]
        print(f"{name}\t{st}\t{'' if age is None else age}\t{'' if est is None else est}")
    return 0


if __name__ == "__main__":
    import sys as _sys
    raise SystemExit(_main(_sys.argv[1:]))
