"""The one way this project reports what a step is doing.

Every script under ``scripts/`` announces work through here, so ``bin/demo
run-all`` reads as one program instead of the six different ones it used to.
The vocabulary is not new: it is ``scripts/ingest/cpdctl_ingest.py``'s existing
output — ``[i/n]`` prefixes, ✅/❌/⏳ icons, a padded status column, ``(123s
elapsed)``, trailing ``[OK]`` — extracted so everything else can use it, plus
the three things it lacked: an expected duration, an explicit ``starting`` /
``finished`` pair, and a source tag.

Two lines exist and no others::

    STEP    "  [ingest] [1/4] ⏳ starting     raw_sap_operations   (expect ~6m40s · median of 5)"
    DETAIL  "      [ingest] DROP TABLE IF EXISTS ...  [OK]"

Three details that a future reader will otherwise get wrong.

**A step is an object, not module state.** ``cpdctl_ingest.py`` runs several
ingestion jobs concurrently in a ``ThreadPoolExecutor``. Module-level "current
step" bookkeeping would attribute every tick to whichever thread started last
and record the wrong duration against the wrong table. :func:`step` returns a
handle; each caller holds its own.

**Everything goes to stderr.** Some of these scripts have stdout carrying
actual data — ``get_token.py --export`` emits shell to be eval'd, and the MCP
validator speaks JSON-RPC — so progress on stdout would corrupt them. ``bin/demo``
already writes all of its own output to stderr, so this makes the two halves
agree. ``bin/demo`` additionally tees the whole run to ``logs/``, which is the
supported way to capture a run rather than redirecting one stream.

**Emoji are optional.** ``DEMO_ASCII=1`` (or any non-TTY stream when
``DEMO_ASCII=auto``) switches to bracketed ASCII markers. CI logs and non-UTF-8
terminals mangle the wide glyphs, and the padded status column is what carries
the meaning anyway.

**Color and timestamps follow the same "auto" pattern as ASCII mode.**
``DEMO_COLOR`` (default ``auto``: on when stderr is a tty and ``NO_COLOR`` is
unset — https://no-color.org/) colors the state word and the trailing marker:
green ``finished``/``OK``, red ``failed``/``FAIL``, yellow ``warning``/``WARN``,
gray ``skipped``/``SKIP``/``DEBUG``, cyan ``starting``/``running``/``INFO``/``DRY``.
``DEMO_TIMESTAMPS`` (default ``1``) prefixes every step and detail line with a
wall-clock ``[HH:MM:SS]`` (``DEMO_TIMESTAMPS=elapsed`` adds ``+MM:SS`` since the
start of the run) — useful once a run runs long enough that "how long
ago was that" stops being answerable by eye. Both are independent of
``DEMO_ASCII``: piping through ``tee`` to a log file still gets timestamps with
color stripped (non-tty), which is the combination that makes the file both
greppable and readable live.

**DEBUG is opt-in and silent by default.** :func:`debug` is a ``detail()`` call
that only reaches the stream when ``DEMO_DEBUG`` is truthy — the same marker
vocabulary, so a ``--debug`` run does not introduce a different-looking kind of
line, just more of the lines that already exist.
"""

from __future__ import annotations

import os
import sys
import threading
import time
from typing import Any, Sequence, TextIO

from . import runlog
from .runlog import fmt_duration

# --------------------------------------------------------------------------
# Presentation constants
# --------------------------------------------------------------------------
#: The closed set of states. Anything else is a bug, not a new state.
STATES = ("starting", "running", "finished", "failed", "warning", "skipped", "retrying")

_EMOJI = {
    "starting": "⏳",
    "running":  "⏳",
    "finished": "✅",
    "failed":   "❌",
    "warning":  "⚠️",
    "skipped":  "⊘",
    "retrying": "↻",
}

_ASCII = {
    "starting": "[..]",
    "running":  "[>>]",
    "finished": "[OK]",
    "failed":   "[XX]",
    "warning":  "[!!]",
    "skipped":  "[--]",
    "retrying": "[<>]",
}

#: Width of the state column. Matches the ``{status:<12}`` that
#: ``cpdctl_ingest.py`` already uses for Presto job statuses, so a job's own
#: status lines and the step frame around them share one column.
STATE_W = 12
LABEL_W = 30

_LOCK = threading.Lock()


def _stream() -> TextIO:
    return sys.stderr


def _ascii_mode(stream: TextIO) -> bool:
    mode = os.getenv("DEMO_ASCII", "auto").strip().lower()
    if mode in ("1", "true", "yes", "always"):
        return True
    if mode in ("0", "false", "no", "never"):
        return False
    try:
        return not stream.isatty()
    except (AttributeError, ValueError):
        return True


# --------------------------------------------------------------------------
# Color — same "auto" shape as _ascii_mode, a separate switch because a piped
# log (not a tty) should still get ASCII markers AND still be colorable by
# whatever reads it later (``less -R``), so the two must not be tied together.
# --------------------------------------------------------------------------
_RESET = "\033[0m"

#: Step states -> color. Matched conceptually to _EMOJI/_ASCII above: the
#: color reinforces the icon rather than replacing it, so DEMO_ASCII=1 stays
#: legible in a color-incapable terminal (color is just dropped, not needed).
_STATE_COLOR = {
    "starting": "\033[36m",   # cyan
    "running":  "\033[36m",
    "finished": "\033[32m",   # green
    "failed":   "\033[31;1m",  # bold red — the one state that must not be missed
    "warning":  "\033[33m",   # yellow
    "skipped":  "\033[90m",   # bright black / gray
    "retrying": "\033[35m",   # magenta
}

#: Trailing ``[MARKER]`` -> color. Independent from _STATE_COLOR because a
#: detail() line carries a marker with no state at all.
_MARKER_COLOR = {
    "OK": "\033[32m", "FAIL": "\033[31;1m", "WARN": "\033[33m",
    "SKIP": "\033[90m", "DRY": "\033[36m", "INFO": "\033[36m",
    "DEBUG": "\033[90m",
}


def _color_mode(stream: TextIO) -> bool:
    mode = os.getenv("DEMO_COLOR", "auto").strip().lower()
    if mode in ("1", "true", "yes", "always"):
        return True
    if mode in ("0", "false", "no", "never"):
        return False
    # https://no-color.org/ — a set (even empty) NO_COLOR means "no color",
    # full stop, regardless of what the terminal can do.
    if os.getenv("NO_COLOR") is not None:
        return False
    try:
        return stream.isatty()
    except (AttributeError, ValueError):
        return False


def _colorize(text: str, code: str, stream: TextIO) -> str:
    """Wrap already-padded text in `code`, or hand it back unchanged.

    Always pad/width-format the plain text FIRST, then colorize — the escape
    codes are invisible characters that a width format applied afterwards
    would count, throwing off every column to their right.
    """
    if not code or not _color_mode(stream):
        return text
    return f"{code}{text}{_RESET}"


def _timestamps_enabled() -> bool:
    return os.getenv("DEMO_TIMESTAMPS", "1").strip().lower() not in ("0", "false", "no")


_IMPORT_T0 = time.time()


def _ts_prefix() -> str:
    """``[HH:MM:SS] `` — or ``[HH:MM:SS +MM:SS] `` with ``DEMO_TIMESTAMPS=elapsed``.

    The elapsed part counts from ``DEMO_T0`` (epoch seconds, exported by
    bin/demo at start so bash and Python agree) or, standalone, from import.
    """
    if not _timestamps_enabled():
        return ""
    clock = time.strftime('%H:%M:%S')
    if os.getenv("DEMO_TIMESTAMPS", "1").strip().lower() == "elapsed":
        try:
            t0 = float(os.getenv("DEMO_T0", "") or _IMPORT_T0)
        except ValueError:
            t0 = _IMPORT_T0
        el = max(0, int(time.time() - t0))
        return f"[{clock} +{el // 60:02d}:{el % 60:02d}] "
    return f"[{clock}] "


#: Glyphs that render one cell wide and therefore need a pad to line up with
#: the two-cell emoji beside them. Everything else in _EMOJI is full-width.
_NARROW = {"⊘", "↻", "•"}


def _icon(state: str, stream: TextIO) -> str:
    """A fixed two-cell icon, whatever the state and whatever the terminal.

    Emoji occupy two terminal cells but one string position, so padding cannot
    be left to `str.ljust`; the narrow glyphs get an explicit space instead.
    ASCII mode sidesteps the whole problem with four-character markers.
    """
    if _ascii_mode(stream):
        return _ASCII.get(state, "[??]")
    glyph = _EMOJI.get(state, "•")
    return glyph + " " if glyph in _NARROW else glyph


def _emit(text: str) -> None:
    stream = _stream()
    with _LOCK:
        stream.write(text + "\n")
        stream.flush()


# --------------------------------------------------------------------------
# Detail lines
# --------------------------------------------------------------------------
def detail(src: str, text: str, marker: str | None = None) -> None:
    """One line of what a step is doing, indented under its frame.

    ``marker`` is the trailing ``[OK]`` / ``[WARN]`` / ``[FAIL]`` / ``[SKIP]`` /
    ``[DRY]`` / ``[INFO]`` that this repo already appends, colored per
    ``_MARKER_COLOR`` when color is on; omit it for plain, uncolored narration.
    """
    stream = _stream()
    suffix = ""
    if marker:
        tag = _colorize(f"[{marker}]", _MARKER_COLOR.get(marker, ""), stream)
        suffix = f"  {tag}"
    _emit(f"{_ts_prefix()}      [{src}] {text}{suffix}")


def debug(src: str, text: str) -> None:
    """A detail() line that only reaches the stream when DEMO_DEBUG is set.

    Same vocabulary as everything else (marker "DEBUG", same gray as SKIP) —
    a --debug run adds more of these lines, it does not introduce a different
    kind of output to learn.
    """
    if os.getenv("DEMO_DEBUG", "").strip().lower() not in ("1", "true", "yes"):
        return
    detail(src, text, "DEBUG")


def banner(title: str, rows: Sequence[tuple[str, Any]] = (), width: int = 70) -> None:
    """The ``'=' * 70`` header block, with aligned ``Label : value`` rows.

    Lifted verbatim from ``cpdctl_ingest.py``'s existing banner so every script
    opens the same way.
    """
    bar = "=" * width
    _emit(bar)
    _emit(f"  {title}")
    _emit(bar)
    for label, value in rows:
        _emit(f"  {label:<14}: {value}")
    if rows:
        _emit("")


# --------------------------------------------------------------------------
# Steps
# --------------------------------------------------------------------------
class Step:
    """One unit of work that starts, runs and then finishes or fails.

    Use it as a context manager so a raised exception is still reported and
    still recorded — a step that vanishes from the log because it threw is the
    failure mode this whole module exists to remove::

        with progress.step("ingest", "raw_sap_operations", index=1, total=4) as st:
            st.tick("submitted")
            ...
    """

    __slots__ = ("src", "label", "index", "total", "attempt", "sub", "args",
                 "hstep", "estimate", "started", "_closed", "_record", "_last_state")

    def __init__(self, src: str, label: str, *, index: int | None = None,
                 total: int | None = None, attempt: int = 1,
                 sub: str | None = None, args: Sequence[str] | None = None,
                 record: bool = True, history_step: str | None = None) -> None:
        self.src = src
        self.label = label
        self.index = index
        self.total = total
        self.attempt = attempt
        self.sub = sub
        self.args = list(args) if args else None
        # The history bucket is the LABEL, because the label is what names the
        # work: bin/demo's stages are all src="demo" but are "setup", "ingest",
        # "dbt" — keying on src would collapse the whole pipeline into one
        # median. `history_step` overrides it so several labels can share a
        # bucket instead: the four ingest tables are all "ingest"/sub="table",
        # not four separate histories that each need five runs before they say
        # anything useful.
        #
        # estimate() and record() MUST use this same key. They used to differ
        # (estimate on src, record on src) and the mismatch is invisible until
        # an estimate never improves no matter how many runs happen.
        self.hstep = history_step or label
        self._record = record
        self._closed = False
        self._last_state = "starting"
        self.estimate = runlog.estimate(self.hstep, sub=sub, args=args)
        self.started = time.time()

    # -- rendering ---------------------------------------------------------
    @property
    def elapsed(self) -> float:
        return time.time() - self.started

    def _prefix(self) -> str:
        if self.index is None or self.total is None:
            return f"  [{self.src}]"
        if self.attempt > 1:
            return f"  [{self.src}] [{self.index}/{self.total} try {self.attempt}]"
        return f"  [{self.src}] [{self.index}/{self.total}]"

    def _line(self, state: str, timing: str, marker: str | None = None) -> None:
        stream = _stream()
        icon = _icon(state, stream)
        # Pad to width first, THEN colorize — see _colorize's docstring.
        state_txt = _colorize(f"{state:<{STATE_W}}", _STATE_COLOR.get(state, ""), stream)
        suffix = ""
        if marker:
            tag = _colorize(f"[{marker}]", _MARKER_COLOR.get(marker, ""), stream)
            suffix = f"  {tag}"
        line = (f"{_ts_prefix()}{self._prefix()} {icon} {state_txt} "
                f"{self.label:<{LABEL_W}} {timing}{suffix}")
        _emit(line.rstrip())
        self._last_state = state

    # -- lifecycle ---------------------------------------------------------
    def start(self) -> "Step":
        self._line("starting", f"({self.estimate.label()})")
        return self

    def tick(self, note: str = "", state: str = "running") -> None:
        """Progress while the step is still open.

        Shows elapsed against expected and, once history exists, how far along
        the step should be. That percentage is what separates "slow" from
        "stuck": a step at 300% of its expected time is not slow, it is hung.
        """
        el = self.elapsed
        if self.estimate.seconds:
            pct = int(round(100 * el / self.estimate.seconds))
            timing = f"({fmt_duration(el)} · expected ~{fmt_duration(self.estimate.seconds)} · {pct}%)"
        else:
            timing = f"({fmt_duration(el)} elapsed)"
        if note:
            timing += f"  {note}"
        self._line(state, timing)

    def _close(self, state: str, marker: str | None, ok: bool, note: str = "") -> None:
        if self._closed:
            return
        self._closed = True
        el = self.elapsed
        if self.estimate.seconds:
            timing = f"({fmt_duration(el)} · expected ~{fmt_duration(self.estimate.seconds)})"
        else:
            timing = f"({fmt_duration(el)})"
        drift = runlog.drifted(el, self.estimate) if ok else None
        if drift:
            timing += f"  ⚠ {drift}" if not _ascii_mode(_stream()) else f"  ! {drift}"
        if note:
            timing += f"  {note}"
        self._line(state, timing, marker)
        if self._record:
            runlog.record(self.hstep, el, ok=ok, sub=self.sub, args=self.args)

    def ok(self, note: str = "") -> None:
        self._close("finished", "OK", True, note)

    def fail(self, note: str = "") -> None:
        self._close("failed", "FAIL", False, note)

    def warn(self, note: str = "") -> None:
        """Finished, but not cleanly. Recorded as a success for timing purposes
        because the work did happen — the warning is about its quality, and a
        duration is still a valid sample."""
        self._close("warning", "WARN", True, note)

    def skip(self, note: str = "") -> None:
        """Did not run. Deliberately NOT recorded: a skipped step took no time
        and would drag every future estimate toward zero."""
        if self._closed:
            return
        self._closed = True
        self._record = False
        self._line("skipped", "", "SKIP" if not note else None)
        if note:
            detail(self.src, note, "SKIP")

    # -- context manager ---------------------------------------------------
    def __enter__(self) -> "Step":
        return self.start()

    def __exit__(self, exc_type, exc, tb) -> bool:
        if exc_type is None:
            self.ok()
        elif exc_type is KeyboardInterrupt:
            self._close("failed", "FAIL", False, "interrupted")
        else:
            self.fail(f"{exc_type.__name__}: {exc}")
        return False


def step(src: str, label: str, **kwargs: Any) -> Step:
    """Create a step. See :class:`Step` — use it as a context manager."""
    return Step(src, label, **kwargs)


def summary(src: str, rows: Sequence[tuple[str, Any]], *, ok: bool,
            width: int = 70) -> None:
    """The closing block: what happened, in the same frame as the banner."""
    _emit("")
    _emit("=" * width)
    for label, value in rows:
        _emit(f"  {label:<14}: {value}")
    _emit("=" * width)
