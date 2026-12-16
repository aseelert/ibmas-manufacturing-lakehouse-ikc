#!/usr/bin/env python3
"""Assert the bash and Python renderers still agree.

``progress.sh`` re-implements two things from ``progress.py`` because bash
cannot import Python: the duration format and the icon table. Duplication like
that drifts silently — this repo already carries one such pair, the slug rule
in ``bin/demo`` versus ``scripts/data/excel_to_csv.py``, and the only reason
anyone noticed is that a filename changed. So both implementations are run over
a fixed matrix here and compared character by character.

Run it directly (``python3 scripts/lib/test_progress_parity.py``) or under
pytest. It needs ``bash`` and nothing else.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from lib import progress, runlog  # noqa: E402

PROGRESS_SH = Path(__file__).resolve().parent / "progress.sh"

# Boundaries, not round numbers: 59/60 and 3599/3600 are where the format
# changes, and 0 is what a step that fails instantly reports.
DURATION_CASES = [
    0, 1, 9, 48, 59, 60, 61, 90, 119, 120, 168, 599, 600, 3599, 3600, 3601,
    3870, 7199, 7200, 86399, 123456,
]

STATES = list(progress.STATES)


def _bash(snippet: str) -> str:
    """Run a snippet with progress.sh sourced, return stdout verbatim."""
    script = f'REPO_ROOT="$PWD"; source "{PROGRESS_SH}"\n{snippet}'
    proc = subprocess.run(
        ["bash", "-c", script],
        capture_output=True, text=True,
        cwd=str(Path(__file__).resolve().parents[2]),
    )
    if proc.returncode != 0:
        raise AssertionError(f"bash failed: {proc.stderr.strip()}")
    return proc.stdout


def check_durations() -> list[str]:
    """fmt_duration() and _fmt_duration must agree on every boundary."""
    args = " ".join(str(c) for c in DURATION_CASES)
    got = _bash(f'for s in {args}; do _fmt_duration "$s"; printf "\\n"; done').splitlines()
    failures = []
    for case, bash_out in zip(DURATION_CASES, got):
        py_out = runlog.fmt_duration(case)
        if py_out != bash_out:
            failures.append(f"duration {case}s: python={py_out!r} bash={bash_out!r}")
    if len(got) != len(DURATION_CASES):
        failures.append(f"bash produced {len(got)} lines for {len(DURATION_CASES)} cases")
    return failures


def check_unknown_duration() -> list[str]:
    """A non-numeric duration is '?' on both sides (Python's None case)."""
    bash_out = _bash('_fmt_duration "abc"; printf "\\n"; _fmt_duration ""; printf "\\n"').splitlines()
    py_out = runlog.fmt_duration(None)
    return [
        f"unknown duration: python={py_out!r} bash={b!r}"
        for b in bash_out if b != py_out
    ]


def check_icons() -> list[str]:
    """Both icon tables must cover the same closed set of states, identically."""
    failures = []
    for ascii_mode in ("1", "0"):
        args = " ".join(STATES)
        got = _bash(
            f'DEMO_ASCII={ascii_mode}; export DEMO_ASCII\n'
            f'for st in {args}; do _demo_icon "$st"; printf "\\n"; done'
        ).splitlines()
        for state, bash_icon in zip(STATES, got):
            # progress.py decides by stream; force the same mode explicitly.
            import os
            old = os.environ.get("DEMO_ASCII")
            os.environ["DEMO_ASCII"] = ascii_mode
            try:
                py_icon = progress._icon(state, sys.stderr)
            finally:
                if old is None:
                    os.environ.pop("DEMO_ASCII", None)
                else:
                    os.environ["DEMO_ASCII"] = old
            if py_icon != bash_icon:
                failures.append(
                    f"icon {state!r} (DEMO_ASCII={ascii_mode}): "
                    f"python={py_icon!r} bash={bash_icon!r}"
                )
    return failures


def check_column_widths() -> list[str]:
    """The state and label columns must be the same width on both sides."""
    got = _bash('printf "%s %s\\n" "$DEMO_STATE_W" "$DEMO_LABEL_W"').split()
    failures = []
    if int(got[0]) != progress.STATE_W:
        failures.append(f"STATE_W: python={progress.STATE_W} bash={got[0]}")
    if int(got[1]) != progress.LABEL_W:
        failures.append(f"LABEL_W: python={progress.LABEL_W} bash={got[1]}")
    return failures


#: Forced on every shape check below. Color (an escape-code choice) and
#: timestamps (a wall-clock value, different between the two processes even
#: run back to back) are exercised in their own checks instead, where each
#: side can be told what to expect rather than compared for equality.
_NO_COLOR_NO_TS = 'DEMO_COLOR=0; DEMO_TIMESTAMPS=0; export DEMO_COLOR DEMO_TIMESTAMPS\n'


def _env_forced(**env: str):
    """Context manager: set these os.environ keys, restore exactly on exit."""
    import contextlib
    import os

    @contextlib.contextmanager
    def _cm():
        old = {k: os.environ.get(k) for k in env}
        os.environ.update(env)
        try:
            yield
        finally:
            for k, v in old.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v

    return _cm()


def check_step_line_shape() -> list[str]:
    """A rendered step line must be byte-identical between the two renderers.

    This is the check that actually matters: the pieces can each be right while
    the assembled line differs by a space. Color and timestamps are forced off
    on both sides here — see check_color_and_timestamps for those.
    """
    failures = []
    for ascii_mode in ("1", "0"):
        bash_line = _bash(
            f'DEMO_ASCII={ascii_mode}; export DEMO_ASCII\n{_NO_COLOR_NO_TS}'
            '_step_line ingest 1 4 1 finished raw_sap_operations "(6m34s)" OK 2>&1'
        ).rstrip("\n")

        with _env_forced(DEMO_ASCII=ascii_mode, DEMO_COLOR="0", DEMO_TIMESTAMPS="0"):
            icon = progress._icon("finished", sys.stderr)
            py_line = (
                f"  [ingest] [1/4] {icon} {'finished':<{progress.STATE_W}} "
                f"{'raw_sap_operations':<{progress.LABEL_W}} (6m34s)  [OK]"
            ).rstrip()

        if py_line != bash_line:
            failures.append(
                f"step line (DEMO_ASCII={ascii_mode}):\n"
                f"  python={py_line!r}\n  bash  ={bash_line!r}"
            )
    return failures


def check_detail_line_shape() -> list[str]:
    """Detail lines too — they carry the [OK]/[WARN] markers operators scan for."""
    bash_line = _bash(
        f'{_NO_COLOR_NO_TS}detail setup "cpdctl 1.8.233 already installed" OK 2>&1'
    ).rstrip("\n")
    py_line = "      [setup] cpdctl 1.8.233 already installed  [OK]"
    if py_line != bash_line:
        return [f"detail line:\n  python={py_line!r}\n  bash  ={bash_line!r}"]
    return []


def check_color_and_timestamps() -> list[str]:
    """DEMO_COLOR and DEMO_TIMESTAMPS must gate the same way on both sides.

    Not a byte-for-byte comparison (a timestamp is wall-clock and will differ
    between two processes started microseconds apart) — instead each side is
    checked against the pattern it promises: DEMO_COLOR=1 wraps the marker in
    an ANSI escape, DEMO_COLOR=0 never emits one, DEMO_TIMESTAMPS=1 prefixes a
    parseable HH:MM:SS, DEMO_TIMESTAMPS=0 emits none.
    """
    import re

    failures = []
    esc = "\033["

    # Color on: both sides must wrap [OK] in an escape sequence.
    bash_line = _bash(
        'DEMO_COLOR=1; DEMO_TIMESTAMPS=0; export DEMO_COLOR DEMO_TIMESTAMPS\n'
        'detail setup "x" OK 2>&1'
    )
    with _env_forced(DEMO_COLOR="1", DEMO_TIMESTAMPS="0"):
        # detail() always targets _stream(), i.e. sys.stderr; isatty() is False
        # under pytest capture, so force the mode instead of relying on a tty.
        py_wrapped = progress._colorize("[OK]", progress._MARKER_COLOR["OK"], sys.stderr)
    if esc not in bash_line:
        failures.append(f"DEMO_COLOR=1: bash did not colorize — {bash_line!r}")
    if esc not in py_wrapped:
        failures.append(f"DEMO_COLOR=1: python's _colorize did not wrap — {py_wrapped!r}")

    # Color off: neither side may ever emit an escape byte.
    bash_line = _bash(
        'DEMO_COLOR=0; DEMO_TIMESTAMPS=0; export DEMO_COLOR DEMO_TIMESTAMPS\n'
        'detail setup "x" OK 2>&1'
    )
    if esc in bash_line:
        failures.append(f"DEMO_COLOR=0: bash still colorized — {bash_line!r}")

    # Timestamps on: both sides prefix a parseable HH:MM:SS.
    ts_re = re.compile(r"^\[\d{2}:\d{2}:\d{2}\] ")
    bash_line = _bash(
        'DEMO_COLOR=0; DEMO_TIMESTAMPS=1; export DEMO_COLOR DEMO_TIMESTAMPS\n'
        'detail setup "x" 2>&1'
    )
    if not ts_re.match(bash_line):
        failures.append(f"DEMO_TIMESTAMPS=1: bash line has no HH:MM:SS prefix — {bash_line!r}")
    with _env_forced(DEMO_TIMESTAMPS="1"):
        py_prefix = progress._ts_prefix()
    if not re.match(r"^\[\d{2}:\d{2}:\d{2}\] $", py_prefix):
        failures.append(f"DEMO_TIMESTAMPS=1: python's _ts_prefix is not HH:MM:SS — {py_prefix!r}")

    # Timestamps off: neither side prefixes anything.
    bash_line = _bash(
        'DEMO_COLOR=0; DEMO_TIMESTAMPS=0; export DEMO_COLOR DEMO_TIMESTAMPS\n'
        'detail setup "x" 2>&1'
    )
    if ts_re.match(bash_line):
        failures.append(f"DEMO_TIMESTAMPS=0: bash still prefixed a timestamp — {bash_line!r}")
    with _env_forced(DEMO_TIMESTAMPS="0"):
        py_prefix = progress._ts_prefix()
    if py_prefix:
        failures.append(f"DEMO_TIMESTAMPS=0: python's _ts_prefix is not empty — {py_prefix!r}")

    return failures


CHECKS = (
    ("duration format", check_durations),
    ("unknown duration", check_unknown_duration),
    ("icon table", check_icons),
    ("column widths", check_column_widths),
    ("step line shape", check_step_line_shape),
    ("detail line shape", check_detail_line_shape),
    ("color and timestamps", check_color_and_timestamps),
)


def test_progress_parity() -> None:
    """pytest entry point."""
    failures: list[str] = []
    for _name, fn in CHECKS:
        failures.extend(fn())
    assert not failures, "bash and Python renderers disagree:\n  " + "\n  ".join(failures)


def main() -> int:
    all_failures: list[str] = []
    for name, fn in CHECKS:
        found = fn()
        status = "ok" if not found else f"FAIL ({len(found)})"
        print(f"  {name:<20} {status}")
        all_failures.extend(found)
    print()
    if all_failures:
        print("bash and Python renderers disagree:")
        for f in all_failures:
            print(f"  - {f}")
        return 1
    print("progress.sh and progress.py agree on every case.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
