#!/usr/bin/env python3
"""Turn a workbook into one upload-ready ``raw_<slug>.csv`` per sheet.

WHY THIS EXISTS
    Everything downstream — ``bin/demo upload``, cpdctl ingestion, the dbt
    sources — addresses a table by the *file name*, ``01-dbt/seeds/raw_<slug>.csv``.
    A workbook has none of that: its sheets are called "Tabelle1" and its header
    row carries whatever Excel wrote, including the ``Unnamed: 3`` columns pandas
    invents for a stray formatted cell. This script is the one place that turns
    a workbook into that naming contract, so nothing further down has to guess.

THE SLUG RULE IS DUPLICATED, ON PURPOSE AND DANGEROUSLY
    ``bin/demo excel`` computes the same slug in bash to decide whether to pass
    ``--name``. The two implementations have already drifted once — that is the
    pair ``scripts/lib/progress.sh`` cites as the reason its own bash/Python
    duplication is covered by a parity test. Change :func:`slugify` and the bash
    mirror in ``bin/demo`` in the same commit, or a file silently lands under a
    second name and the dbt source stops resolving.

USAGE
    python scripts/data/excel_to_csv.py data/input/excel/machine_states.xlsx
    python scripts/data/excel_to_csv.py <file>.xlsx --name component_state
    python scripts/data/excel_to_csv.py <file>.xlsx --output-dir 01-dbt/seeds

Dependencies: pandas + openpyxl (``pip install -r requirements.txt``).
"""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # -> scripts/

from lib import progress  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
SRC = "excel"


def slugify(name: str) -> str:
    """Convert sheet name to snake_case suitable for a raw CSV filename.

    Mirrored in bash by ``bin/demo excel`` — see the module docstring before
    changing anything here.
    """
    name = name.lower().strip()
    name = re.sub(r"[\s\-]+", "_", name)
    name = re.sub(r"[^a-z0-9_]", "", name)
    name = re.sub(r"_+", "_", name).strip("_")
    return name or "sheet"


_GENERIC_SHEET = re.compile(r"^sheet\d*$", re.IGNORECASE)


def _slug_arg(value: str) -> str:
    """argparse type for ``--name``: normalise it, and refuse an empty result.

    Deliberately NOT strict. ``bin/demo excel`` derives this slug in bash and
    passes it straight through, and the bash rule strips a leading date and a
    ``_generated`` suffix that :func:`slugify` knows nothing about — so the two
    legitimately disagree on some names. Rejecting a mismatch would break
    ``bin/demo excel`` for exactly those files. What is worth failing on is a
    value that slugifies to nothing at all, because that would land the sheet in
    ``raw_sheet.csv`` and look like a successful conversion. The caller is told
    when the written name differs from what it asked for.
    """
    value = value.strip()
    if not value or not slugify(value).strip("_"):
        raise argparse.ArgumentTypeError(
            f"{value!r} contains no usable characters for a file name"
        )
    return value


def _existing_file(value: str) -> Path:
    """argparse type for a path that must already be a readable file."""
    path = Path(value).expanduser()
    if not path.exists():
        raise argparse.ArgumentTypeError(f"file not found: {path}")
    if not path.is_file():
        raise argparse.ArgumentTypeError(f"not a file: {path}")
    return path


def _import_pandas():
    """Import pandas late, with the install hint the user actually needs.

    pandas is a heavy optional dependency here: ``bin/demo setup`` installs it,
    but this script is also run by hand from a bare interpreter, where the
    default ``ModuleNotFoundError`` traceback buries the one-line fix.
    """
    try:
        import pandas as pd
    except ImportError:
        raise SystemExit("ERROR: pandas not installed — run: pip install pandas openpyxl")
    return pd


def normalize_columns(df):
    """Repair the header row pandas produces for a loosely formatted sheet.

    Excel's implicit index column arrives as ``Unnamed: 0`` and is real data —
    it becomes ``row_id``. Every other ``Unnamed: N`` is a column that has
    formatting but no header and no meaning; keeping it would create a dbt
    source column named after a position that shifts whenever someone edits the
    workbook, so it is dropped.
    """
    renamed = {}
    drop_cols = []
    for col in df.columns:
        col_text = str(col)
        if re.match(r"^Unnamed: 0$", col_text):
            renamed[col] = "row_id"
        elif re.match(r"^Unnamed: \d+$", col_text):
            drop_cols.append(col)
    if renamed:
        df = df.rename(columns=renamed)
    if drop_cols:
        df = df.drop(columns=drop_cols)
    return df


def _display(path: Path) -> str:
    """A path the reader can find again, relative to cwd when it is below it."""
    try:
        return str(path.relative_to(Path.cwd()))
    except ValueError:
        return str(path)


def _write(df, out_path: Path, sheet: str) -> None:
    """Write one sheet and report the shape that was actually written."""
    df.to_csv(out_path, index=False)
    progress.detail(
        SRC,
        f"{sheet!r:25s} → {_display(out_path)}  ({len(df)} rows × {len(df.columns)} cols)",
        "OK",
    )


def convert(xlsx_path: Path, output_dir: Path) -> None:
    """Write every sheet of one workbook as ``raw_<slug>.csv``.

    A sheet still called "Sheet1" carries no information, so the file name falls
    back to the workbook's own stem — and only appends the sheet slug when there
    is more than one sheet and the names would otherwise collide.
    """
    pd = _import_pandas()

    output_dir.mkdir(parents=True, exist_ok=True)
    xl = pd.ExcelFile(xlsx_path, engine="openpyxl")
    multi = len(xl.sheet_names) > 1
    file_slug = slugify(xlsx_path.stem)

    total = len(xl.sheet_names)
    for index, sheet in enumerate(xl.sheet_names, start=1):
        with progress.step(SRC, sheet, index=index, total=total,
                           history_step="excel/sheet"):
            df = xl.parse(sheet)
            # Drop fully empty rows/cols
            df = df.dropna(how="all").dropna(axis=1, how="all")
            df = normalize_columns(df)
            sheet_slug = slugify(sheet)
            if _GENERIC_SHEET.match(sheet_slug):
                slug = f"{file_slug}_{sheet_slug}" if multi else file_slug
            else:
                slug = sheet_slug
            _write(df, output_dir / f"raw_{slug}.csv", sheet)


def convert_named(xlsx_path: Path, output_dir: Path, slug: str) -> None:
    """Write a single-sheet workbook under an operator-chosen slug.

    Refuses a multi-sheet workbook rather than picking one: with several sheets
    and one name, whichever sheet was written last would win, and the loss is
    invisible in the output.
    """
    pd = _import_pandas()

    xl = pd.ExcelFile(xlsx_path, engine="openpyxl")
    if len(xl.sheet_names) > 1:
        raise SystemExit(
            f"ERROR: --name only works for single-sheet workbooks "
            f"(found {len(xl.sheet_names)} sheets: {xl.sheet_names})"
        )
    output_dir.mkdir(parents=True, exist_ok=True)
    sheet = xl.sheet_names[0]
    with progress.step(SRC, sheet, index=1, total=1, history_step="excel/sheet"):
        df = xl.parse(sheet).dropna(how="all").dropna(axis=1, how="all")
        df = normalize_columns(df)
        _write(df, output_dir / f"raw_{slugify(slug)}.csv", sheet)


def main() -> int:
    """Convert one workbook; every sheet becomes a seed CSV.

    Returns 0, or raises SystemExit with a readable message — a broken workbook
    must not surface as a pandas traceback in the middle of ``bin/demo setup``.
    """
    parser = argparse.ArgumentParser(
        description="Convert Excel sheets to upload-ready raw CSVs",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "xlsx",
        type=_existing_file,
        metavar="XLSX",
        help="Path to the Excel workbook to convert.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=ROOT / "01-dbt" / "seeds",
        metavar="DIR",
        help="Output directory (default: 01-dbt/seeds).",
    )
    parser.add_argument(
        "--name",
        type=_slug_arg,
        default=None,
        metavar="SLUG",
        help=(
            "Override the output filename slug (single-sheet workbooks only). "
            "Output becomes raw_<SLUG>.csv instead of deriving from the file or "
            "sheet name. Example: --name component_state → raw_component_state.csv"
        ),
    )
    args = parser.parse_args()

    progress.banner("Excel → seed CSV", [
        ("Workbook", _display(args.xlsx)),
        ("Output dir", _display(args.output_dir)),
        ("Name", args.name or "(derived from sheet/file name)"),
    ])

    if args.name:
        if slugify(args.name) != args.name:
            progress.detail(SRC, f"--name {args.name!r} written as "
                                 f"raw_{slugify(args.name)}.csv", "WARN")
        convert_named(args.xlsx, args.output_dir, args.name)
    else:
        convert(args.xlsx, args.output_dir)
    return 0


if __name__ == "__main__":
    sys.exit(main())
