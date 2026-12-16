#!/usr/bin/env python3
# -----------------------------------------------------------------------------
#  csv_to_seeds.py — Convert semicolon-delimited CSVs to dbt seeds
#
#  Location  : scripts/data/csv_to_seeds.py
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : Medallion Lakehouse — dbt + IKC demo
#  Author    : Alexander Seelert
#
#  Changelog :
#    v1.0 (2026-09-02) — Extracted from bin/demo setup. Converts semicolon-
#      delimited CSVs in data/input/csv/ to comma-delimited seeds in 01-dbt/seeds/.
#    v1.1 (2026-09-07) — Adopted the shared progress vocabulary; the hard-coded
#      directories became validated CLI arguments.
# -----------------------------------------------------------------------------
"""Convert the semicolon-delimited SAP/Babtec exports into dbt seed files.

WHY THIS EXISTS
    The source systems export CSV the German way: semicolon separators,
    latin-1 encoding, and quoted free-text fields containing real newlines. dbt
    seed and cpdctl both assume comma-delimited UTF-8 with one physical line per
    record. Feeding them the raw export does not fail loudly — cpdctl ingests the
    file and the embedded newlines become extra, mostly-empty rows in the Iceberg
    table, which is only noticed much later as an unexplained row count.

    So the conversion is not cosmetic, and neither is the row-count check at the
    end of it: a silent row change here propagates all the way to the gold KPIs.

WHAT IT DOES
    1. Auto-detects the delimiter (semicolon, comma, tab, pipe) per file.
    2. Collapses embedded newlines inside quoted fields to single spaces.
    3. Drops fully empty rows. Empty COLUMNS are kept on purpose: cpdctl maps CSV
       columns to the table schema by position, so dropping the always-empty
       ``Abschlussdatum`` shifted ``TagesDatum`` into it (2,054 values in the
       wrong column) without any error.
    4. Re-reads the written file and warns if its row count disagrees with the
       DataFrame it was written from.

USAGE
    bin/demo setup                       # runs automatically
    python scripts/data/csv_to_seeds.py  # direct invocation
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Dict

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # -> scripts/

from lib import progress  # noqa: E402

try:
    import pandas as pd
except ImportError:
    sys.exit("ERROR: pandas not installed — run: pip install pandas")


ROOT = Path(__file__).resolve().parents[2]
SRC = "seeds"

# Map source filenames → output seed filenames
FILE_MAP: Dict[str, str] = {
    "Babtec - generated.csv":           "raw_babtec_complaints.csv",
    "SAPHeader - generated.csv":        "raw_sap_production_orders.csv",
    "SAPVorgangZuFauf - generated.csv": "raw_sap_operations.csv",
}


def _existing_dir(value: str) -> Path:
    """argparse type for a directory the caller named explicitly.

    Only user-supplied values pass through here — the defaults are already
    ``Path`` objects, so a missing *default* source directory is still handled
    gracefully further down (it means "nothing to convert", not "wrong input").
    """
    path = Path(value).expanduser()
    if not path.is_dir():
        raise argparse.ArgumentTypeError(f"not a directory: {path}")
    return path


def detect_delimiter(file_path: Path, num_lines: int = 5) -> str:
    """Guess the field separator from the first few lines.

    Counting candidate characters over several lines rather than trusting the
    file extension: these exports have changed separator between deliveries, and
    reading a semicolon file as comma-delimited yields a single-column
    DataFrame that converts and writes without any error at all.
    """
    candidates = [";", ",", "\t", "|"]

    # Read first few lines
    with open(file_path, "r", encoding="latin-1") as f:
        sample_lines = [f.readline() for _ in range(num_lines)]

    # Count occurrences of each delimiter
    counts = {delim: sum(line.count(delim) for line in sample_lines) for delim in candidates}

    # Return delimiter with highest consistent count
    winner = max(counts, key=counts.get)
    return winner if counts[winner] > 0 else ","


def clean_multiline_fields(df: pd.DataFrame) -> pd.DataFrame:
    """Flatten newlines inside string cells to spaces.

    A quoted complaint text spanning three lines is one record to pandas and
    three rows to any reader that splits on newlines — which is what the
    ingestion service does. Flattening here is what makes the seed safe to hand
    to cpdctl.
    """
    str_cols = df.select_dtypes("object").columns
    if len(str_cols) > 0:
        df[str_cols] = df[str_cols].apply(
            lambda col: col.str.replace(r"[\r\n]+", " ", regex=True)
        )
    return df


def convert_csv(src_path: Path, dst_path: Path) -> bool:
    """Convert one export into a seed. Returns False when it could not be read.

    An unreadable source is reported and skipped rather than raised: ``bin/demo
    setup`` converts whatever is present, and one malformed delivery should not
    stop the other tables from being rebuilt.
    """
    delimiter = detect_delimiter(src_path)

    try:
        df = pd.read_csv(
            src_path,
            sep=delimiter,
            dtype=str,
            encoding="latin-1",
            on_bad_lines="skip"
        )
    except Exception as e:
        progress.detail(SRC, f"ERROR reading {src_path.name}: {e}", "FAIL")
        return False

    original_rows = len(df)

    df = clean_multiline_fields(df)

    # Drop fully empty rows only (see WHAT IT DOES, point 3)
    df = df.dropna(how="all")

    dst_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(dst_path, index=False)

    # Validation: count rows in output
    with open(dst_path, "r") as f:
        output_lines = sum(1 for _ in f) - 1  # subtract header

    if output_lines != len(df):
        progress.detail(SRC, f"row count mismatch for {src_path.name}: "
                             f"DataFrame {len(df)} rows, output file "
                             f"{output_lines} rows", "WARN")

    progress.detail(SRC, f"{src_path.name!r:40s} → {dst_path.name}", "OK")
    progress.detail(SRC, f"{original_rows:,} rows × {len(df.columns)} cols  |  "
                         f"delimiter='{delimiter}'  |  encoding=latin-1")
    return True


#: Exit code for "nothing to convert" (distinct from success 0 and failure 1).
EXIT_NOTHING = 10


def main() -> int:
    """Convert every known export in the source directory into 01-dbt/seeds.

    Exit codes (``bin/demo setup`` step S5 relies on them): 0 = at least one
    file converted and none failed, 10 = nothing to convert (no source
    directory / none of the known exports present — a normal state for a repo
    checked out without the unversioned exports), 1 = a conversion failed.
    """
    parser = argparse.ArgumentParser(
        description="Convert semicolon-delimited source CSVs to dbt seed files.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--source-dir",
        type=_existing_dir,
        default=ROOT / "data" / "input" / "csv",
        metavar="DIR",
        help="Where the raw exports live (default: data/input/csv).",
    )
    parser.add_argument(
        "--seeds-dir",
        type=Path,
        default=ROOT / "01-dbt" / "seeds",
        metavar="DIR",
        help="Where the converted seeds are written (default: 01-dbt/seeds).",
    )
    args = parser.parse_args()

    src_dir: Path = args.source_dir
    dst_dir: Path = args.seeds_dir

    if not src_dir.exists():
        progress.detail(SRC, f"source directory not found: {src_dir}", "SKIP")
        return EXIT_NOTHING

    progress.banner("Source CSV → dbt seeds", [
        ("Source", src_dir),
        ("Seeds", dst_dir),
        ("Files", len(FILE_MAP)),
    ])

    converted_count = 0
    failed_count = 0
    total = len(FILE_MAP)
    for index, (src_name, dst_name) in enumerate(FILE_MAP.items(), start=1):
        src = src_dir / src_name
        dst = dst_dir / dst_name

        step = progress.step(SRC, dst_name, index=index, total=total,
                             history_step="seeds/file").start()
        if not src.is_file():
            step.skip(f"{src_name} not found")
            continue
        if convert_csv(src, dst):
            converted_count += 1
            step.ok()
        else:
            failed_count += 1
            step.fail()

    if converted_count == 0 and failed_count == 0:
        progress.detail(SRC, "no CSV files found to convert", "SKIP")
    progress.summary(SRC, [("Converted", f"{converted_count}/{total} file(s)")],
                     ok=failed_count == 0)
    if failed_count:
        return 1
    return 0 if converted_count else EXIT_NOTHING


if __name__ == "__main__":
    sys.exit(main())
