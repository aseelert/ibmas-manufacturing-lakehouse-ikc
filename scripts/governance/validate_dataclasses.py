#!/usr/bin/env python3
# -----------------------------------------------------------------------------
#  validate_dataclasses.py — test data class definitions against the real data
#
#  Location  : scripts/governance/validate_dataclasses.py
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : Medallion Lakehouse — dbt + IKC demo
# -----------------------------------------------------------------------------
"""Check every data class in governance/ikc/04_data_classes.csv against the seeds.

WHY
  A data class is a promise: "this regex identifies this kind of column". IKC will
  happily accept a definition that matches nothing, or one so loose it claims every
  integer column in the lakehouse. Neither fails at import — both fail silently
  during metadata enrichment, which is the point at which somebody trusts a wrong
  classification.

  This script closes that gap before the artifacts are ever imported:

    * VALUE regex   — run against the real values of the column(s) the class is
                      meant to match. Reports the match rate.
    * COLUMN regex  — run against every one of the medallion column names, taken
                      from the warehouse inventory rather than the seeds, so a
                      class targeting a silver/gold column that exists only after
                      dbt runs is judged correctly. An expression that misses the
                      English silver/gold name, or catches unrelated columns, is
                      visible either way.
    * OVER-MATCH    — only meaningful when the class has NO ColumnNameFilter.
                      IBM applies "other matching criteria" as an AND pre-filter:
                      "Only if the name or the data type of the column or both
                      match what is specified as other matching criteria, column
                      values are evaluated against the main matching criteria."
                      So a value regex that would also match unrelated columns is
                      harmless while a column-name filter gates it — those are
                      reported for information. Without that gate the same regex
                      is a real ambiguity, and fails.

    A class with no value classifier but a working column-name filter is NOT a
    defect: IKC stores it as data_class_type=OtherMatchingCriteria and classifies
    on the column name alone. That is the only sane option for a free-text column
    or a bare numeric key, so it passes with a note.

  Exit code is non-zero when any check fails, so it can gate provisioning.

USAGE
      .venv/bin/python scripts/governance/validate_dataclasses.py
      .venv/bin/python scripts/governance/validate_dataclasses.py --min-match 0.95
"""
import argparse
import csv
import os
import re
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # -> scripts/

from lib import progress  # noqa: E402

import pandas as pd

SRC = "dataclass"

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DC_CSV = os.path.join(REPO, "governance", "ikc", "04_data_classes.csv")
SEEDS = os.path.join(REPO, "01-dbt", "seeds")
NS = {"ia": "http://www.ibm.com/infosphere/ia/classification/DataclassesDefinition"}

# Every medallion column name, produced by scripts/analysis (columns.tsv) or, as a
# fallback, read from the dbt models. The seeds alone are not enough: a data class
# may legitimately target a silver or gold column that exists only after dbt runs.
COLUMN_INVENTORY = os.path.join(REPO, "scripts", "analysis", "medallion_columns.tsv")

# Sample cap per column: enough to be representative, small enough to stay fast.
SAMPLE = 5000


def _text(el):
    """Element text, or "" — an absent classifier and an empty one mean the same.

    Both cases end up as "no expression", and distinguishing them here would
    only push a None check into every caller.
    """
    return (el.text or "").strip() if el is not None else ""


def _share(value: str) -> float:
    """argparse type for a fraction between 0 and 1.

    ``--min-match 95`` is the obvious typo, and without this check it makes
    every data class fail with a match rate "below 9500%", which reads as a
    catastrophic data problem rather than a wrong flag.
    """
    try:
        number = float(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"not a number: {value!r}")
    if not 0.0 < number <= 1.0:
        raise argparse.ArgumentTypeError(
            f"must be a share greater than 0 and at most 1 (got {number})"
        )
    return number


def _non_negative_int(value: str) -> int:
    """argparse type for a count that cannot be negative."""
    try:
        number = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"not an integer: {value!r}")
    if number < 0:
        raise argparse.ArgumentTypeError(f"must be zero or greater (got {number})")
    return number


def _existing_file(value: str) -> str:
    """argparse type for a CSV that must already exist.

    Pointed at a path that is not there, the checker would report "0 data classes
    checked, 0 failures" and exit 0 — a green run that validated nothing.
    """
    path = Path(value).expanduser()
    if not path.is_file():
        raise argparse.ArgumentTypeError(f"not a file: {path}")
    return str(path)


def parse_definition(xml_text):
    """Pull the classifiers out of a DataClass XML Definition.

    Returns {id, name, priority, value_regex, column_regex, valid_values, range}.
    Namespace-tolerant: matches on the local tag name, because exports vary in
    whether they carry the ia: prefix.
    """
    out = {"id": None, "name": None, "priority": None, "value_regex": None,
           "column_regex": None, "valid_values": [], "range": None}
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError as exc:
        out["parse_error"] = str(exc)
        return out

    def local(el):
        return el.tag.split("}")[-1]

    for el in root.iter():
        tag = local(el)
        if tag == "DataClass":
            out["id"] = el.get("id")
            out["name"] = el.get("name")
            out["priority"] = el.get("priority")
        elif tag == "RegularExpression":
            out["value_regex"] = _text(el)
        elif tag == "ColumnNameRegularExpression":
            out["column_regex"] = _text(el)
        elif tag in ("ValidValue", "Value"):
            v = _text(el)
            if v:
                out["valid_values"].append(v)
        elif tag in ("Range", "RangeClassifier"):
            out["range"] = {"min": el.get("minValue") or el.get("min"),
                            "max": el.get("maxValue") or el.get("max")}
    return out


def load_inventory():
    """Every medallion column name: {(schema.table, column)}.

    Falls back to the seed column names when the inventory file is absent, and
    says so, rather than silently judging a data class against a smaller world.
    """
    if os.path.exists(COLUMN_INVENTORY):
        names = set()
        with open(COLUMN_INVENTORY, encoding="utf-8") as fh:
            r = csv.DictReader(fh, delimiter="\t")
            for row in r:
                names.add((f"{row['schema']}.{row['table']}", row["column"]))
        return names, True
    return set(), False


def load_columns():
    """Every seed column as {(table, column): Series of non-null string values}."""
    cols = {}
    for f in sorted(os.listdir(SEEDS)):
        if not f.endswith(".csv"):
            continue
        table = f[:-4]
        df = pd.read_csv(os.path.join(SEEDS, f), dtype=str,
                         keep_default_na=False, na_values=[""])
        for c in df.columns:
            s = df[c].dropna()
            if len(s):
                cols[(table, c)] = s.head(SAMPLE)
    return cols


def main(argv=None):
    """Check every data class against the real data. Exit 1 if any check fails.

    Written to be usable as a gate before provisioning: a class that matches
    nothing, or one loose enough to claim unrelated columns, imports and
    publishes without complaint and only misbehaves during enrichment — by which
    point somebody is already trusting the classification.
    """
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--min-match", type=_share, default=0.90, metavar="SHARE",
                    help="Minimum share of a target column's values the value regex "
                         "must match, between 0 and 1 (default: 0.90).")
    ap.add_argument("--max-foreign", type=_non_negative_int, default=0, metavar="N",
                    help="How many unrelated columns a value regex may also match "
                         "before it is reported as ambiguous (default: 0).")
    ap.add_argument("--csv", type=_existing_file, default=DC_CSV, metavar="PATH",
                    help="Data class CSV to check "
                         "(default: governance/ikc/04_data_classes.csv).")
    args = ap.parse_args(argv)

    if not os.path.exists(args.csv):
        sys.exit(f"not found: {args.csv}")

    columns = load_columns()
    inventory, have_inv = load_inventory()
    progress.banner("Data class validation", [
        ("CSV", os.path.relpath(args.csv, REPO)),
        ("Seed columns", len(columns)),
        ("Medallion cols", len(inventory) if have_inv else "(no inventory)"),
        ("Min match", f"{args.min_match:.0%}"),
    ])
    if not have_inv:
        progress.detail(SRC, "no medallion column inventory found — column-name "
                             "regexes are judged against the seed columns only, so "
                             "a class targeting a silver/gold column will look like "
                             "a miss. Run scripts/analysis to generate it.", "WARN")

    failures = 0
    checked = 0
    with open(args.csv, encoding="utf-8") as fh:
        rows = [r for r in csv.DictReader(fh) if (r.get("Name") or "").strip()]

    for row in rows:
        name = row["Name"].strip()
        definition = row.get("Definition") or ""
        if not definition.strip():
            progress.detail(SRC, f"{name}: no XML Definition", "SKIP")
            continue
        checked += 1
        d = parse_definition(definition)
        progress.detail(SRC, f"── {name}   (id={d['id']}, priority={d['priority']})")
        if d.get("parse_error"):
            progress.detail(SRC, f"   XML does not parse: {d['parse_error']}", "FAIL")
            failures += 1
            continue

        # ── column-name regex: which real columns does it claim? ──────────
        target_cols = []
        if d["column_regex"]:
            try:
                crx = re.compile(d["column_regex"], re.IGNORECASE)
            except re.error as exc:
                progress.detail(SRC, f"   column regex invalid: {exc}", "FAIL")
                failures += 1
                continue
            target_cols = [(t, c) for (t, c) in columns if crx.fullmatch(c) or crx.match(c)]
            inv_hits = sorted({f"{t}.{c}" for (t, c) in inventory
                               if crx.fullmatch(c) or crx.match(c)})
            if not target_cols and not inv_hits:
                where = "medallion column" if have_inv else "seed column"
                progress.detail(SRC, f"   column regex matches NO {where}: "
                                     f"{d['column_regex']}", "FAIL")
                failures += 1
            else:
                if target_cols:
                    shown = ", ".join(f"{t}.{c}" for t, c in target_cols[:6])
                    progress.detail(SRC, f"   seed columns matched "
                                         f"({len(target_cols)}): {shown}")
                if inv_hits:
                    progress.detail(SRC, f"   medallion columns matched "
                                         f"({len(inv_hits)}): {', '.join(inv_hits[:6])}"
                                         + (" ..." if len(inv_hits) > 6 else ""))
                if not target_cols:
                    progress.detail(SRC, "   no seed column matches, so the VALUE "
                                         "regex cannot be checked here — it targets "
                                         "a column dbt produces")
        else:
            progress.detail(SRC, "   no ColumnNameRegularExpression — the value "
                                 "regex must carry it alone", "WARN")

        # ── value regex against those columns ─────────────────────────────
        if d["value_regex"]:
            try:
                vrx = re.compile(d["value_regex"])
            except re.error as exc:
                progress.detail(SRC, f"   value regex invalid: {exc}", "FAIL")
                failures += 1
                continue
            for t, c in target_cols:
                s = columns[(t, c)]
                rate = float(s.map(lambda v: bool(vrx.fullmatch(str(v)))).mean())
                if rate < args.min_match:
                    failures += 1
                    bad = [v for v in s.head(300) if not vrx.fullmatch(str(v))][:3]
                    progress.detail(SRC, f"   {t}.{c}: {rate:.1%} of values match "
                                         f"(need {args.min_match:.0%}); e.g. "
                                         f"unmatched {bad}", "FAIL")
                else:
                    progress.detail(SRC, f"   {t}.{c}: {rate:.1%} of values match",
                                    "OK")

            # ── over-match ─────────────────────────────────────────────────
            # Gated by the column-name filter, so only a class without one can
            # actually be applied to a column it was not written for.
            foreign = []
            for (t, c), col in columns.items():
                if (t, c) in target_cols:
                    continue
                if float(col.map(lambda v: bool(vrx.fullmatch(str(v)))).mean()) >= 0.90:
                    foreign.append(f"{t}.{c}")
            if len(foreign) > args.max_foreign and not d["column_regex"]:
                progress.detail(SRC, f"   no column-name filter, and the value regex "
                                     f"also matches {len(foreign)} unrelated "
                                     f"column(s): {', '.join(foreign[:6])}", "FAIL")
                failures += 1
            elif foreign:
                progress.detail(SRC, f"   the value regex alone would also match "
                                     f"{len(foreign)} other column(s) — harmless, the "
                                     f"column-name filter gates it: "
                                     f"{', '.join(foreign[:4])}"
                                     + (" ..." if len(foreign) > 4 else ""))
        elif d["valid_values"]:
            progress.detail(SRC, f"   valid-values classifier with "
                                 f"{len(d['valid_values'])} entries")
        elif d["column_regex"] and (target_cols or inv_hits):
            progress.detail(SRC, "   column-name-only class (OtherMatchingCriteria) — "
                                 "correct for a free-text or bare-numeric column with "
                                 "no value pattern", "OK")
        else:
            progress.detail(SRC, "   no value classifier and no usable column-name "
                                 "filter — nothing to match on", "FAIL")
            failures += 1

        if d["range"]:
            progress.detail(SRC, f"   range: {d['range']}")

    progress.summary(SRC, [
        ("Checked", f"{checked} data class(es)"),
        ("Failures", failures),
    ], ok=not failures)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
