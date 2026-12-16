#!/usr/bin/env python3
"""Validate IKC custom abbreviation files (abbreviation<n>.csv) and report
how many abbreviation-like tokens of our column names they cover.

Usage: validate_abbreviations.py [DIR]   (default governance/enrichment)
Stdlib only. Exit 1 on format errors.
"""
import csv
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
NAME_RE = re.compile(r"^abbreviation(\d+)\.csv$")
# Full words that are short but not abbreviations.
WORDS = set("""is to of for per in on at by or the and day days date end start name type code
late open rate time unit text plan last from total other state order orders lot files file
batch month year tier data row key min max""".split()) - {"min"}
# Tokens that are plain German/English words, not abbreviations.
WORDS |= {"am", "ist", "werk", "good", "lead", "mode", "most", "with", "work"}
# Left uncovered on purpose (meaning unconfirmed): coc


def column_tokens():
    names = set()
    for p in sorted((ROOT / "01-dbt/seeds").glob("raw_*.csv")):
        with open(p, encoding="utf-8") as f:
            names.update(next(csv.reader(f)))
    try:
        import yaml  # optional
        for p in (ROOT / "01-dbt/models").rglob("schema.yml"):
            for m in yaml.safe_load(p.read_text(encoding="utf-8")).get("models", []):
                names.update(c["name"] for c in m.get("columns", []))
    except ImportError:
        for p in (ROOT / "01-dbt/models").rglob("schema.yml"):
            for line in p.read_text(encoding="utf-8").splitlines():
                m = re.match(r"\s+- name:\s*(\S+)", line)
                if m:
                    names.add(m.group(1))
    toks = set()
    for n in names:
        for t in n.lower().split("_"):
            if t and 1 < len(t) <= 4 and t.isalpha() and t not in WORDS:
                toks.add(t)
    return toks


def main():
    d = Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "governance/enrichment"
    errors, abbrs = [], set()
    files = sorted(d.glob("abbreviation*.csv"))
    nums = []
    for p in files:
        m = NAME_RE.match(p.name)
        if not m:
            errors.append(f"{p.name}: file name must match abbreviation<n>.csv")
            continue
        nums.append(int(m.group(1)))
        raw = p.read_bytes()
        if raw.startswith(b"\xef\xbb\xbf"):
            errors.append(f"{p.name}: BOM present")
        if b"\r" in raw:
            errors.append(f"{p.name}: non-Unix newlines")
        for i, row in enumerate(csv.reader(raw.decode("utf-8").splitlines()), 1):
            if len(row) < 2:
                errors.append(f"{p.name}:{i}: needs >= 2 fields")
            if any(not c.strip() for c in row):
                errors.append(f"{p.name}:{i}: empty field")
            if any(c.startswith("!") for c in row):
                errors.append(f"{p.name}:{i}: '!' not allowed")
            abbrs.update(c.strip().lower() for c in row[1:])
    if not files:
        errors.append(f"no abbreviation<n>.csv in {d}")
    if sorted(nums) != list(range(len(nums))):
        errors.append(f"file numbers must be consecutive from 0, got {sorted(nums)}")
    toks = column_tokens()
    covered = {t for t in toks if t in abbrs}
    pct = 100 * len(covered) / len(toks) if toks else 100.0
    print(f"files: {len(files)}  abbreviations: {len(abbrs)}")
    print(f"coverage: {len(covered)}/{len(toks)} = {pct:.1f}%")
    print("uncovered:", ", ".join(sorted(toks - covered)) or "-")
    for e in errors:
        print("ERROR", e)
    print("FAIL" if errors else "OK")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
