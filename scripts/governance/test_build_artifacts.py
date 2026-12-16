"""build_artifacts.py must never silently delete what only the CSVs contain."""
import csv
import os
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import build_artifacts as ba  # noqa: E402


def _csv_names(name):
    with open(os.path.join(ba.OUT, f"{name}.csv"), newline="", encoding="utf-8") as fh:
        return {r["Name"] for r in csv.DictReader(fh)}


def test_root_category_is_the_glossary_root_not_demo_name():
    # DEMO_NAME ("ibmas-lakehouse-demo") is a CPD object prefix; the root comes from the design.
    assert ba.ROOT_CATEGORY == "Manufacturing Lakehouse"


def test_check_passes_and_writes_nothing():
    before = {f: Path(ba.OUT, f).stat().st_mtime_ns for f in os.listdir(ba.OUT) if f.endswith(".csv")}
    assert ba.main(["--check"]) == 0
    after = {f: Path(ba.OUT, f).stat().st_mtime_ns for f in before}
    assert before == after


def test_plain_run_refuses_to_drop_csv_only_artifacts():
    out = ba.OUT
    with tempfile.TemporaryDirectory() as tmp:
        for f in os.listdir(out):                       # work on a copy of the committed CSVs
            if f.endswith(".csv"):
                Path(tmp, f).write_bytes(Path(out, f).read_bytes())
        ba.OUT = tmp
        try:
            assert ba.main([]) == 1
            for f in os.listdir(tmp):                   # nothing was rewritten
                assert Path(tmp, f).read_bytes() == Path(out, f).read_bytes()
            lost = ba._artifacts_only_in_csvs(ba.build(check_only=True)[1])
            assert lost["04_data_classes"] >= 15 and lost["02_business_terms"] >= 15
        finally:
            ba.OUT = out


def test_force_overwrite_is_the_only_way_to_write():
    out = ba.OUT
    with tempfile.TemporaryDirectory() as tmp:
        ba.OUT = tmp
        try:
            assert ba.main(["--force-overwrite"]) == 0
            assert len(_csv_names("04_data_classes")) == 18
        finally:
            ba.OUT = out
