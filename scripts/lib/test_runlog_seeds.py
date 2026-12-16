"""The seed durations in runlog.SEED_DURATIONS and the table in docs/reference/durations.md must agree."""
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from lib import runlog  # noqa: E402

DOC = Path(__file__).resolve().parents[2] / "docs" / "reference" / "durations.md"


def _doc_seeds() -> dict:
    text = DOC.read_text(encoding="utf-8")
    block = text.split("## The seed table", 1)[1].split("\n## ", 1)[0]
    out = {}
    for line in block.splitlines():
        m = re.match(r"^\| `([^`]+)`[^|]*\| (\d+)s \|", line)
        if m:
            out[m.group(1)] = float(m.group(2))
    return out


def test_doc_table_matches_code():
    assert _doc_seeds() == {k: float(v) for k, v in runlog.SEED_DURATIONS.items()}


def test_every_run_all_engine_stage_has_a_seed():
    for stage in ("ingest", "dbt", "spark", "kafka", "governance", "catalog"):
        assert stage in runlog.SEED_DURATIONS, stage
