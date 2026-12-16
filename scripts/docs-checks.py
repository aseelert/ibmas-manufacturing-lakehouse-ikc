#!/usr/bin/env python3
"""Runs every generator check of a docs repository in one go (used by .github/workflows/docs.yml and by lint-docs.py).
Each check runs only when its input file exists. Exit 1 when one fails. Standard library only (the checks need PyYAML)."""
import pathlib
import subprocess
import sys

root = pathlib.Path(__file__).resolve().parent.parent
here = pathlib.Path(__file__).resolve().parent
CHECKS = [("docs/options.yml", "options-doc.py"), ("docs/lineage.yml", "lineage.py"), ("docs/explainer.yml", "explainer.py"), ("docs/stack.yml", "stack-doc.py"), ("repo-meta.yml", "repo-meta.py")]
bad = 0
for needs, script in CHECKS:
    found = bool(list((root / "docs").glob("lineage*.yml"))) if script == "lineage.py" else (root / needs).exists()
    if found and (here / script).exists():
        args = [sys.executable, str(here / script), str(root)] + ([] if script == "repo-meta.py" else ["--check"])
        r = subprocess.run(args)
        bad += r.returncode != 0
sys.exit(1 if bad else 0)
