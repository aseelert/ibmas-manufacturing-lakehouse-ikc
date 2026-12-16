#!/usr/bin/env python3
"""drop_marquez_ocp.py - delete the OpenShift Marquez namespace, and only when it is ours.

The OpenShift Marquez (docker/ocp/install-marquez-ocp.sh) lives in its OWN namespace
(lib/names.marquez_namespace(): MARQUEZ_NAMESPACE, default lakehouse-marquez), never in the CPD one,
so deleting it can never take anything of CPD with it. The namespace carries
app.kubernetes.io/part-of=ibmas-lakehouse-demo; a namespace without it is somebody else's and is KEPT.
Absent namespace = nothing to do (exit 0). oc runs on the private kubeconfig built from .env.

  drop_marquez_ocp.py [--dry-run] [--yes]
"""
from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # -> scripts/
from lib import names, oc_env, progress  # noqa: E402

SRC = "marquez-ocp"


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--yes", "-y", action="store_true", help="accepted for symmetry; the caller already asked")
    args = ap.parse_args()
    ns = names.marquez_namespace()

    why = oc_env.use()          # private .env kubeconfig; a non-empty string is the reason it is unusable
    if why:
        progress.detail(SRC, f"{why} - namespace {ns} not checked", "WARN")
        return 1
    jp = "jsonpath={.metadata.labels." + names.NS_OWNER_LABEL.replace(".", "\\.") + "}"
    r = subprocess.run(["oc", "--request-timeout=20s", "get", "namespace", ns, "-o", jp],
                       capture_output=True, text=True, timeout=60)
    if r.returncode != 0:
        if "notfound" in (r.stderr or "").lower().replace(" ", ""):
            progress.detail(SRC, f"namespace {ns} does not exist - nothing to remove", "OK")
            return 0
        progress.detail(SRC, f"cannot read namespace {ns}: {(r.stderr or '').strip()[-160:]}", "FAIL")
        return 1
    owner = r.stdout.strip()
    if owner != names.NS_OWNER_VALUE:
        progress.detail(SRC, f"namespace {ns} KEPT - not this demo's ({names.NS_OWNER_LABEL}={owner or '<unset>'})", "WARN")
        return 1
    if args.dry_run:
        progress.detail(SRC, f"[dry-run] would delete namespace {ns} (Marquez, its PostgreSQL, volume, routes)")
        return 0
    d = subprocess.run(["oc", "delete", "namespace", ns, "--wait=true", "--timeout=300s"],
                       capture_output=True, text=True, timeout=400)
    gone = subprocess.run(["oc", "get", "namespace", ns, "-o", "name"],
                          capture_output=True, text=True, timeout=60).returncode != 0
    if d.returncode == 0 and gone:
        progress.detail(SRC, f"namespace {ns} deleted", "OK")
        return 0
    progress.detail(SRC, f"namespace delete failed: {(d.stderr or d.stdout).strip()[-200:]}", "FAIL")
    return 1


if __name__ == "__main__":
    sys.exit(main())
