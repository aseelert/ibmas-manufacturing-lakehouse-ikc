"""Names of CPD objects that more than one script creates, finds or deletes.

One definition, so the creator (scripts/datastage/*), the drop
(provision_cpd_catalog.drop_cpd_chain) and reset's verify probe can never
drift apart — a renamed probe DSD that the drop no longer finds is exactly the
object that survives every reset. Stdlib only, no side effects at import.
"""
from __future__ import annotations

import os

DEFAULT_DEMO_NAME = "ibmas-lakehouse-demo"


def demo_name() -> str:
    """DEMO_NAME from the environment (.env is loaded by the caller)."""
    return os.getenv("DEMO_NAME", "").strip() or DEFAULT_DEMO_NAME


def datastage_probe_dsd_name() -> str:
    """The Platform assets DSD the DataStage native-lineage probe/scan creates.

    Created by scripts/datastage/create_complaints_status_summary_flow.py and
    scripts/datastage/manta_data_lineage_scan.py; deleted by
    `bin/demo catalog --drop` (and therefore `bin/demo reset`).
    """
    return f"{demo_name()} - DataStage Native Lineage Probe"


#: Description fragments that identified the probe DSD as this repo's before it
#: carried the owner marker (provision_cpd_catalog.owner_marker()).
DATASTAGE_PROBE_LEGACY_MARKERS = (
    "DataStage-native lineage path",           # create_complaints_status_summary_flow.py
    "native Manta lineage scan",                # manta_data_lineage_scan.py
)


#: Namespace of the OpenShift Marquez (docker/ocp/install-marquez-ocp.sh). Its OWN namespace, never the
#: CPD one (WXD_OPENSHIFT_NAMESPACE): a reset or uninstall deletes the whole namespace, so nothing of
#: CPD may live in it, and CPD operators/network policies never touch it. Override: MARQUEZ_NAMESPACE.
DEFAULT_MARQUEZ_NAMESPACE = "lakehouse-marquez"

#: Label the namespace manifest puts on it; a namespace without it is someone else's and is never
#: applied into or deleted (same rule as cpd-postgres, provision_reporting_pg.NS_OWNER_*).
NS_OWNER_LABEL = "app.kubernetes.io/part-of"
NS_OWNER_VALUE = "ibmas-lakehouse-demo"


def marquez_namespace() -> str:
    """Namespace of the OpenShift Marquez: MARQUEZ_NAMESPACE, else lakehouse-marquez."""
    return os.getenv("MARQUEZ_NAMESPACE", "").strip() or DEFAULT_MARQUEZ_NAMESPACE


def marquez_incluster_url() -> str:
    """In-cluster Marquez API URL (what a Spark pod in cpd-instance posts to)."""
    return f"http://marquez.{marquez_namespace()}.svc.cluster.local:5000"
