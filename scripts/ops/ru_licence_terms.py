"""Licence terms the RU / VPC monitor compares the cluster against.

Source: the three IBM License Information documents (LI) that govern the watsonx.data family, as quoted in
the RU Compass guide (Downloads/index.html):

  L-QBLU-BQK6ZZ  IBM watsonx.data intelligence V2.4          (published 2026-06-10)
  L-PVZQ-VVXDTW  IBM watsonx.data integration 2.4
  L-PCPF-BJV4WW  IBM watsonx.data Premium Edition v2.4 Update 1 (published 2026-06-24)

Everything here is a reading aid for the metering data. IBM's terms and the contract win. The cluster runs the
2.3.x operators; the LIs are the 2.4 texts, so a difference between a ratio here and a ratio the License Service
reports is a finding to check, not proof that either side is wrong.
"""
from __future__ import annotations

LI_URL = "https://www.ibm.com/support/customer/csol/terms/?id={}&lc=en"

LI_DOCS = {
    "L-QBLU-BQK6ZZ": {
        "key": "intelligence", "name": "IBM watsonx.data intelligence", "version": "V2.4", "published": "2026-06-10",
        "units": ["Resource Unit (RU)", "Virtual Processor Core (VPC)", "GPGPU", "Gigabyte"],
        "bundled": ["IBM Automatic Data Lineage"],
        "supporting": ["IBM Cloud Pak for Data Enterprise Edition", "IBM Fusion", "IBM Software Hub", "IBM watsonx.ai",
                       "IBM watsonx.data integration", "IBM watsonx.data Premium Edition"],
        "restrictions": [
            {"sec": "§4 Supporting Programs Restrictions", "who": "IBM watsonx.data integration",
             "text": "Limited only to support the data quality definitions and rules, advanced profiling and deep key relationship analysis capabilities of the Program."},
            {"sec": "§4 Supporting Programs Restrictions", "who": "IBM watsonx.data Premium Edition, IBM watsonx.ai",
             "text": "Limited only to support the Unstructured Data Governance & Catalog and Data Lineage capabilities."},
            {"sec": "§4 Supporting Programs Restrictions", "who": "IBM watsonx.ai",
             "text": "Restricted to inferencing using foundation models provided in IBM watsonx.data intelligence. No other foundation models."},
        ],
        "entitlement": [
            {"name": "Option 1 - Structured, Governance & Catalog", "ratio": "1000 Records / 40 RU", "note": "per month; Records rounded up to the next 1000"},
            {"name": "Option 1 - Structured, Data Quality (optional)", "ratio": "1000 Records / 29 RU", "note": "any use on a Record needs all Records licensed"},
            {"name": "Option 1 - Unstructured, Governance & Catalog", "ratio": "10 GB / 26 RU", "note": ""},
            {"name": "Option 2 - Governance & Catalog and Data Quality", "ratio": "1 VPC / 48 RU", "note": "each VPC of Common Core Services and Analytics Engine (CP4D EE) or the watsonx.data native Spark Engine counts as one VPC of the listed components"},
        ],
        "not_counted": ["Common Database Management UI", "Db2 Data Management Console", "IBM Cloud Pak Foundational Services (incl. License Service and Usage Metering Service)", "IBM Software Hub"],
        "ums_clause": "§6 Use of Usage Metering Data",
    },
    "L-PVZQ-VVXDTW": {
        "key": "integration", "name": "IBM watsonx.data integration", "version": "2.4", "published": "",
        "units": ["Resource Unit (RU)", "Virtual Processor Core (VPC)", "GPGPU", "Terabyte"],
        "bundled": ["IBM DataStage Enterprise Plus Cartridge", "IBM StreamSets Cartridge", "IBM Data Observability by Databand Self-Hosted"],
        "supporting": ["IBM Cloud Pak for Data Enterprise Edition", "IBM Fusion", "IBM watsonx.ai", "IBM watsonx.data Premium Edition",
                       "IBM watsonx.data intelligence", "IBM Data Replication Cartridge", "IBM Software Hub"],
        "restrictions": [
            {"sec": "Supporting Programs", "who": "all supporting programs",
             "text": "Authorized only to support the Principal Program: uses necessary or directly related to a licensed use. May not be used for any other purpose."},
        ],
        "entitlement": [
            {"name": "Real-time streaming", "ratio": "1 VPC / 20 RU", "note": ""},
            {"name": "Bulk/Batch and ETL/ELT (DataStage)", "ratio": "1 VPC / 30 RU", "note": ""},
            {"name": "Data replication", "ratio": "1 VPC / 11 RU", "note": ""},
            {"name": "Data observability (Databand)", "ratio": "1 RU / 1 RU", "note": ""},
            {"name": "Unstructured data integration", "ratio": "1 VPC / 8 RU  or  1 GPGPU / 8 RU", "note": "each VPC of the watsonx.data native Spark Engine of Premium counts as one VPC"},
        ],
        "not_counted": ["Analytics Engine Powered by Apache Spark", "Common core services", "Common Database Management UI", "Db2 Data Management Console",
                        "IBM Cloud Pak Foundational Services (incl. License Service and Usage Metering Service)", "IBM Software Hub"],
        "ums_clause": "",
    },
    "L-PCPF-BJV4WW": {
        "key": "premium", "name": "IBM watsonx.data Premium Edition", "version": "v2.4 Update 1", "published": "2026-06-24",
        "units": ["Resource Unit (RU)", "Virtual Processor Core (VPC)", "GPGPU", "Gigabyte", "Terabyte"],
        "bundled": [],
        "supporting": ["IBM Cloud Pak for Data Enterprise Edition", "IBM Software Hub", "IBM Fusion Advanced", "IBM Storage Ceph Pro Edition",
                       "IBM Data Virtualization Manager for z/OS", "IBM watsonx BI Premium", "IBM watsonx.data intelligence",
                       "IBM watsonx.data integration", "IBM watsonx.ai", "DataStax Enterprise with IBM"],
        "restrictions": [
            {"sec": "§1 Supporting Program Details", "who": "IBM watsonx.data intelligence",
             "text": "Limited to assets in the Program's native file formats and storage; no external systems. Capacity limits: 10,000 Records structured governance/catalog, 100 GB per month unstructured, 3 data source definitions for unstructured lineage, 250 Data Product Subscriptions per month."},
            {"sec": "§1 Supporting Program Details", "who": "IBM watsonx.data integration",
             "text": "Limited to its Unstructured Data Integration and Databand Self-Hosted components, and to creating, executing and managing unstructured data pipelines that process and store data using the Program's components."},
            {"sec": "§1 Supporting Program Details", "who": "IBM watsonx.ai",
             "text": "Restricted to inferencing with foundation models provided in watsonx.data intelligence, Watson Studio notebooks limited to managing schemas for ingesting data, Data Refinery for Data Product Hub, WML for custom term assignment and unstructured governance, Document Understanding text extraction."},
        ],
        "entitlement": [
            {"name": "Presto Java / Presto C++", "ratio": "2 VPC / 1 RU", "note": ""},
            {"name": "watsonx.data Core", "ratio": "2 VPC / 1 RU", "note": ""},
            {"name": "Spark", "ratio": "2 VPC / 1 RU  (2 GPGPU / 2 VPC / 1 RU)", "note": ""},
            {"name": "Gluten", "ratio": "2 VPC / 1 RU", "note": ""},
            {"name": "Milvus", "ratio": "6 VPC / 1 RU  (6 GPGPU / 6 VPC / 1 RU)", "note": ""},
            {"name": "OpenSearch / OpenRAG", "ratio": "6 VPC / 1 RU", "note": ""},
            {"name": "DataStax Enterprise (DSE)", "ratio": "8 VPC / 1 RU  or  1 VS / 4 RU", "note": "High Density: 1 VS / 15 RU; Vector: 16 VPC / 1 RU or 1 VS / 2 RU"},
            {"name": "DataStax Hyper-Converged Database (HCD)", "ratio": "12 vCPU / 1 RU  and  1 TB / 1 RU", "note": "HCD Vector: 8 vCPU / 1 RU"},
        ],
        "not_counted": ["Common core services", "Common Database Management UI", "Db2 Data Management Console",
                        "IBM Cloud Pak Foundational Services (incl. License Service and Usage Metering Service)", "IBM Software Hub"],
        "ums_clause": "§5 Use of Usage Metering Data",
    },
}

# Every program the three LIs name, and how it relates to the principal programs (used to label what ILS reports).
# match = lower-case fragments of the product / bundled-part name as the License Service writes it.
RELATIONS = [
    {"match": ["databand"], "role": "bundled", "label": "IBM Data Observability by Databand Self-Hosted", "of": ["L-PVZQ-VVXDTW"], "ratio": "1 RU / 1 RU"},
    {"match": ["datastage"], "role": "bundled", "label": "IBM DataStage Enterprise Plus Cartridge", "of": ["L-PVZQ-VVXDTW"], "ratio": "1 VPC / 30 RU"},
    {"match": ["streamsets"], "role": "bundled", "label": "IBM StreamSets Cartridge", "of": ["L-PVZQ-VVXDTW"], "ratio": "1 VPC / 20 RU"},
    {"match": ["manta", "automatic data lineage"], "role": "bundled", "label": "IBM Automatic Data Lineage", "of": ["L-QBLU-BQK6ZZ"], "ratio": ""},
    {"match": ["data replication"], "role": "supporting", "label": "IBM Data Replication Cartridge", "of": ["L-PVZQ-VVXDTW"], "ratio": "1 VPC / 11 RU"},
    {"match": ["watsonx.ai", "watsonxai"], "role": "supporting", "label": "IBM watsonx.ai", "of": ["L-QBLU-BQK6ZZ", "L-PVZQ-VVXDTW", "L-PCPF-BJV4WW"], "ratio": ""},
    {"match": ["cloud pak for data"], "role": "platform", "label": "IBM Cloud Pak for Data Enterprise Edition", "of": ["L-QBLU-BQK6ZZ", "L-PVZQ-VVXDTW", "L-PCPF-BJV4WW"], "ratio": ""},
    {"match": ["software hub"], "role": "platform", "label": "IBM Software Hub", "of": ["L-QBLU-BQK6ZZ", "L-PVZQ-VVXDTW", "L-PCPF-BJV4WW"], "ratio": ""},
    {"match": ["fusion"], "role": "platform", "label": "IBM Fusion", "of": ["L-QBLU-BQK6ZZ", "L-PVZQ-VVXDTW", "L-PCPF-BJV4WW"], "ratio": ""},
    {"match": ["knowledge catalog premium"], "role": "component", "label": "Knowledge Catalog Premium (part of watsonx.data intelligence)", "of": ["L-QBLU-BQK6ZZ"], "ratio": ""},
]

PRINCIPALS = (  # (ILS product name without the "Non-Production" suffix, LI id)
    ("IBM watsonx.data Premium Edition", "L-PCPF-BJV4WW"),
    ("IBM watsonx.data intelligence", "L-QBLU-BQK6ZZ"),
    ("IBM watsonx.data integration", "L-PVZQ-VVXDTW"),
)

# Ratios the LI states as "n VPC / m RU" for one component, to compare with the ratio the License Service applies.
# (fragment of the ILS part name, VPC, RU, LI id, label). Longer fragments first: the first hit wins.
VPC_RATIOS = [
    ("presto c++", 2, 1, "L-PCPF-BJV4WW", "Presto C++"),
    ("presto java", 2, 1, "L-PCPF-BJV4WW", "Presto Java"),
    ("watsonx.data core", 2, 1, "L-PCPF-BJV4WW", "watsonx.data Core"),
    ("gluten", 2, 1, "L-PCPF-BJV4WW", "Gluten"),
    ("spark", 2, 1, "L-PCPF-BJV4WW", "Spark"),
    ("milvus", 6, 1, "L-PCPF-BJV4WW", "Milvus"),
    ("opensearch", 6, 1, "L-PCPF-BJV4WW", "OpenSearch"),
    ("openrag", 6, 1, "L-PCPF-BJV4WW", "OpenRAG"),
    ("hyper-converged database vector", 8, 1, "L-PCPF-BJV4WW", "DataStax HCD Vector"),
    ("hyper-converged", 12, 1, "L-PCPF-BJV4WW", "DataStax HCD"),
    ("enterprise vector", 16, 1, "L-PCPF-BJV4WW", "DataStax DSE Vector"),
    ("datastax enterprise", 8, 1, "L-PCPF-BJV4WW", "DataStax DSE"),
    ("databand", 1, 1, "L-PVZQ-VVXDTW", "Databand (RU / RU)"),
    # watsonx.data integration LI: "1 VPC / n RU" - using one VPC of the listed program consumes n RU of integration
    ("datastage", 1, 30, "L-PVZQ-VVXDTW", "DataStage Enterprise Plus Cartridge"),
    ("streamsets", 1, 20, "L-PVZQ-VVXDTW", "StreamSets Cartridge"),
    ("data replication", 1, 11, "L-PVZQ-VVXDTW", "Data Replication"),
    ("unstructured data integration", 1, 8, "L-PVZQ-VVXDTW", "Unstructured data integration"),
]


# How each program the LIs name shows up on a cluster, so the stack view can say "installed / running / measured" from data.
#   cloudpak = exact (lower-case) cloudpakName of annotated pods; product = fragments of a pod's productName;
#   ils = exact ILS product names; cr = custom resource kinds that mean "installed".
PROGRAMS = {
    "IBM Automatic Data Lineage": {"product": ["manta", "datalineage", "data lineage"], "cloudpak": ["ibm manta data lineage cartridge"], "ils": [], "cr": ["DataLineage"]},
    "IBM DataStage Enterprise Plus Cartridge": {"product": ["datastage"], "cloudpak": [], "ils": ["IBM DataStage Enterprise Plus Cartridge for IBM Cloud Pak for Data"], "cr": ["DataStage", "PXRuntime"]},
    "IBM StreamSets Cartridge": {"product": ["streamsets"], "cloudpak": [], "ils": [], "cr": []},
    "IBM Data Observability by Databand Self-Hosted": {"product": ["databand"], "cloudpak": [], "ils": [], "cr": ["databandInstaller"]},
    "IBM Data Replication Cartridge": {"product": ["data replication"], "cloudpak": ["ibm data replication cartridge"], "ils": [], "cr": []},
    "IBM Cloud Pak for Data Enterprise Edition": {"product": [], "cloudpak": ["ibm cloud pak for data", "ibm cloud pak for data enterprise edition"], "ils": ["IBM Cloud Pak for Data"], "cr": ["Ibmcpd", "CCS"]},
    "IBM Software Hub": {"product": [], "cloudpak": [], "ils": [], "cr": ["Ibmcpd"]},
    "IBM watsonx.ai": {"product": [], "cloudpak": ["ibm watsonx.ai"], "ils": ["IBM watsonx.ai"], "cr": ["Watsonxai"]},
    "IBM watsonx.data Premium Edition": {"product": [], "cloudpak": ["ibm watsonx.data premium edition"], "ils": ["IBM watsonx.data Premium Edition"], "cr": ["WxdAddonPremium"]},
    "IBM watsonx.data intelligence": {"product": [], "cloudpak": ["ibm watsonx.data intelligence"], "ils": ["IBM watsonx.data intelligence"], "cr": ["WatsonxDataIntelligence"]},
    "IBM watsonx.data integration": {"product": [], "cloudpak": ["ibm watsonx.data integration"], "ils": ["IBM watsonx.data integration"], "cr": ["WatsonxDataIntegration"]},
    "DataStax Enterprise with IBM": {"product": ["datastax"], "cloudpak": [], "ils": [], "cr": []},
    "Analytics Engine Powered by Apache Spark": {"product": ["analytics engine"], "cloudpak": [], "ils": [], "cr": ["AnalyticsEngine"]},
    "Common core services": {"product": ["common core services"], "cloudpak": [], "ils": [], "cr": ["CCS"]},
    "IBM Cloud Pak Foundational Services (incl. License Service and Usage Metering Service)": {"product": ["cloud platform common services"], "cloudpak": [], "ils": [], "cr": []},
}

# What the three LIs say a bundled and a supporting program are (identical wording in all three where both sections exist).
TERMS = {
    "principal": "The Program the licence is for: the entitlement the licensee buys.",
    "bundled": "\"Licensee is authorized to install and use the Bundled Programs identified below ... The Principal Program and any Bundled Programs are all part of the Program, as a whole. Therefore, Licensee must obtain sufficient entitlements to the Program, as a whole, to cover Licensee's installation and use of all of the Bundled Programs, unless separate entitlements are provided within this License Information document.\"",
    "supporting": "\"Licensee is authorized to install and use the Supporting Programs identified below only to support Licensee's use of the Principal Program ... 'to support' would only include those uses that are necessary or otherwise directly related to a licensed use of the Principal Program or another Supporting Program. The Supporting Programs may not be used for any other purpose.\" The same sentence as for bundled programs follows: entitlements to the Program as a whole must cover the installation and use of all Supporting Programs, unless separate entitlements are provided.",
    "example": "\"if this Program were licensed on a VPC basis and Licensee were to install the Principal Program or a Bundled [Supporting] Program on a 10 VPC machine and another Bundled [Supporting] Program on a second 10 VPC machine, Licensee would be required to obtain 20 VPC entitlements to the Program.\"",
    "not_counted": "\"Licensee may install and use the following Program components, under the license terms, but these components are not used to determine the number of entitlements required for the Program.\"",
    "permitted": "\"Licensee is permitted to use only the following components or functions of the identified Bundled or Supporting Program ...\" (a supporting program is not a free-for-all: only the listed components).",
    "records": "Option 1 (intelligence): a Record is a governance artifact (category, term, reference dataset, policy, rule, data class, classification) or an asset (discovered data asset, BI report, copybook). \"The number of Records will be rounded up to the next 1000 Records when calculating Resource Units required\"; \"Any usage of a feature ... on any Record requires it to be licensed for all Records\"; measurement resets on the first day of each calendar month.",
}


def li_ratio(part_name: str) -> dict | None:
    """The LI's ratio for a bundled part as the License Service names it, or None when the LIs state none."""
    n = (part_name or "").lower()
    for frag, vpc, ru, li, label in VPC_RATIOS:
        if frag in n:
            return {"vpc": vpc, "ru": ru, "li": li, "label": label, "text": f"{vpc}:{ru}"}
    return None


def relation(name: str) -> dict | None:
    n = (name or "").lower()
    for r in RELATIONS:
        if any(m in n for m in r["match"]):
            return r
    return None


def principal_of(name: str) -> str | None:
    """LI id when `name` is one of the three principal programs (Non-Production variants included)."""
    base = (name or "").replace(" Non-Production", "").strip().lower()
    for pname, li in PRINCIPALS:
        if base == pname.lower():
            return li
    return None


def payload() -> dict:
    return {"docs": {k: {**v, "url": LI_URL.format(k)} for k, v in LI_DOCS.items()},
            "relations": RELATIONS, "principals": [{"name": n, "li": li} for n, li in PRINCIPALS],
            "scope": "The LIs are the 2.4 texts (watsonx.data intelligence 2.4, Software Hub 5.4 and higher); this cluster's operators are 2.3.x. IBM's terms and the contract win.",
            "terms": TERMS,
            "definitions": {
                "RU": "Resource Unit: \"an independent measure of a resource managed by, processed by, or related to the use of the Program\". What is counted differs per product (records, subscriptions, nodes ...).",
                "VPC": "Virtual Processor Core: a processor core (or vCPU on a virtual server) the Program runs on or is allowed to use.",
                "ratio": "\"Conversion Entitlement Ratio n/m\": the licensee can convert n entitlements of the listed program's metric for every m entitlements of the Program's metric. Once converted they may only be used for that listed program.",
            },
            "non_production": "\"If the Program is designated as Non-Production, Licensee can only use the Program as part of Licensee's internal development and test environment for internal non-production activities.\" (all three LIs)",
            "ums": "The LIs say the usage metering dashboard requires registration on Red Hat Marketplace or IBM Software Central; its use and IBM's sharing of Usage Metering Data are governed by the Service Description for Red Hat Marketplace (i126-8719). Stated in the intelligence (§6) and Premium (§5) LIs; the integration LI has no such clause."}
