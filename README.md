# ibmas-manufacturing-lakehouse-ikc

**Manufacturing Lakehouse — dbt + IBM Knowledge Catalog demo**

Documentation, with a step by step guide and screenshots: <https://aseelert.github.io/ibmas-manufacturing-lakehouse-ikc/>

This project demonstrates how to:
1. **Ingest** industrial/manufacturing CSV/Excel data into IBM watsonx.data via cpdctl native ingestion
2. **Transform** that data through a Bronze → Silver → Gold medallion pipeline using dbt + Presto/Iceberg
3. **Govern** the resulting data assets by authoring and importing business terms, data classes, classifications and rules into IBM Knowledge Catalog (IKC / watsonx.data Intelligence)
4. **Enrich** table metadata automatically using IKC metadata enrichment so columns are classified without manual tagging

## Two repositories, one family

| | [ibmas-watsonxdata-dbt](https://github.com/aseelert/ibmas-watsonxdata-dbt) ([docs](https://aseelert.github.io/ibmas-watsonxdata-dbt/)) | **this repository** |
|---|---|---|
| Question | Which way should I build and deliver lakehouse data? | How do I run a lakehouse from a blank cluster and govern it? |
| Data | Retail | Manufacturing (SAP, Babtec, OPC-UA) |
| Paths | dbt, Spark, Kafka + Flink, compared | dbt, Spark, optional Kafka |
| Governance | Overview | Full IBM Knowledge Catalog automation |
| Automation | Step by step | `bin/demo run-all`, one resumable command |

Both are built for the same kind of cluster (IBM watsonx.data on Cloud Pak for Data, catalog `iceberg_data`) and both have a `bin/demo` command, but they are two separate projects with different data, schema names, ports and settings. Whether and how you can run both at once is explained in [Running both demos](https://aseelert.github.io/ibmas-manufacturing-lakehouse-ikc/parallel-demos/).

> Independent demo, not an official IBM product. All hosts, users and passwords in the examples are placeholders (`cluster.example.com`); real values live only in your own `.env`, which is git-ignored.

---

## Repository layout

```
ibmas-manufacturing-lakehouse-ikc/
├── 01-dbt/                     ← dbt project (models, staged CSVs, macros, profiles)
│   ├── models/
│   │   ├── bronze/             ← 1:1 landed raw tables plus audit metadata
│   │   ├── silver/             ← Cleaned, enriched and joined models
│   │   └── gold/               ← Business-ready aggregation marts (views/tables)
│   ├── seeds/                  ← generated upload-ready raw_*.csv files for cpdctl
│   ├── macros/                 ← generate_schema_name.sql (verbatim schema override)
│   └── profiles/               ← profiles.yml (env-var driven, no secrets committed)
│
├── data/
│   └── input/
│       ├── csv/                ← Drop source CSV files here
│       └── excel/              ← Drop source Excel (.xlsx) files here
│
├── governance/
│   └── ikc/                    ← IKC artifact CSVs (import in numbered order)
│       ├── 01_categories.csv
│       ├── 02_business_terms.csv
│       ├── 03_classifications.csv
│       ├── 04_data_classes.csv
│       └── 06_rules.csv
│
├── scripts/
│   ├── governance/
│   │   ├── provision_ikc.py        ← the glossary: categories → terms → data classes → rules
│   │   ├── provision_cpd_catalog.py← the catalogue: connection → project → MDI → MDE
│   │   └── document_catalog.py     ← pushes the dbt docs onto every CPD asset
│   ├── cli/ lib/ setup/ data/ ingest/ spark/ lineage/ mcp/ ops/
│   └── ...                     ← all invoked through bin/demo (usage text: scripts/cli/help.sh)
│
├── docs/                       ← the MkDocs site (docs/CHANGELOG.md: what changed when)
│   └── governance/             ← cpd-demo.md, cpd-catalog-api.md, lineage-options.md
│
├── certs/                      ← watsonxdata-ca.pem (built by setup)
├── watsonx_data/               ← connection JSONs (built by setup, git-ignored)
├── .env.example                ← Copy to .env, set the three OpenShift keys
├── .state/                     ← private kubeconfig, run lock, skip manifests (git-ignored)
├── .mcp.json                   ← Claude Code MCP servers (the two MCP servers; repo root, gitignored)
├── .bob/mcp.json               ← Bob MCP servers
└── .codex/config.toml          ← Codex MCP servers   (`bin/demo mcp-check` checks all three)
```

---

## Quick start (blank system)

**You need:** Python >= 3.10, `curl`, the OpenShift CLI `oc`, and a cluster-admin login for the
OpenShift cluster that runs CPD. A container runtime (Docker, OrbStack or podman) is optional:
only the local Marquez + Metabase + OpenMetadata stack uses it. macOS's `/usr/bin/python3`
(3.9) is too old: `brew install python@3.11`.

```bash
cp .env.example .env && chmod 600 .env
# set WXD_OPENSHIFT_API, WXD_OC_USER, WXD_OC_PASSWORD      (WXD_CPD_PASSWORD is optional)
bin/demo preflight        # read-only: what is missing, what setup will create
bin/demo run-all --plan   # the stage table: what would run, and why
bin/demo run-all          # setup → upload → ingest → dbt   (run-all spark | kafka for the other engines)
bin/demo run-all --enable-governance   # + governance → catalog → reporting
bin/demo status           # what exists, what is missing, the command that fixes each gap
```

That is the whole input. `setup` (the first stage) checks every input in about a second, logs in
to OpenShift with the `.env` user into the private `.state/kubeconfig` (never your own
kubeconfig), finds the CPD host and password, **builds** the watsonx.data connection JSONs from
the cluster API, writes the CA bundle, installs `cpdctl` (SHA-256 checked) and fetches the API
key (an existing working one is kept). No `.env` and a terminal? A wizard asks for the three
values. `--enable-governance` also deploys a reporting PostgreSQL into the cluster.
The local services are a separate, optional stage: `--enable-docker`.

| You want | Command |
|---|---|
| Pick up after a failure | `bin/demo run-all --resume` (or the `--from <stage>` the failure prints) |
| Keep uploaded + ingested data | `bin/demo run-all --keep-data` |
| Choose in a dialog / menu | `bin/demo run-all -i` / `bin/demo` |
| Wipe and start over | `bin/demo reset --dry-run`, then `bin/demo reset` (type `DELETE`) |
| Help for any command | `bin/demo help <command>` |

One run at a time: a second mutating command exits 75 while `.state/demo.lock` is held.

**Where to read on**

- [What you need](docs/requirements.md): prerequisites and tested versions
- [Quick start](docs/quickstart.md), [Configure](docs/configure.md) and [Check that it works](docs/verify.md): the stages, the `.env` settings, what to look at
- [End-to-end runbook](docs/operations/runbook.md) and [full clean run](docs/operations/clean-run.md): the same chain by hand, with verification
- [Commands](docs/reference/commands.md) and `bin/demo help first-run`
- [Local services](docs/operations/local-services.md) (Marquez, Metabase, OpenMetadata, ports) and [Troubleshooting](docs/troubleshooting.md)
- [Stop and clean up](docs/cleanup.md), [Running both demos](docs/parallel-demos.md)
- [Credentials](docs/reference/credentials.md) and [environment variables](docs/reference/env-vars.md)

### Add your source data

```bash
cp your_data.csv data/input/csv/       # or an .xlsx into data/input/excel/ and run `bin/demo excel`
bin/demo setup                          # converts to 01-dbt/seeds/raw_*.csv
```

### The stages by hand

```bash
bin/demo upload                  # CSVs + Spark app to MinIO
bin/demo ingest --wait           # raw Iceberg tables via cpdctl (never `dbt seed`: Presto OOMs)
bin/demo dbt run --threads 1     # bronze → silver → gold
bin/demo dbt test
bin/demo governance              # import + publish the glossary (--dry-run shows every write)
bin/demo catalog --run           # connection → project → import → enrichment → terms on columns
bin/demo reporting-db            # optional PostgreSQL next to CPD
```

`governance` imports **and publishes** one artifact type at a time, in the order
`categories → classifications → terms → data classes → term relationships → rules` (file numbers are deliberately
non-sequential: a term may carry a classification). Importing everything at once leaves drafts
that cannot resolve their references (`GIM00015E`). Run `catalog` **after** `governance`: term
assignment can only match published terms.

`catalog` names come from `WXD_CPD_*` in `.env` (`ibmas-dlh-medallion-*` for an existing `.env`;
a fresh one derives `<DEMO_NAME>-project`, `-catalog`, `-presto-con`, ...). It creates a project,
a platform connection (referenced from the project, one copy of the API key), a metadata import
over the dbt-built `dbt_lh_02_bronze|silver|gold` schemas, an enrichment restricted to the
six Manufacturing glossary categories; `--publish` adds a governed catalog for silver and gold. Asset and
column descriptions are read out of `01-dbt/models/*/schema.yml`, so dbt stays the single
source of truth. Read `bin/demo catalog --status`, not the job state: an enrichment over an
empty scope completes and assigns nothing. A same-named object without this demo's
`[owner:<DEMO_NAME>]` marker is refused unless you pass `--adopt-foreign`. Details:
[CPD demo](docs/governance/cpd-demo.md), [CPD catalogue API](docs/governance/cpd-catalog-api.md).

### Lineage

After every successful `bin/demo dbt run|build` the wrapper sends OpenLineage events to **IBM
Manta** (`OPENLINEAGE_MANTA_URL`), then **Marquez** (`OPENLINEAGE_URL`), each only when
configured and up. On the first `run-all` Manta waits for the Presto DSD that `catalog`
creates; `run-all` re-sends afterwards. OpenMetadata reads the dbt artifacts instead:
`bin/demo dbt docs generate && bin/demo om-ingest`. See
[lineage options](docs/governance/lineage-options.md).

---

## Schema naming

All schemas are env-var driven — change `WXD_SCHEMA=dbt_lh` in `.env` to rename the entire
demo's footprint with a single edit:

| Layer | Schema | Env var |
|-------|--------|---------|
| Raw (cpdctl ingest) | `dbt_lh_01_raw` | `WXD_RAW_SCHEMA` |
| Bronze | `dbt_lh_02_bronze` | `WXD_BRONZE_SCHEMA` |
| Silver | `dbt_lh_03_silver` | `WXD_SILVER_SCHEMA` |
| Gold | `dbt_lh_04_gold` | `WXD_GOLD_SCHEMA` |

All schemas land in the `iceberg_data` catalog on MinIO (same as the reference project).

---

## Extending the project

### Adding a new data entity

1. Place source data in `data/input/csv/` or `data/input/excel/`
2. Add source in `01-dbt/models/bronze/bronze_sources.yml`
3. Create `01-dbt/models/bronze/bronze_<entity>.sql`
4. Create `01-dbt/models/silver/silver_<entity>.sql`
5. Create/update a gold mart if needed
6. Add business terms + data classes in `governance/ikc/` and re-import

### Using Bob (AI assistant) to generate artifacts

Bob has access to the IKC MCP server. Ask it to:
- *"Generate business terms CSV for my materials table with columns: material_id, material_type, weight_kg, uom"*
- *"Create data classes for all columns in raw_suppliers.csv"*
- *"Import the categories CSV into IKC and verify they are published"*

---

## Related projects

| Project | Purpose |
|---------|---------|
| [ibmas-watsonxdata-dbt](../ibmas-watsonxdata-dbt) | Reference retail medallion demo (same cluster) |
