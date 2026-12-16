# Manufacturing Lakehouse

A medallion lakehouse for manufacturing data on **IBM watsonx.data**. Raw files become clean **Bronze**, **Silver** and **Gold** Iceberg tables, and **IBM Knowledge Catalog (IKC)** puts business terms and data classes on the columns. You can run all of it with one command.

!!! info "Two repositories, one family"
    This site is the **governance-first** one, with manufacturing data. If you want the broad workshop with retail data and four delivery paths, see the sibling site [watsonx.data dbt Workshop](https://aseelert.github.io/ibmas-watsonxdata-dbt/). [Which repository?](which-repo.md) explains the difference in two minutes.

## What you get

| Stage | Outcome | Built with |
| --- | --- | --- |
| **Foundation** | Open tables in object storage | Apache Iceberg on watsonx.data |
| **Transform** | Tested manufacturing marts | dbt and Presto, or Spark |
| **Governance** | Business terms, data classes, catalogue | IBM Knowledge Catalog |
| **Use** | Dashboards | Metabase |
| **Lineage** | Who built what from what | OpenLineage, Marquez, Manta, OpenMetadata |
| **Streaming (optional)** | Kafka-landed raw tables | Kafka Connect, see the [Kafka add-on](kafka.md) |

The data comes from four manufacturing sources: SAP production orders and operations, Babtec quality complaints and OPC-UA machine states.

| Source | System | Rows | Domain |
|---|---|---|---|
| SAP ERP | Production orders | 5,552 | Manufacturing |
| SAP ERP | Operations and routings | 66,496 | Shop floor |
| Babtec QMS | Quality complaints | 2,329 | Quality |
| OPC-UA | Machine state telemetry | 1,000 | Availability (OEE) |

## How the data flows

```mermaid
flowchart LR
    subgraph Sources["Source Data"]
        SAP["SAP Orders<br/>66k operations"]
        BAB["Babtec<br/>2.3k complaints"]
        OPC["OPC-UA<br/>1k telemetry"]
    end

    subgraph Raw["Raw Layer"]
        R1["raw_sap_production_orders"]
        R2["raw_sap_operations"]
        R3["raw_babtec_complaints"]
        R4["raw_component_state"]
    end

    subgraph Bronze["Bronze Layer"]
        B1["bronze_sap_orders"]
        B2["bronze_sap_operations"]
        B3["bronze_babtec_complaints"]
        B4["bronze_component_state"]
    end

    subgraph Silver["Silver Layer"]
        S1["silver_sap_production_orders"]
        S2["silver_babtec_complaints"]
        S3["silver_opcua_component_states"]
    end

    subgraph Gold["Gold Layer"]
        G1["gold_production_quality_kpi"]
        G2["gold_complaint_analysis"]
        G3["gold_machine_availability"]
    end

    SAP --> R1 & R2
    BAB --> R3
    OPC --> R4

    R1 --> B1
    R2 --> B2
    R3 --> B3
    R4 --> B4

    B1 & B2 --> S1
    B3 --> S2
    B4 --> S3

    S1 --> G1
    S2 --> G2
    S1 & S3 --> G3

    style Sources fill:#f5f5f5,stroke:#666
    style Raw fill:#ffefd5,stroke:#f0ad4e
    style Bronze fill:#e6f3ff,stroke:#0d6efd
    style Silver fill:#e8f5e9,stroke:#198754
    style Gold fill:#fff3cd,stroke:#ffc107
```

## Start in three steps

1. **Check what you need.** A machine with Python 3.10 or newer, `curl` and `oc`, plus three values in `.env`. Details are on [What you need](getting-started/installation.md).
2. **Run it.**

    ```bash
    cp .env.example .env && chmod 600 .env   # then set the three values
    bin/demo preflight                       # read-only: what is missing
    bin/demo run-all --with docker           # setup, upload, ingest, dbt, governance, catalog, reporting
    ```

3. **Check that it works.** `bin/demo status` lists what exists, what is missing and the command that fixes it.

```bash
bin/demo status
```

`run-all` can be resumed (`--resume`, `--from`, `--keep-data`) and runs one at a time. The numbered, by-hand version is the [End-to-end runbook](operations/runbook.md); every stage is explained on [Start](getting-started/first-pipeline.md).

## Two ways to build the same Gold tables

| Path | Use it when | What changes |
| --- | --- | --- |
| **dbt and Presto** | You want SQL models you can review and test | SQL runs through Presto |
| **Spark** | You need scale, Python libraries or complex ETL | A managed Spark job writes Iceberg |

Both paths give identical Gold tables. A third, optional path lands data through Kafka first.

## Where to open things

| Service | Address | Login |
| --- | --- | --- |
| Metabase | [localhost:3003](http://localhost:3003) | `admin@admin.com` and `MB_SETUP_PASSWORD` from `.env` |
| Marquez (lineage) | [localhost:3002](http://localhost:3002) | none |
| OpenMetadata | [localhost:8595](http://localhost:8595) | `admin@open-metadata.org` and the demo default |
| watsonx.data console | the host in `WXD_CPD_HOST` | `cpadmin` and `WXD_CPD_PASSWORD` |

## What it looks like

=== "Marquez — Live Lineage"
    ![Marquez DataOps showing 198 events, 16 datasets, 26 jobs all COMPLETED in namespace dbt_lh](assets/marquez-dataops.png)

    **198 events · 26 jobs · 16 datasets** — every dbt model tracked automatically.

=== "Metabase — Production Dashboard"
    ![Metabase Production Quality KPI dashboard](assets/metabase-production-dashboard.png)

    **41 charts across 4 dashboards** — auto-provisioned, querying Presto live.

=== "watsonx.data — Data Manager"
    ![IBM watsonx.data Data Manager](assets/wxd-data-manager-raw.png)

    **Raw data landed** in `iceberg_data.dbt_lh_01_raw` before any transformation.

## Where next

- [What you need](getting-started/installation.md): requirements and setup
- [Architecture overview](architecture/data-flow.md): how data moves through the lakehouse
- [IKC integration](governance/ikc.md): business terms and data classes
- [CLI commands reference](reference/commands.md): every `bin/demo` command
