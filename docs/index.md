# Manufacturing Lakehouse

Imagine a factory that keeps its data in four different places: production orders and shop-floor steps in SAP, quality complaints in a quality system, and machine states from the machines themselves. Each system answers its own questions, but nobody can easily ask the combined one: *which plants scrap the most, and do complaints follow late orders?* This project builds the answer, end to end, on **IBM watsonx.data**, and it runs against your own IBM Cloud Pak for Data (CPD) cluster.

You start with four source files. One command, `bin/demo run-all`, loads them and cleans them in three steps (the **Bronze**, **Silver** and **Gold** layers of a "medallion" design), and leaves you with three ready-made tables on production quality, complaints and machine availability. Then you can look at them in dashboards (switch on `--enable-docker`), and you can see in a data catalog (switch on `--enable-governance`) what every column means, because **IBM Knowledge Catalog (IKC)** labels the columns with business terms. This is a lab and demo project, not a production template.

What makes it interesting: you can build the same three tables **three ways**, with dbt, with Spark, or through Kafka, side by side, and compare them. And the demo carries the governance with it: terms, data classes and lineage come with the data, not as an afterthought.

!!! note "What dbt does here"
    dbt in this repository **only transforms**: it builds Bronze, Silver and Gold from tables that already exist. It does **not** load the raw data. The raw tables are loaded by `cpdctl` (the IBM Cloud Pak for Data command line), which submits one Spark ingestion job per table. Seeds are switched off in `01-dbt/dbt_project.yml` on purpose.

You do not need to know dbt, Spark, Kafka, Iceberg or IBM Knowledge Catalog to start. The next pages take you from nothing to a finished run, step by step, and explain each name when it first appears.

## Choose your path

Pick the line that matches what you want to do right now. You do not need to install anything to just look.

| You want to... | Time | Start here |
|---|---|---|
| See what this is, without installing anything | 5 minutes | Read this page, then look at the results in [Check that it works](verify.md) |
| Run it yourself, with the defaults | about 13 minutes of run time | [What you need](requirements.md), then the [Quick start](quickstart.md) |
| Switch on governance, Docker, Spark or Kafka, or change a setting | 10 minutes | [Configure](configure.md) |
| Understand how it works, step by step | 30 minutes | [Step 1: The data](consume/source-data-profile.md) starts the guided walkthrough; [What each path does](#what-each-path-does) is the short version |
| Present it to a customer | 15 minutes | The story above, the picture [below](#the-flow-at-a-glance) and the dashboards in [Check that it works](verify.md#check-metabase) |
| Run it next to the retail demo | 10 minutes | [Running both demos](parallel-demos.md) |
| Fix an error | as needed | [Troubleshooting](troubleshooting.md) |

## What you get

The first rows run on your workstation, the next ones on your CPD cluster, the last ones in Docker on your workstation. Versions are the pinned ones from the code; the settings file is the [full .env example](configure.md#full-env-example).

| Component | What it does | Version | Where it runs | Learn more |
|---|---|---|---|---|
| `bin/demo` and Python | The one command line that runs every stage | Python 3.10 or newer (3.11 pinned) | Workstation |
| `cpdctl` | Loads the raw CSV files into Iceberg tables, through Spark jobs on the cluster | 1.8.233 (downloaded by setup) | Workstation starts it, Spark engine on the cluster runs it |
| dbt | Transforms raw into Bronze, Silver and Gold with SQL | dbt-core 1.12 or newer, `dbt-watsonx-presto` 0.1.2 | Workstation sends SQL, Presto runs it on the cluster |
| watsonx.data | Presto engine, Spark engine, MinIO storage, Iceberg catalog `iceberg_data` | part of CPD 5.3.x | CPD cluster |
| Spark job (optional path) | Builds Bronze, Silver and Gold with PySpark instead of dbt | Spark engine of watsonx.data | CPD cluster |
| Kafka add-on (optional path) | Streams the rows through Kafka into Iceberg | Kafka, Schema Registry, Connect 8.4.0; Iceberg sink 1.9.2 | Local Docker, writes to the cluster |
| IBM Knowledge Catalog | Business terms, data classes, rules, catalog, enrichment | part of CPD 5.3.x | CPD cluster |
| Metabase | Five dashboards per path, reading the tables through Presto | 0.64.x (exact tag in `docker/docker-compose.yml`) | Local Docker |
| Marquez | Shows OpenLineage events of the runs | 0.51.1 | Local Docker (OpenShift install is manual) |
| OpenMetadata | Second catalog view of the tables (optional) | 2.0.7 | Local Docker |

## The products in short

If any of these names is new to you, this is the short version of each one and where to read more. You do not need to know them before you start.

<!-- products:start (written by scripts/stack-doc.py, do not edit by hand) -->
Short briefings on every product in this project, for readers who meet them for the first time. Each name links to its official documentation.

| Product | What it is | What it does here | Official documentation |
|---|---|---|---|
| **IBM watsonx.data** | A lakehouse: a place where tables live as open files in cheap object storage, and where several query engines can work on the same tables. | Holds all tables of this project in the Iceberg catalog iceberg_data, and provides the Presto and Spark engines, MinIO storage and the metadata service. | [IBM watsonx.data docs](https://www.ibm.com/docs/en/watsonx/watsonxdata) |
| **Presto** | A fast SQL engine that reads and writes tables in a lakehouse without moving the data. | Runs the SQL that dbt sends, and the queries behind the Metabase dashboards. | [Presto docs](https://www.ibm.com/docs/en/watsonx/watsonxdata) |
| **Apache Spark** | An engine for processing large data sets in parallel, programmed in Python, Scala or SQL. | Loads the raw CSV files (through cpdctl), runs the optional Spark path, and runs the MERGE job of the Kafka path. | [Apache Spark docs](https://spark.apache.org/docs/latest/) |
| **Apache Iceberg** | An open table format: it turns files in object storage into real tables with schemas, snapshots and safe updates. | The format of every raw, bronze, silver and gold table. | [Apache Iceberg docs](https://iceberg.apache.org/docs/latest/) |
| **MinIO** | Object storage with an S3-style interface, like a very large shared folder reachable over HTTPS. | Stores the uploaded CSV files and the data files of the Iceberg tables inside watsonx.data. | [MinIO docs](https://min.io/docs/minio/linux/index.html) |
| **dbt**dbt-core 1.12 or newer | A tool that turns SQL select statements into tables and views, tests them and documents them. | Builds bronze, silver and gold from raw tables that already exist. It does not load raw data here. | [dbt docs](https://docs.getdbt.com/) |
| **dbt-watsonx-presto**0.1.2 | The adapter that lets dbt talk to the Presto engine of watsonx.data. | Connects dbt on your workstation to Presto on the cluster. | [dbt-watsonx-presto docs](https://github.com/IBM/dbt-watsonx-presto) |
| **cpdctl**1.8.233 | The command line of IBM Cloud Pak for Data. | Loads each CSV into a raw Iceberg table by submitting a Spark ingestion job. | [cpdctl docs](https://github.com/IBM/cpdctl) |
| **Apache Kafka**Confluent Platform 8.4.0 | A system that moves streams of records between programs through named topics. | Optional path: carries every CSV row as an Avro record on a topic. | [Apache Kafka docs](https://kafka.apache.org/documentation/) |
| **Schema Registry** | A service that stores the schema of Kafka records, so writers and readers agree on the fields. | Stores the Avro schemas of the four topics. | [Schema Registry docs](https://docs.confluent.io/platform/current/schema-registry/index.html) |
| **Kafka Connect**sink 1.9.2 | A framework that moves data between Kafka and other systems with ready-made connectors. | Runs the Apache Iceberg sink connector that writes the topics straight into the bronze tables. | [Kafka Connect docs](https://iceberg.apache.org/docs/latest/kafka-connect/) |
| **IBM Knowledge Catalog** | A data catalog and governance tool: it holds business terms, data classes and rules, and labels columns with them. | Imports the glossary from governance/ikc, catalogs and enriches the silver and gold tables, and shows lineage. | [IBM Knowledge Catalog docs](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog) |
| **IBM Manta Data Lineage** | A service that records and draws where data came from and where it goes. | Optional: receives OpenLineage events when the cluster offers it. | [IBM Manta Data Lineage docs](https://www.ibm.com/docs/en/manta-data-lineage) |
| **OpenLineage** | An open standard for describing which job read which tables and wrote which tables. | The format of the lineage events that dbt and Spark send. | [OpenLineage docs](https://openlineage.io/docs/) |
| **Marquez** | A web service that collects OpenLineage events and shows them as a graph. | Shows the lineage of your runs at http://localhost:3002. | [Marquez docs](https://marquezproject.ai/docs/quickstart) |
| **OpenMetadata** | An open source data catalog with its own web interface. | Optional second catalog view of the tables in local Docker. | [OpenMetadata docs](https://docs.open-metadata.org/) |
| **Apache Airflow** | A scheduler that runs workflows as code. | Runs inside the OpenMetadata ingestion container; you do not use it directly. | [Apache Airflow docs](https://airflow.apache.org/docs/) |
| **Metabase** | A point-and-click tool for charts and dashboards on top of a database. | Shows five dashboards per path, reading the tables through Presto. | [Metabase docs](https://www.metabase.com/docs/latest/) |
| **Kafka UI** | A web page to look at Kafka topics, messages and connectors. | Optional: lets you look into the Kafka add-on at http://localhost:38080. | [Kafka UI docs](https://github.com/kafbat/kafka-ui) |
| **Elasticsearch** | A search engine that stores and indexes documents. | The search index of OpenMetadata. | [Elasticsearch docs](https://www.elastic.co/docs/solutions/search) |
| **PostgreSQL** | A widely used open source relational database. | Application database of Marquez and Metabase, and the reporting data mart in the cluster. | [PostgreSQL docs](https://www.postgresql.org/docs/18/) |
| **Red Hat OpenShift** | A Kubernetes platform; IBM Cloud Pak for Data runs on it. | The platform under the cluster. You log in with the oc command line. | [Red Hat OpenShift docs](https://docs.redhat.com/en/documentation/openshift_container_platform) |
<!-- products:end -->

## The flow at a glance

Read the picture from left to right: the data starts as four source files and ends in Metabase and IBM Knowledge Catalog. Click a box to jump to the explanation; the table under the picture says the same in words. The colours are the layers: light grey for raw, brown for Bronze, grey-blue for Silver, yellow for Gold. Purple boxes are the Kafka topics and the tools you open; the dashed box is the loader.

--8<-- "docs/snippets/overview-flow.html"

--8<-- "docs/snippets/overview-flow-steps.md"

The three paths write to different schemas (`dbt_lh_*`, `spark_lh_*`, `kafka_lh_*`) with the same table names, so you can run and compare them side by side. The Kafka path has no raw layer: Kafka Connect writes Bronze directly.

## What each path does { #what-each-path-does }

All paths share the first leg; after that each one builds its layers differently, as the steps below show.

<span id="path-load"></span>**Shared first leg (dbt and Spark).** `bin/demo setup` converts the source files in `data/input/` to CSV, `bin/demo upload` copies them to MinIO, and `bin/demo ingest` loads four raw tables with `cpdctl`. The same CSV files feed the dbt raw schema and the Spark raw schema.

| Step | Path | What happens | Tool |
|---|---|---|---|
| <span id="step-1"></span>1 | dbt | Raw to Bronze: adds `_ingested_at`, `_source_file`, `_ingest_batch_id`. No type changes. | dbt SQL on Presto |
| <span id="step-2"></span>2 | Spark | Raw to Bronze to Silver to Gold in one PySpark job (`load_medallion.py`) | Spark engine |
| <span id="step-3"></span>3 | Kafka | A producer sends each CSV row to a topic; the Iceberg sink writes it to Bronze | Kafka Connect |
| <span id="step-4"></span>4 | dbt | Bronze to Silver: clean, type, enrich, partition by month | dbt SQL on Presto |
| <span id="step-5"></span>5 | dbt | Silver to Gold: three marts | dbt SQL on Presto |
| <span id="step-6"></span>6 | Kafka | Bronze to Silver and Gold with incremental `MERGE` (`merge_medallion.py`) | Spark engine |

=== "dbt"

    <span id="path-dbt"></span>Command: `bin/demo run-all` (the default). Schemas `dbt_lh_01_raw` to `dbt_lh_04_gold`.

    --8<-- "docs/snippets/medallion-dbt.html"

=== "Spark"

    <span id="path-spark"></span>Command: `bin/demo run-all spark`. Schemas `spark_lh_01_raw` to `spark_lh_04_gold`. A plain `bin/demo spark submit` is a dry run; `run-all spark` submits for real.

    --8<-- "docs/snippets/medallion-spark.html"

=== "Kafka"

    <span id="path-kafka"></span>Command: `bin/demo run-all kafka`. Schemas `kafka_lh_02_bronze`, `kafka_lh_03_silver`, `kafka_lh_04_gold`. It needs the local Docker network, so add `--enable-docker`.

    --8<-- "docs/snippets/medallion-kafka.html"

Table names are the same in every path; only the schema tells you which path built a table.

### Governance and reporting { #governance }

With `--enable-governance`, `bin/demo` imports the glossary (categories, classifications, business terms, data classes, rules) from `governance/ikc/` into IKC and publishes it. It then builds a project with a metadata import and a metadata enrichment on the Silver and Gold tables, so business terms land on columns. This stage is off by default and adds well over an hour to a first run.

### Reporting { #reporting }

Metabase runs in local Docker and reads the tables from watsonx.data through Presto. It shows five dashboards per path: complaint and quality analysis, production and plants, machine states, pipeline health and data quality, and a Bronze to Gold story. The reporting PostgreSQL that `--enable-governance` deploys into the cluster is a separate thing: it is the IKC reporting data mart, not the source of the Metabase dashboards.

## Your path through this site

The pages are in the order you will need them.

1. [What you need](requirements.md): the cluster, the software and the ports.
2. [Quick start](quickstart.md): clone, prepare `.env`, run `bin/demo run-all`.
3. [Configure](configure.md): every setting, what it needs and what it creates.
4. [Check that it works](verify.md): terminal status, Metabase, Marquez and IKC.
5. [Stop and clean up](cleanup.md): stop the local stack, or wipe everything with `bin/demo reset`.
6. [Troubleshooting](troubleshooting.md) if something goes wrong.

After that, the deeper pages: [Reference](reference.md).

## Related repositories

This project has a sibling that uses the same cluster design with retail data.

| Repository | What it is | Documentation |
|---|---|---|
| [ibmas-manufacturing-lakehouse-ikc](https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc) | This project: manufacturing data, dbt only transforms, governance in IKC | this site |
| [ibmas-watsonxdata-dbt](https://github.com/aseelert/ibmas-watsonxdata-dbt) | The sibling retail workshop: retail data, and dbt loads its seeds and transforms them | [watsonx.data dbt Workshop](https://aseelert.github.io/ibmas-watsonxdata-dbt/) |

Both can use the same CPD cluster. They use different data, schema names and ports, and a few shared items need care. [Running both demos](parallel-demos.md) lists them.

Next: [What you need](requirements.md).
