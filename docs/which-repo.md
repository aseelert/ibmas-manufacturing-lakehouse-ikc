# Which repository?

Two public repositories show IBM watsonx.data as an open lakehouse. They share the same idea (Bronze, Silver and Gold Iceberg tables, built with dbt on Presto) and the same `bin/demo` command line. They answer different questions.

| | **[watsonx.data dbt Workshop](https://aseelert.github.io/ibmas-watsonxdata-dbt/)** | **Manufacturing Lakehouse** (this site) |
|---|---|---|
| **Repository** | [aseelert/ibmas-watsonxdata-dbt](https://github.com/aseelert/ibmas-watsonxdata-dbt) | [aseelert/ibmas-manufacturing-lakehouse-ikc](https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc) |
| **Question it answers** | "Which way should I build and deliver my lakehouse data?" | "How do I run a lakehouse from a blank cluster and govern it?" |
| **Data** | Retail: customers, products, orders, order items | Manufacturing: SAP orders, operations, Babtec complaints, OPC-UA machine states |
| **Gold marts** | Daily sales, category performance, customer 360 | Production quality KPI, complaint analysis, machine availability |
| **Delivery paths** | dbt, Spark and Kafka with Flink, compared side by side | dbt and Spark, plus an optional Kafka landing path |
| **Governance** | Overview of open source and IBM options | Full IBM Knowledge Catalog: terms, data classes, enrichment, catalogue, as CSV files in the repo |
| **Automation** | Step by step, for a presentation | `bin/demo run-all`: one resumable command from a blank cluster to a governed result |
| **Extras** | Airflow, Confluent and Flink, slide decks, enterprise product overview | MCP servers, reporting database, DataStage demo, credential handling, reset and status commands |
| **Best for** | A customer workshop or a first look | Hands-on teams who want to run and govern it for real |

## How they relate

```mermaid
flowchart LR
    W["<b>dbt Workshop</b><br/>retail data<br/>compare the delivery paths"] -->|"same medallion idea<br/>and bin/demo"| M["<b>Manufacturing Lakehouse</b><br/>manufacturing data<br/>governance and run-all"]
```

Start with the **workshop** to see the options and decide. Move to the **lakehouse** when you want governance and a repeatable run. Both use the same dbt and watsonx.data building blocks, so what you learn in one carries over to the other.

## Pick one

- You need slides, a talk track or a comparison of delivery paths: open the [dbt Workshop](https://aseelert.github.io/ibmas-watsonxdata-dbt/).
- You need business terms and data classes on real columns, or a one-command setup: stay on this site and go to [What you need](getting-started/installation.md).

!!! note "Neither repository is an official IBM product"
    Both are independent demos. They contain no credentials: every host, user and password in the examples is a placeholder (`cluster.example.com`) that you replace in your own `.env`.
