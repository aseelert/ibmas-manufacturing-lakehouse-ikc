# From dbt Jobs to Enterprise Lineage: OpenLineage, Marquez, and IBM watsonx.data Intelligence

*How a lakehouse can load data into [Apache Iceberg](https://iceberg.apache.org/docs/latest/), transform it with [dbt](https://docs.getdbt.com/) on [IBM watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata) Presto, emit OpenLineage events, validate the job flow in [Marquez](https://marquezproject.ai/docs/quickstart), and then lift that runtime lineage into [IBM Manta Data Lineage](https://www.ibm.com/docs/en/manta-data-lineage) as part of [IBM Knowledge Catalog](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog) and watsonx.data Intelligence.*

![dbt to OpenLineage and governed lineage](../assets/medium-dbt-lineage-flow.png)

Modern lakehouse projects often get the table format right before they get the trust layer right. The data lands in object storage. Apache Iceberg gives it transactional table semantics. Presto makes it queryable. dbt makes SQL transformation logic testable and repeatable.

Then someone asks the question that matters in production:

**Where did this number come from, and what will break if we change it?**

That is where lineage becomes more than a diagram. It becomes the operational memory of the lakehouse.

This story walks through a practical pattern: load raw operational data into watsonx.data as Iceberg tables, transform it with dbt through the watsonx.data Presto engine, emit OpenLineage from the dbt run, validate the job flow with the open source Marquez stack, and then send the same lineage into IBM Manta Data Lineage inside watsonx.data Intelligence.

The domain in this article is intentionally generic. The pattern applies to manufacturing, supply chain, quality, finance, retail, or any other analytical lakehouse where you need a transparent path from raw data to curated marts.

## The Architecture

The architecture uses a simple medallion shape:

| Layer | Purpose | Example output |
| --- | --- | --- |
| Raw | Data lands as Iceberg tables with minimal interpretation | `lakehouse_raw.raw_orders` |
| Bronze | Types, audit columns, and source-level cleanup are applied | `lakehouse_bronze.bronze_orders` |
| Silver | Business logic and joins make the data reliable | `lakehouse_silver.silver_orders` |
| Gold | Consumer-ready marts and KPIs are exposed | `lakehouse_gold.gold_operational_kpis` |

The medallion architecture is the pattern, not the product. Bronze, Silver, and Gold can be built with dbt, [Spark](https://spark.apache.org/docs/latest/), DataStage, or another transformation engine. In this story, dbt is the open source transformation tool and Presto is the SQL execution engine against Iceberg. In an enterprise implementation, IBM DataStage can play the same transformation role, especially when teams want graphical ETL design, operational scheduling, or platform-native integration flows.

The important detail is that dbt is not loading CSVs row-by-row into Presto. Raw data is ingested into Iceberg first. dbt then runs SQL transformations through Presto and writes back to Iceberg tables or views.

That distinction matters. Presto is excellent as a distributed SQL query engine, but large raw ingest is better handled through the platform ingestion path. dbt then does what dbt does best: model, test, document, and compile transformations.

The flow looks like this:

1. Source exports are uploaded and ingested as raw Iceberg tables.
2. A transformation tool, here dbt, connects to the watsonx.data Presto engine.
3. The transformation builds Bronze, Silver, and Gold models.
4. dbt job metadata and artifacts become OpenLineage events.
5. The events are posted to Marquez and, when configured, IBM Manta Data Lineage.
6. IBM Knowledge Catalog resolves the technical lineage against governed assets.

## Why dbt Fits This Pattern

dbt fits because it is open source, SQL-first, and easy to keep in Git. It gives the lakehouse three things that are hard to keep consistent by hand:

- A versioned DAG of transformation dependencies through `ref()` and `source()`.
- Data quality tests close to the model definitions.
- Documentation that can become the source of truth for catalog descriptions.

The lineage quality depends on modeling discipline. External tables should be declared as dbt sources. Model dependencies should use `ref()` rather than hard-coded table names. Column descriptions should live next to the dbt model. When those habits are in place, dbt can produce a useful graph, and OpenLineage can turn that graph into runtime events.

That does not mean dbt is the only valid transformation tool. Spark can produce the same medallion layers when the workload needs distributed Python or JVM processing. DataStage can produce the same layers when the enterprise needs a managed ETL design and operations experience. The key is not "everything must be dbt." The key is that every transformation path should be visible in lineage.

For watsonx.data, the dbt profile points to the Presto engine that serves the Iceberg catalog. A simplified profile looks like this:

```yaml
lakehouse_lineage:
  target: dev
  outputs:
    dev:
      type: watsonx_presto
      host: <cpd-host>
      port: 443
      user: <user>
      password: <api-key>
      catalog: iceberg_data
      schema: lakehouse_bronze
      threads: 2
      ssl_verify: true
```

The project then uses explicit schemas for each medallion layer. Iceberg tables are written as Parquet:

```sql
{{ config(
    materialized='table',
    properties={"format": "'PARQUET'"}
) }}

select
    cast(order_id as varchar) as order_id,
    cast(order_date as date) as order_date,
    current_timestamp as _transformed_at
from {{ source('raw', 'raw_orders') }}
```

This gives you physical Iceberg tables, queryable through Presto, modeled by dbt, and ready for lineage capture.

There is one detail here that used to require special handling. The IBM dbt adapter identifies itself as `watsonx_presto`, while earlier OpenLineage dbt releases did not recognize that adapter name directly. That gap has now been addressed upstream in OpenLineage PR [#4978](https://github.com/OpenLineage/OpenLineage/pull/4978), which adds native support for the `watsonx_presto` dbt adapter. Until that change is included in the next `openlineage-dbt` pip release, a small local bridge can still parse dbt artifacts and emit the same OpenLineage event shape. After the release lands, the cleaner path is simply:

```bash
pip install --upgrade openlineage-dbt
dbt-ol run
```

That matters because lineage should not depend on a custom adapter workaround forever. watsonx.data Presto becomes a first-class dbt lineage source in the OpenLineage ecosystem.

## The Open Source Path: OpenLineage and Marquez

OpenLineage provides the event contract. A dbt model run becomes a set of events: which job ran, when it started, whether it completed, which datasets it read, and which datasets it wrote.

Marquez is the natural open source first target for those events. It gives engineering teams a local, inspectable lineage system without waiting for enterprise catalog setup. In a development workflow, that is valuable because you can answer practical questions immediately:

- Did the dbt run emit lineage?
- Do the expected datasets show up?
- Are the raw, Bronze, Silver, and Gold steps connected?
- Did a failed run produce a visible failure event?

![Sanitized Marquez view of dbt-ol pushing OpenLineage events into a table-level lineage graph](../assets/medium-marquez-dbt-ol-lineage-example.png)

The direction is important: `dbt-ol` pushes OpenLineage events to the configured endpoint. When that endpoint is Marquez, Marquez acts as the OpenLineage collection API, stores the events, and renders the technical job and dataset graph. It is a clean open source validation path for runtime lineage.

![Marquez and IBM Manta consume the same event stream for different jobs](../assets/medium-dbt-manta-vs-marquez.png)

The core event shape is simple:

```json
{
  "eventType": "COMPLETE",
  "job": {
    "namespace": "lakehouse_lineage",
    "name": "silver_orders"
  },
  "inputs": [
    {
      "namespace": "presto://<presto-host>:443",
      "name": "iceberg_data.lakehouse_bronze.bronze_orders"
    }
  ],
  "outputs": [
    {
      "namespace": "presto://<presto-host>:443",
      "name": "iceberg_data.lakehouse_silver.silver_orders"
    }
  ]
}
```

The namespace deserves attention. If the same physical Iceberg table is named differently by dbt, Marquez, and the governed catalog, you will get lineage islands instead of a lineage graph. Stable naming is the contract.

The useful rule is:

**Make the dataset identity match the query engine and catalog path that the platform uses to discover the asset.**

For this watsonx.data Presto pattern, that means names like:

```text
presto://<host>:<port>
iceberg_data.lakehouse_silver.silver_orders
```

Once that is right, Marquez becomes a fast feedback loop. It proves that the dbt DAG is producing runtime lineage before the same stream is connected to the enterprise governance layer.

## The Enterprise Path: IBM Manta Data Lineage in watsonx.data Intelligence

Marquez is excellent for open source validation. IBM Manta Data Lineage is where the story becomes enterprise governance.

IBM positions data lineage in watsonx.data Intelligence as end-to-end visibility into how data moves, changes, and is used across systems. The IBM lineage product page describes lineage as a way to trace origins, understand transformations, and connect lineage with governance and quality context. IBM documentation for watsonx.data Intelligence also describes OpenLineage listener capabilities as part of the lineage features: Manta can receive OpenLineage events through HTTP APIs, then map and resolve them into the governed lineage graph.

The architecture starts with the same event stream, but Manta is more than an OpenLineage listener:

1. dbt emits or is post-processed into OpenLineage events.
2. Events are posted to the Manta OpenLineage ingestion endpoint.
3. Manta maps the event namespace to a data source definition.
4. Manta also brings in lineage from enterprise connectors and agents, for example BI tools, ETL tools, and databases.
5. The combined graph resolves to cataloged assets in IBM Knowledge Catalog.
6. Users explore lineage in the CPD or watsonx.data Intelligence UI.

In the Manta view, the dbt run appears as OpenLineage task nodes between the Iceberg tables. The graph is not just a list of tables. It shows how raw tables feed Bronze, how Bronze feeds Silver, how Silver feeds the Gold KPI table, and how individual output columns can be traced back through the transformation chain. That is the practical difference between "a job succeeded" and "I can explain why this report number has this value."

![Enterprise lineage combines OpenLineage events with scanned BI, ETL, and catalog metadata](../assets/medium-enterprise-lineage-coverage.png)

This is the step that matters for governance. A standalone graph can show that table A produced table B. A governed graph can connect table A and table B to ownership, classifications, data classes, business terms, quality results, ETL flows, and downstream reports.

That is the difference between "we have lineage" and "we can use lineage for impact analysis."

One way to think about it:

- OpenLineage is event-driven. It tells the platform what happened when a job ran: inputs, outputs, run status, timing, and facets.
- Manta is a broader lineage system. It can ingest those events, but it can also scan or import metadata from enterprise systems through connectors and agents.

The combination is the point. OpenLineage gives fresh runtime evidence from jobs such as dbt transformations. Manta connects that evidence to the wider estate: Power BI or Cognos reports, DataStage or dbt transformations, SQL logic, source tables, catalog assets, business terms, data quality signals, SLAs, and data products.

## What Manta Adds Beyond Marquez

The two tools are not competitors in this pattern. They are two levels of the same maturity path.

| Capability | Marquez | IBM Manta Data Lineage |
| --- | --- | --- |
| License and setup | Open source, local Docker friendly | Enterprise component in watsonx.data Intelligence |
| Best use | Developer feedback and DataOps validation | Governed impact analysis and catalog integration |
| Collection model | OpenLineage events | OpenLineage plus scanners, connectors, agents, and mappings |
| Asset context | Lineage datasets and jobs | Catalog assets, reports, ETL jobs, data source definitions, quality, SLAs, data products, business context |
| Audience | Data engineers | Data engineers, governance teams, stewards, auditors |

Marquez is often the first target because it is immediate. If a dbt run does not show up there, the issue is usually in the emitter, configuration, naming, or dbt artifacts. There is no need to debug the enterprise catalog yet.

Manta is the second target because it is where lineage becomes part of the governed data estate. It can answer different questions:

- Which governed assets are upstream of this KPI?
- Which downstream tables or reports are affected by a model change?
- Which data classes or business terms are attached to the impacted columns?
- Does the lineage graph line up with the metadata import and enrichment results?
- Which source column ultimately contributed to a wrong number in a report?
- Which dashboards, data products, or AI use cases depend on a table I am about to change?
- Which governed data product carries a breached freshness, quality, or SLA signal because an upstream job changed?

That last point is easy to underestimate. Lineage without catalog resolution is still useful. Lineage that resolves onto governed assets is much more actionable.

## The Use Cases Are Bigger Than dbt

The most useful enterprise lineage questions cross tool boundaries. A dbt-only graph can answer a dbt question. An enterprise lineage graph can answer a business question.

For example:

- A finance user says a KPI in a Power BI or Cognos report is wrong. Lineage can trace the report field back through the Gold mart, the Silver transformation, the dbt or DataStage job, and the original source column.
- A data engineer wants to change a Silver model. Lineage can show the Gold marts, reports, dashboards, data products, SLAs, and downstream users that depend on it.
- A governance steward wants to know whether a sensitive source column flows into an analytics table. Lineage can connect the source system, transformation jobs, catalog classifications, and consuming assets.
- An AI agent needs trusted context before generating SQL or explaining a number. Through watsonx.data Intelligence MCP services, the agent can query governed metadata, lineage, quality, and business context instead of guessing from table names alone.

That is why the article is not really about producing a pretty graph. It is about turning job tracking into explainability. The result is full lineage: from technical jobs and tables to enterprise reports, governed assets, and agentic use cases.

## How the Event Flow Works

No custom application code is required for the basic dbt-to-OpenLineage story. The integration pattern is simple:

1. dbt runs the transformations and produces its normal metadata: model graph, sources, compiled SQL, run results, and optional catalog details.
2. The OpenLineage dbt integration reads that metadata, either after the run from artifacts such as `manifest.json` and `run_results.json`, or during execution from structured logs.
3. The integration emits OpenLineage run events. Each event identifies the job, run, input datasets, output datasets, timing, status, and supported facets.
4. The OpenLineage transport posts those events to a configured endpoint.

For Marquez, the endpoint is the Marquez OpenLineage API. In the simplest open source setup the OpenLineage dbt wrapper can be used as a drop-in replacement for `dbt`:

```bash
pip install openlineage-dbt

OPENLINEAGE_URL=http://localhost:5020 \
OPENLINEAGE_NAMESPACE=lakehouse_lineage \
dbt-ol run
```

In the implementation behind this article, the pattern is slightly more operational: dbt runs first, then a post-run emitter reads the dbt artifacts from `target/manifest.json` and `target/run_results.json`, calls OpenLineage's dbt artifact processor, and sends the events to the configured target. That keeps the transformation job itself normal dbt while still producing OpenLineage events after every successful run.

For Marquez, the working shape is:

```bash
OPENLINEAGE_URL=http://localhost:5020
OPENLINEAGE_NAMESPACE=lakehouse_lineage

python3 scripts/lineage/emit_openlineage.py \
  --project-dir 01-dbt \
  --target-path /path/to/repo/target \
  --backend marquez
```

What happens here is not magic and not vendor-specific. The emitter lets the OpenLineage dbt integration read the dbt artifacts, create run events, and post them to Marquez. Marquez stores the events, exposes them through its API, and renders the lineage graph in its UI.

For IBM Manta Data Lineage, the event payload is still OpenLineage. The difference is the destination and what happens after ingestion. watsonx.data Intelligence provides OpenLineage listener capabilities as part of its lineage features. Manta receives valid OpenLineage run events through its lineage event API:

```bash
POST https://<host>/gov_lineage/v2/lineage_events/openlineage
```

or in batch:

```bash
POST https://<host>/gov_lineage/v2/lineage_events/openlineage/batch
```

The working Manta transport configuration is:

```yaml
transport:
  type: http
  url: https://<cpd-route>
  endpoint: /gov_lineage/v2/lineage_events/openlineage
  verify: false
  auth:
    type: api_key
    apiKey: "ZenApiKey <base64(username:api-key)>"
```

That configuration is important because CPD expects the `ZenApiKey` authorization header, and the Manta OpenLineage endpoint returns HTTP `201` on success. One practical detail also matters: the OpenLineage `run.runId` must be a valid UUID. Manta's worker deserializes it as a UUID and rejects arbitrary strings.

The OpenLineage event itself is the same shape whether it goes to Marquez or Manta. A simplified dbt event for a Gold model looks like this:

```json
{
  "eventType": "COMPLETE",
  "eventTime": "2026-09-28T10:15:30Z",
  "producer": "https://github.com/OpenLineage/OpenLineage/tree/main/integration/dbt",
  "run": {
    "runId": "9b0f6f44-1c7c-4d9e-9c7b-4e5f6a7b8c90"
  },
  "job": {
    "namespace": "lakehouse_lineage",
    "name": "model.lakehouse.gold_complaint_analysis"
  },
  "inputs": [
    {
      "namespace": "presto://<watsonx-data-presto-host>:443",
      "name": "iceberg_data.lakehouse_silver.silver_babtec_complaints"
    },
    {
      "namespace": "presto://<watsonx-data-presto-host>:443",
      "name": "iceberg_data.lakehouse_silver.silver_sap_production_orders"
    }
  ],
  "outputs": [
    {
      "namespace": "presto://<watsonx-data-presto-host>:443",
      "name": "iceberg_data.lakehouse_gold.gold_complaint_analysis"
    }
  ]
}
```

For Marquez, that event becomes a job and dataset graph. For Manta, the same event is accepted by the OpenLineage listener, then mapped to a Presto data source definition and resolved against governed Iceberg assets. This is where IBM's approach becomes stronger than a standalone OpenLineage graph: the same pushed job event can be linked to catalog assets, quality results, SLAs, data products, BI reports, and enterprise metadata imports.

With OpenLineage PR #4978, `watsonx_presto` becomes a native dbt adapter source for OpenLineage. Once that is included in the next `openlineage-dbt` pip release, the clean pattern is:

```bash
pip install --upgrade openlineage-dbt
OPENLINEAGE_NAMESPACE=lakehouse_lineage dbt-ol run
```

The target can be Marquez for open source validation, Manta for governed enterprise lineage, or both through normal OpenLineage transport configuration.

## Lessons Learned

The hardest part is rarely the first successful HTTP 201 from a lineage endpoint. The harder part is making sure the accepted event resolves to the right asset.

Three lessons stood out:

1. **Use stable dataset namespaces.** For Presto-served Iceberg tables, the event namespace needs to match the engine endpoint and catalog path that the lineage platform expects.
2. **Do not stop at event ingestion.** A successful OpenLineage POST proves the event arrived. Enterprise value comes when Manta resolves that event to governed assets, reports, quality rules, SLAs, and data products.
3. **Keep dbt as the source of truth for dbt transformations.** Model SQL, tests, source declarations, and column descriptions should live in dbt and then flow outward to the catalog and lineage systems.
4. **Combine events with scans.** OpenLineage captures job runtime evidence. Manta connects that evidence with scanned and imported enterprise metadata.

There is also a healthy division of labor:

- dbt owns transformation logic.
- Spark and DataStage can own other transformation paths.
- watsonx.data owns the open table lakehouse and Presto execution.
- OpenLineage owns the event standard.
- Marquez validates lineage quickly and openly.
- IBM Manta Data Lineage brings the lineage into enterprise governance, quality, SLA, and data product context.
- IBM Knowledge Catalog connects that lineage to business metadata.

## Why This Matters

Lakehouses are often sold on openness: open formats, open engines, open metadata, open integration. That openness is real, but it only becomes useful when the operational and governance layers can see the same system.

This pattern keeps the architecture open where it should be open. dbt models are plain SQL. Iceberg tables remain open table format assets. OpenLineage events can be inspected outside the enterprise platform. Marquez can validate the stream locally.

Then, when the organization needs governed lineage, the same event stream can be lifted into IBM Manta Data Lineage and watsonx.data Intelligence, where it becomes part of impact analysis, catalog governance, trusted data operations, and MCP-enabled agent workflows.

That is the sweet spot: open source transparency during engineering, enterprise context when the data becomes important.

## References

- [OpenLineage: Using Marquez with dbt](https://openlineage.io/docs/guides/dbt/)
- [OpenLineage PR #4978: support IBM watsonx.data dbt adapter for Presto](https://github.com/OpenLineage/OpenLineage/pull/4978)
- [IBM: Data Lineage in watsonx.data Intelligence](https://www.ibm.com/products/watsonx-data-intelligence/data-lineage)
- [IBM Cloud Docs: Integrating with IBM Manta Data Lineage](https://cloud.ibm.com/docs/watsonxdata?topic=watsonxdata-manta_integrate)
- [IBM: Supported connectors for lineage import with Manta Data Lineage](https://www.ibm.com/docs/en/cloud-paks/cp-data/5.4.x?topic=data-supported-connectors-lineage-import)
- [IBM: Getting started with the watsonx.data Intelligence MCP server](https://www.ibm.com/docs/en/watsonx/wdi/2.4.x?topic=tutorials-getting-started-watsonxdata-intelligence-mcp-server)

## Publishing Notes

- Do not publish screenshots that reveal customer, project, schema, host, catalog, or domain names.
- The diagrams in this story are anonymized and safe for public use.
- Include all five public-safe PNG visuals when publishing to Medium.
- If product UI screenshots are added later, redact left navigation, namespaces, schema names, account initials, routes, and browser chrome.
- Keep the example schema prefix generic, such as `lakehouse_*`, in public material.
