# Running both demos

This page is for you if you have both lakehouse demos and want to know how they relate and whether they can run side by side on one platform. By the end you will know what is shared, what differs, and which settings to change. There are two demos:

* the **Manufacturing demo** ([IKC site](https://aseelert.github.io/ibmas-manufacturing-lakehouse-ikc/)), a manufacturing lakehouse with IBM Knowledge Catalog governance,
* the **Retail demo** ([DBT site](https://aseelert.github.io/ibmas-watsonxdata-dbt/)), the watsonx.data dbt workshop with four delivery paths.

On this page, **IKC** means the Manufacturing demo and **DBT** means the Retail demo.

You do not need to know either demo in depth. You need one `.env` file per repository and about ten minutes to check the settings below.

## The short answer

| Question | Answer |
|---|---|
| Is it the same environment? | **Partly.** Both are built for the same kind of platform: one OpenShift cluster, one CPD namespace, one watsonx.data catalog `iceberg_data`, one MinIO bucket `iceberg-bucket`. Whether they point at the *same* watsonx.data instance depends on the two `.env` files. See [What each repo's older cluster values mean](#what-each-repos-older-cluster-values-mean). |
| Is it the same data? | **No.** IKC is manufacturing (orders, operations, complaints, machine states; about 75,000 CSV rows). DBT is retail (customers, products, orders, order items; about 1,700 CSV rows). No schema name and no table name is the same. |
| Does dbt do the same job in both? | **No.** In IKC, dbt only transforms (bronze, silver, gold). The raw tables are loaded by `cpdctl`. In DBT, dbt loads the CSV files itself with `dbt seed` and then transforms them. |
| Can they run side by side? | **Yes, with conditions.** On one computer the Docker stacks do not clash. On one CPD cluster the data does not clash either. Four shared things do clash unless you change a setting: the `cpdctl` profile, the CPD admin API key, the CPD object names (project, catalog, connection, DSD), and the OpenShift Marquez route names. See [Settings to change](#settings-to-change-for-a-safe-parallel-run). |

!!! note "What was checked and how"
    Verified in the code and configuration of both repositories: schema prefixes, MinIO prefixes, compose project names, host ports, the `cpdctl` profile default, the Marquez route names, the topic names, and the data row counts.
    Taken from the analysis notes only, not tested on a cluster: that OpenShift rejects a second route with the same host name, that a second DSD on the same Presto endpoint is rejected (the DBT repo records this as a finding from a real run), and that two engines share capacity. Nothing here was run against a live system.

## Two demos, one platform

The picture shows who shares what. Both demos use the same platform in the middle. Each one writes to its own schemas and folders on the right.

--8<-- "docs/snippets/parallel-demos.html"

| | IKC (Manufacturing) | DBT (Retail) |
|---|---|---|
| Domain and data | Manufacturing: production orders, operations, complaints, component states; 4 CSV files, 75,377 rows | Retail: customers, products, orders, order items; 4 CSV files, 1,704 rows |
| Role of dbt | Transform only. Seeds are switched off (`seed-paths: []`) | Seed and transform. `dbt seed` loads the CSV files into the raw schema |
| Who loads the raw data | `cpdctl` loads into `dbt_lh_01_raw`, which dbt reads | `dbt seed` loads `dbt_demo_raw`. `cpdctl` is a separate path into `spark_demo_cpdctl_raw` that dbt does not read |
| Delivery paths | dbt, Spark, Kafka with Kafka Connect sink | dbt, Spark, Confluent with Flink (DataStage as an optional gold engine), Airflow |
| Schema layout | `<prefix>_01_raw`, `_02_bronze`, `_03_silver`, `_04_gold` | `<prefix>_raw`, `_bronze`, `_silver`, `_gold` |
| Governance | German-language IBM Knowledge Catalog content, root category `Manufacturing Lakehouse`, data classes `MFG ...` | English content, root category `Retail Medallion Lakehouse`, data classes `RML ...` |
| Reporting | Metabase on port 3003 over the gold schemas, optional reporting PostgreSQL in namespace `cpd-postgres` | Metabase on port 3000 over the gold schemas, gold tables copied into a reporting PostgreSQL |
| OpenMetadata / Marquez (local) | OpenMetadata UI 8595, Marquez 5020, namespace `dbt_lh` | OpenMetadata UI 8585, Marquez 5010, namespace `dbt_demo` |

Shared in both: the OpenShift cluster and the CPD namespace, the catalog `iceberg_data`, the bucket `iceberg-bucket` on MinIO, the watsonx.data Presto and Spark engines (in principle, see below), the `dbt-watsonx-presto` adapter, the CPD admin user, and the `cpdctl` tool.

!!! warning "Same engines means shared capacity"
    If both `.env` files point at the same watsonx.data instance, both demos use the same Presto engine and the same Spark engine. The job names differ, so nothing is overwritten. A big Spark run in one demo still slows the other. This is expected behaviour and was not measured.

## Where each demo writes

All names below are the defaults. They were read from the code and from `.env.example`.

| What | IKC (Manufacturing) | DBT (Retail) |
|---|---|---|
| dbt schemas | `dbt_lh_01_raw`, `dbt_lh_02_bronze`, `dbt_lh_03_silver`, `dbt_lh_04_gold` (`WXD_SCHEMA=dbt_lh`) | `dbt_demo_raw`, `dbt_demo_bronze`, `dbt_demo_silver`, `dbt_demo_gold` (`WXD_SCHEMA=dbt_demo`) |
| Spark schemas | `spark_lh_01_raw` ... `spark_lh_04_gold` (`WXD_SPARK_SCHEMA=spark_lh`) | `spark_demo_bronze`, `spark_demo_silver`, `spark_demo_gold` (`WXD_SPARK_SCHEMA=spark_demo`) |
| Streaming schemas | `kafka_lh_02_bronze`, `kafka_lh_03_silver`, `kafka_lh_04_gold` | `confluent_demo_silver`, `confluent_demo_gold` |
| `cpdctl` raw schema | `dbt_lh_01_raw` (dbt) and `spark_lh_01_raw` (Spark) | `spark_demo_cpdctl_raw` (`WXD_INGEST_SCHEMA`) |
| MinIO prefix, CSV and job files | `s3a://iceberg-bucket/lakehouse_demo/{raw,app}/` (`WXD_SPARK_ASSET_PREFIX`) | `s3a://iceberg-bucket/spark_demo/{raw,app}/` |
| MinIO prefix, table data | one folder per schema at the bucket root: `dbt_lh_0N_*/`, `spark_lh_0N_*/`, `kafka_lh_*/` | `dbt_demo_*/`, `spark_demo_*/`, `confluent_demo_silver/`, `confluent_demo_gold/`, plus `openmetadata/dbt-artifacts/` |
| Kafka topics | `mfg.raw.sap_production_orders`, `mfg.raw.sap_operations`, `mfg.raw.babtec_complaints`, `mfg.raw.component_state`; control topic `mfg-iceberg-control` | `raw_customers`, `raw_products`, `raw_orders`, `raw_order_items`, `silver_customers`, `silver_products`, `silver_orders`, `silver_order_items` |
| Docker compose projects | `ibmas-lakehouse-demo`, `ibmas-lakehouse-demo-kafka-addon` | `ibmas-watsonxdata-dbt` (the same name in all five compose files) |
| Host ports | Marquez 5020 / 5022 and web 3002; Metabase 3003; OpenMetadata 8595 / 8596; its Elasticsearch 9230 / 9330; OpenMetadata Airflow 8097; Kafka 39092, Schema Registry 38081, Kafbat 38080, Connect 38083 | Marquez 5010 / 5012 and web 3001; Metabase 3000; OpenMetadata 8585 / 8586; MySQL 3306; Elasticsearch 9200 / 9300; OpenMetadata Airflow 8080; workshop Airflow 8082; Kafka 29092, Schema Registry 28081, Kafbat 28080, SQL gateway 28083, Flink 28085, Iceberg REST 28181 |
| dbt project and profile | `lakehouse_demo` | `watsonxdata_medallion_demo` |
| Marquez / OpenLineage namespaces | `dbt_lh`, `spark_lh`, `kafka_lh` | `dbt_demo`, `watsonxdata-spark` |

The MinIO table folders follow from the schema names. That mapping is an inference from the cleanup scripts, not a listing of a real bucket.

## What collides

Verdicts: **safe** means you can leave the default. **Collides** means two runs fight over it. **Collides unless changed** means the defaults are different today, but a copied or fresh `.env` can make them equal.

| Item | IKC value | DBT value | Verdict | Why |
|---|---|---|---|---|
| Catalog `iceberg_data`, bucket `iceberg-bucket` | used | used | safe | Shared on purpose. The schemas and folders on top of it are different. |
| dbt, Spark and streaming schemas | `dbt_lh_*`, `spark_lh_*`, `kafka_lh_*` | `dbt_demo_*`, `spark_demo_*`, `confluent_demo_*` | safe | No name is the same. Both cleanup tools drop exact schema names, never a wildcard. |
| Table names | `bronze_sap_*`, `gold_production_quality_kpi` ... | `bronze_customers`, `gold_daily_sales` ... | safe | No table name is identical, and the schemas differ anyway. |
| MinIO prefixes | `lakehouse_demo/`, `dbt_lh_*/` ... | `spark_demo/`, `dbt_demo_*/` ... | safe | Distinct folders. Neither cleanup empties the whole bucket. |
| Kafka topics | `mfg.*` | `raw_*`, `silver_*` | safe | Each demo runs its own local Kafka, so no broker is shared. |
| Docker compose project names | `ibmas-lakehouse-demo`, `...-kafka-addon` | `ibmas-watsonxdata-dbt` | safe | Different project names give different containers, volumes and networks. |
| Host ports | 3002, 3003, 5020, 5022, 8595 ... 39092 | 3000, 3001, 5010, 5012, 8585 ... 29092 | safe | No port is used by both. The IKC ports were chosen to avoid the DBT ones. |
| `cpdctl` profile `wxd-demo` in `~/.cpdctl.config.json` | profile `wxd-demo`, user `wxd-demo_user` | the same two names | **collides** | One file in your home folder. Each ingest rewrites the profile with its own key. The last run wins. |
| CPD admin API key (`WXD_API_KEY` for the CPD admin user) | one key per user | one key per user | **collides** | A CPD user has one API key. Creating a new key invalidates the old one for every holder. The other repo's `.env` then fails with an authentication error. |
| CPD object names: project, catalog, connection, DSD, metadata import and enrichment | `WXD_CPD_*`, derived from `DEMO_NAME` (`ibmas-lakehouse-demo-...`) | its own defaults (see its [configure page](https://aseelert.github.io/ibmas-watsonxdata-dbt/configure/)) | **collides unless changed** | A CPD project name is unique on the cluster. A second demo with the same name adopts or drops the first demo's object. IKC marks its objects with `[owner:<DEMO_NAME>]` and only drops its own. The DBT repo has no such guard that was verified. |
| Data source definition (DSD) for the Presto host | one DSD for the engine | one DSD for the engine | **collides** | CPD accepts only one DSD per Presto host and port. A second DSD for the same engine is rejected ("These endpoints already exist"). Both repos must use the same existing DSD, or only one demo may create it. |
| IKC governance category `Data Governance` | child of `Manufacturing Lakehouse` | child of `Retail Medallion Lakehouse` | safe, with a note | Same name, different parent. IKC matches by parent. How the DBT scripts match was not verified. |
| Business terms, classifications, data classes | German terms, `MFG ...` | English terms, `RML ...` | safe | No overlapping names. |
| Marquez on OpenShift (Helm release `marquez`) | namespace `lakehouse-marquez` | namespace `cpd-instance` | **collides** | Both route files use the host names `marquez-api.<apps-domain>` and `marquez-web.<apps-domain>`. OpenShift normally allows one route per host name across namespaces. Install one, or change the host names in one repo. |
| Local Marquez, OpenMetadata, Metabase | own containers | own containers | safe | Nothing is shared. Only the default URLs differ, so do not mix scripts and `.env` files (see below). |
| Reporting PostgreSQL | namespace `cpd-postgres`, database `ibmas_reporting` | `PG_HOST` server, database `ibmas_reporting` | safe | The names match but the servers differ. It collides only if both point at the same server. |
| `~/.kube/config` | never touched (private `.state/kubeconfig`) | renames the current context to `admin` | safe for IKC | DBT changes your current `oc` context name. |
| Engines of the same watsonx.data instance | `WXD_PRESTO_ENGINE_ID`, `WXD_SPARK_ENGINE_ID` | the same two variables | shared | Not a name clash. The demos share capacity. |

## Settings to change for a safe parallel run

Make these changes in each repository's own `.env`. Each repo reads only its own `.env`, so you can edit them one after the other. The values are examples. Use your own.

**In both `.env` files**

1. **Give each demo its own `cpdctl` profile.** Set `WXD_CPDCTL_PROFILE` and `WXD_CPDCTL_USER`. Both scripts read these two names and fall back to `wxd-demo` and `wxd-demo_user`.

    ```bash
    # IKC .env
    WXD_CPDCTL_PROFILE=wxd-mfg
    WXD_CPDCTL_USER=wxd-mfg_user
    # DBT .env
    WXD_CPDCTL_PROFILE=wxd-retail
    WXD_CPDCTL_USER=wxd-retail_user
    ```

2. **Handle the shared admin API key with care.** `WXD_API_KEY` and `WXD_CPD_USERNAME` name the same CPD user in both repos. Either:
    * keep one key and copy it into both `.env` files, and never let one repo create a new key while the other is in use (the DBT token script does this on its password fallback; so does the IKC ingest), or
    * create a second CPD user for one demo and set `WXD_CPD_USERNAME` (and the Presto user `WXD_USER`) to it. Then the keys are independent. The second user needs the same access to the project, catalog and engine. This was not tried.

3. **Point both at the same watsonx.data instance, on purpose.** Check `WXD_INSTANCE_ID` (here `<instance-id>`), `WXD_PRESTO_ENGINE_ID` (for example `presto-01`), the Spark engine id and `WXD_SSL_VERIFY` (the certificate file) in both. See the last section.

4. **Keep the default schema, prefix and topic names.** Do not set `WXD_SCHEMA` to `dbt_lh` in the DBT repo or to `dbt_demo` in the IKC repo. If you change a prefix, change it everywhere that repo uses it.

**In the IKC `.env` only**

5. **Keep the demo identity.** Leave `DEMO_NAME=ibmas-lakehouse-demo` set. The names `WXD_CPD_PROJECT`, `WXD_CPD_CATALOG`, `WXD_CPD_CONNECTION`, `WXD_CPD_DSD`, `WXD_CPD_MDI` and `WXD_CPD_MDE` are derived from it (`<DEMO_NAME>-project`, `-catalog`, `-presto-con`, `-presto-dsd`, `-mdi`, `-mde`). If you remove them, the code falls back to generic names that another demo can also use.

6. **Marquez on OpenShift.** The namespace is already separate (`MARQUEZ_NAMESPACE`, default `lakehouse-marquez`). Install it in only one demo. If you need both, change the two host names in `docker/ocp/03-routes.yaml` to something unique such as `marquez-mfg-api.<apps-domain>` and `marquez-mfg-web.<apps-domain>`.

**In the DBT `.env` only**

7. **Name the CPD objects yourself.** The committed default for `WXD_CPD_PROJECT` is `ibmas-ingest-demo`. Pick a name that does not match the IKC demo, for example `ibmas-retail-project`. Do the same for any connection, DSD or catalog you create.

8. **One DSD per Presto host.** Create the data source definition once for the engine. If the IKC demo already created `ibmas-lakehouse-demo-presto-dsd` for this engine, do not create a second one for the DBT demo. Point the DBT demo at the existing one, or leave the DSD step out. Keep a note of which demo owns it. A cleanup of the owner removes it for both.

9. **Marquez on OpenShift.** Its route file has the cluster domain written in it. If IKC's Marquez is already installed, change both host names to something unique (for example `marquez-retail-api.<apps-domain>`), or skip the OpenShift Marquez and use the local container on port 5010.

10. **Do not mix `OPENLINEAGE_URL` or `OM_BASE`.** DBT defaults to Marquez 5010 and OpenMetadata 8585, IKC to 5020 and 8595. Do not export one repo's values in a shell where you run the other repo.

11. **Ports.** Keep the defaults. No change is needed because none of the ports overlap. If you start the same repo twice in two copies, change the ports in that repo's `.env` or compose file.

## What each demo does, and what it does not

The two demos share a platform but cover different ground. This table says plainly what each one really does. **Done** means there is code that runs, **Partly** means it works in part, **Not done** means it is not there, and **Described only** means a page explains the idea but nothing runs.

| Topic | Manufacturing demo (IKC site) | Retail demo (dbt site) |
|---|---|---|
| Data | Manufacturing, 4 source files, 75,377 rows | Retail, 4 CSV files, 1,704 rows |
| What dbt does | **Transforms only.** The raw tables are loaded by `cpdctl` on the Spark engine | **Loads and transforms.** `dbt seed` loads the raw tables, then the models run |
| Paths that build bronze, silver and gold | dbt, Spark, Kafka. Done | dbt, Spark, Kafka with Flink, DataStage. Done. `cpdctl` loads raw only |
| One command for everything | **Done:** `bin/demo run-all` with stages, resume and a plan view | **Partly:** one `bin/demo` command per path; Airflow runs the dbt and Spark paths every hour |
| Governance artifacts in IBM Knowledge Catalog | **Done, in full:** 7 categories, 4 classifications, 100 business terms, 96 data classes, term relationships, 19 rules, with a publish step | **Partly:** 6 categories, 2 classifications, 15 business terms, 15 data classes, 1 rule |
| Project, connections, metadata import and enrichment | **Done** for each path (dbt, Spark, Kafka), with an optional governed catalog for silver and gold | **Partly:** the scripts for project, connection, import and enrichment are still work in progress; no script creates the catalog |
| Business terms assigned to columns automatically | **Done:** data classes are bound to business terms | **Not working yet:** enrichment runs with term assignment off, and the email column is not recognised |
| Data protection (masking) | **Not done** | **Partly:** one rule that masks e-mail addresses |
| Data products (Data Product Hub) | **Not done** | **Described only** (an agent skill and templates) |
| Data quality | dbt tests exist; no separate quality rules in IKC | **Done:** 34 dbt tests and a comparison of the gold tables across paths |
| Lineage | **Done:** OpenLineage events to Manta and/or Marquez; Kafka events are opt-in | **Partly:** OpenLineage to Marquez for dbt and Spark, plus OpenMetadata; the IKC lineage call failed in the example run |
| OpenMetadata | **Done:** seeded from dbt, the IKC glossary is copied in | **Done:** separate glossary of its own |
| Reporting in Metabase | **Done:** 5 dashboards with 36 cards for each path | **Done:** 1 dashboard comparing the gold tables of three paths |
| Agent tools (MCP) | **Done:** its own server with 33 tools, plus IBM's server | **Partly:** a small server with 4 tools, plus configuration for IBM's servers |
| Enterprise topics (Manta, Data Product Hub, SLAs) | Not covered | **Described only:** conceptual pages |
| Upgrade guides and a story | **Done:** five upgrade guides and one Medium story | Not covered |

## Order to start both

1. Decide the shared facts once: instance id, engine ids, certificate. Put them in both `.env` files (setting 3).
2. Set the settings above (1, 2, 5, 7). Do this before the first run of either demo.
3. Start **IKC** first: it creates the CPD project, catalog, connection and DSD with its own names, and stays in its own schemas.
4. Check IKC with its [verify page](verify.md) steps.
5. Start **DBT**. It loads its own raw data with `dbt seed`, then builds its own bronze, silver and gold schemas. Do not create a second DSD for the same engine (setting 8).
6. Start the local stacks (Metabase, OpenMetadata, Marquez, Kafka) in any order. Their ports do not overlap.
7. Install Marquez on OpenShift for only one demo, or after you have changed the route names (settings 6 and 9).

The other order works too. What matters is that you set the names first.

If you only want to tear down one demo, use that repository's own cleanup. Both clean up by exact schema and prefix names, so the other demo's data stays. Remember the DSD and the `cpdctl` profile are shared.

## What each repo's older cluster values mean

The DBT checkout can still point at an older watsonx.data instance. When the notes were written, its `.env` held an instance id and engine ids that matched a previous cluster of the IKC demo, and its default file `01-dbt/profiles/profiles.yml` still carries older fall-back values for the Presto host and the instance id.
The IKC checkout points at the current instance. So the two can be on different instances until you update one.

Before the first parallel run, check these in the DBT `.env`:

* `WXD_INSTANCE_ID` is `<instance-id>` of the instance you want to use,
* `WXD_HOST` and the Presto engine id (for example `presto-01`) belong to that instance,
* the Spark engine id exists on it,
* the certificate in `certs/watsonxdata-ca.pem` is the current one.

This is a configuration check, not a code problem. Whether the older instance still exists could not be established.

## Related pages

* [Overview](index.md), [Quickstart](quickstart.md), [Configure](configure.md), [Troubleshooting](troubleshooting.md)
* IKC site: <https://aseelert.github.io/ibmas-manufacturing-lakehouse-ikc/>
* DBT site: <https://aseelert.github.io/ibmas-watsonxdata-dbt/>

The complete list of settings of this repository is in the [full `.env` example](configure.md#full-env-example).

**Product documentation:** [IBM watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata), [Presto](https://www.ibm.com/docs/en/watsonx/watsonxdata), [Apache Spark](https://spark.apache.org/docs/latest/), [Apache Iceberg](https://iceberg.apache.org/docs/latest/), [MinIO](https://min.io/docs/minio/linux/index.html), [dbt](https://docs.getdbt.com/), [dbt-watsonx-presto](https://github.com/IBM/dbt-watsonx-presto), [cpdctl](https://github.com/IBM/cpdctl), [Apache Kafka](https://kafka.apache.org/documentation/), [Schema Registry](https://docs.confluent.io/platform/current/schema-registry/index.html), [Kafka Connect](https://iceberg.apache.org/docs/latest/kafka-connect/), [IBM Knowledge Catalog](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog), [OpenLineage](https://openlineage.io/docs/), [Marquez](https://marquezproject.ai/docs/quickstart), [OpenMetadata](https://docs.open-metadata.org/), [Apache Airflow](https://airflow.apache.org/docs/), [Metabase](https://www.metabase.com/docs/latest/), [Elasticsearch](https://www.elastic.co/docs/solutions/search), [PostgreSQL](https://www.postgresql.org/docs/18/), [Red Hat OpenShift](https://docs.redhat.com/en/documentation/openshift_container_platform).
