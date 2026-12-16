# Reference

This page lists the local services of the demo with their addresses and ports, and the pinned versions of the parts that run on your machine. Use it when you need to open a web page, free a port or check a version. It is for anyone who has finished the [Quick start](quickstart.md); settings are explained on [Configure](configure.md) and the commands on the [command reference](reference/commands.md).

## Services and ports

The local services are optional. They start with `bin/demo docker up`, and every port is bound to `127.0.0.1`, so nothing is reachable from your network. Each address below works only on your own machine.

| Service | What it is for | Address | Host port |
|---|---|---|---|
| Marquez web | Browse the OpenLineage events and the lineage graph | <http://localhost:3002> | 3002 |
| Marquez API | Receives the OpenLineage events | <http://localhost:5020> | 5020 (admin 5022) |
| Metabase | Dashboards over the gold tables | <http://localhost:3003> | 3003 |
| OpenMetadata | Data catalog and lineage | <http://localhost:8595> | 8595 (admin 8596) |
| OpenMetadata ingestion (Airflow) | Runs the ingestion passes of `bin/demo om-ingest` | <http://localhost:8097> | 8097 |
| Elasticsearch (OpenMetadata) | Search index of OpenMetadata | not for browsing | 9230, 9330 |

The databases behind [Marquez](https://marquezproject.ai/docs/quickstart), [Metabase](https://www.metabase.com/docs/latest/) and [OpenMetadata](https://docs.open-metadata.org/) publish no host port. Container-to-container traffic uses the service name and the internal port; see [Local services](operations/local-services.md) for the full inventory, the health checks and the volumes. The [Kafka](https://kafka.apache.org/documentation/) add-on has its own services, described on the [Kafka page](kafka.md).

## Versions

These are the versions written in the compose file and in `requirements.txt` of the repository. They are what the demo was built with; the table says nothing about other versions.

| Part | Version | Where it is set |
|---|---|---|
| Marquez (API and web) | 0.51.1 | `docker/docker-compose.yml` |
| Metabase | v0.64.2.5 | `docker/docker-compose.yml` |
| OpenMetadata (server, ingestion, database) | 2.0.7 | `docker/docker-compose.yml` |
| Elasticsearch | 9.3.0 | `docker/docker-compose.yml` |
| PostgreSQL (Marquez, Metabase) | 18.6 | `docker/docker-compose.yml` |
| dbt-core | 1.12 or newer, below 2 | `requirements.txt` |
| dbt adapter `dbt-watsonx-presto` | 0.1.2 | `requirements.txt` |
| Confluent platform (Kafka add-on) | 8.4.0 | `03-kafka/kafka-compose.yml` |

The cluster side (Cloud Pak for Data 5.3, [watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata), Presto and [Spark](https://spark.apache.org/docs/latest/) engines) is described on [What you need](requirements.md).

## Related pages

Read these next, depending on what you want.

* [Technology stack](architecture/tech-stack.md) and [data flow](architecture/data-flow.md): how the parts fit together.
* [Medallion data model](architecture/data-model.md): the tables of every layer.
* [Credentials and key rotation](reference/credentials.md) and [environment variables](reference/env-vars.md): the settings behind the services.
* [Troubleshooting](troubleshooting.md): when a service does not answer.

Product documentation: [dbt](https://docs.getdbt.com/), [dbt-watsonx-presto](https://github.com/IBM/dbt-watsonx-presto), [OpenLineage](https://openlineage.io/docs/), [Apache Airflow](https://airflow.apache.org/docs/), [Elasticsearch](https://www.elastic.co/docs/solutions/search), [PostgreSQL](https://www.postgresql.org/docs/18/).

Next: [command reference](reference/commands.md).
