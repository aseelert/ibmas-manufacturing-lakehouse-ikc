# What you need

Everything you bring before you start: the cluster and accounts, the software on your workstation, the hardware facts and the ports. The demo runs on a CPD cluster you must already have; your workstation only drives it. Read this before the [Quick start](quickstart.md).

## Cluster and accounts

The data work happens on a cluster that already exists.

| What | Detail |
|---|---|
| IBM Cloud Pak for Data (Software Hub) 5.3.x on OpenShift | The author's cluster runs 5.3.1 patch 14. Other 5.3.x fix packs are not tested and no minimum is stated in the code. |
| watsonx.data | A Presto engine and a Spark engine registered, plus the MinIO object store and the metadata service (MDS). Namespace default `cpd-instance`. |
| IBM Knowledge Catalog | Needed only for governance (`--enable-governance`). Without it the data chain still completes. |
| Manta lineage | Optional. Setup uses it only if the `gov_lineage` service answers. |
| An OpenShift cluster-admin login | User and password, or a token. Setup reads the CPD admin password and the MinIO keys from cluster secrets, so you supply only this login. |
| Network | The workstation must reach the OpenShift API (port 6443) and the `*.apps.<cluster domain>` routes (CPD, MinIO, MDS) over HTTPS. For the Kafka add-on the MinIO and MDS host names must also resolve on your machine (VPN or `/etc/hosts`). |

No external SaaS account is needed.

## Software on your workstation

These tools run the commands.

| Software | Version | Check with |
|---|---|---|
| Python | 3.10 or newer (3.11 is pinned in `.python-version`). macOS system Python 3.9 is too old. | `python3 --version` |
| `oc` (OpenShift CLI) | any current client; required unless you run `setup --no-oc` | `oc version --client` |
| `curl` | any | `curl --version` |
| Git | any | `git --version` |
| `cpdctl` | 1.8.233, installed by setup into `bin/cpdctl` (no build for Linux arm64) | `bin/cpdctl version` |
| Docker, OrbStack or Podman with `compose` | optional: only for Metabase, Marquez, OpenMetadata and the Kafka add-on | `docker --version` |
| Helm 3.10 or newer | only for the manual OpenShift Marquez install | `helm version` |

`bin/demo setup` builds a `.venv` and installs the Python packages for you ([dbt-core](https://docs.getdbt.com/), `dbt-watsonx-presto`, boto3 and others from `requirements.txt`). You do not install them by hand.

## Hardware

The repository states no CPU, memory or disk minimum, for the cluster or for your workstation; this is not specified in the code. The only measured numbers are the ones in the tested stack below. What the code does set are heap limits for single containers ([Elasticsearch](https://www.elastic.co/docs/solutions/search) 1 GB, [OpenMetadata](https://docs.open-metadata.org/) 1 GB, [Kafka](https://kafka.apache.org/documentation/) Connect 512 MB to 1 GB) and a 5 Gi volume for the reporting [PostgreSQL](https://www.postgresql.org/docs/18/). On Apple silicon the [Marquez](https://marquezproject.ai/docs/quickstart), [Metabase](https://www.metabase.com/docs/latest/) and OpenMetadata images are amd64 and run emulated, so they start slowly; for Kafka set `KAFKA_PLATFORM=linux/arm64`.

## Tested stack

What this page and the [Quick start](quickstart.md) were run and checked on: the computer, the container runtime, the external platform and every pinned image and tool. A macOS workstation with OrbStack is the reference; a Linux bastion works with manual steps (Python 3.11, Docker CE, `/etc/hosts` for the [MinIO](https://min.io/docs/minio/linux/index.html) route) but was not re-tested for this site. Other CPD versions, Windows and Podman on macOS were not tested.

<!-- tested-stack:start (written by scripts/stack-doc.py, do not edit by hand) -->
This is exactly what the instructions were run and checked on (tested 2026-12-16). If your setup differs, expect small differences.

### The computer

The container parts ran on this computer.

| | |
|---|---|
| Computer | MacBook Pro (Mac16,5) |
| Processor | Apple M4 Max, 14 (10 Performance and 4 Efficiency) |
| Memory | 36 GB |
| Operating system | macOS 26.6.2 (arm64) |

### Container runtime

The runtime, its version, and what it gave to the containers.

| | |
|---|---|
| Runtime | OrbStack |
| Docker engine | 29.8.2 |
| Docker Compose | 5.5.0 |
| Resources for containers | 14 CPUs and 16 GB memory available to containers |

### Platform the project does not start

These run outside the project; their version matters.

| Platform | Version | Role | Documentation |
|---|---|---|---|
| IBM Cloud Pak for Data (Software Hub) | 5.3.x (the author's cluster: 5.3.1 patch 14) | The platform that runs watsonx.data, IBM Knowledge Catalog and the Spark engine. Started by you, not by this project. | [docs](https://www.ibm.com/docs/en/software-hub/5.3.x) |
| IBM watsonx.data | installed with CPD 5.3.x (exact version not recorded) | Presto engine, Spark engine, MinIO and the metadata service. | [docs](https://www.ibm.com/docs/en/watsonx/watsonxdata) |

### Images that run

Every container image with the tag the project pins, read from the compose files.

| Service | Image | Tag | Defined in |
|---|---|---|---|
| `marquez-db` | `postgres` | `18.6` | `docker/docker-compose.yml` |
| `marquez-api` | `marquezproject/marquez` | `0.51.1` | `docker/docker-compose.yml` |
| `marquez-web` | `marquezproject/marquez-web` | `0.51.1` | `docker/docker-compose.yml` |
| `metabase-db` | `postgres` | `18.6` | `docker/docker-compose.yml` |
| `metabase` | `metabase/metabase` | `v0.64.2.5` | `docker/docker-compose.yml` |
| `metabase-provision` | `python` | `3.12-slim` | `docker/docker-compose.yml` |
| `om-mysql` | `docker.getcollate.io/openmetadata/db` | `2.0.7` | `docker/docker-compose.yml` |
| `om-elasticsearch` | `docker.elastic.co/elasticsearch/elasticsearch` | `9.3.0` | `docker/docker-compose.yml` |
| `om-execute-migrate-all` | `docker.getcollate.io/openmetadata/server` | `2.0.7` | `docker/docker-compose.yml` |
| `openmetadata-server` | `docker.getcollate.io/openmetadata/server` | `2.0.7` | `docker/docker-compose.yml` |
| `om-ingestion` | `docker.getcollate.io/openmetadata/ingestion` | `2.0.7` | `docker/docker-compose.yml` |
| `kafka` | `confluentinc/cp-kafka` | `8.4.0` | `03-kafka/kafka-compose.yml` |
| `schema-registry` | `confluentinc/cp-schema-registry` | `8.4.0` | `03-kafka/kafka-compose.yml` |
| `kafbat-ui` | `ghcr.io/kafbat/kafka-ui` | `v1.5.0` | `03-kafka/kafka-compose.yml` |
| `kafka-connect` | `confluentinc/cp-kafka-connect` | `8.4.0` | `03-kafka/kafka-compose.yml` |

### Tools and libraries

The pinned versions of the tools that run on the host.

| Tool | Version | Defined in |
|---|---|---|
| dbt-core | `>=1.12` | `requirements.txt` |
| dbt-watsonx-presto | `==0.1.2` | `requirements.txt` |
| presto-python-client | `==0.8.4` | `requirements.txt` |
| python-dotenv | `>=1.2` | `requirements.txt` |
| requests | `>=2.34` | `requirements.txt` |
| boto3 | `>=1.43` | `requirements.txt` |
| truststore | `>=0.10` | `requirements.txt` |
| openlineage-dbt | `>=1.54` | `requirements.txt` |
| uv | `>=0.13` | `requirements.txt` |
| cpdctl | 1.8.233 | stated by the author |
| Python | 3.11 (3.10 or newer works) | stated by the author |
<!-- tested-stack:end -->

## Ports and access

The optional local stack publishes these ports on `127.0.0.1` only. Free them before you start the stack.

| Port | Service | Stack |
|---|---|---|
| 3003 | Metabase | Docker stack |
| 3002 | Marquez web | Docker stack |
| 5020, 5022 | Marquez API, admin | Docker stack |
| 8595, 8596 | OpenMetadata server, admin | Docker stack |
| 8097 | OpenMetadata ingestion (Airflow) | Docker stack |
| 9230, 9330 | Elasticsearch for OpenMetadata | Docker stack |
| 39092 | Kafka broker | Kafka add-on |
| 38081 | Schema Registry | Kafka add-on |
| 38080 | Kafka UI (kafbat) | Kafka add-on |
| 38083 | Kafka Connect | Kafka add-on |
| 8791 | Spark monitor (`bin/demo spark monitor`) | on demand |
| 8793 | `ru-metric --serve` | on demand |

The full list of services is in [Reference](reference.md). Running the retail demo too? See [Running both demos](parallel-demos.md).

Official documentation: [Apache Spark](https://spark.apache.org/docs/latest/), [dbt-watsonx-presto](https://github.com/IBM/dbt-watsonx-presto), [cpdctl](https://github.com/IBM/cpdctl), [Schema Registry](https://docs.confluent.io/platform/current/schema-registry/index.html), [Kafka Connect](https://iceberg.apache.org/docs/latest/kafka-connect/), [IBM Knowledge Catalog](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog), [IBM Manta Data Lineage](https://www.ibm.com/docs/en/manta-data-lineage), [Apache Airflow](https://airflow.apache.org/docs/), [Kafka UI](https://github.com/kafbat/kafka-ui), [Red Hat OpenShift](https://docs.redhat.com/en/documentation/openshift_container_platform).

Next: [Quick start](quickstart.md). To change a default, see [Configure](configure.md).
