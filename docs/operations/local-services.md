# Local services (Docker Compose)

The demo's local services — [Marquez](https://marquezproject.ai/docs/quickstart) (lineage), [Metabase](https://www.metabase.com/docs/latest/) (BI dashboards) and
[OpenMetadata](https://docs.open-metadata.org/) (catalog ingestion) — run under **Docker Compose** with
**OrbStack** as the container runtime. Running any of them as an
individually-managed container (`docker run ...`) is not supported: it
bypasses the network they're defined on and none of the container-to-
container addressing documented below will work.

The settings used on this page live in `.env`; the complete file is in the [Full .env example](../configure.md#full-env-example).

Start and stop them through `bin/demo docker up` / `bin/demo docker down`,
not raw `docker` commands. podman works too (`DEMO_CONTAINER_CLI=podman`).

Every published port is bound to **127.0.0.1** — the UIs are not reachable from the
LAN. `bin/demo docker …` loads `.env` first; a raw `docker compose` call needs
`--env-file .env` (the `metabase-provision` service reads its variables from it).
The `metabase` service itself gets no `.env` and mounts only `certs/`.

## Why compose, and why no `container_name` pins

`docker/docker-compose.yml` names no container explicitly. Compose assigns
its own names (`<project>-<service>-<n>`) and, more importantly, provides
DNS resolution by **service name** on the compose network — a container
pin defeats that DNS and also makes a second instance of the stack
impossible to run alongside the first.

The compose file also deliberately carries **no `profiles:`**.
`docker compose config --volumes` and `docker compose ps --services` only
render services in *active* profiles — and `bin/demo reset` derives its
volume-teardown list from exactly that command. A profile would create a
blind spot where reset silently stops removing volumes for services it
can no longer see. If a profile is ever introduced, every place that reads
compose state for teardown has to add `--profile '*'` or reset will quietly
under-clean.

## Service inventory

| Service | Image | Purpose | Host port | In-network address |
|---|---|---|---|---|
| `marquez-db` | `postgres:18.6` | Marquez's Postgres backend | — | `marquez-db:5432` |
| `marquez-api` | `marquezproject/marquez:0.51.1` | OpenLineage collector API | `5020`, `5022` | `marquez-api:5020` |
| `marquez-web` | `marquezproject/marquez-web:0.51.1` | Marquez UI | `3002` | `marquez-web:3000` |
| `metabase-db` | `postgres:18.6` | Metabase's Postgres backend | — | `metabase-db:5432` |
| `metabase` | `metabase/metabase:v0.64.2.5` | BI dashboards over the medallion | `3003` | `metabase:3000` |
| `metabase-provision` | `python:3.12-slim` | One-shot: creates the Metabase admin + data source | — | (one-shot, no address) |
| `om-mysql` | `openmetadata/db:2.0.7` | OpenMetadata's MySQL backend | — | `om-mysql:3306` |
| `om-elasticsearch` | `elasticsearch:9.3.0` | OpenMetadata's search index | `9230`, `9330` | `om-elasticsearch:9200` |
| `om-execute-migrate-all` | `openmetadata/server:2.0.7` | One-shot: runs OpenMetadata's DB migrations | — | (one-shot, no address) |
| `openmetadata-server` | `openmetadata/server:2.0.7` | OpenMetadata catalog UI + API | `8595`, `8596` | `openmetadata-server:8585` |
| `om-ingestion` | `openmetadata/ingestion:2.0.7` | Airflow-based ingestion workflows | `8097` | `om-ingestion:8080` |

**The key rule: container-to-container traffic uses the service name and
the internal port** — `metabase:3000`, `om-mysql:3306`,
`openmetadata-server:8585`, `om-elasticsearch:9200`, `marquez-api:5020`.
Published host ports (the left side of each `ports:` mapping) are for
reaching a service *from the host machine* — a browser, `curl` from a
terminal, or Metabase itself. A service that needs to reach another service
must never use `localhost` or a published port; that only works from
outside the compose network.

`docker/openmetadata/ingestion/run-ingestion.sh`'s Metabase readiness check
is the concrete example: it runs *inside* the `om-ingestion` container and
probes `http://metabase:3000/api/health` — the exact address the ingestion
workflow itself will use, not the host-facing `localhost:3003`.

## Healthchecks and startup ordering

Every long-running service that something else waits on has a
`healthcheck:`, and every `depends_on:` that needs a real readiness
ordering uses the long form with `condition: service_healthy` (or, for the
one-shot migration job, `condition: service_completed_successfully`):

```text
marquez-db  ──health──▶  marquez-api  ──health──▶  marquez-web
metabase-db ──health──▶  metabase     ──health──▶  metabase-provision
om-mysql ──┐
om-elasticsearch ──┼──health──▶  om-execute-migrate-all (completed) ──▶ openmetadata-server ──health──▶ om-ingestion
                    ┘
```

`marquez-web` deliberately has **no** healthcheck: nothing in the stack
waits on it, and its image ships neither `curl` nor `wget`, so a probe
would only ever report it permanently unhealthy without anyone benefiting.

## Restart policies

Every long-running service is `restart: unless-stopped`. The two one-shot
jobs (`metabase-provision`, `om-execute-migrate-all`) are `restart: "no"` —
`om-execute-migrate-all` in particular must not restart, because
`openmetadata-server` gates its own startup on that job's
`service_completed_successfully` condition, and a restarting migration job
would never satisfy that condition.

## `platform:` pins

Every image except [Elasticsearch](https://www.elastic.co/docs/solutions/search) is pinned to `linux/amd64` in `docker/docker-compose.yml`
(`platform:`), the [Postgres](https://www.postgresql.org/docs/18/) backends and the OpenMetadata images included: the OpenMetadata
images publish no arm64 build, and without the pin OrbStack would fail to pull or silently run
under emulation with a confusing error surface. Elasticsearch 9 ships arm64 and is deliberately
left unpinned: under amd64 emulation it aborts at boot (`seccomp unavailable`).

## Named volumes

| Volume | Holds |
|---|---|
| `marquez-db-data` | Marquez's lineage event history |
| `metabase-db-data` | Metabase's dashboards, users, saved questions |
| `om-mysql-data` | OpenMetadata's catalog metadata |
| `om-es-data` | OpenMetadata's search index |
| `om-ingestion-dag-airflow` | Airflow's own state for the ingestion DAGs |
| `om-ingestion-dags` | The ingestion DAG definitions themselves |
| `om-ingestion-tmp` | Scratch space for ingestion runs |

`bin/demo reset` removes all of these by deriving the list from
`docker compose config --volumes` (see the profile warning above for why
that command must always be able to see every service).

## Operating the stack

```bash
bin/demo docker up       # start everything, wait for health
bin/demo docker down     # stop and remove containers (volumes kept)
bin/demo docker ps       # service status
bin/demo docker logs -f  # tail logs
```

To inspect a single service directly, use compose — never a container
name:

```bash
docker compose --env-file .env -f docker/docker-compose.yml exec om-ingestion bash
docker compose --env-file .env -f docker/docker-compose.yml logs -f openmetadata-server
```

`docker compose exec <service>` resolves through compose's own service
registry regardless of what name Docker assigned the container, which is
exactly why no service in this stack pins one.

## Marquez inside OpenShift

For [Spark](https://spark.apache.org/docs/latest/) jobs to emit lineage from inside the cluster, `./docker/ocp/install-marquez-ocp.sh`
installs Marquez in [OpenShift](https://docs.redhat.com/en/documentation/openshift_container_platform) (needs `helm` >= 3.10, a cluster-admin login); `scripts/spark/submit_job.py`
substitutes the in-cluster URL itself.

Marquez gets its **own namespace** (`MARQUEZ_NAMESPACE`, default `lakehouse-marquez`), never the CPD one,
with a plain single-pod PostgreSQL (no EDB operator). The namespace carries
`app.kubernetes.io/part-of=ibmas-lakehouse-demo`; install, `--uninstall` and `bin/demo reset` apply into /
delete only a namespace that carries it, so removing Marquez can never touch CPD.

## Runtime, access and credentials

- **Runtime.** docker (including OrbStack) or podman; `DEMO_CONTAINER_CLI=...` forces one. The
  daemon must answer and `compose` must exist. `up`, `restart` and `pull` stop with the reason
  otherwise; `bin/demo status --require-runtime` is the same check, and `run-all --with docker`
  runs it first and stops in about a second. Container probes give up after about 6 s, so a
  wedged daemon does not hang a command.
- **`up` is idempotent.** When every long-running service is running and healthy nothing is
  called; otherwise `up -d` starts what is missing. When `.env` changed (fingerprint in
  `.state/stack-env-fp`), `metabase`, `metabase-provision`, `openmetadata-server` and
  `om-ingestion` are force-recreated.
- **Loopback only.** Every published port is bound to 127.0.0.1; there is no LAN access to
  Metabase, OpenMetadata, [Airflow](https://airflow.apache.org/docs/), Elasticsearch or Marquez.
- **Metabase password.** A new stack (no `metabase-db-data` volume, no `MB_SETUP_PASSWORD` in
  `.env`) gets a random admin password, written to `.env` as `MB_SETUP_PASSWORD` after a
  backup and never written to a log; `bin/demo docker up --show-credentials` prints it (with every other login, to the terminal only), and `bin/demo docker up --show-urls` lists all endpoints with their live HTTP status (read-only, no lock). A stack
  created earlier keeps its own password. The login e-mail is `MB_SETUP_EMAIL`
  (default `admin@admin.com`).
- **Volumes.** `down -v` and `--rmi` delete data and are refused without `--yes` (or a typed
  `DELETE` on a terminal); `DEMO_ASSUME_YES` is not enough.
- **Locking.** `docker up/down/restart` take the run lock like any mutating command. While
  `run-all` runs, a separate `bin/demo docker up` waits for it: use `--with docker` instead.
- **Lineage.** [dbt](https://docs.getdbt.com/) sends to Marquez only when it answers; a local `OPENLINEAGE_URL` with the
  stack down is skipped with a warning. OpenMetadata is filled by
  `bin/demo dbt docs generate && bin/demo om-ingest`, which stops when `catalog.json` or
  `manifest.json` is missing and warns when `catalog.json` is older than `manifest.json`.

Product documentation: [OpenLineage](https://openlineage.io/docs/).
