# Reporting database (optional PostgreSQL)

A small [PostgreSQL](https://www.postgresql.org/docs/18/) 18 that lives **next to** CPD, registered inside CPD, so the demo
has a writable SQL database to point CPD features at. It is optional — nothing in the
medallion pipeline needs it, and a failure to create it never stops `run-all` — but the
`reporting` stage of `run-all` is **off by default**: `bin/demo run-all --enable-governance` creates the
namespace, PVC, connection, DSD, reporting registration and role grants. It needs `oc` logged in (from `.env`, into
`.state/kubeconfig`) as a user that can create a namespace.

The settings used on this page live in `.env`; the complete file is in the [Full .env example](../configure.md#full-env-example).

## What it is for

| Use | Status |
|---|---|
| **Query it from CPD.** The project holds a connection, so the database appears as a data source: browse schemas and tables, add a table as a data asset, preview rows. | Connection test passes: CPD opens a session and lists the schema. |
| **SQL assets and quality rules.** Build a SQL-query asset or a data quality rule from a query over this database (MCP tools `create_asset_from_sql_query`, `create_data_quality_rule_from_sql_query`). | Tools exist in the MCP server. **[unverified against this database]** |
| **Landing zone for reporting extracts**, for example a gold KPI table copied out of the lakehouse so non-Presto tools can read it. | Not implemented yet. |
| **IKC Reporting** (`/v3/reporting`, the reporting UI, `execute_reporting_select_query`). | **This is the database it is designed for.** The IKC BiData Reporting Service (`wkc-bi-data-service`) copies IKC data into a PostgreSQL database that the tenant *registers* by platform catalog id and connection id (`POST /v3/reporting/{tenant_id}/register`, then `…/start`). Until a tenant is registered, every reporting call answers `IKCBI2008E: Tenant not registered for reporting data`. On this cluster the tenant id is `999` and it is registered with this database. See "Registering it as the IKC reporting database" below. |

## How it is created

```bash
bin/demo reporting-db                 # deploy if missing, register in CPD, grant roles
bin/demo reporting-db --dry-run       # print what would be written
bin/demo reporting-db --skip-deploy   # the database already exists
bin/demo reporting-db --strict        # exit non-zero when a step failed
bin/demo run-all --enable-governance   # runs it as the last stage (off by default)
```

In order, each step idempotent and non-fatal:

1. **Deploy** PostgreSQL into namespace `cpd-postgres` (created if absent) from `openshift/reporting-postgres/postgres.yaml`: one Deployment, one 5 Gi volume, one Service, **no operator**. Image `quay.io/sclorg/postgresql-18-c9s` (built for [OpenShift](https://docs.redhat.com/en/documentation/openshift_container_platform)'s random-UID security setting; the Docker Hub `postgres` image cannot start there). The deploy script runs on **every** call: when the pod already runs it re-syncs the Secret, the role password and both schemas. It refuses a `cpd-postgres` namespace that lacks the `app.kubernetes.io/part-of=ibmas-lakehouse-demo` label, and builds the Secret itself (`oc apply -f -`), so no password is on a command line. If the connection test fails after the sync, the connection's password is rewritten once and the test retried.
2. **Connection** `WXD_CPD_PG_CONNECTION` (`<DEMO_NAME>-reporting-pg-con` on a fresh `.env`) in the Platform assets catalog (the credential lives once), plus a reference in the project (`WXD_CPD_PROJECT`), the same shape as the [Presto](https://www.ibm.com/docs/en/watsonx/watsonxdata) connection.
3. **DSD** `WXD_CPD_PG_DSD` (`<DEMO_NAME>-reporting-pg-dsd` on a fresh `.env`) for the same host and port.
4. **Roles** for `<cpd-admin-user>` (see below).

5. **[IKC](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog) reporting registration** (`/v3/reporting/{tenant}/register`, then `…/start`) with a zone for the project and the governed catalog. An existing registration whose zone does not name them is reset, waited out and registered again (the registration body is never printed: it carries `user_apikey`).

If any step fails, the error is printed and the remaining steps still run. `provision_reporting_pg.py` then exits 1; `bin/demo reporting-db` turns that into exit 0 unless `--strict` is given. `run-all` passes `--strict` and records the stage as `warn`, so `--resume` retries it.

Other options: `--skip-register`, `--register-only`, `--reset` (reset the registration first, after a FAILED sync), `--skip-roles`, `--roles-only`, `--drop [--yes]` (see "Remove it").

## Names and settings (`.env`)

| Variable | Default |
|---|---|
| `WXD_CPD_PG_CONNECTION` | fresh `.env`: `<DEMO_NAME>-reporting-pg-con`; unset: `ibmas-reporting-postgres-con` |
| `WXD_CPD_PG_DSD` | fresh `.env`: `<DEMO_NAME>-reporting-pg-dsd`; unset: `ibmas-reporting-postgres-dsd` |
| `WXD_REPORTING_PG_HOST` / `_PORT` | `reporting-postgres.cpd-postgres.svc.cluster.local` / `5432` |
| `WXD_REPORTING_PG_DB` / `_USER` / `_SCHEMA` | `ibmas_reporting` / `ibmas_reporting_user` / `ibmas_reporting` |
| `WXD_REPORTING_PG_PASSWORD` | unset: a random one (`secrets.token_urlsafe(24)`) is generated on the first run, written to `.env` and synced into the database role and the CPD connection. Never the CPD admin password. `--skip-deploy` with no password set is refused |
| `WXD_REPORTING_PG_ZONE_SCHEMA` | `manufacturing` — the zone schema of the IKC reporting registration |

The service is reachable from CPD pods only (cluster-internal, no TLS, `ssl=false`).

The deploy script runs on every `reporting-db` call: it re-syncs the Secret, the role password
and both schemas even when the pod is already running, and refuses a `cpd-postgres` namespace
without the `app.kubernetes.io/part-of=ibmas-lakehouse-demo` label. `--skip-deploy` is refused
while no password is set. No secret goes on a command line. `--dry-run` (also with `--drop`) is
read-only: no run lock, no `oc` login, `logs/last-readonly.json`.

## Querying it

From CPD: **Projects → your project (`WXD_CPD_PROJECT`) → Assets → Add to project → Connected data** and choose the `WXD_CPD_PG_CONNECTION` connection, or use the connection as the source of a SQL asset.

From a terminal:

```bash
oc -n cpd-postgres exec -it deploy/reporting-postgres -- psql -d ibmas_reporting
scripts/governance/deploy_reporting_postgres.sh --status
```

## Permissions for `<cpd-admin-user>`

`<cpd-admin-user>` holds only `zen_administrator_role`. The reporting and quality features check for:

| Role | Why |
|---|---|
| `wkc_reporting_administrator` | Reporting UI and reporting queries (without it: `IKCBI2019E`) |
| `wkc_data_quality_analyst_role` | data quality rules |
| `wkc_data_steward_role` | governance artifacts and assets |

**Granted and verified (2026-10-16).** The group-member API answers HTTP 400 "failed schema validation" on this build (the body is not published), so the script adds the roles to the user directly: `PUT /icp4d-api/v1/users/<cpd-admin-user>`. That call **replaces** the whole role list, so the script reads the current list, sends current plus missing roles, reads it back, and puts the original list back if anything is lost. A second Admin (`kubeadmin`) exists on this cluster. A fresh token for `<cpd-admin-user>` now carries `manage_reporting`, `manage_data_quality_sla_rules` and `manage_glossary`.

A role lives inside the login token, so MCP servers and open sessions need a fresh login to see it. The IKC MCP server here still holds the old credentials: run `bin/demo mcp-check --fix` and restart Claude Code.

## Registering it as the IKC reporting database

The reporting service publishes its API at `/v3/reporting/apidoc/explorer/` (spec: `/v3/reporting/apidoc/docs/swagger.json`, readable once the role above is held). The relevant calls, all under `/v3/reporting/{tenant_id}` with tenant id `999`:

| Call | Purpose |
|---|---|
| `GET /heartbeat` | service status (no tenant) |
| `GET /register`, `GET /handshake` | registration and schema state; `IKCBI2008E` = not registered. A registered tenant answers with `schema_zone_mapping` shaped `{active: [{schema_name, projects: [{id, status, …}], catalogs: [...], categories: []}], awating_commit: [...]}` (sic) — plus `user_apikey`, so never print the body |
| `POST /register` | body requires `global_schema_name`, `platform_asset_catalog_id`, `platform_asset_connection_id`; optional `data_protection_rules`, `workflows`, `user_profiles` (each `{enabled}`), `schema_zone_mapping`, `config` |
| `POST /start`, `/stop`, `/pause`, `/resume` | control the sync of IKC data into the database |
| `POST /ikcquery/executesql` | run a read-only SQL query against the reporting database |
| `GET /ddl`, `/data_model`, `/samples` | schema, data model, sample queries |
| `POST /reset` | stop the sync and delete the registration |

The values for this repo: schema `ibmas_reporting`, the platform catalog id of the Platform assets catalog, and the id of the platform connection `WXD_CPD_PG_CONNECTION`. This is the same as **Configuration and settings → Setup reporting** in the UI ("Add schemas" is the `schema_zone_mapping`).

**Done (2026-10-16).** `bin/demo reporting-db` now registers the tenant and starts the sync (`--register-only`, `--reset`, `--skip-register`). Result on this cluster: handshake `ACTIVE`, `db_type: postgresql`, zone schemas `ibmas_reporting` and `manufacturing`, 175 + 122 tables created, 846 workflow records synchronised. A reporting query through CPD works:

```bash
POST /v3/reporting/999/ikcquery/executesql      {"sql": "SELECT COUNT(*) AS TOTAL FROM \"ibmas_reporting\".WORKFLOWS"}   ->  [{"total": 846}]
```

Rules learned the hard way:

- **The zone schema must exist before you register.** The service does not create `manufacturing`; without it the first sync fails with `schema "manufacturing" does not exist` and the status becomes `FAILED`. `deploy_reporting_postgres.sh` now creates it.
- **A failed sync stays failed.** `POST /start` answers `IKCBI2014E`. Use `bin/demo reporting-db --register-only --reset`.
- **`reset` is asynchronous** (`AWAITING RESET`, about 4 minutes). Do not register while it runs: its final cleanup removed a fresh registration once. Wait until `GET /register` answers 404.
- A SQL string must start with `SELECT`, and the result comes back with the table names in lower case.
- Asset reports (`"manufacturing".CONTAINER_ASSETS`) fill in a later pass than the global tables: the zone showed `processed: 0` of 33 project assets for several minutes. **[still empty when this was written]**

## Remove it

```bash
bin/demo reporting-db --drop            # asks for DELETE; --yes skips the prompt
```

It removes the IKC reporting registration (only when it uses this demo's PostgreSQL
connection), the connection and its project reference, the DSD, and the `cpd-postgres`
namespace with its volume (only when the namespace carries the
`app.kubernetes.io/part-of=ibmas-lakehouse-demo` label — otherwise WARN and exit 1). Objects
without this demo's owner marker are kept and listed. `bin/demo reset` runs it unless
`--keep-cpd`. The `ibmas-demo-reporting` group and the roles added to `<cpd-admin-user>` are kept on
purpose (the users API replaces the whole role list) — remove them in Administration →
Access control if you need a blank cluster.

## Known limits

- One pod, one volume on the cluster's default NFS storage class: fine for a demo, not highly available, no backups.
- PostgreSQL 18.1, the newest build of the OpenShift-friendly image; upstream is further along (the [dbt](https://docs.getdbt.com/) repo pins 18.6).
- No TLS inside the cluster.
