# Troubleshooting

Something did not work? You are in the right place. Search for the error text, or filter by component: every entry has the same shape, what you see, why it happens and what to do. It is for anyone running the demo, and you can read it at any time. If the cause is a wrong setting, the [Configure](configure.md) page explains every value; to start again from nothing, see [Stop and clean up](cleanup.md).

The settings used on this page live in `.env`; the complete file is in the [Full .env example](configure.md#full-env-example).

Entries with a date are problems that really happened on the CPD 5.3 test cluster. Entries marked *(not observed)* are
precautions taken from the messages of `bin/demo` itself: the tool prints them, but nobody hit them while this site was written.
Cluster names, engine ids and host names are placeholders on this site.

**First look.** Before you search for an entry, run these two commands. Both only read, so you cannot break anything.

```bash
bin/demo status
bin/demo preflight --doctor
```

`status` lists what is missing or stale and the command that fixes it. `preflight --doctor` checks the `.env` file, the pinned
certificates and the connection files. Every run is also logged:

```bash
tail -n 40 logs/latest.log
cat logs/last-status.json
```

For the full trace of one command, run it again with `bin/demo --debug <command>` and read `logs/latest.trace`.

!!! note "Do not use your own `oc` login"
    `bin/demo` talks to the cluster through `.state/kubeconfig`, which it logs in with the `.env` credentials. A hand-made
    `oc login` is not needed and can confuse the checks.

## Setup stops at "input(s) missing" { .ts data-component="general" }

**You see:**

```text
setup cannot start — 2 input(s) missing
```

**Cause.** Step 0 of `setup` checks every input offline (about one second) before it installs anything. It found gaps:
Python older than 3.10, `.env` keys that are empty or still a placeholder, or `oc` missing. Nothing was installed yet.

**Fix.** Fix what the printed list names, then run `bin/demo setup` again. `bin/demo preflight` shows which Python it will use.
The macOS system Python (3.9) is too old; install a newer one with Homebrew or pyenv.

## `setup` ends with exit code 4 { .ts data-component="cpd" }

**You see:** the command ends with exit code 4, and `.env` has no working `WXD_API_KEY`.

**Cause.** `.env` was written, but the login to Cloud Pak for Data did not give a working API key. Usually the CPD host or the
CPD password in `.env` is wrong.

**Fix.** Check `WXD_CPD_HOST` and `WXD_CPD_PASSWORD` in `.env`, then run `bin/demo setup --skip-pip`.

## An API call answers 401 or "API key REJECTED" { .ts data-component="cpd" }

**You see:**

```text
WXD_API_KEY rejected (401)
```

[dbt](https://docs.getdbt.com/), [Metabase](https://www.metabase.com/docs/latest/) or the catalog step fail with HTTP 401.

**Cause.** Two different things end the same way. The bearer token lives only some hours and simply expired. Or the API key
was rotated somewhere else (another checkout, a running MCP server) and your `.env` holds the old one. On 2026-10-16 a stale
`WXD_CPD_PASSWORD` and `WXD_API_KEY` in `.env` gave the same 401 from `/icp4d-api/v1/authorize`; `setup` keeps an existing key and does
not notice a stale password.

**Fix.** First see which of the two it is:

```bash
bin/demo status --section credentials
```

The answer is `WORKING`, `REJECTED` or `UNREACHABLE`. Then:

```bash
bin/demo token
```

`token` refreshes the bearer token and never creates a new key; a rejected key stops it with a hint. If the key itself is
`REJECTED`, copy the current key from the checkout that rotated it into `.env`. Only if nobody has it, mint a new one:

```bash
bin/demo rotate
bin/demo catalog --refresh-credentials
```

`rotate` also repairs Metabase and [OpenMetadata](https://docs.open-metadata.org/), but a new key breaks every other checkout, running MCP server and the CPD
connection that still hold the old one. `bin/demo preflight --doctor` reports a stale password or key.

## TLS failure: `SSL certificate verify failed` { .ts data-component="cpd" }

**You see:**

```text
SSL certificate verify failed
```

in `bin/demo dbt debug` or in a Python script.

**Cause.** `certs/watsonxdata-ca.pem` is missing, or it comes from another cluster. *(not observed)*

**Fix.** Rebuild the certificate bundle and the connection files from the cluster, then test again:

```bash
bin/demo env
bin/demo dbt debug
```

`bin/demo` never switches certificate checks off by itself. Setting `WXD_SSL_VERIFY=false` is your own decision.

## "OpenShift CA changed" { .ts data-component="cpd" }

**You see:** a message that the [OpenShift](https://docs.redhat.com/en/documentation/openshift_container_platform) CA changed.

**Cause.** The API server or OAuth certificate no longer matches the one pinned in `.state/ocp-ca.<host>.pem`. This is a
safety check: it stops a login against a server that is not the one you trusted first. *(not observed)*

**Fix.** Compare the two fingerprints that are printed. If the change is expected, delete that file and run `bin/demo env`.
Alternatively set `WXD_OPENSHIFT_CA` to the right certificate file.

## `oc ... timed out` { .ts data-component="cpd" }

**You see:**

```text
oc ... timed out after 30s
```

**Cause.** No VPN to the cluster, or a wrong `WXD_OPENSHIFT_API` in `.env`. *(not observed)*

**Fix.** Check both, then run `bin/demo env` to repeat the login.

## Exit code 75: another run holds the lock { .ts data-component="general" }

**You see:**

```text
another bin/demo run-all (pid 12345, ...) is running in this checkout.
```

and the exit code is 75.

**Cause.** Every command that changes something takes the lock `.state/demo.lock`. A second one is refused so that two runs
cannot damage each other. Nothing was run.

**Fix.** Wait for the first run; `bin/demo status` shows who holds the lock. A lock whose process is gone is taken over by the
next run. If it stays, delete `.state/demo.lock` after you checked that pid.

## `catalog` refuses the project, catalog or connection { .ts data-component="ikc" }

**You see:** `bin/demo catalog` refuses to use a project, catalog or connection with a name it finds.

**Cause.** An object with the same name exists, but it does not carry this demo's `[owner:...]` marker. The tool does not touch
objects it did not create. *(not observed)*

**Fix.** Choose other names in the `WXD_CPD_*` settings. Or take the object over with `bin/demo catalog --adopt-foreign`
(use it) or `--mark-owned` (use it and mark it: `--drop` and `reset` will then delete it too).

## `catalog` ends with exit 3 or 4 { .ts data-component="ikc" }

**You see:** the catalog stage ends with exit 3 or 4. In `run-all` the stage shows `warn`, and the run goes on.

**Cause.** Exit 3: a CPD job is still running. Exit 4: the job finished with problems.

**Fix.**

```bash
bin/demo catalog --status
bin/demo run-all --resume
```

`--resume` revisits the stages that ended with a warning.

## Global search returns nothing, then 502, after restarting `wkc-search` { .ts data-component="ikc" }

**You see:** `POST /v3/search` answers 200 with 0 rows for every type, although the direct APIs
(`GET /v3/glossary_terms`, `/v3/data_classes`, `/v3/classifications`) list every artifact as `PUBLISHED`. The catalog stage
fails: the governance categories are "not found" (they are looked up through search) and the enrichment create answers HTTP 400.
After `oc rollout restart deploy/wkc-search` the new pod never becomes ready:

```text
Initialization Failed. Application will not start
503 Service Unavailable due to initialization failure
```

**Cause.** The restarted pod used a newer index template (10 shards, 2 replicas). The existing indices (`wkc`, `semantic`,
`vector`, `sal_metadata_vector`, `system_metadata_vector_store`) had 3 shards and no replicas. Shard count and the
`index.analysis.*` settings cannot change on a live index, so OpenSearch refuses (`Can't update non dynamic settings`) and the
service gives up, one index at a time. What changed the template is not verified. Index lag was the first suspect and was wrong:
the documents were in the index.

**Fix (2026-10-16).** Delete the old-shaped indices and recycle the pod so it recreates them from its template:
`DELETE /<index>` for the five indices above, then `oc delete pod <wkc-search pod>`. Then publish the artifacts again:

```bash
bin/demo run-all --from governance
```

!!! warning "This deletes search content"
    Fine on a demo cluster. On a shared cluster it destroys the search content of every tenant. A snapshot cron job
    (`elasticsearch-master-snapshot-cronjob`) exists to fall back on. Do not restart `wkc-search` "to clear a cache" before you
    compared the deployment's index settings with the live indices (`GET _cat/indices?h=index,pri,rep`).

The repository guards against the symptom: `provision_ikc.py` checks publication through the direct artifact APIs and only
warns when the search index disagrees. If catalog assets are missing from search, the asset reindex job
(`oc create job --from=cronjob/catalog-api-asset-sync-cronjob`) was not run here and may help.

## Lineage events answer 201 but never reach the graph { .ts data-component="lineage" }

**You see:** `POST /gov_lineage/v2/lineage_events/openlineage` answers 201 for every event, `.state/lineage.json` says
`manta: ok`, but `search_lineage_assets` returns 0 assets and `GET /gov_lineage/v2/scan_executions` is empty. A pod listing shows:

```text
lineage-scanner-worker   0/1   ...
```

with a high restart count.

**Cause (2026-12-03).** The `lineage-scanner-worker` pod restarted every 8 minutes (34 restarts in 4 hours, exit 137, liveness
probe 500). Its log: `Cannot get a message from queue 'scan_work_item_guarded_queue' ... timeout`. That queue is a RabbitMQ
quorum queue with only two members, and `rabbitmq-ha-2` had been killed for lack of memory 9 times. With one of two members
online there is no quorum, every read times out, and the worker shuts itself down. The events wait in the scanner database
queue and are never processed. The root cause (memory limit of `rabbitmq-ha-2`) was not removed.

**Fix.** The queue was empty, so it was deleted and the worker restarted (`rabbitmqctl delete_queue
scan_work_item_guarded_queue`, then `oc rollout restart deploy/lineage-scanner-worker`). Restarting only the RabbitMQ pods did
not help; `rabbitmq-queues add_member` fails with `noproc` while quorum is lost. A queue that still holds messages must not be
deleted this way. Afterwards the events must be sent again, because the relay records them as sent:

```bash
bin/demo features enable --only lineage --resend
```

That command does the check, the repair of an empty queue, the re-send (dbt, [Spark](https://spark.apache.org/docs/latest/) relay, [Kafka](https://kafka.apache.org/documentation/) relay) and the read-back per use
case. After the repair the graph held 30 dbt, 49 Spark and 50 Kafka nodes; the project assets have catalog entities but are not
yet joined to the graph's table nodes, see [OpenLineage and Manta](governance/lineage-options.md).

## Lineage "not delivered" { .ts data-component="lineage" }

**You see:** after `dbt run` the wrapper prints a `lineage: manta=... marquez=...` line with `skipped` or an error.

**Cause.** The [Manta](https://www.ibm.com/docs/en/manta-data-lineage) data source definition (DSD) does not exist yet, the key was rejected, or a backend is down. Undelivered
lineage is a warning, never a failure of the dbt run. *(not observed)*

**Fix.**

```bash
bin/demo preflight --only lineage
bin/demo catalog --dsd-only
```

On a first run the `catalog` stage creates the DSD and `run-all` sends the events again. [Marquez](https://marquezproject.ai/docs/quickstart) "unreachable" means the local
stack is down: `bin/demo docker up`, or point `OPENLINEAGE_URL` at another Marquez.

## Presto answers 503, "authenticator was not loaded" { .ts data-component="presto" }

**You see:**

```text
503 ... authenticator was not loaded
```

**Cause.** The Presto engine is restarting. *(not observed)*

**Fix.** Wait about a minute and try again.

## `dbt debug` shows `Connection test: [ERROR]` { .ts data-component="dbt" }

**You see:**

```text
Connection test: [ERROR]
```

**Cause.** The key or token was rejected, or the Presto engine is stopped. *(not observed)*

**Fix.**

```bash
bin/demo token
bin/demo status --section credentials,endpoints
```

If the engine is stopped, resume it in the [watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata) console (Infrastructure, Engines, the engine named by
`WXD_PRESTO_ENGINE_ID`, Resume). Engine ids change when an engine is created again; `bin/demo setup` finds the current one.
After the fix `bin/demo dbt debug` ends with `Connection test: OK`.

## dbt models fail, or "table already exists" { .ts data-component="dbt" }

**You see:** `bin/demo dbt run` stops with a SQL error or an error that the table already exists. *(not observed)*

**Cause.** A mistake in the model SQL, a missing raw table, or a leftover table from an earlier run.

**Fix.** Find the model that failed, run it alone with debug output and read the compiled SQL:

```bash
bin/demo dbt run --debug --select <failing_model>
```

The compiled SQL is under `target/compiled/`. If the raw table is missing, load it again with `bin/demo ingest --table
<raw_table> --wait` (the four raw tables are `raw_babtec_complaints`, `raw_opcua_component_states`, `raw_sap_operations` and
`raw_sap_production_orders`). For a leftover table, rebuild the model: `bin/demo dbt run --full-refresh --select <model>`.
For timeouts use one thread: `bin/demo dbt run --threads 1`.

## dbt tests fail { .ts data-component="dbt" }

**You see:** `bin/demo dbt test` lists tests as `FAIL`. *(not observed)*

**Cause.** The data breaks a rule, for example a duplicate or empty key.

**Fix.** Store the failing rows and look at them in the dbt test schema:

```bash
bin/demo dbt test --store-failures
```

Fix the source data, or add the clean-up in the model. The tests are declared in `01-dbt/models/*/schema.yml`.

## `bin/demo upload` dies with `RecursionError` { .ts data-component="cpd" }

**You see:**

```text
RecursionError: maximum recursion depth exceeded
```

inside `botocore/awsrequest.py`; even `head_bucket` fails the same way.

**Cause (2026-10-15).** `WXD_OBJECT_STORE_ENDPOINT` started with `http://`. The route is HTTPS only and answers `http` with a
302 to `https`; botocore follows the redirect forever.

**Fix.** The endpoint must start with `https://`. `prepare_env.py` now derives `https` itself, so a fresh `bin/demo env` fixes
an old `.env`.

## `bin/demo upload` cannot connect { .ts data-component="cpd" }

**You see:** "Connection refused", or the upload times out. *(not observed)*

**Cause.** When the object store endpoint is local, `upload` opens its own `oc port-forward` (setting
`WXD_OBJECT_STORE_AUTO_PORT_FORWARD`, default true). Another program may hold the port, or the network is down.

**Fix.** Find the process on the port named in your endpoint and stop it, then run `bin/demo upload` again. Upload skips files
that did not change, so repeating it is cheap.

## `bin/demo ingest` jobs fail { .ts data-component="spark" }

**You see:** the ingest job ends `FAILED`, or the raw tables do not appear in `dbt_lh_01_raw`. *(not observed)*

**Cause.** The CSV is not in the object store, or the CSV format is wrong, or the Spark engine is too small.

**Fix.**

```bash
bin/demo ingest --status
bin/demo upload
bin/demo ingest --table raw_sap_operations --wait
```

`ingest` skips a table that already has the right row count, so only the missing ones are loaded.

## Every Spark application on the Gluten engine ends FAILED { .ts data-component="spark" }

**You see:** every application ends `FAILED` with a generic message, return code 255 or none, and no log in the bucket.
Raw ingestion fails the same way, table by table.

```text
user_error: An error occurred while submitting or running your Spark application
```

**Cause (seen on this cluster).** watsonx.data offers two Spark engine types: `spark` (Java) and `gluten` (native, C++). The
JVM of the Gluten engine dies with `Type=Illegal instruction` (SIGILL) while it loads `libgluten.so`. The library needs a CPU
with AVX2, BMI2 and FMA (x86-64-v3). The workers here are Xeon E7-8880 v2 (Ivy Bridge), which has none of them. A new engine
changes nothing: it is the CPU. The line is only visible in the master pod log (`oc logs spark-master-deployment-<app id>`)
while the application runs, because the pods vanish soon after the failure; stream it with `oc logs -f`.

**Fix.** Create a Java engine and point `.env` at it (`WXD_SPARK_ENGINE_ID`, `WXD_SPARK_ENGINE_IDS` and the two endpoints;
`build_presto_json.py --spark --engine-id <engine-id>` rebuilds `spark_details.json`). Spark 4.0 works. To test a node for
Gluten, run:

```bash
grep -o -w -E 'avx2|bmi2|fma|avx512f' /proc/cpuinfo | sort -u
```

An empty answer means Gluten will crash there. Two more traps: the template demands `ae.spark.databand.access_token` (any
non-empty value passes when you have no Databand), and `POST /spark_engines` needs `type: gluten` together with
`origin: native`.

## Elasticsearch 9 will not start in Docker on Apple Silicon { .ts data-component="docker" }

**You see:** `om-elasticsearch` stays unhealthy.

```text
seccomp unavailable: CONFIG_SECCOMP not compiled into kernel
```

**Cause (2026-10-15).** A `platform: linux/amd64` pin in the compose file forces emulation on Apple Silicon.

**Fix.** There is no `platform:` pin for that service now ([Elasticsearch](https://www.elastic.co/docs/solutions/search) 9 ships an arm64 image). If the old amd64 image is
cached, remove it so the arm64 one is pulled. [Postgres](https://www.postgresql.org/docs/18/) 18 needs its volume mounted at `/var/lib/postgresql` (not `.../data`)
and cannot reuse a volume made by version 16, so recreate that volume.

## Docker services do not start, or a port is in use { .ts data-component="docker" }

**You see:** `bin/demo docker up` stops with a reason, or "port already in use" for 3002, 3003, 5020 or 8595. *(not observed)*

**Cause.** The container runtime is down or has no `compose` plugin, or another program holds the port. The Docker stage is
off by default in `run-all`.

**Fix.** Start Docker, OrbStack or `podman machine start`, then check it:

```bash
bin/demo status --require-runtime
bin/demo docker ps
bin/demo docker logs metabase
```

For a port conflict, stop the other program, or change the left number of the port mapping in `docker/docker-compose.yml`.
Every port is bound to 127.0.0.1 only. If Docker runs out of memory, give it 8 GB or more in its settings. To start from empty
volumes: `bin/demo docker down -v --yes` (this deletes the data in the volumes).

## Metabase shows "Database connection error" or "Connection failed" { .ts data-component="docker" }

**You see:** Metabase opens, but it cannot query Presto. The password still shows the placeholder `MetabasePass`.

**Cause.** The API key was rotated, or the sentinel password in the Metabase connection was never replaced. *(not observed)*

**Fix.**

```bash
bin/demo metabase-repair
bin/demo docker restart metabase
```

`metabase-repair` also restarts Metabase when the CA certificate is newer than the running container.

## OpenMetadata stays at "Migrating..." { .ts data-component="docker" }

**You see:** the OpenMetadata page shows "Migrating..." for minutes. *(not observed)*

**Cause.** First start. The one-off migration runs before the server answers.

**Fix.** Wait until the container `om-execute-migrate-all` has exited with code 0.

## `om-ingest` fails with "Pass 2 failed" { .ts data-component="docker" }

**You see:**

```text
Pass 2 failed
```

or no tables appear in OpenMetadata. *(not observed)*

**Cause.** `target/catalog.json` or `target/manifest.json` is missing or older than the manifest.

**Fix.**

```bash
bin/demo dbt docs generate
bin/demo om-ingest
```

## A query is very slow { .ts data-component="presto" }

**You see:** dbt models take more than five minutes, simple queries time out. *(not observed)*

**Cause.** Full table scans, or a Presto engine scaled to the minimum.

**Fix.** Run dbt with one thread (`bin/demo dbt run --threads 1`), add a date filter to the model while testing, or resize the
engine in the watsonx.data console (Infrastructure, Engines, the engine named by `WXD_PRESTO_ENGINE_ID`, Resize).

## Reset ends with "NOT clean" { .ts data-component="general" }

**You see:**

```text
NOT clean
```

at the end of `bin/demo reset`.

**Cause.** At least one object is left or could not be checked (login failed, a 5xx answer). Only a read that answered and
found nothing counts as clean. *(not observed)*

**Fix.** Read the verdict line, fix the cause, and run `bin/demo reset` again. See [Stop and clean up](cleanup.md).

## Python packages or `dbt` are missing { .ts data-component="general" }

**You see:** `bin/demo` reports that the virtual environment is missing, or pip fails with version conflicts. *(not observed)*

**Cause.** `.venv` was deleted or built with an old Python.

**Fix.** Build it again; `setup` picks the newest Python from 3.13 down to 3.10:

```bash
rm -rf .venv
bin/demo setup
```

**Still stuck?** Try these in order.

1. Read the log of the last run (`logs/latest.log`) and the dbt log (`logs/dbt.log` or `01-dbt/logs/dbt.log`, whichever exists).
2. For the command you ran, `bin/demo help <command>` lists its options and needs; see also the [command reference](reference/commands.md).
3. Open an issue at <https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc/issues> with the error text, the steps to repeat it, and the output of `bin/demo dbt debug`. Remove host names and keys first.

Product documentation: [OpenLineage](https://openlineage.io/docs/).

Next: [Stop and clean up](cleanup.md) when you are done, or back to the [Overview](index.md).
