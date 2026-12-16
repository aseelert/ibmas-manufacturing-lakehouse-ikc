# Known issues

Problems hit while running this project against the CPD 5.3 cluster, with the
cause, the fix, and whether the repo already guards against it. Newest first.
Anything not re-verified is marked **[unverified]**.

## 2026-12-03

### Lineage events are accepted (HTTP 201) but never reach the graph: the scanner worker crash-loops on RabbitMQ

`POST /gov_lineage/v2/lineage_events/openlineage` answered 201 for every event (dbt 26, the Spark relay 298 and
more) and `.state/lineage.json` said `manta: ok`, yet `search_lineage_assets` returned 0 assets and
`GET /gov_lineage/v2/scan_executions` was empty.

- **Cause**: the `lineage-scanner-worker` pod was restarting every ~8 minutes (34 restarts in 4 h, exit 137, liveness
  probe 500, readiness 0/1). Its log: `Cannot get a message from queue 'scan_work_item_guarded_queue' ... timeout`
  (`ShutdownSignalException ... reply-code=541`). That queue is a RabbitMQ **quorum queue** with members
  `ha-1, ha-2` only; `rabbitmq-ha-2` had been OOM-killed 9 times (quorum_ets 1.4 GB of a 4 Gi limit, Raft log
  recovery), so only ONE of two members was online: no quorum, every `basic.get` times out, the worker shuts itself
  down. Events sit in the scanner-service database queue and are never processed.
- **Symptom to look for**: `oc get pods | grep lineage-scanner-worker` shows `0/1` or a high restart count while the
  event POSTs still answer 201.
- **Fix (done 2026-12-03)**: the queue was EMPTY, so it was deleted and the worker restarted
  (`rabbitmqctl delete_queue scan_work_item_guarded_queue`, then `oc rollout restart deploy/lineage-scanner-worker`);
  the worker re-declares it with all three replicas. Restarting rabbitmq pods alone did not bring the replica back.
  `rabbitmq-queues add_member` fails with `noproc` while quorum is lost. A queue that still holds messages must not
  be deleted this way. After the repair the events must be sent AGAIN (they were consumed as "no worker" and the
  relay manifest records them as sent): `bin/demo features enable --only lineage --resend` does the check, the repair of
  an empty queue, the re-send (dbt, Spark relay, Kafka relay with a cleared manifest) and the read-back per use case.
- **Result**: graph nodes dbt_lh 30, spark_lh 49, kafka_lh 50; each project asset has a catalog entity, but it is not
  yet joined to the graph's Table node (`project_assignments: []`); see `docs/governance/lineage-options.md`.
- **Root cause not removed**: `rabbitmq-ha-2` can still be OOM-killed (limit 4 Gi, 92% full volume). Not changed here.

### The Gluten (native) Spark engine crashes on these workers: use a Java engine

watsonx.data offers two Spark engine types: `spark` (Java/JVM, `engine_sub_type: java`) and `gluten`
(native C++/Velox, `engine_sub_type: cpp`). **On this cluster only the Java engine works.**

- **Symptom**: every application on the Gluten engine ends `FAILED` with a generic
  `user_error: An error occurred while submitting or running your Spark application`, return code 255
  or none, and no log in the bucket. Raw ingestion (`bin/demo ingest`) fails the same way, table by table.
- **Cause**: the JVM dies with `Type=Illegal instruction` (SIGILL) while it loads `libgluten.so`, in the
  protobuf static initialiser. The library is built for x86-64-v3 (AVX2, BMI2, FMA). The workers here are
  Xeon E7-8880 **v2** (Ivy Bridge): AVX, but no AVX2, no BMI2, no FMA and no AVX-512, i.e. only x86-64-v2.
  Recreating the engine changes nothing; it is the CPU, not the engine. Reproduced on two engines
  (`spark10`, then a freshly created `spark786`) with the same crash.
- **Only visible in the master pod log** (`oc logs spark-master-deployment-<app id>`), and only while the
  application runs: the pods vanish shortly after the failure. Stream the log (`oc logs -f`) to catch it.
- **Fix**: create a Java engine and point `.env` at it (`WXD_SPARK_ENGINE_ID`, `WXD_SPARK_ENGINE_IDS`, the
  two endpoints; `build_presto_json.py --spark --engine-id <id>` rebuilds `spark_details.json`). Spark 4.0
  works. The API contract for creating one is in
  `.claude/skills/ibmas-watsonxdata-rest-api/SKILL.md` (Spark engine create / delete / catalog association).
- **Gluten becomes usable** on workers with AVX2 (Haswell / x86-64-v3 or newer). Check a node with
  `grep -o -w -E 'avx2|bmi2|fma|avx512f' /proc/cpuinfo | sort -u` (an empty answer means it will crash).
- Other Gluten traps seen: the template demands `ae.spark.databand.access_token` (any non-empty value passes
  when no Databand integration exists), and `POST /spark_engines` needs `type: gluten` together with
  `origin: native`.

## 2026-10-16

### Global search returns nothing, then 502, after restarting `wkc-search`

| | |
|---|---|
| **Symptom** | `POST /v3/search` answers 200 with **0 rows for every type**, although the direct APIs (`GET /v3/glossary_terms`, `/v3/data_classes`, `/v3/classifications`) list every artifact as `PUBLISHED`. The catalog stage then fails: the governance categories are "not found" (it looks them up through search) and the enrichment create answers HTTP 400. |
| **First suspect, wrong** | Index lag. The documents *were* in the OpenSearch `wkc` index; pods, RabbitMQ queues and OpenSearch were all healthy. |
| **What broke it** | After `oc rollout restart deploy/wkc-search` the new pod never became ready: `Initialization Failed. Application will not start`, heartbeat `503 Service Unavailable due to initialization failure`. |
| **Root cause** | The restarted pod used a newer index template (**10 shards, 2 replicas**), but the existing indices (`wkc`, `semantic`, `vector`, `sal_metadata_vector`, `system_metadata_vector_store`) had **3 shards, 0 replicas**. Shard count and the `index.analysis.*` settings are non-dynamic, so OpenSearch refuses the in-place update (`illegal_argument_exception: Can't update non dynamic settings`) and the service gives up, one index at a time. The deployment had probably been reconfigured earlier; the old pod kept running on the old values until the restart. **[unverified: what changed the template]** |
| **Fix used** | Delete the old-shaped indices and recycle the pod so it recreates them from its template, then let the content repopulate: `DELETE /<index>` on `system_metadata_vector_store`, `semantic`, `vector`, `sal_metadata_vector`, `wkc`; `oc delete pod <wkc-search pod>`. Re-run `bin/demo run-all --from governance` to republish the artifacts. Fine on a demo cluster, **destroys search content for every tenant on a shared one**. |
| **Result** | Search service healthy (`status: ok`), indices created, governance content visible in the UI again. |
| **Avoid** | Do not restart `wkc-search` "to clear a cache" without first comparing the deployment's index settings with the live indices (`GET _cat/indices?h=index,pri,rep`). There is a cluster snapshot cronjob (`elasticsearch-master-snapshot-cronjob`) to fall back on. |
| **Not done** | The asset reindex job (`oc create job --from=cronjob/catalog-api-asset-sync-cronjob`, runs `catalog_api_reindex.sh`) was blocked by the agent's permission gate. Run it by hand if catalog assets are missing from search. |

Repo guard: `provision_ikc.py` now verifies publication through the direct
artifact APIs and only *warns* when the search index disagrees. Types with no
direct list (rules) are warned about, not failed, while the index is behind.

### Credentials 401 although `.env` looked complete

`WXD_CPD_PASSWORD` and `WXD_API_KEY` in `.env` had drifted from the working pair
(`/icp4d-api/v1/authorize` answered 401). `bin/demo setup` keeps an existing key
and does not notice a stale password. The sibling project's pair was valid on
the same host. **Fix:** copy the two values, then `bin/demo setup --overwrite`.
`bin/demo preflight --doctor` now reports it.

### The CPD connection JSON was stale

`watsonx_data/instance_details.json` still named the old engine (`presto653`) and
instance id while `.env` held the live ones. `preflight --doctor` flags it. The
file is a watsonx.data UI export, so the fix is to re-export it or copy the
current one.

## 2026-10-15

### Object-store upload dies with `RecursionError` in botocore

**Symptom:** `bin/demo upload` fails with `RecursionError: maximum recursion depth
exceeded` inside `botocore/awsrequest.py`; even `head_bucket` fails the same way.
**Cause:** `WXD_OBJECT_STORE_ENDPOINT` was `http://ibm-lh-minio-route-…`. The
route is HTTPS-only and answers `http` with a `302` to `https`; botocore follows
the redirect forever. **Fix:** the endpoint must be `https://…`. `prepare_env.py`
now derives `https`.

### Elasticsearch 9.x will not start under amd64 emulation

**Symptom:** `om-elasticsearch` unhealthy; log says `seccomp unavailable:
CONFIG_SECCOMP not compiled into kernel`. **Cause:** `platform: linux/amd64` in
the compose file forces emulation on Apple Silicon. **Fix:** no `platform:` pin
for that service (ES 9 ships arm64); remove the cached amd64 image so the arm64
one is pulled. Postgres 18 also needs the volume mounted at
`/var/lib/postgresql` (not `…/data`) and cannot reuse a 16 volume.

### `bin/demo setup` exits silently right after the banner

`_env_fp` in `scripts/cli/setup.sh` ran `grep` for a key that is not in `.env`;
under `set -eo pipefail` the exit status 1 ended the command with no message.
Fixed by tolerating an absent key.

### Catalog names no longer follow `DEMO_NAME`

CPD object names now come from `WXD_CPD_*` (defaults `ibmas-dlh-medallion-*`).
`bin/demo setup` used to write `WXD_CPD_PROJECT=<DEMO_NAME>` into `.env`, which
would override them; it now keeps an existing value or uses the defaults. Objects
created under the old `<DEMO_NAME> - …` names are **not** renamed; the
provisioner adopts by name, so the next `bin/demo catalog` creates new ones.
