---
name: ibmas-watsonxdata-rest-api
description: "The watsonx.data v3 REST API (/lakehouse/api/v3) for THIS project's Software/CPD deployment — NEVER the SaaS pattern. Use whenever asked 'is Presto/Spark/Milvus available', 'list engines', or to check/verify any watsonx.data engine or service via API instead of oc. Triggers on phrases like: 'list spark engines', 'is presto available', 'watsonxdata-v3', 'lakehouse api v3', 'milvus_services', 'AuthInstanceId', 'check engine status via API'."
---

# watsonx.data v3 REST API — Software (CPD), not SaaS

This project runs watsonx.data **Software** (on Cloud Pak for Data), never IBM Cloud
**SaaS**. The two use *different* base URLs and slightly different auth — never use the
SaaS pattern (`https://{region}.lakehouse.cloud.ibm.com/...` with a CRN) for this project.

Everything below was **live-verified against this cluster on 2026-08-20** with real
`curl` calls (not just read from docs) — re-verify tokens/ids if this drifts, but the
mechanics are proven.

## Keeping this file current — read before writing any API call

**Check here first. If the endpoint is missing, add it before moving on.**

An endpoint reverse-engineered from 400s and then not written down is paid for
again next session. Whenever you are about to call `/lakehouse/api/v3`:

1. **Search this file** for the path. Found → use it as written.
2. **Not here?** Write it, verify it live, then **add it below** before finishing
   the task — with the body shape, the response field you read, and the failure
   mode (especially any 2xx that silently does nothing).
3. **Behaves differently than documented here?** Correct the entry.

The working implementation of every endpoint below is
`scripts/mcp/watsonxdata-validator-mcp.py` (33 tools) — import it rather than
re-deriving a call. Governance/IKC endpoints belong in the `ikc-rest-api` skill
instead.

## Base URL (Software)

```
https://{WXD_CPD_HOST}/lakehouse/api/v3/{method}
```
IBM's official docs (`cloud.ibm.com/docs/apis/watsonxdata-v3#endpoint-url-software`) show
the pattern as `/lakehouse/api/v3/{instance_id}/{method}` — **empirically, the
`{instance_id}` path segment is optional** on this cluster; both
`/lakehouse/api/v3/presto_engines` and `/lakehouse/api/v3/{instance_id}/presto_engines`
return identical `200` results, as long as the instance header below is present. Prefer
the shorter form (without the path segment) to match this project's existing scripts.

## Required headers

| Header | Value | Notes |
|---|---|---|
| `Authorization` | `Bearer {WXD_SPARK_BEARER_TOKEN}` | Obtained from `WXD_CPD_AUTH_URL` (`/icp4d-api/v1/authorize`) via `python scripts/setup/get_token.py --export`, ~12h TTL. `ZenApiKey base64(username:api_key)` is IBM's documented alternative (see "Authentication software" on the API docs) — this project's `scripts/spark/submit_job.py` already falls back to it via `_derived_zen_api_key()` when a bearer token isn't set. |
| Instance context (**required, either name**) | `WXD_INSTANCE_ID` | Confirmed live: **both `AuthInstanceId` (the canonical name per the v3 spec) and `LhInstanceId` (this project's existing header name, and CPD's legacy alias) work identically** on this cluster. Omitting both → `400`/`401` depending on the endpoint (`presto_engines` 400s with a JWT-validation error; `spark_engines/.../applications` 401s). Existing scripts already send `LhInstanceId` — no change needed there, but when writing new calls either name is fine; use `AuthInstanceId` if you want to match the official spec wording. |

```bash
source .env
curl -s --cacert "$WXD_SSL_VERIFY" \
  -H "Authorization: Bearer $WXD_SPARK_BEARER_TOKEN" \
  -H "AuthInstanceId: $WXD_INSTANCE_ID" \
  "https://$WXD_CPD_HOST/lakehouse/api/v3/presto_engines"
```

## Verified endpoint map (per engine/service type)

| Type | List (GET) | Get one | Status field | Live result on this cluster |
|---|---|---|---|---|
| Presto | `/presto_engines` → `{"presto_engines":[…]}` | `/presto_engines/{id}` | `status` in list response (`RUNNING`) | ids drift on re-provision (seen: `presto653`, then `presto83` on 2026-10-16) — trust `.env`'s `WXD_PRESTO_ENGINE_ID`, discovered by `bin/demo setup` |
| Spark | `/spark_engines` → `{"spark_engines":[…]}` | `/spark_engines/{id}` | `status` in list response (compared lower-case: `running`) | ids drift too (seen: `spark588`, then `spark27`). Always trust the live API / `.env`'s `WXD_SPARK_ENGINE_ID`; no script carries a default id. Spark has **no** `wxdengine` CR — API-only |
| Milvus | `/milvus_services` | `/milvus_services/{id}` | in list response | present, matches `wxdengine` CR `lakehouse-milvus408` |
| Db2 | `/db2_engines` | — | — | empty (`[]`) — none configured |
| Netezza | `/netezza_engines` | — | — | empty |
| Prestissimo | `/prestissimo_engines` | — | — | empty |
| Generic/other | `/other_engines` | — | — | empty — **not** where Milvus lives, despite the name |

**OpenSearch has no `/lakehouse/api/v3` surface at all** — `GET /services` 404s
("not found in the supported APIs list"), and no `opensearch_*`/`services` method exists
in the v3 reference. OpenSearch on this cluster is managed purely at the OpenShift CRD
level (`clusters.opensearch.cloudpackopen.ibm.com`) — check it via `oc`, not this API
(see `ibmas-watsonxdata-engine-control`).

**List fields read** (`scripts/setup/build_presto_json.py`): engine `id`, `display_name`, `status`,
`external_host_name` (the engine's apps route, port 443). `GET /presto_engines/{id}` additionally returns
`host_name` (the in-cluster Service) and `port` (internal TLS port 8443, not the route's 443) —
`provision_cpd_catalog.py` reads these for the Data Source Definition.

## Discovering the instance and engines (what `bin/demo setup` does)

Verified 2026-10-16: the generated `instance_details.json` equals the UI export field for field.

```
GET /zen-data/v3/service_instances?fetch_all_instances=true         (no AuthInstanceId)
    → {"service_instances":[{"id","display_name","namespace","addon_type",…}]}
```
Keep only `addon_type == "watsonx-data"` — the same list carries `spark` (an internal profiling
runtime, **not** a lakehouse Spark engine), `volumes`, `datastage`, … instances. Spark engines come
from `/lakehouse/api/v3/spark_engines`. `WXD_INSTANCE_ID` is this `id`. Fallback when the API is down:
`oc get wxd -A` → `status.lhServiceInstanceId` (or the `icpdsupport/serviceInstanceId` annotation).

```
GET /lakehouse/api/v3/presto_engines     header AuthInstanceId: <instance id>
GET /lakehouse/api/v3/spark_engines      header AuthInstanceId: <instance id>
```
A wrong or missing instance id is not a clean 404: `presto_engines` answers **400** (JWT validation) when the
header is absent and **403** for a made-up id, so treat 400/401/403/404 all as "instance id rejected".

### Instance probe (`scripts/setup/get_token.py::validate_instance`)

| Call | Answer | Meaning |
|---|---|---|
| `GET /zen-data/v3/service_instances/{id}` | **200** + `service_instance.addon_type == "watsonx-data"` | the instance exists (`display_name` in the body) |
| same | **404** `record_not_found` | stale `WXD_INSTANCE_ID` — re-run `bin/demo setup` |
| same | 401/403 | token valid, user may not see the instance |
| same | 200 but another `addon_type` | the id belongs to a different service |
| `GET /lakehouse/api/v3/presto_engines` + `AuthInstanceId` | **200** | this user can use the instance (also check `WXD_PRESTO_ENGINE_ID` is in the list) |
| same | 400/401/403/404 | instance id rejected — not "rotate the key" |

`GET /lakehouse/api/v2/lhinstances/{id}` answers **502** on every call on this CPD 5.3 build and validates
nothing; do not use it. A 5xx or no answer from the probes is tolerated with a warning, not proof of a bad id.

## Spark application sub-resource (used by `scripts/spark/submit_job.py`)

```
GET    /spark_engines/{id}/applications              # list
POST   /spark_engines/{id}/applications               # submit
GET    /spark_engines/{engine_id}/applications/{id}   # one app's status
DELETE /spark_engines/{engine_id}/applications/{id}   # stop a running app
```
Confirmed live: `GET /spark_engines/{WXD_SPARK_ENGINE_ID}/applications` → `200`,
`{"applications":[],"limit":500,...}` with either `LhInstanceId` or `AuthInstanceId`.

### Monitoring contracts (verified 4 November 2026, Spark 4.0, `reserved_capacity`)

Used by `scripts/spark/monitor/server.py` (`bin/demo spark monitor`). Auth that worked:
`Authorization: ZenApiKey base64(cpadmin:WXD_API_KEY)` + `LhInstanceId`.

- **List row**: `id` (engine app id, a UUID), `spark_application_id` (`app-<uuid>-<ts>`),
  `spark_application_name`, `state` (`RUNNING`/`FINISHED`/`FAILED`/…), `creation_time`, `start_time`,
  `finish_time` **or** `failed_time`; `wxd_application_ui_endpoint` only while running. Time format is
  `"Wednesday 04 November 2026 11:55:25.686+0000"` (`%A %d %B %Y %H:%M:%S.%f%z`). A failed app has no
  `finish_time` — read `failed_time`.
- **Filter**: `GET …/applications?state=RUNNING` works.
- **Detail** `GET …/applications/{id}` adds `return_code`, `deploy_mode`, `state_details[]` (failed only,
  e.g. `{"type":"user_error",…}`) and `application_details.{application,arguments,conf}`. The script is
  `application_details.application` (an `s3a://` path). **`conf` carries
  `spark.openlineage.transport.auth.apiKey` in clear text — redact before showing or logging.**
- **Spark UI proxy** (RUNNING only):
  `GET /lakehouse/api/v3/{instance_id}/spark_engines/{engine}/applications/{engine_app_id}/ui/api/v1/applications/{spark_application_id}/{jobs|stages|allexecutors|executors|sql|environment|storage/rdd}`
  and `…/ui/api/v1/version` — the Spark REST API (`/api/v1/applications/{appId}/jobs` etc.) behind the CPD
  proxy. Note the **instance id is in the path** here, unlike the engine API. For a FINISHED app it answers
  `404 {"exception":"Application with given id does not exist."}`; `…/history_server/ui/…` answers 404
  "history server has not started" until `POST …/history_server` `{}` ran.
- No OpenShift route exposes Spark (`oc get route -A | grep spark` is empty); pods are
  `spark-master-deployment-<id>` / `spark-worker-deployment-<id>` in the instance namespace, labelled
  `icpdsupport/sparkEngineId=<engine>` and `job_id=<engine app id>`.

## Safety tiering for this skill

- **Auto-run**: any `GET` against these endpoints — pure read, no side effects, this is
  the fastest way to answer "is X available/healthy" without `oc`.
- **Confirm first, always**: any `POST`/`PATCH`/`DELETE` against `*_engines`/`*_services`
  (creating, resizing, pausing/resuming, or deleting an engine) — same tiering as the
  CRD-level equivalents in `ibmas-watsonxdata-engine-control`.
- **Never print the resolved `Authorization`/bearer-token value** in any command output —
  interpolate it inside a script via `$WXD_SPARK_BEARER_TOKEN`, never `echo` it, and never
  pass `-v`/`--trace` on `curl` calls that carry it.


---

## Contracts verified 4 September 2026

Found by 400s while building the lakehouse MCP server. Each one imports clean
and fails silently if you guess the field names.

### Statements must be polled or they never run

`POST /v1/statement?engine_id=…` answers **200 with state `QUEUED`** immediately.
The statement only executes while a client keeps following `nextUri`; returning
on the first response reports success for work that never happened — an INSERT
into a non-existent schema returns `{"status": "success"}`.

```
POST /v1/statement?engine_id=…
  {"source":"wxd-sql","catalog":…,"schema":…,"sqlQuery":…,
   "prepared_statement":"","session":""}
then, until stats.state is FINISHED or FAILED:
  {"source":"wxd-sql","catalog":…,"schema":…,"nextUri": <previous nextUri>}
```

### Schema and column DDL take `name`, not the obvious field

| Call | Body | Rejected |
|---|---|---|
| `POST /catalogs/{cat}/schemas?engine_id=` | `{"name", "custom_path"}` | `catalog_id`, `schema_name` |
| `PATCH …/tables/{t}?engine_id=` | `{"name": new}` | `new_table_name` |
| `PATCH …/tables/{t}/columns/{c}?engine_id=` | `{"name": new}` | `new_column_name` |
| `POST …/tables/{t}/columns?engine_id=` | `{"columns":[{"name","type"}]}` | `column_name`, `data_type` |

`custom_path` is **required** on schema create and must be bucket-relative — the
validation pattern `^[^"\[{():;'$^+?*@}>]+$` rejects the `:` in `s3a://`.

### A bodyless POST to the history server is a 500

```
POST /spark_engines/{id}/history_server   (no body)  → 500 No content to map due to end-of-input
POST /spark_engines/{id}/history_server   {}         → 200 {"state": "starting"}
```

Every field is optional; the body is not.

### The real error is in `exception`, not `message`

A 400 body carries `message: "Bad Request"` and the useful text in `exception`
(`validation failure list: … unknown field "schema_name"`). Read `exception`
first, then `errors[0].message`, then `message`.

### Not available on this deployment

`GET /ingestion_jobs?engine_id=…` → `400 Spark ingestion error. No application
endpoint is passed in.` for every engine id, with or without an
`application_endpoint` parameter. Native ingestion needs a Spark engine
registered as the ingestion engine, which this cluster does not have.
`GET /ingestion_jobs/{id}` reaches its endpoint correctly (unknown id →
`400 sql: no rows in result set`), so auth and path are fine — only the list is
gated. Ingestion here runs through `cpdctl` instead.

---

## Spark engine create / delete / catalog association (verified 3 December 2026, CPD 5.3)

All three answer with the field names below and nothing else; the IBM API docs body
(`engine_display_name`, a `bucket` in `engine_home`) is rejected.

```
POST /spark_engines   header AuthInstanceId
  Java engine:    {"display_name": "...", "type": "spark", "configuration":
                    {"engine_home": {"volume_name": "...", "volume_storage_size": "10Gi",
                                     "volume_storage_class": "managed-nfs-storage"},
                     "default_version": "4.0"}}                          → 202 {"id": "spark915", ...}
  Gluten engine:  {"display_name": "...", "origin": "native", "type": "gluten", "configuration":
                    {"engine_home": {...same...}, "default_version": "3.5"}}   → 202
```

- `type: "spark"` without a `configuration` object → `400 Invalid Payload`. `type: "gluten"` without
  `origin: "native"` → `400 Only native spark engine is supported`. `engine_sub_type` is read-only
  (response shows `cpp` for gluten, `java` for spark) and is rejected as an input field.
- Versions: spark `3.4 | 3.5 | 4.0`; gluten also lists all three but the template used was `gluten-3.5-cp4d-wxd-template`.
- `engine_home` needs all three `volume_*` keys (`volume_name`, `volume_storage_size`, `volume_storage_class`);
  a `bucket` key is rejected. Each engine gets its own PVC `volumes-<volume_name>-pvc`.
- `DELETE /spark_engines/{id}` → `204`; the id disappears from the list within seconds.
- A new engine has no catalogs: `POST /spark_engines/{id}/catalogs {"catalog_names": ["iceberg_data"]}`
  (a **list**, key `catalog_names`) → `201`. `POST /catalogs/{cat}/engines` is a 404.
- A Gluten application submitted without `ae.spark.databand.access_token` fails at once with
  `application_config_error: ae.spark.databand.access_token is a mandatory configuration`; any non-empty
  value passes when there is no Databand integration. The Java template does not ask for it.
- **Gluten needs AVX2.** `libgluten.so` dies with `SIGILL` (`Type=Illegal instruction`, in the protobuf
  static initialiser) on Xeon E7-8880 v2 workers (AVX only, no AVX2/BMI2/FMA). The engine comes up
  `running`, the application goes `STARTING` then `FAILED` with a generic `user_error`; the real cause is only in
  the master pod log. Use a Java engine on such nodes.
- Application states: `ACCEPTED → STARTING → RUNNING → FINISHED | FAILED`. The master/worker pods and their logs
  vanish shortly after a failure, so stream `oc logs -f` while the application runs.

## Configurations page switches (verified 4 December 2026, CPD 5.3; `bin/demo features`)

The UI page `/watsonx-data/#/configurations?instanceId=<id>` makes these calls (`/lakehouse/api/v3`, header
`AuthInstanceId`); captured by driving the page and aborting the mutating requests.

| Switch | Call | Notes |
|---|---|---|
| Semantic layer: **Add registration** (used by `bin/demo features enable --only semantic`) | `POST /sal_integration` `{"trial_plan":false,"apikey":"<zen key>","engine_id":"presto15"}` | Do NOT send `storage_type`: `assetfiles` is rejected `400 storage_type in body should be one of [bmcos_object_storage]`. The state is async: `GET /sal_integration` → `status` `active`, `failure` (with `errors[]`) or `missing` (no registration). A `failure` entry still blocks a new POST (`SAL0052E already exists`): `DELETE` it first. **A registration after a removal fails** with `SAL0050E/SAL0002E ... cascade_delete/<category> -> 403 WKCBG1025E` because each registration leaves a catalog `SAL integration <instance>` (hidden from `GET /v2/catalogs`; the failure text names it as `catalog <uuid>`) that the next one cannot clean (`cascade_delete` is denied even for cpadmin). Fix: `DELETE /v2/catalogs/<uuid>` (204), `DELETE /sal_integration`, register again → `active`. |
| Semantic layer: **Remove registration** | `DELETE /sal_integration` → 204 | also clears a `failure` entry |
| Manta lineage: **Disable** / **Enable** | `PATCH /integrations/manta563` `{"state":"inactive"}` / `{"state":"active"}` → 200 | events and graph stay. The page also fires a harmless `POST /query?engine_id=..` against `wxd-system` |
| OpenTelemetry | `POST /otel/test_connection` (`tool_type`), `POST /otel/tools` (`type`), `POST`/`PATCH /otel/diagnostics`, `DELETE /otel/tools/{id}`, `GET /otel/collector_status` | the operator restarts the Presto engine in both directions (minutes); metrics tool endpoint must be a remote-write URL |
