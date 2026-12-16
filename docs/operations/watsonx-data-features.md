# watsonx.data switches: semantic layer, OpenTelemetry and Manta lineage

`bin/demo features` turns the **Semantic layer integration**, **OpenTelemetry** and **IBM [Manta](https://www.ibm.com/docs/en/manta-data-lineage) Data lineage** tiles of the [watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata) page
**Configurations** on and off, and reports their state. It calls the same REST API the page calls. Host, instance id,
engine, API key and cluster login all come from `.env`, so nothing is typed or copied by hand.

The settings used on this page live in `.env`; the complete file is in the [Full .env example](../configure.md#full-env-example).

```bash
bin/demo features                                  # status: ON / OFF / PENDING per switch (read-only)
bin/demo features status --json                    # + detail: tools, collector, series, newest sample age
bin/demo features enable                           # all three, idempotent
bin/demo features disable --only lineage           # asks you to type DISABLE (--yes skips)
bin/demo features enable --only otel --dry-run     # print what would happen, change nothing
```

Open the page to compare: `https://<WXD_CPD_HOST>/watsonx-data/#/configurations?instanceId=<WXD_INSTANCE_ID>`.
The command is not part of `bin/demo run-all`. `status` and `--dry-run` take no run lock and change nothing.

## What each switch does

| Switch (`--only`) | UI tile | Enable | Disable |
|---|---|---|---|
| `semantic` | Semantic layer integration | `POST /sal_integration` with the Zen API key and Presto engine from `.env` (what the page asks for), polled to `active`; a leftover hidden catalog is deleted and the call repeated once (see below) | `DELETE /sal_integration` (the page's **Remove registration**) and its category |
| `otel` | OpenTelemetry | one small Prometheus in its own namespace `lakehouse-otel`, `POST /otel/tools`, metrics diagnostic associated; the operator restarts the Presto engine with a collector sidecar | diagnostic off, tool deleted, namespace removed (only with our owner label); the engine restarts again |
| `lineage` | IBM Manta Data lineage | `PATCH /integrations/manta563 {"state":"active"}`, then checks the scanner worker and repairs its broker queue; `--resend` sends dbt / Spark / Kafka lineage again | `PATCH /integrations/manta563 {"state":"inactive"}` (the page's **Disable**) |

## OpenTelemetry: the whole chain, and how it is validated

OpenTelemetry in watsonx.data only sends data to a tool (Prometheus, Instana, Cortex). This cluster has none, so
`enable` builds the receiver as well:

1. applies `docker/ocp/05-otel-prometheus.yaml` into the namespace `lakehouse-otel` (owner label; a namespace of
   that name without our label is never touched) and waits for the rollout;
2. `POST /otel/test_connection`, then `POST /otel/tools` (type `prometheus`, remote-write URL
   `http://prometheus.lakehouse-otel.svc.cluster.local:9090/api/v1/write`);
3. associates the metrics diagnostic (`POST /otel/diagnostics`);
4. the operator rewrites the collector config and restarts the Presto engine with a collector sidecar (minutes;
   the page shows the engine as RESTARTING meanwhile);
5. validates: `/otel/collector_status` is `running`, **and** the Prometheus (queried inside its pod) holds
   `presto-jmx-<instance>` series **and** their newest sample is under 3 minutes old. `enable` fails otherwise.

`status` shows ON only when that last proof holds; while the engine restarts it shows PENDING.
Verified 2026-12-04: 827 Presto series, newest sample about 40 s old, metrics such as
`watsonx_data_presto_query_manager_completed_queries_five_minute_count` with the labels `ClusterName`,
`Instanceid`, `PodName`.

### Screenshots (verified toggle, 2026-12-04)

| Off | On |
|---|---|
| ![OpenTelemetry without diagnostics](../assets/features/otel-off.png) | ![OpenTelemetry running with the Prometheus tool](../assets/features/otel-on.png) |

## IBM Manta Data lineage

Disabling does not delete anything: the events and the graph stay and show again after `enable` (no API deletes
lineage events; `bin/demo reset` clears them).

| Off | On |
|---|---|
| ![Manta lineage disabled, Enable button](../assets/features/manta-off.png) | ![Manta lineage enabled, Disable button](../assets/features/manta-on.png) |

### Configurations overview

| Manta disabled | Both on |
|---|---|
| ![Configurations with IBM Manta Data lineage Disabled](../assets/features/overview-off.png) | ![Configurations with both tiles on](../assets/features/overview-on.png) |

## Semantic layer integration

In the UI you enter a Zen API key and pick a Presto engine; `enable` sends the same call with both taken from
`.env` (`POST /sal_integration {"trial_plan":false,"apikey":...,"engine_id":...}`; never send `storage_type`).
It waits for the engine to be RUNNING, then polls `GET /sal_integration` until `status` is `active`. It registers
only; it creates no enrichment and no glossary.

**Why the API used to fail while the UI worked:** every registration creates a catalog `SAL integration <instance>`
and a category `SAL_<instance>_<timestamp>`. After **Remove registration** that catalog stays, hidden from
`GET /v2/catalogs`. The next registration then tries `POST /v3/governance_artifact_types/cascade_delete/<category>`
to clean up and gets `403 WKCBG1025E`, even for `<cpd-admin-user>` with every role permission, so it ends in
`status: failure` (`SAL0050E` / `SAL0002E`). The failure text names the leftover as `catalog <uuid>`.

`enable` therefore handles it: on a `failure` it reads the catalog id from the error text, deletes that catalog
(`DELETE /v2/catalogs/<uuid>`, only when its name is exactly `SAL integration <instance>`) and its category, clears
the failed entry (`DELETE /sal_integration`) and registers once more. That is why the first `enable` after a
`disable` logs one WARN about a failed attempt before it ends `active`. Verified with three disable/enable rounds on
2026-12-04.

| Off | On |
|---|---|
| ![Semantic layer without registration](../assets/features/semantic-off.png) | ![Semantic layer registered](../assets/features/semantic-on.png) |

## Things that went wrong on the way

- The Presto engine shows **RESTARTING** for minutes after the OpenTelemetry switch, in both directions.
- The UI's own Manta **Disable** also fires a harmless `POST /query` against the `wxd-system` source; it is not
  part of the switch.
- After the first login the page may show "Access denied ... /v3/null/preauth": the redirect dropped
  `instanceId`. Open the Configurations URL again with the instance id.

## Where the code is

`scripts/ops/features.py` (state in `.state/features.json`), wrapper `cmd_features` in `scripts/cli/tools.sh`,
usage text in `scripts/cli/help.sh` (`bin/demo help features`). Endpoint notes:
`.claude/skills/ibmas-watsonxdata-rest-api/SKILL.md`.

Product documentation: [Apache Spark](https://spark.apache.org/docs/latest/), [dbt](https://docs.getdbt.com/), [Apache Kafka](https://kafka.apache.org/documentation/).
