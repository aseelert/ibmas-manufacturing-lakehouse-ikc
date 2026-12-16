# Kafka streaming add-on (optional)

The third use case, next to [dbt](https://docs.getdbt.com/) and [Spark](https://spark.apache.org/docs/latest/): a **shift-left** track with **no raw layer**. Rows are
produced to [Kafka](https://kafka.apache.org/documentation/) and a [Kafka Connect](https://iceberg.apache.org/docs/latest/kafka-connect/) [Iceberg](https://iceberg.apache.org/docs/latest/) sink writes them **directly into the [watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata)
metastore (MDS) Iceberg REST catalog** as the Kafka **bronze** layer. A Spark job then merges
bronze into silver and gold. Nothing here runs in `run-all`, and it shares no schema with the dbt
or Spark tracks.

!!! note "Verification status"
    Verified live (2026-11-04): `bin/demo kafka down -v --yes` then `bin/demo kafka run` lands all four
    `kafka_lh_02_bronze.bronze_*` tables in Iceberg and `bin/demo kafka verify` reports them identical
    to the [cpdctl](https://github.com/IBM/cpdctl) raw tables (5,552 / 66,496 / 2,329 / 1,000 rows). The Spark merge to silver and gold
    is not part of that run.

    The add-on lives in `03-kafka/` (next to `01-dbt/` and `02-spark/`): compose file, scripts,
    schemas and the Connect plugin directory.

## The three use cases

| Use case | Raw | Bronze | Silver | Gold | Built by |
|---|---|---|---|---|---|
| dbt | `dbt_lh_01_raw` | `dbt_lh_02_bronze` | `dbt_lh_03_silver` | `dbt_lh_04_gold` | `bin/demo ingest` (cpdctl) then `bin/demo dbt` (+ OpenLineage) |
| Spark | `spark_lh_01_raw` | `spark_lh_02_bronze` | `spark_lh_03_silver` | `spark_lh_04_gold` | `bin/demo ingest --target spark` then `bin/demo spark submit` (raw to gold, same logic as dbt) |
| Kafka | none | `kafka_lh_02_bronze` | `kafka_lh_03_silver` | `kafka_lh_04_gold` | Connect sink writes bronze, `bin/demo spark submit --mode merge` builds silver and gold |

dbt and Spark each load their own raw from the same uploaded CSVs (`bin/demo upload`), so either
can be demoed on its own. Table names are identical in every schema of a layer
(`bronze_sap_production_orders`, ...).

## Architecture

--8<-- "docs/snippets/kafka-flow.html"

Tables written by Connect: `bronze_sap_production_orders`, `bronze_sap_operations`,
`bronze_babtec_complaints`, `bronze_opcua_component_states`. They hold the source columns with the
same names and types as the cpdctl raw tables (`TABLE_SCHEMAS` in `scripts/ingest/cpdctl_ingest.py`
is the one definition for both paths) plus a `_kafka_metadata` struct (topic, partition, offset,
timestamp). The sink does **not** write the dbt audit columns (`_ingested_at`, `_source_file`,
`_ingest_batch_id`); the merge job derives them in memory.

## Duplicates and the merge

The sink is **append-only**, so bronze can hold duplicates (a replayed CSV, a connector restart).
`merge_medallion.py` never rewrites bronze. It reads the bronze snapshots added since its watermark
(`merge_state`, kept in the silver schema), keeps the row with the highest `_kafka_metadata.offset`
per business key, and runs `MERGE INTO` silver, then gold. `--full-refresh` ignores the watermark
and re-merges all of bronze (idempotent).

## Why direct MDS REST, not a local fixture plus register_table

An earlier design wrote Iceberg files through a local REST catalog fixture and then registered them
into watsonx.data with `register_table`. That keeps two catalogs: the fixture's metadata pointer and
the one Presto sees, and they drift (every new snapshot needs a re-register). Writing straight to
the MDS REST catalog means **one catalog of record**: Presto, [IKC](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog) metadata import, lineage and
Connect all see the same table, snapshots are visible as soon as Connect commits, and there is no
fixture to run or reset.

## REST endpoint facts

- Endpoint `WXD_MDS_REST_URI` (the MDS Iceberg REST service), warehouse `WXD_ICEBERG_WAREHOUSE`
  (`iceberg_data`). *[unverified]* exact URI form on this cluster; `bin/demo kafka status` is meant
  to show what is configured.
- The sink authenticates with a non-expiring Basic header built from `WXD_USER` + `WXD_API_KEY`
  (`bin/demo help kafka`). After an API key rotation re-run `bin/demo kafka deploy`
  (see [credentials](reference/credentials.md)). Do not call `GET /usermgmt/v1/user/apiKey` to get
  one: it mints a new API key and breaks every other holder.
- TLS: the route is served with the cluster CA. Connect (a JVM) needs it in a Java truststore,
  built from `certs/watsonxdata-ca.pem` by `03-kafka/build_truststore.sh`. The object store
  ([MinIO](https://min.io/docs/minio/linux/index.html) route) is HTTPS-only as well. Never switch verification off for Connect; follow
  `WXD_SSL_VERIFY` as the Python scripts do.

## Schema and type contract

| Rule | Why |
|---|---|
| Avro schema per topic generated from `TABLE_SCHEMAS` | Same Iceberg column types as the cpdctl path; no cast surprises in silver |
| Table names `bronze_*` in schema `kafka_lh_02_bronze` (`WXD_KAFKA_SCHEMA`) | Same names as the dbt and Spark bronze tables |
| Timestamps/dates typed as in `TABLE_SCHEMAS` | Iceberg has no type promotion; a wrong type forces drop and reload |
| Sink creates tables on first commit | Do not pre-create them with different types |

## Run order

```bash
bin/demo kafka up                 # broker, Schema Registry, Connect (docker, 127.0.0.1 only)
bin/demo kafka topics             # create topics
bin/demo kafka produce            # seed CSVs -> topics
bin/demo kafka deploy             # sink connectors -> kafka_lh_02_bronze
bin/demo kafka verify --wait 300  # Kafka bronze vs the cpdctl raw tables (needs bin/demo ingest first)
bin/demo spark submit --mode merge            # dry run: show the merge job
bin/demo spark submit --mode merge --submit   # Kafka bronze -> kafka_lh_03_silver -> kafka_lh_04_gold
```

`bin/demo kafka run` chains up, topics, produce, deploy and verify. The Spark merge is a separate
step (dry run unless `--submit`). `verify` compares against the cpdctl raw tables, so it needs the
dbt (or Spark) track's `bin/demo ingest` to have run; everything else in the Kafka track does not.

## Reset

`bin/demo reset` lists the add-on in its inventory behind the DELETE gate: through Presto it drops the
add-on's known tables (`bronze_*` in `WXD_KAFKA_SCHEMA`; `silver_*` and `merge_state` in
`kafka_lh_03_silver`; the three `gold_*` marts in `kafka_lh_04_gold`) and then each schema that is
left empty (tables not ours are kept and named), and runs `kafka down -v`. The same drop alone:
`bash scripts/ops/drop_schema.sh --kafka [--dry-run]`. A Presto DROP leaves the data files in MinIO.
The multi-schema drop is *[unverified]* on a cluster (only `--dry-run` and syntax were checked).

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| Connector task FAILED with 401 | the API key was rotated; `bin/demo kafka deploy` again |
| `PKIX path building failed` | truststore missing the cluster CA; rebuild it |
| Tables exist but Presto shows none or stale data | wrong warehouse/catalog name; check `WXD_ICEBERG_WAREHOUSE` |
| Merge job: bronze table not found | sink has not committed yet, or `WXD_KAFKA_SCHEMA` differs from the sink config |
| Column type errors in silver | Avro schema drifted from `TABLE_SCHEMAS`; drop the table, redeploy, replay |
| Duplicate rows in bronze after replay | producing the CSVs twice appends twice (Iceberg sink is append); expected, silver de-duplicates |
| Tables exist but stay at 0 rows; Connect log: `committed to 0 table(s)`, no `DATA_WRITTEN`; `cg-control-*` groups log `UnknownMemberIdException` | the control topic and `cg-control-*` groups were deleted and recreated while the Connect worker was running, so the sink coordinators hold stale membership. `docker restart <project>-kafka-connect-1` (connectors come back from the config topic); the next commit cycle (30 s) writes the data. Avoid by stopping Connect before deleting the control topic/groups |
| `verify` reports `sap_production_orders` DIFF with equal row counts, and the differing rows are exactly those with a non-empty `TagesDatum` | was a cpdctl-side defect, fixed 2026-11-04: `csv_to_seeds.py` dropped the always-empty `Abschlussdatum` column, so the 22-column seed was mapped by position onto the 23-column `TABLE_SCHEMAS` and `TagesDatum` landed in `raw_sap_production_orders.abschlussdatum`. The seed now keeps all 23 columns and `cpdctl_ingest.py` refuses to load a seed whose header differs from `TABLE_SCHEMAS`. If you see it on an older raw table, `bin/demo upload && bin/demo ingest --wait` reloads it |
| Presto 500 "authenticator was not loaded" | transient; retry |

Product documentation: [Schema Registry](https://docs.confluent.io/platform/current/schema-registry/index.html), [OpenLineage](https://openlineage.io/docs/).
