# Stop and clean up

Done looking? You can switch the local services off and keep everything, or wipe it all and start clean. This page covers stopping the optional local services and wiping everything the demo created, so that you can run it again from a blank state. It comes after [Check that it works](verify.md). The complete settings file is in the [full .env example](configure.md#full-env-example).

## Stop the local services, keep the data

Stopping the local services keeps all your data.

The default `run-all` starts nothing locally, so there is nothing to stop. If you started the optional Docker services:

```bash
bin/demo docker down
bin/demo kafka down
```

Your dashboards, lineage events and catalog stay in Docker volumes, and all tables stay on the cluster. Start again with `bin/demo docker up`. Stop the [Kafka](https://kafka.apache.org/documentation/) add-on first if you run it.

## Remove everything

A reset deletes what the demo created, so look first.

First look at what would happen. This deletes nothing:

```bash
bin/demo reset --dry-run
```

Then the real thing:

```bash
bin/demo reset
```

!!! warning "This deletes your data"
    `bin/demo reset` prints the list, then asks you to type the word `DELETE`. Anything else (`y`, `yes`) aborts. Without a terminal it refuses unless you pass `--yes`. It removes, unless you keep it with a `--keep-*` flag:

    * **[watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata):** the [dbt](https://docs.getdbt.com/), [Spark](https://spark.apache.org/docs/latest/) and Kafka schemas and their tables (`dbt_lh_*`, `spark_lh_*`, `kafka_lh_*`).
    * **CPD:** the governed catalog, the project and everything in it, the connection and the data source definition, and the [IKC](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog) glossary subtree **Manufacturing Lakehouse**.
    * **Reporting:** the reporting registration, its connection, and the `cpd-postgres` namespace (only if it has this demo's label).
    * **Docker:** the containers and volumes ([Metabase](https://www.metabase.com/docs/latest/) dashboards, [Marquez](https://marquezproject.ai/docs/quickstart) events, [OpenMetadata](https://docs.open-metadata.org/)).
    * **Local files:** `certs/`, the generated seed CSVs, `bin/cpdctl`, `target/` and `01-dbt/logs/` (not the run history in `logs/`). `.env` is copied to `.env.backup.<timestamp>` and rewritten in a minimal form that keeps your logins and the API key.

    Only objects that carry this demo's `[owner:<DEMO_NAME>]` marker are deleted. Same-named objects of someone else are listed as "kept, not ours".

    **Kept:** `data/input/`, `governance/`, all code, `.venv` and `.state/`. **Never removed:** the [MinIO](https://min.io/docs/minio/linux/index.html) objects, running Spark applications and [Manta](https://www.ibm.com/docs/en/manta-data-lineage) lineage.

After the drops, reset reads everything back and prints **CLEAN**, **LEFT** or **UNKNOWN**. LEFT or UNKNOWN means it ended "not clean"; run it again.

Useful flags: `--keep-data` keeps the uploads and the loaded raw tables (the slow part), `--keep-docker --keep-remote` makes it local-only, `--soft` and `--wipe-venv` change how much local state goes.

## The clean run

A clean run proves that everything works from a blank state.

A clean run is a reset followed by a fresh run:

```bash
bin/demo reset
bin/demo run-all
```

If `WXD_OC_PASSWORD` in the rewritten `.env` is only the placeholder from `.env.example`, restore your backup first: `cp .env.backup.<timestamp> .env`. A full reset takes about 8 minutes (470 s, the repository's estimate); the rebuild takes about 13 minutes.

After a reset with governance, run `bin/demo catalog --run --recreate-enrichment`, because re-created glossary artifacts get new ids.

Official documentation: [cpdctl](https://github.com/IBM/cpdctl).

Next: [Troubleshooting](troubleshooting.md) if a step fails, or [Reference](reference.md) for commands and services.
