# Check that it works

A run that ends without an error is a good sign, but you want to see the result. Five checks tell you whether the run worked: the terminal status, the loaded data and tests, the [Metabase](https://www.metabase.com/docs/latest/) dashboards, the lineage in [Marquez](https://marquezproject.ai/docs/quickstart) and the governance in [IBM Knowledge Catalog](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog). Go through them in order after the [Quick start](quickstart.md); each takes a few minutes, and checks 3 to 5 need the optional parts they mention.

## 1. The terminal: does everything that should exist, exist? { #check-terminal }

One command shows what exists, what is missing and how to fix it.

```bash
bin/demo status
```

**What to look at:** the dashboard lists the runtime, credentials, endpoints, local files, IKC, the data on the cluster and the last runs. It ends with a gap summary: every missing item comes with the command that fixes it. A required gap makes the command exit with code 1. Parts you did not switch on (governance, [Spark](https://spark.apache.org/docs/latest/), [Kafka](https://kafka.apache.org/documentation/)) show up as optional gaps, not as errors. `bin/demo status --no-live` checks local files only and is faster.

## 2. The data: are the tables there and do the tests pass? { #check-data }

These two commands check the loaded tables and the [dbt](https://docs.getdbt.com/) tests.

```bash
bin/demo data status
bin/demo dbt test
```

**What to look at:** `data status` says whether upload and ingest would skip or redo work; "unchanged" means the raw tables on the cluster match your files. `dbt test` runs the checks in `01-dbt/models/*/schema.yml` and two extra checks (`assert_scrap_rate_non_negative`, `assert_operation_dates_valid`); every test should pass. `run-all` itself runs only `dbt run`, so this step is manual.

The raw row counts are 5,552 production orders, 66,496 operations, 2,329 complaints and 1,000 machine states. You can confirm them in the [watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata) console under `iceberg_data`, schema `dbt_lh_01_raw`.

**What this proves:** the load and the transformations worked end to end.

## 3. Metabase: the dashboards { #check-metabase }

The dashboards show the Gold data in charts.

Needs the local Docker stack (`bin/demo run-all --enable-docker` or `bin/demo docker up`). Open <http://localhost:3003>. Sign in with the e-mail in `MB_SETUP_EMAIL` and the password in `MB_SETUP_PASSWORD`, both in `.env` (see the [full .env example](configure.md#full-env-example)). Open the collection of your path and one dashboard, for example the production and plants one.

![Metabase dashboard with charts for scrap rate, on-time delivery, order volume by plant and an order-type donut that shows 5,552 orders in total](assets/metabase-production-dashboard.png)

**What to look at:** the charts are filled, and the order-type donut shows a total of 5,552. There are five dashboards per path (complaint and quality analysis, production and plants, machine states, pipeline health and data quality, Bronze to Gold story). Copies for the other paths carry a `[spark]` or `[kafka]` suffix. The screenshot was taken on an earlier version of the dashboards, so titles may differ slightly.

**What this proves:** [Presto](https://www.ibm.com/docs/en/watsonx/watsonxdata) can read the Gold tables, and the layers hold data.

## 4. Marquez: the lineage { #check-marquez }

Marquez shows which job read and wrote which table.

Needs the Docker stack. Open <http://localhost:3002> and pick the namespace of your path: `dbt_lh`, `spark_lh` or `kafka_lh`.

**What to look at:** one job per dbt model, with the input and output tables, all completed. If the Docker stack was down during `dbt run`, the lineage was skipped with a warning and the data is unaffected. Re-run `bin/demo dbt run` with the stack up to send it.

**What this proves:** every model run reported which tables it read and wrote.

## 5. IBM Knowledge Catalog: the governance { #check-ikc }

This check compares the glossary on the cluster with the CSV files in the repository.

Needs `--enable-governance`. First the read-only comparison of the glossary on the cluster with the CSV files:

```bash
bin/demo governance check
```

**What to look at:** exit code 0 means the cluster matches `governance/ikc/`. Then open the CPD web console at `https://<cpd-host>` (`WXD_CPD_HOST` in `.env`), go to the glossary, and look for the category **Manufacturing Lakehouse** with its business terms and data classes. Open the project created by the catalog stage and look at a Silver or Gold table: its columns carry business terms.

**What this proves:** the glossary is imported and published, and the enrichment assigned terms to columns.

Something does not look like this? See [Troubleshooting](troubleshooting.md).

Next: [Stop and clean up](cleanup.md).
