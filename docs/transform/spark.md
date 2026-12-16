<section class="workshop-hero" markdown>
<span class="eyebrow">Transform Path</span>
<h1>Spark Batch Alternative</h1>
<p>Python-based ETL for scale, complex transformations, or ML integration — producing identical Gold marts.</p>
</section>

## Overview

The Spark path is an alternative to dbt for scenarios requiring distributed processing, Python libraries, or integration with ML workflows. It produces **identical Gold tables** to the dbt path, allowing direct comparison.

<div class="workshop-path" markdown>
**When to use Spark?** Choose Spark when you need distributed scale, Python libraries for complex parsing, or integration with ML pipelines. Both paths share the same source contract and Gold acceptance criteria.
</div>

## Architecture

```mermaid
flowchart TD
    subgraph Local["Local Machine"]
        S["scripts/spark/submit_job.py"]
        ENV[".env credentials"]
    end

    subgraph WXD["watsonx.data Cluster"]
        SE["Spark Engine<br/>(WXD_SPARK_ENGINE_ID)"]
        IC["Iceberg Catalog<br/>(iceberg_data)"]
        M["MinIO<br/>(raw CSVs)"]
    end

    subgraph OL["Lineage"]
        MQ["Marquez<br/>(OpenShift or local)"]
    end

    S -->|"REST API"| SE
    SE -->|"read"| M
    SE -->|"write"| IC
    SE -->|"OpenLineage"| MQ
```

## Running Spark

### 1. Upload Assets

First, upload the Spark application and raw CSVs to MinIO:

```bash
bin/demo upload
```

This uploads:
- `02-spark/spark/load_medallion.py` → Spark application
- `01-dbt/seeds/raw_*.csv` → Raw data files

### 2. Submit Job (Dry Run)

By default, Spark submission is in dry-run mode:

```bash
bin/demo spark submit
```

This prints the payload without submitting. Review the configuration.

### 3. Submit Job (Real)

To actually submit:

```bash
bin/demo spark submit --submit
# older form, honoured on the command line only (a `false` in .env alone does not submit):
WXD_SPARK_DRY_RUN=false bin/demo spark submit
```

### 4. Monitor Status

```bash
bin/demo spark status <application-id>
```

Poll until the job reaches a terminal state (FINISHED, FAILED).

## Engine type: use a Java engine, not Gluten

watsonx.data creates Spark engines of two types: **Java** (`type: spark`) and **Gluten** (native C++,
`type: gluten`). Use a **Java engine** (Spark 4.0 works). On this cluster the Gluten engine cannot run:
`libgluten.so` needs AVX2/BMI2/FMA (x86-64-v3) and the workers are Xeon E7-8880 **v2** CPUs without them, so
every application dies with `Illegal instruction` (SIGILL) before it does any work. Raw ingestion and the
medallion job both run on a Java engine; see
[Known issues](../operations/known-issues.md#the-gluten-native-spark-engine-crashes-on-these-workers-use-a-java-engine)
for the symptom, the check and the fix.

## Environment Variables

### Required

```bash
WXD_SPARK_ENGINE_ID=spark<NN>    # Spark engine ID (from spark_details.json, built by setup)
WXD_SPARK_BEARER_TOKEN=...      # Bearer token (auto-set by setup)
WXD_SPARK_APPLICATION=s3a://... # Path to Spark app (set by upload)
WXD_SPARK_INPUT_BASE=s3a://...  # Path to raw CSVs (set by upload)
```

### Optional Sizing

```bash
WXD_SPARK_EXECUTOR_CORES=1      # Cores per executor
WXD_SPARK_EXECUTOR_MEMORY=2g    # Memory per executor
WXD_SPARK_DRIVER_CORES=1        # Driver cores
WXD_SPARK_DRIVER_MEMORY=2g      # Driver memory
```

### OpenLineage (Optional)

```bash
OPENLINEAGE_URL=http://localhost:5020  # Local Marquez
# OR for OpenShift Marquez when Spark is running:
OPENLINEAGE_URL=https://marquez-route.apps...
```

## Spark Application

The Spark app (`02-spark/spark/load_medallion.py`) mirrors dbt's transformations:

```python
# Bronze: Type-cast and add audit columns
bronze_orders = (
    spark.read.csv(f"{input_base}/raw_sap_production_orders.csv", header=True)
    .withColumn("_ingested_at", current_timestamp())
    .withColumn("_ingest_batch_id", lit(batch_id))
)
bronze_orders.writeTo(f"{catalog}.{bronze_schema}.bronze_sap_production_orders").createOrReplace()

# Silver: Business logic
silver_orders = (
    bronze_orders
    .withColumn("scrap_rate_percent",
        when(col("planned_quantity") > 0,
            round((col("planned_quantity") - col("actual_quantity")) * 100.0 / col("planned_quantity"), 2))
        .otherwise(0))
    .withColumn("_transformed_at", current_timestamp())
)

# Gold: Aggregations
gold_summary = (
    silver_orders
    .groupBy(date_trunc("day", col("order_date")).alias("production_date"))
    .agg(
        count("order_id").alias("total_orders"),
        sum("actual_quantity").alias("total_produced"),
        avg("scrap_rate_percent").alias("avg_scrap_rate")
    )
    .withColumn("_computed_at", current_timestamp())
)
```

## OpenLineage Integration

When `OPENLINEAGE_URL` is set, the submit script automatically injects:

```bash
spark.jars.packages=io.openlineage:openlineage-spark_2.13:1.55.0
spark.extraListeners=io.openlineage.spark.agent.OpenLineageSparkListener
spark.openlineage.transport.type=http
spark.openlineage.transport.url=<OPENLINEAGE_URL>
spark.openlineage.namespace=spark_lh
```

### Local vs OpenShift Marquez

| Mode | OPENLINEAGE_URL | When to Use |
|------|-----------------|-------------|
| Local | `http://localhost:5020` | Development, dbt-only |
| OpenShift | `https://marquez-route.apps...` | Production, Spark workflows |

When Spark runs in the cluster, it cannot reach `localhost:5020`. Use the OpenShift Marquez route instead.

## Spark vs dbt Parity

Both paths produce identical Gold tables:

| Metric | dbt | Spark | Notes |
|--------|-----|-------|-------|
| `gold_production_quality_kpi` | Same | Same | Row counts match exactly |
| `gold_complaint_analysis` | Same | Same | Aggregations match |
| `gold_machine_availability` | Same | Same | OEE calculations match |

To verify parity:

```sql
-- Count comparison
SELECT 'dbt' AS source, COUNT(*) FROM iceberg_data.dbt_lh_04_gold.gold_production_quality_kpi
UNION ALL
SELECT 'spark' AS source, COUNT(*) FROM iceberg_data.spark_lh_04_gold.gold_production_quality_kpi;
```

## Troubleshooting

### Application Stuck in PENDING

The Spark engine may need resources freed:

1. Check engine status in watsonx.data console
2. Wait for other applications to complete
3. Scale the engine if persistent

### Authentication Errors

```bash
bin/demo token   # Refresh the bearer token (bin/demo rotate only if the API key is rejected)
bin/demo spark submit --submit
```

### Missing Input Files

Ensure CSVs are uploaded:

```bash
bin/demo upload
# Verify in MinIO console or via s3cmd
```

### OpenLineage Events Not Appearing

1. Check `OPENLINEAGE_URL` is set
2. For in-cluster Spark, use OpenShift Marquez route (not localhost)
3. Verify `OPENLINEAGE_SPARK_ENABLED` is not set to `false`
