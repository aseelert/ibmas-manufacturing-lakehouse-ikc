#!/usr/bin/env python3
# -----------------------------------------------------------------------------
#  load_medallion.py — PySpark job that builds the Manufacturing bronze/silver/gold
#
#  Location  : 02-spark/spark/load_medallion.py
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : Medallion Lakehouse — dbt + IKC demo
#  Author    : Alexander Seelert
#
#  Changelog :
#    v1.0 (2026-06-01) — Initial version. Medallion-domain PySpark counterpart to the
#                        dbt path. Builds an identical bronze/silver/gold medallion
#                        from the same 4 source CSVs using PySpark + Iceberg on
#                        the watsonx.data Spark engine.
#
#  PURPOSE
#  -------
#  This is the Spark-native ALTERNATIVE to the dbt path. Both paths read the same
#  4 raw source CSVs (already uploaded to MinIO by `bin/demo spark upload`) and
#  produce output tables that are column-for-column identical to the dbt models.
#  The tables are written into a *separate* schema namespace (spark_lh_*) so
#  both paths can coexist in the same iceberg_data catalog without collision.
#
#  Every path owns its raw layer. The Spark path's raw tables are loaded by cpdctl
#  from the same uploaded CSVs as dbt's, into a schema of their own:
#      bin/demo ingest --target spark      ->  spark_lh_01_raw
#  This job only READS spark_lh_01_raw; it never copies raw data from another path.
#
#  dbt path schemas  : dbt_lh_01_raw / _02_bronze / _03_silver / _04_gold
#  Spark path schemas: spark_lh_01_raw / _02_bronze / _03_silver / _04_gold
#                      (override with WXD_SPARK_BRONZE_SCHEMA etc. in .env)
#
#  Table names are identical to the dbt path; only the schema differs.
#
#  BRONZE LAYER  (4 tables)
#  ─────────────────────────
#  bronze_sap_production_orders — SAP production order header (5 552 rows)
#  bronze_sap_operations        — SAP operation steps (66 496 rows)
#  bronze_babtec_complaints        — Babtec quality complaints (8 392 rows)
#  bronze_opcua_component_states  — OPC-UA machine state telemetry (1 000 rows)
#
#  Each bronze table adds ingestion metadata:
#    _ingested_at      TIMESTAMP   current wall-clock time
#    _source_file      STRING      source table / file reference
#    _ingest_batch_id  STRING      batch id from WXD_SPARK_INGEST_BATCH_ID or timestamp
#
#  SILVER LAYER  (4 tables, PARQUET, partitioned)
#  ─────────────────────────────────────────────
#  silver_sap_production_orders — typed + enriched orders (partition: month(order_registration_date))
#  silver_sap_operations        — typed + enriched operations (unpartitioned — 38.6% null on start date)
#  silver_babtec_complaints        — typed + enriched complaints (partition: month(complaint_created_date))
#  silver_opcua_component_states  — typed + classified states (partition: month(state_start_ts))
#
#  GOLD LAYER  (3 tables / views)
#  ───────────────────────────────
#  gold_production_quality_kpi — monthly plant/order-type KPI aggregates (PARQUET table)
#  gold_complaint_analysis     — denormalised complaint + order view (recreated as table)
#  gold_machine_availability   — daily OEE availability per component (recreated as table)
#
#  USAGE
#  -----
#    # Via bin/demo (preferred):
#    bin/demo spark upload   # stage CSVs to MinIO  (once per fresh cluster)
#    bin/demo ingest --wait  # load raw tables into iceberg_data.dbt_lh_01_raw
#    bin/demo spark submit   # submit THIS file to the Spark engine
#
#    # Direct spark-submit (if Spark configured locally):
#    spark-submit 02-spark/spark/load_medallion.py
#
#  ENV VARS (loaded from .env if python-dotenv is available)
#  ----------------------------------------------------------
#  WXD_SPARK_CATALOG         Iceberg catalog name          (default: iceberg_data)
#  WXD_SPARK_SCHEMA          Base schema prefix            (default: spark_lh)
#  WXD_SPARK_BRONZE_SCHEMA   Bronze schema override        (default: spark_lh_02_bronze)
#  WXD_SPARK_SILVER_SCHEMA   Silver schema override        (default: spark_lh_03_silver)
#  WXD_SPARK_GOLD_SCHEMA     Gold schema override          (default: spark_lh_04_gold)
#  WXD_SPARK_RAW_SCHEMA      Raw schema to read            (default: spark_lh_01_raw)
#  WXD_SPARK_INGEST_BATCH_ID Batch id stamped on bronze rows (default: timestamp string)
# -----------------------------------------------------------------------------
"""PySpark job: Manufacturing Bronze → Silver → Gold medallion, exact parity with dbt models."""

from __future__ import annotations

import os
import time
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

# F.months() is deprecated since Spark 4.0 (FutureWarning on every run); partitioning.months replaces it.
try:
    from pyspark.sql.functions import partitioning as _partitioning
    _months = _partitioning.months
except ImportError:          # Spark < 4.0 has no partitioning module
    _months = F.months
from pyspark.sql.types import (
    DateType, DoubleType, IntegerType, LongType, StringType, TimestampType
)

try:
    from dotenv import load_dotenv
except ImportError:
    load_dotenv = None

# On the cluster the script sits at a shallow path (e.g. /opt/spark/work-dir/x.py), where
# parents[2] raises IndexError; there is no repo root and no .env, which is fine.
try:
    ROOT = Path(__file__).resolve().parents[2]
except IndexError:
    ROOT = None

# ---------------------------------------------------------------------------
# Productive state sets — mirrors silver_opcua_component_states.sql
# ---------------------------------------------------------------------------
# The name the engine lists. Keep it equal to submit_job.py MEDALLION_JOB_NAME: the use case is in the name.
APP_NAME = "lakehouse-medallion-spark"

PRODUCTIVE_STATES = {"RUNNING", "AUTOMATIC", "HALBAUTOMATIC", "PRODUCING", "AUTO"}
DOWNTIME_STATES   = {"STOPPED", "ABORTED", "STOPPEDMACH", "STOERUNG", "INTERRUPTED"}


# ---------------------------------------------------------------------------
# Timestamp differencing — mirrors Presto's date_diff() used by the dbt models
# ---------------------------------------------------------------------------
def date_diff_trunc(start_col: str, end_col: str, unit_seconds: float):
    """Whole units between two timestamps, matching Presto's date_diff().

    Presto computes the EXACT interval first — sub-second parts included —
    and truncates to whole units only at the end.  Spark's unix_timestamp()
    instead truncates each timestamp to whole seconds *before* subtracting,
    which shifts a large share of rows by one unit and silently breaks gold
    parity with the dbt path.  Casting a timestamp to double keeps the
    fractional seconds, so the truncation happens once, at the right point.

    unit_seconds: 1.0 for date_diff('second', ...), 60.0 for 'minute'.
    """
    return F.floor(
        (F.col(end_col).cast(DoubleType()) - F.col(start_col).cast(DoubleType()))
        / unit_seconds
    ).cast(DoubleType())



def _cli_overrides() -> dict:
    """--batch-id / --bronze-schema / --silver-schema / --gold-schema passed as application arguments.

    The job's environment variables did NOT arrive on the engine (measured: the batch id in the tables was
    the job's own fallback, never the one the submit passed), while `application_details.arguments` is
    the documented way to hand values to the script. Arguments win, the environment is the fallback."""
    import argparse
    p = argparse.ArgumentParser(add_help=False)
    for flag in ("batch-id", "bronze-schema", "silver-schema", "gold-schema"):
        p.add_argument(f"--{flag}", default="")
    ns, _ = p.parse_known_args()
    return {k: v for k, v in vars(ns).items() if v}

def main() -> None:
    if load_dotenv is not None and ROOT is not None:
        load_dotenv(ROOT / ".env")

    catalog       = os.getenv("WXD_SPARK_CATALOG", "iceberg_data")
    base_schema   = os.getenv("WXD_SPARK_SCHEMA",  "spark_lh")
    # This path's own raw layer, loaded by `bin/demo ingest --target spark`.
    raw_schema    = os.getenv("WXD_SPARK_RAW_SCHEMA",    f"{base_schema}_01_raw")
    bronze_schema = os.getenv("WXD_SPARK_BRONZE_SCHEMA", f"{base_schema}_02_bronze")
    silver_schema = os.getenv("WXD_SPARK_SILVER_SCHEMA", f"{base_schema}_03_silver")
    gold_schema   = os.getenv("WXD_SPARK_GOLD_SCHEMA",   f"{base_schema}_04_gold")
    batch_id      = os.getenv("WXD_SPARK_INGEST_BATCH_ID", str(int(time.time())))
    _a = _cli_overrides()
    bronze_schema = _a.get("bronze_schema", bronze_schema)
    silver_schema = _a.get("silver_schema", silver_schema)
    gold_schema   = _a.get("gold_schema", gold_schema)
    batch_id      = _a.get("batch_id", batch_id)

    # Safety (same rule as merge_medallion.py): never write into the dbt or Kafka tracks' schemas.
    dbt_prefix, kafka_prefix = os.getenv("WXD_SCHEMA", "dbt_lh"), os.getenv("WXD_KAFKA_MERGE_SCHEMA", "kafka_lh")
    protected = {f"{p}_{x}" for p in (dbt_prefix, kafka_prefix)
                 for x in ("01_raw", "02_bronze", "03_silver", "04_gold")}
    clash = [s for s in (bronze_schema, silver_schema, gold_schema) if s in protected]
    if clash and os.getenv("WXD_SPARK_ALLOW_OTHER_SCHEMAS", "").strip().lower() not in {"1", "true", "yes"}:
        raise SystemExit(f"refusing to write into {clash}: they belong to the dbt / Kafka tracks. "
                         f"Fix WXD_SPARK_SCHEMA (or the bronze/silver/gold overrides), or set "
                         f"WXD_SPARK_ALLOW_OTHER_SCHEMAS=true if you really mean it.")

    print("=" * 70)
    print("  Medallion Lakehouse — Spark Medallion Build (dbt-parity)")
    print("=" * 70)
    print(f"  Catalog       : {catalog}")
    print(f"  Raw schema    : {catalog}.{raw_schema}   (read)")
    print(f"  Bronze schema : {catalog}.{bronze_schema}")
    print(f"  Silver schema : {catalog}.{silver_schema}")
    print(f"  Gold schema   : {catalog}.{gold_schema}")
    print(f"  Batch ID      : {batch_id}")
    print()

    spark = (
        SparkSession.builder
        .appName(APP_NAME)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .getOrCreate()
    )

    # ------------------------------------------------------------------
    # Ensure all output namespaces exist
    # ------------------------------------------------------------------
    for schema in [bronze_schema, silver_schema, gold_schema]:  # raw is loaded by ingest
        print(f"[setup] Ensuring namespace {catalog}.{schema}")
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog}.{schema}")

    # ==================================================================
    # BRONZE LAYER
    # Read from this path's cpdctl-loaded raw Iceberg tables and add
    # ingestion metadata columns. No casting or business logic.
    # ==================================================================
    print("\n[bronze] Building bronze layer ...")

    # ── bronze_sap_production_orders ──────────────────────────────────────
    raw_orders = spark.table(f"{catalog}.{raw_schema}.raw_sap_production_orders")
    (
        raw_orders
        .withColumn("_ingested_at",      F.current_timestamp())
        .withColumn("_source_file",      F.lit("cpdctl/raw_sap_production_orders.csv"))
        .withColumn("_ingest_batch_id",  F.lit(batch_id))
        .writeTo(f"{catalog}.{bronze_schema}.bronze_sap_production_orders")
        .tableProperty("format-version", "2")
        .createOrReplace()
    )
    print(f"  [OK] bronze_sap_production_orders")

    # ── bronze_sap_operations ─────────────────────────────────────────────
    raw_ops = spark.table(f"{catalog}.{raw_schema}.raw_sap_operations")
    (
        raw_ops
        .withColumn("_ingested_at",      F.current_timestamp())
        .withColumn("_source_file",      F.lit("cpdctl/raw_sap_operations.csv"))
        .withColumn("_ingest_batch_id",  F.lit(batch_id))
        .writeTo(f"{catalog}.{bronze_schema}.bronze_sap_operations")
        .tableProperty("format-version", "2")
        .createOrReplace()
    )
    print(f"  [OK] bronze_sap_operations")

    # ── bronze_babtec_complaints ─────────────────────────────────────────────
    raw_complaints = spark.table(f"{catalog}.{raw_schema}.raw_babtec_complaints")
    (
        raw_complaints
        .withColumn("_ingested_at",      F.current_timestamp())
        .withColumn("_source_file",      F.lit("cpdctl/raw_babtec_complaints.csv"))
        .withColumn("_ingest_batch_id",  F.lit(batch_id))
        .writeTo(f"{catalog}.{bronze_schema}.bronze_babtec_complaints")
        .tableProperty("format-version", "2")
        .createOrReplace()
    )
    print(f"  [OK] bronze_babtec_complaints")

    # ── bronze_opcua_component_states ────────────────────────────────────────
    raw_states = spark.table(f"{catalog}.{raw_schema}.raw_opcua_component_states")
    (
        raw_states
        .withColumn("_ingested_at",      F.current_timestamp())
        .withColumn("_source_file",      F.lit("cpdctl/raw_component_state.csv"))
        .withColumn("_ingest_batch_id",  F.lit(batch_id))
        .writeTo(f"{catalog}.{bronze_schema}.bronze_opcua_component_states")
        .tableProperty("format-version", "2")
        .createOrReplace()
    )
    print(f"  [OK] bronze_opcua_component_states")

    # ==================================================================
    # SILVER LAYER
    # Type-cast all columns, rename to English snake_case, compute
    # derived fields. Mirrors silver/*.sql exactly.
    # ==================================================================
    print("\n[silver] Building silver layer ...")

    # ── silver_sap_production_orders ──────────────────────────────────────
    bronze_orders = spark.table(f"{catalog}.{bronze_schema}.bronze_sap_production_orders")
    silver_orders = (
        bronze_orders
        .select(
            F.col("autoIncID").cast(LongType())                          .alias("order_row_id"),
            F.col("Werk").cast(IntegerType())                             .alias("plant_id"),
            F.trim(F.col("AuftragsNummer"))                               .alias("order_number"),
            F.to_date(F.col("ErfassungsDatum"))                           .alias("order_registration_date"),
            F.to_date(F.col("geplanterStartTermin"))                      .alias("planned_start_date"),
            F.to_date(F.col("geplanterEndTermin"))                        .alias("planned_end_date"),
            F.to_date(F.col("ersteRueckMeldung"))                         .alias("first_feedback_date"),
            F.to_date(F.col("letzteRueckMeldung"))                        .alias("last_feedback_date"),
            F.to_date(F.col("technischesAbschlussdatum"))                 .alias("technical_completion_date"),
            F.col("AuftragsMenge").cast(IntegerType())                    .alias("order_quantity"),
            F.col("WarenEingangsMenge").cast(IntegerType())               .alias("goods_receipt_quantity"),
            F.col("eingeplanterAusschuss").cast(IntegerType())            .alias("planned_scrap_qty"),
            F.col("ungeplanterAusschuss").cast(IntegerType())             .alias("unplanned_scrap_qty"),
            F.trim(F.col("BasisMengenEinheit"))                           .alias("unit_of_measure"),
            F.trim(F.col("AuftragsArt"))                                  .alias("order_type"),
            F.col("Disponent").cast(DoubleType()).cast(IntegerType())      .alias("planner_id"),
            F.col("FertigungsSteuerer").cast(DoubleType()).cast(IntegerType()).alias("production_controller_id"),
            F.col("PruefLos").cast(LongType())                            .alias("inspection_lot"),
            F.col("_ingested_at"),
            F.col("_source_file"),
            F.col("_ingest_batch_id"),
        )
        # Derived fields — mirrors silver_sap_production_orders.sql enriched CTE
        .withColumn("order_duration_planned_days",
            F.when(
                F.col("planned_start_date").isNotNull() & F.col("planned_end_date").isNotNull(),
                F.datediff(F.col("planned_end_date"), F.col("planned_start_date"))
            )
        )
        .withColumn("delivery_delay_days",
            F.when(
                F.col("planned_end_date").isNotNull() & F.col("last_feedback_date").isNotNull(),
                F.datediff(F.col("last_feedback_date"), F.col("planned_end_date"))
            )
        )
        .withColumn("scrap_rate_planned",
            F.when(
                F.col("order_quantity") > 0,
                F.col("planned_scrap_qty").cast(DoubleType()) / F.col("order_quantity").cast(DoubleType())
            )
        )
        .withColumn("scrap_rate_unplanned",
            F.when(
                F.col("order_quantity") > 0,
                F.col("unplanned_scrap_qty").cast(DoubleType()) / F.col("order_quantity").cast(DoubleType())
            )
        )
        .withColumn("order_completion_pct",
            F.when(
                F.col("order_quantity") > 0,
                F.col("goods_receipt_quantity").cast(DoubleType()) / F.col("order_quantity").cast(DoubleType())
            )
        )
        .withColumn("_transformed_at", F.current_timestamp())
    )
    (
        silver_orders
        .writeTo(f"{catalog}.{silver_schema}.silver_sap_production_orders")
        .tableProperty("format-version", "2")
        .tableProperty("write.format.default", "parquet")
        .partitionedBy(_months("order_registration_date"))
        .createOrReplace()
    )
    print(f"  [OK] silver_sap_production_orders")

    # ── silver_sap_operations ──────────────────────────────────────────────
    bronze_ops = spark.table(f"{catalog}.{bronze_schema}.bronze_sap_operations")
    silver_ops = (
        bronze_ops
        .select(
            F.col("autoIncID").cast(LongType())                               .alias("operation_row_id"),
            F.col("WerksNummer").cast(IntegerType())                          .alias("plant_id"),
            F.trim(F.col("AuftragsNummer"))                                    .alias("order_number"),
            F.col("Vorgangsnummer").cast(IntegerType())                        .alias("operation_number"),
            F.trim(F.col("Arbeitsplatz"))                                      .alias("work_center"),
            F.col("MengeZumVorgang").cast(IntegerType())                       .alias("operation_quantity"),
            F.col("GutmengeGesamtRueckgemeldet").cast(IntegerType())           .alias("confirmed_good_qty"),
            F.col("AusschussmengeZumVorgang").cast(IntegerType())              .alias("scrap_qty_for_operation"),
            F.col("AusschussGesamtRueckgemeldet").cast(DoubleType())
                .cast(IntegerType())                                            .alias("total_scrap_confirmed"),
            F.trim(F.col("MengenEinheitZumVorgang"))                           .alias("operation_uom"),
            F.trim(F.col("KurztextZumVorgang"))                                .alias("operation_description"),
            F.to_timestamp(F.col("SpaetesterTerminierterDurchfuehrStart"))     .alias("scheduled_start_date"),
            F.to_timestamp(F.col("SpaetesteTerminierteDurchfuehrEnde"))        .alias("scheduled_end_date"),
            F.to_timestamp(F.col("IstStartVorgang"))                           .alias("actual_start_date"),
            F.to_timestamp(F.col("IstEndeVorgang"))                            .alias("actual_end_date"),
            F.col("_ingested_at"),
            F.col("_source_file"),
            F.col("_ingest_batch_id"),
        )
        # Derived fields — mirrors silver_sap_operations.sql enriched CTE
        #   cast(date_diff('minute', <start>, <end>) as double) / 60.0
        .withColumn("operation_duration_scheduled_hrs",
            F.when(
                F.col("scheduled_start_date").isNotNull() & F.col("scheduled_end_date").isNotNull(),
                date_diff_trunc("scheduled_start_date", "scheduled_end_date", 60.0) / 60.0
            )
        )
        .withColumn("operation_duration_actual_hrs",
            F.when(
                F.col("actual_start_date").isNotNull() & F.col("actual_end_date").isNotNull(),
                date_diff_trunc("actual_start_date", "actual_end_date", 60.0) / 60.0
            )
        )
        .withColumn("is_operation_started",  F.col("actual_start_date").isNotNull())
        .withColumn("is_operation_completed", F.col("actual_end_date").isNotNull())
        .withColumn("scrap_rate_operation",
            F.when(
                F.col("operation_quantity") > 0,
                F.col("total_scrap_confirmed").cast(DoubleType())
                    / F.col("operation_quantity").cast(DoubleType())
            )
        )
        .withColumn("_transformed_at", F.current_timestamp())
    )
    # No partitioning: scheduled_start_date is 38.6% null — mirrors dbt decision
    (
        silver_ops
        .writeTo(f"{catalog}.{silver_schema}.silver_sap_operations")
        .tableProperty("format-version", "2")
        .tableProperty("write.format.default", "parquet")
        .createOrReplace()
    )
    print(f"  [OK] silver_sap_operations")

    # ── silver_babtec_complaints ──────────────────────────────────────────────
    bronze_babtec_complaints = spark.table(f"{catalog}.{bronze_schema}.bronze_babtec_complaints")
    silver_babtec_complaints = (
        bronze_babtec_complaints
        .select(
            F.col("autoIncID").cast(LongType())              .alias("complaint_row_id"),
            F.trim(F.col("REK_VORGANG_NR"))                   .alias("complaint_number"),
            F.trim(F.col("FAUF"))                             .alias("order_number"),
            F.to_date(F.col("REK_ANGELEGT_AM"))               .alias("complaint_created_date"),
            F.to_date(F.col("REK_BEENDET_AM"))                .alias("complaint_closed_date"),
            F.trim(F.col("REKT_BEZ"))                         .alias("complaint_category"),
            F.trim(F.col("REK_STATUS"))                       .alias("complaint_status"),
            F.trim(F.col("ART_NR").cast(StringType()))        .alias("article_number"),
            F.trim(F.col("FH_MC"))                            .alias("failure_mode_code"),
            F.trim(F.col("FH_BEZ"))                           .alias("failure_mode_description"),
            F.trim(F.col("ABTEILUNG_ERSTELLER"))              .alias("creating_department"),
            F.trim(F.col("ABTEILUNG_QMANAGER"))               .alias("quality_manager_department"),
            F.trim(F.col("REKLAMATION_BENUTZER_STANDORT"))    .alias("complaint_location"),
            F.col("REKA_GRUND")                               .alias("complaint_reason_text"),
            F.col("_ingested_at"),
            F.col("_source_file"),
            F.col("_ingest_batch_id"),
        )
        # Derived fields — mirrors silver_babtec_complaints.sql enriched CTE
        .withColumn("resolution_days",
            F.when(
                F.col("complaint_closed_date").isNotNull() & F.col("complaint_created_date").isNotNull(),
                F.datediff(F.col("complaint_closed_date"), F.col("complaint_created_date"))
            )
        )
        .withColumn("is_open",       F.col("complaint_closed_date").isNull())
        .withColumn("complaint_year", F.year(F.col("complaint_created_date")))
        .withColumn("complaint_month", F.date_format(F.col("complaint_created_date"), "yyyy-MM"))
        .withColumn("_transformed_at", F.current_timestamp())
    )
    (
        silver_babtec_complaints
        .writeTo(f"{catalog}.{silver_schema}.silver_babtec_complaints")
        .tableProperty("format-version", "2")
        .tableProperty("write.format.default", "parquet")
        .partitionedBy(_months("complaint_created_date"))
        .createOrReplace()
    )
    print(f"  [OK] silver_babtec_complaints")

    # ── silver_opcua_component_states ────────────────────────────────────────
    bronze_states = spark.table(f"{catalog}.{bronze_schema}.bronze_opcua_component_states")
    silver_states = (
        bronze_states
        .select(
            F.col("row_id")                                   .alias("state_row_id"),
            F.trim(F.col("component_type_name"))              .alias("component_name"),
            F.to_timestamp(F.col("component_state_start"))    .alias("state_start_ts"),
            F.to_timestamp(F.col("component_state_end"))      .alias("state_end_ts"),
            F.trim(F.col("operating_state_short"))            .alias("operating_state_short"),
            F.trim(F.col("operating_state_description"))      .alias("operating_state_description"),
            F.col("_ingested_at"),
            F.col("_source_file"),
            F.col("_ingest_batch_id"),
        )
        # Duration in minutes — mirrors silver_opcua_component_states.sql
        #   cast(date_diff('second', state_start_ts, state_end_ts) as double) / 60.0
        .withColumn("state_duration_minutes",
            F.when(
                F.col("state_start_ts").isNotNull() & F.col("state_end_ts").isNotNull(),
                date_diff_trunc("state_start_ts", "state_end_ts", 1.0) / 60.0
            )
        )
        # State classification — mirrors silver_opcua_component_states.sql CASE WHEN
        .withColumn("state_category",
            F.when(F.trim(F.col("operating_state_short")).isin(*PRODUCTIVE_STATES), "PRODUCTIVE")
             .when(F.trim(F.col("operating_state_short")).isin(*DOWNTIME_STATES),   "DOWNTIME")
             .otherwise("OTHER")
        )
        # dbt: `case when trim(x) in (...) then true else false end` -> false for a null state.
        # isin() on a null gives NULL, which would drop the row from every "other" count.
        .withColumn("is_productive",
            F.coalesce(F.trim(F.col("operating_state_short")).isin(*PRODUCTIVE_STATES), F.lit(False))
        )
        .withColumn("is_downtime",
            F.coalesce(F.trim(F.col("operating_state_short")).isin(*DOWNTIME_STATES), F.lit(False))
        )
        .withColumn("state_date",  F.to_date(F.col("state_start_ts")))
        .withColumn("state_month", F.date_format(F.col("state_start_ts"), "yyyy-MM"))
        .withColumn("_transformed_at", F.current_timestamp())
    )
    (
        silver_states
        .writeTo(f"{catalog}.{silver_schema}.silver_opcua_component_states")
        .tableProperty("format-version", "2")
        .tableProperty("write.format.default", "parquet")
        .partitionedBy(_months("state_start_ts"))
        .createOrReplace()
    )
    print(f"  [OK] silver_opcua_component_states")

    # ==================================================================
    # GOLD LAYER
    # Aggregations and denormalisations that mirror gold/*.sql exactly.
    # All three marts are written as physical PARQUET tables so Metabase
    # and Presto can query them without re-computing on every access.
    # ==================================================================
    print("\n[gold] Building gold layer ...")

    # ── gold_production_quality_kpi ────────────────────────────────────
    # Mirrors gold_production_quality_kpi.sql: per-plant / per-month / per-order-type
    s_orders = spark.table(f"{catalog}.{silver_schema}.silver_sap_production_orders")

    gold_kpi = (
        s_orders
        .filter(F.col("order_registration_date").isNotNull())
        .groupBy(
            F.col("plant_id"),
            # dbt: date_trunc('month', order_registration_date) on a DATE yields a
            # DATE in Presto, but Spark's date_trunc always yields a TIMESTAMP.
            # Cast back to DATE so both paths land the same column type.
            #
            # NOTE: if this table already exists with `timestamp with time zone`
            # from an older run, the write fails — Iceberg has no timestamptz→date
            # type promotion, and REPLACE keeps the existing partition spec. Drop
            # it once so the new schema takes effect:
            #   DROP TABLE iceberg_data.spark_lh_04_gold.gold_production_quality_kpi
            F.date_trunc("month", F.col("order_registration_date"))
                .cast(DateType()).alias("reporting_month"),
            F.col("order_type"),
        )
        .agg(
            F.count("*")                                                           .alias("total_orders"),
            F.count(F.when(F.col("order_quantity") > 0, 1))                       .alias("orders_with_quantity"),
            F.sum("order_quantity")                                                .alias("total_order_qty"),
            F.sum("goods_receipt_quantity")                                        .alias("total_goods_receipt_qty"),
            F.sum("planned_scrap_qty")                                             .alias("total_planned_scrap_qty"),
            F.sum("unplanned_scrap_qty")                                           .alias("total_unplanned_scrap_qty"),
            F.avg(F.when(F.col("order_quantity") > 0, F.col("scrap_rate_planned")))
                                                                                   .alias("avg_planned_scrap_rate"),
            F.avg(F.when(F.col("order_quantity") > 0, F.col("scrap_rate_unplanned")))
                                                                                   .alias("avg_unplanned_scrap_rate"),
            F.avg(F.when(F.col("order_quantity") > 0, F.col("order_completion_pct")))
                                                                                   .alias("avg_order_completion_pct"),
            F.count(F.when(
                F.col("delivery_delay_days").isNotNull() & (F.col("delivery_delay_days") <= 0), 1
            ))                                                                     .alias("on_time_orders"),
            F.count(F.when(
                F.col("delivery_delay_days").isNotNull() & (F.col("delivery_delay_days") > 0), 1
            ))                                                                     .alias("late_orders"),
            F.count(F.when(F.col("delivery_delay_days").isNotNull(), 1))          .alias("orders_with_delay_data"),
            F.avg("order_duration_planned_days")                                   .alias("avg_planned_lead_time_days"),
            F.avg("delivery_delay_days")                                           .alias("avg_delivery_delay_days"),
        )
        .withColumn("on_time_delivery_pct",
            F.when(
                F.col("orders_with_delay_data") > 0,
                F.col("on_time_orders").cast(DoubleType()) / F.col("orders_with_delay_data").cast(DoubleType())
            )
        )
        .withColumn("_computed_at", F.current_timestamp())
    )
    (
        gold_kpi
        .writeTo(f"{catalog}.{gold_schema}.gold_production_quality_kpi")
        .tableProperty("format-version", "2")
        .tableProperty("write.format.default", "parquet")
        .partitionedBy(_months("reporting_month"))
        .createOrReplace()
    )
    print(f"  [OK] gold_production_quality_kpi")

    # ── gold_complaint_analysis ────────────────────────────────────────
    # Mirrors gold_complaint_analysis.sql: complaints LEFT JOIN orders
    s_complaints = spark.table(f"{catalog}.{silver_schema}.silver_babtec_complaints")
    orders_slim = s_orders.select(
        "order_number", "plant_id", "order_type", "unit_of_measure",
        "order_quantity", "planned_start_date", "planned_end_date",
        "order_registration_date", "scrap_rate_planned", "scrap_rate_unplanned"
    )

    gold_complaints = (
        s_complaints.alias("c")
        .join(orders_slim.alias("o"), on="order_number", how="left")
        .select(
            F.col("c.complaint_number"),
            F.col("c.order_number"),
            F.col("c.complaint_created_date"),
            F.col("c.complaint_closed_date"),
            F.col("c.complaint_category"),
            F.col("c.complaint_status"),
            F.col("c.is_open"),
            F.col("c.resolution_days"),
            F.col("c.complaint_year"),
            F.col("c.complaint_month"),
            F.col("c.failure_mode_code"),
            F.col("c.failure_mode_description"),
            F.col("c.article_number"),
            F.col("c.creating_department"),
            F.col("c.quality_manager_department"),
            F.col("c.complaint_location"),
            F.col("c.complaint_reason_text"),
            F.col("o.plant_id")              .alias("order_plant_id"),
            F.col("o.order_type"),
            F.col("o.order_quantity")        .alias("order_planned_qty"),
            F.col("o.unit_of_measure")       .alias("order_uom"),
            F.col("o.order_registration_date").alias("order_registered_date"),
            F.col("o.planned_start_date")    .alias("order_planned_start"),
            F.col("o.planned_end_date")      .alias("order_planned_end"),
            F.col("o.scrap_rate_planned")    .alias("order_scrap_rate_planned"),
            F.col("o.scrap_rate_unplanned")  .alias("order_scrap_rate_unplanned"),
        )
        # days from order registration to complaint creation
        .withColumn("days_order_to_complaint",
            F.when(
                F.col("complaint_created_date").isNotNull() & F.col("order_registered_date").isNotNull(),
                F.datediff(F.col("complaint_created_date"), F.col("order_registered_date"))
            )
        )
        # resolution tier — mirrors gold_complaint_analysis.sql CASE
        .withColumn("resolution_tier",
            F.when(F.col("is_open"),                          "OPEN")
             .when(F.col("resolution_days") <= 3,             "FAST (<=3 days)")
             .when(F.col("resolution_days") <= 14,            "NORMAL (4-14 days)")
             .when(F.col("resolution_days") <= 30,            "SLOW (15-30 days)")
             .otherwise(                                       "ESCALATED (>30 days)")
        )
    )
    (
        gold_complaints
        .writeTo(f"{catalog}.{gold_schema}.gold_complaint_analysis")
        .tableProperty("format-version", "2")
        .tableProperty("write.format.default", "parquet")
        .createOrReplace()
    )
    print(f"  [OK] gold_complaint_analysis")

    # ── gold_machine_availability ──────────────────────────────────────
    # Mirrors gold_machine_availability.sql: OEE per component per day
    s_states = spark.table(f"{catalog}.{silver_schema}.silver_opcua_component_states")
    states_notnull = s_states.filter(F.col("state_date").isNotNull())

    # Daily aggregates
    daily = (
        states_notnull
        .groupBy("component_name", "state_date", "state_month")
        .agg(
            F.count("*")                                                                   .alias("total_intervals"),
            F.count(F.when(F.col("is_productive"), 1))                                    .alias("productive_intervals"),
            F.count(F.when(F.col("is_downtime"), 1))                                      .alias("downtime_intervals"),
            F.sum("state_duration_minutes")                                                .alias("total_duration_minutes"),
            F.sum(F.when(F.col("is_productive"), F.col("state_duration_minutes")))        .alias("productive_minutes"),
            F.sum(F.when(F.col("is_downtime"),   F.col("state_duration_minutes")))        .alias("downtime_minutes"),
            F.sum(F.when(~F.col("is_productive") & ~F.col("is_downtime"),
                         F.col("state_duration_minutes")))                                 .alias("other_minutes"),
            F.avg(F.when(F.col("is_productive"), F.col("state_duration_minutes")))        .alias("avg_productive_interval_min"),
            F.avg(F.when(F.col("is_downtime"),   F.col("state_duration_minutes")))        .alias("avg_downtime_interval_min"),
            F.countDistinct("operating_state_short")                                       .alias("distinct_states"),
        )
    )

    # Most frequent state per component per day — mirrors row_number() OVER in dbt
    state_counts = (
        states_notnull
        .groupBy("component_name", "state_date", "operating_state_short")
        .agg(F.count("*").alias("state_count"))
    )
    win = Window.partitionBy("component_name", "state_date").orderBy(
        F.col("state_count").desc(), F.col("operating_state_short").asc()
    )
    top_state = (
        state_counts
        .withColumn("rn", F.row_number().over(win))
        .filter(F.col("rn") == 1)
        .select("component_name", "state_date",
                F.col("operating_state_short").alias("most_frequent_state"))
    )

    gold_avail = (
        daily
        .join(top_state, on=["component_name", "state_date"], how="left")
        .withColumn("availability_pct",
            F.when(
                F.col("total_duration_minutes") > 0,
                F.col("productive_minutes").cast(DoubleType())
                    / F.col("total_duration_minutes").cast(DoubleType())
            )
        )
        .withColumn("downtime_pct",
            F.when(
                F.col("total_duration_minutes") > 0,
                F.col("downtime_minutes").cast(DoubleType())
                    / F.col("total_duration_minutes").cast(DoubleType())
            )
        )
        .withColumn("_computed_at", F.current_timestamp())
    )
    (
        gold_avail
        .writeTo(f"{catalog}.{gold_schema}.gold_machine_availability")
        .tableProperty("format-version", "2")
        .tableProperty("write.format.default", "parquet")
        .createOrReplace()
    )
    print(f"  [OK] gold_machine_availability")

    # ------------------------------------------------------------------
    # Summary
    # ------------------------------------------------------------------
    print()
    print("=" * 70)
    print("  Spark medallion build complete.")
    print()
    print("  Tables written:")
    print(f"    {catalog}.{bronze_schema}.bronze_sap_production_orders")
    print(f"    {catalog}.{bronze_schema}.bronze_sap_operations")
    print(f"    {catalog}.{bronze_schema}.bronze_babtec_complaints")
    print(f"    {catalog}.{bronze_schema}.bronze_opcua_component_states")
    print(f"    {catalog}.{silver_schema}.silver_sap_production_orders  [partitioned by month(order_registration_date)]")
    print(f"    {catalog}.{silver_schema}.silver_sap_operations          [unpartitioned]")
    print(f"    {catalog}.{silver_schema}.silver_babtec_complaints           [partitioned by month(complaint_created_date)]")
    print(f"    {catalog}.{silver_schema}.silver_opcua_component_states    [partitioned by month(state_start_ts)]")
    print(f"    {catalog}.{gold_schema}.gold_production_quality_kpi [partitioned by month(reporting_month)]")
    print(f"    {catalog}.{gold_schema}.gold_complaint_analysis      [table]")
    print(f"    {catalog}.{gold_schema}.gold_machine_availability    [table]")
    print("=" * 70)

    spark.stop()


if __name__ == "__main__":
    main()
