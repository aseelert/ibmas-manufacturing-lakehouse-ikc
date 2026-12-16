#!/usr/bin/env python3
# -----------------------------------------------------------------------------
#  merge_medallion.py — incremental MERGE INTO medallion for the Kafka add-on
#
#  Location  : 02-spark/spark/merge_medallion.py
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : Medallion Lakehouse — dbt + IKC demo (optional Kafka add-on)
#
#  FLOW (no raw layer: the sink writes BRONZE directly)
#  ----------------------------------------------------
#    Kafka topics -> Kafka Connect Iceberg sink -> bronze tables
#        iceberg_data.<WXD_KAFKA_SCHEMA>.bronze_<source>   (kafka_lh_02_bronze, append-only,
#        typed Avro + _kafka_metadata{topic,partition,offset,timestamp}; a re-sent
#        message is a duplicate row)
#    -> THIS job (watsonx.data Spark engine)
#        1. reads only what is NEW in each bronze table (Iceberg incremental
#           snapshot read, watermark kept in a state table in the silver schema)
#        2. de-duplicates the batch by business key (latest Kafka offset wins)
#        3. MERGE INTO silver   (same typing/cleaning/enrichment as dbt silver;
#                                the upsert removes duplicates across batches)
#        4. MERGE INTO gold     (full recompute from silver, merged on the mart
#                                grain; stale groups deleted) -> equals dbt gold
#    Bronze itself is never rewritten: it stays the append-only audit trail.
#
#  The existing load_medallion.py rebuilds everything from the raw tables with
#  createOrReplace and never merges. This job is the incremental counterpart for
#  the Kafka bronze tables. The transformation logic below is a COPY of
#  load_medallion.py (itself a copy of 01-dbt/models/silver|gold) on purpose:
#  the application is submitted as ONE file to S3, so it cannot import its
#  sibling. When a dbt silver/gold model changes, change load_medallion.py AND
#  this file, then run the EXCEPT parity queries (scripts/spark/merge_parity.py).
#
#  SCHEMAS (never the dbt ones)
#  ----------------------------
#    dbt          : dbt_lh_01_raw|02_bronze|03_silver|04_gold
#    spark track  : spark_lh_01_raw|02_bronze|03_silver|04_gold
#    kafka track  : kafka_lh_02_bronze (written by the sink, READ here)
#                   kafka_lh_03_silver|04_gold (written by THIS job),
#                   with the SAME table names as the other paths (bronze_x,
#                   silver_x, gold_x) so the parity queries are a straight
#                   schema swap. The job refuses to start when a
#                   silver/gold schema equals a dbt/spark schema
#                   (WXD_KAFKA_MERGE_ALLOW_DBT_SCHEMAS=true overrides).
#
#  MERGE KEYS (business key, NOT the Kafka message key where they differ)
#  ----------------------------------------------------------------------
#    sap_production_orders : bronze AuftragsNummer      silver order_number
#                            (autoIncID is NOT unique in the data: 3 497 distinct
#                            values over 5 552 rows; AuftragsNummer is unique)
#    sap_operations        : bronze autoIncID           silver operation_row_id
#    babtec_complaints     : bronze autoIncID           silver complaint_row_id
#    component_state       : bronze row_id              silver state_row_id (now in dbt and spark silver too)
#    gold kpi              : (plant_id, reporting_month, order_type)
#    gold machine avail.   : (component_name, state_date)
#    gold complaint anal.  : no unique grain (complaint_number repeats) ->
#                            atomic full overwrite of the mart
#
#  ENV (all optional; submit_job.py --mode merge propagates them)
#  ---------------------------------------------------------------
#  WXD_SPARK_CATALOG              Iceberg catalog                     (iceberg_data)
#  WXD_KAFKA_SCHEMA               bronze schema the sink writes       (kafka_lh_02_bronze)
#  WXD_KAFKA_MERGE_SCHEMA         prefix of the schemas               (kafka_lh)
#  WXD_KAFKA_MERGE_SILVER_SCHEMA  / _GOLD_ overrides                  (<prefix>_03_silver ...)
#  WXD_KAFKA_MERGE_ENTITIES       comma list of entities              (all four)
#  WXD_KAFKA_MERGE_FULL_REFRESH   true = ignore the watermark, re-merge the whole
#                                 bronze table (idempotent)           (false)
#  WXD_KAFKA_MERGE_GOLD           build gold marts                    (true)
#  WXD_KAFKA_MERGE_GOLD_MODE      merge | overwrite                   (merge)
#  WXD_KAFKA_MERGE_ALLOW_DBT_SCHEMAS  see above                       (false)
#  WXD_SCHEMA                     dbt prefix, only for the safety guard (dbt_lh)
#  WXD_SPARK_INGEST_BATCH_ID      stamped on silver rows              (UTC timestamp)
# -----------------------------------------------------------------------------
"""PySpark job: Kafka bronze tables -> MERGE INTO silver -> gold (dbt parity)."""

from __future__ import annotations

import os
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

# F.months() is deprecated since Spark 4.0 (FutureWarning on every run); partitioning.months replaces it.
try:
    from pyspark.sql.functions import partitioning as _partitioning
    _months = _partitioning.months
except ImportError:          # Spark < 4.0 has no partitioning module
    _months = F.months
from pyspark.sql.types import (
    DateType, DoubleType, IntegerType, LongType, StringType
)

# Same state sets as silver_opcua_component_states.sql / load_medallion.py
PRODUCTIVE_STATES = {"RUNNING", "AUTOMATIC", "HALBAUTOMATIC", "PRODUCING", "AUTO"}
DOWNTIME_STATES = {"STOPPED", "ABORTED", "STOPPEDMACH", "STOERUNG", "INTERRUPTED"}

# ---------------------------------------------------------------------------
# Entity configuration. The entity key is the Kafka topic/entity name; "bronze" is the
# table Kafka Connect writes in kafka_lh_02_bronze (same name as the other paths).
# bronze_cols mirrors the explicit select list of 01-dbt/models/bronze/*.sql (the Spark
# track keeps a few more source columns; the dbt list is the contract). row_id of
# component_state is the merge key (dbt drops it).
# ---------------------------------------------------------------------------
ENTITIES: dict[str, dict] = {
    "sap_production_orders": {
        "bronze": "bronze_sap_production_orders",
        "silver": "silver_sap_production_orders",
        "bronze_key": ["AuftragsNummer"],
        "silver_key": ["order_number"],
        "silver_partition": "order_registration_date",
        "bronze_cols": [
            "autoIncID", "Werk", "AuftragsNummer", "ErfassungsDatum",
            "geplanterStartTermin", "geplanterEndTermin", "ersteRueckMeldung",
            "letzteRueckMeldung", "technischesAbschlussdatum", "AuftragsMenge",
            "WarenEingangsMenge", "eingeplanterAusschuss", "ungeplanterAusschuss",
            "BasisMengenEinheit", "AuftragsArt", "Disponent", "FertigungsSteuerer",
            "PruefLos",
        ],
    },
    "sap_operations": {
        "bronze": "bronze_sap_operations",
        "silver": "silver_sap_operations",
        "bronze_key": ["autoIncID"],
        "silver_key": ["operation_row_id"],
        "silver_partition": None,
        "bronze_cols": [
            "autoIncID", "WerksNummer", "AuftragsNummer", "Vorgangsnummer",
            "Arbeitsplatz", "MengeZumVorgang", "GutmengeGesamtRueckgemeldet",
            "AusschussmengeZumVorgang", "AusschussGesamtRueckgemeldet",
            "MengenEinheitZumVorgang", "KurztextZumVorgang",
            "SpaetesterTerminierterDurchfuehrStart", "SpaetesteTerminierteDurchfuehrEnde",
            "IstStartVorgang", "IstEndeVorgang",
        ],
    },
    "babtec_complaints": {
        "bronze": "bronze_babtec_complaints",
        "silver": "silver_babtec_complaints",
        "bronze_key": ["autoIncID"],
        "silver_key": ["complaint_row_id"],
        "silver_partition": "complaint_created_date",
        "bronze_cols": [
            "autoIncID", "REK_VORGANG_NR", "FAUF", "REK_ANGELEGT_AM", "REK_BEENDET_AM",
            "REKT_BEZ", "REK_STATUS", "ART_NR", "FH_MC", "FH_BEZ",
            "ABTEILUNG_ERSTELLER", "ABTEILUNG_QMANAGER",
            "REKLAMATION_BENUTZER_STANDORT", "REKA_GRUND",
        ],
    },
    "component_state": {
        "bronze": "bronze_opcua_component_states",
        "silver": "silver_opcua_component_states",
        "bronze_key": ["row_id"],
        "silver_key": ["state_row_id"],
        "silver_partition": "state_start_ts",
        "bronze_cols": [
            "row_id", "component_type_name", "component_state_start",
            "component_state_end", "operating_state_short", "operating_state_description",
        ],
    },
}

# Gold marts: name -> (silver entities it reads, merge grain or None = overwrite)
GOLD = {
    "gold_production_quality_kpi": (["sap_production_orders"],
                                    ["plant_id", "reporting_month", "order_type"]),
    "gold_complaint_analysis": (["babtec_complaints", "sap_production_orders"], None),
    "gold_machine_availability": (["component_state"], ["component_name", "state_date"]),
}

STATE_TABLE = "merge_state"
# The name the engine lists. Keep it equal to submit_job.py MERGE_JOB_NAME: the use case is in the name.
APP_NAME = "lakehouse-merge-kafka"


def _flag(name: str, default: bool) -> bool:
    v = os.getenv(name, "").strip().lower()
    if not v:
        return default
    return v in {"1", "true", "yes", "on"}


def log(msg: str) -> None:
    print(msg, flush=True)


# ---------------------------------------------------------------------------
# Timestamp differencing — mirrors Presto's date_diff() (see load_medallion.py)
# ---------------------------------------------------------------------------
def date_diff_trunc(start_col: str, end_col: str, unit_seconds: float):
    return F.floor(
        (F.col(end_col).cast(DoubleType()) - F.col(start_col).cast(DoubleType()))
        / unit_seconds
    ).cast(DoubleType())


# ===========================================================================
# Silver transformations — copied from load_medallion.py (== dbt silver/*.sql).
# Input: a bronze-shaped DataFrame (bronze columns + the three audit columns).
# ===========================================================================
def silver_sap_production_orders(b, run_ts):
    return (
        b.select(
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
            F.col("_ingested_at"), F.col("_source_file"), F.col("_ingest_batch_id"),
        )
        .withColumn("order_duration_planned_days",
            F.when(F.col("planned_start_date").isNotNull() & F.col("planned_end_date").isNotNull(),
                   F.datediff(F.col("planned_end_date"), F.col("planned_start_date"))))
        .withColumn("delivery_delay_days",
            F.when(F.col("planned_end_date").isNotNull() & F.col("last_feedback_date").isNotNull(),
                   F.datediff(F.col("last_feedback_date"), F.col("planned_end_date"))))
        .withColumn("scrap_rate_planned",
            F.when(F.col("order_quantity") > 0,
                   F.col("planned_scrap_qty").cast(DoubleType()) / F.col("order_quantity").cast(DoubleType())))
        .withColumn("scrap_rate_unplanned",
            F.when(F.col("order_quantity") > 0,
                   F.col("unplanned_scrap_qty").cast(DoubleType()) / F.col("order_quantity").cast(DoubleType())))
        .withColumn("order_completion_pct",
            F.when(F.col("order_quantity") > 0,
                   F.col("goods_receipt_quantity").cast(DoubleType()) / F.col("order_quantity").cast(DoubleType())))
        .withColumn("_transformed_at", run_ts)
    )


def silver_sap_operations(b, run_ts):
    return (
        b.select(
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
            F.col("_ingested_at"), F.col("_source_file"), F.col("_ingest_batch_id"),
        )
        .withColumn("operation_duration_scheduled_hrs",
            F.when(F.col("scheduled_start_date").isNotNull() & F.col("scheduled_end_date").isNotNull(),
                   date_diff_trunc("scheduled_start_date", "scheduled_end_date", 60.0) / 60.0))
        .withColumn("operation_duration_actual_hrs",
            F.when(F.col("actual_start_date").isNotNull() & F.col("actual_end_date").isNotNull(),
                   date_diff_trunc("actual_start_date", "actual_end_date", 60.0) / 60.0))
        .withColumn("is_operation_started", F.col("actual_start_date").isNotNull())
        .withColumn("is_operation_completed", F.col("actual_end_date").isNotNull())
        .withColumn("scrap_rate_operation",
            F.when(F.col("operation_quantity") > 0,
                   F.col("total_scrap_confirmed").cast(DoubleType())
                   / F.col("operation_quantity").cast(DoubleType())))
        .withColumn("_transformed_at", run_ts)
    )


def silver_babtec_complaints(b, run_ts):
    return (
        b.select(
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
            F.col("_ingested_at"), F.col("_source_file"), F.col("_ingest_batch_id"),
        )
        .withColumn("resolution_days",
            F.when(F.col("complaint_closed_date").isNotNull() & F.col("complaint_created_date").isNotNull(),
                   F.datediff(F.col("complaint_closed_date"), F.col("complaint_created_date"))))
        .withColumn("is_open", F.col("complaint_closed_date").isNull())
        .withColumn("complaint_year", F.year(F.col("complaint_created_date")))
        .withColumn("complaint_month", F.date_format(F.col("complaint_created_date"), "yyyy-MM"))
        .withColumn("_transformed_at", run_ts)
    )


def silver_opcua_component_states(b, run_ts):
    return (
        b.select(
            F.col("row_id")                                   .alias("state_row_id"),   # merge key
            F.trim(F.col("component_type_name"))              .alias("component_name"),
            F.to_timestamp(F.col("component_state_start"))    .alias("state_start_ts"),
            F.to_timestamp(F.col("component_state_end"))      .alias("state_end_ts"),
            F.trim(F.col("operating_state_short"))            .alias("operating_state_short"),
            F.trim(F.col("operating_state_description"))      .alias("operating_state_description"),
            F.col("_ingested_at"), F.col("_source_file"), F.col("_ingest_batch_id"),
        )
        .withColumn("state_duration_minutes",
            F.when(F.col("state_start_ts").isNotNull() & F.col("state_end_ts").isNotNull(),
                   date_diff_trunc("state_start_ts", "state_end_ts", 1.0) / 60.0))
        .withColumn("state_category",
            F.when(F.trim(F.col("operating_state_short")).isin(*PRODUCTIVE_STATES), "PRODUCTIVE")
             .when(F.trim(F.col("operating_state_short")).isin(*DOWNTIME_STATES), "DOWNTIME")
             .otherwise("OTHER"))
        # false for a null state, like dbt's `case ... else false` (isin() on null gives NULL)
        .withColumn("is_productive", F.coalesce(F.trim(F.col("operating_state_short")).isin(*PRODUCTIVE_STATES), F.lit(False)))
        .withColumn("is_downtime", F.coalesce(F.trim(F.col("operating_state_short")).isin(*DOWNTIME_STATES), F.lit(False)))
        .withColumn("state_date", F.to_date(F.col("state_start_ts")))
        .withColumn("state_month", F.date_format(F.col("state_start_ts"), "yyyy-MM"))
        .withColumn("_transformed_at", run_ts)
    )


SILVER_FN = {
    "sap_production_orders": silver_sap_production_orders,
    "sap_operations": silver_sap_operations,
    "babtec_complaints": silver_babtec_complaints,
    "component_state": silver_opcua_component_states,
}


# ===========================================================================
# Gold transformations — copied from load_medallion.py (== dbt gold/*.sql).
# ===========================================================================
def gold_production_quality_kpi(s_orders):
    return (
        s_orders
        .filter(F.col("order_registration_date").isNotNull())
        .groupBy(
            F.col("plant_id"),
            F.date_trunc("month", F.col("order_registration_date")).cast(DateType()).alias("reporting_month"),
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
            F.count(F.when(F.col("delivery_delay_days").isNotNull() & (F.col("delivery_delay_days") <= 0), 1))
                                                                                   .alias("on_time_orders"),
            F.count(F.when(F.col("delivery_delay_days").isNotNull() & (F.col("delivery_delay_days") > 0), 1))
                                                                                   .alias("late_orders"),
            F.count(F.when(F.col("delivery_delay_days").isNotNull(), 1))          .alias("orders_with_delay_data"),
            F.avg("order_duration_planned_days")                                   .alias("avg_planned_lead_time_days"),
            F.avg("delivery_delay_days")                                           .alias("avg_delivery_delay_days"),
        )
        .withColumn("on_time_delivery_pct",
            F.when(F.col("orders_with_delay_data") > 0,
                   F.col("on_time_orders").cast(DoubleType()) / F.col("orders_with_delay_data").cast(DoubleType())))
        .withColumn("_computed_at", F.current_timestamp())
    )


def gold_complaint_analysis(s_complaints, s_orders):
    orders_slim = s_orders.select(
        "order_number", "plant_id", "order_type", "unit_of_measure",
        "order_quantity", "planned_start_date", "planned_end_date",
        "order_registration_date", "scrap_rate_planned", "scrap_rate_unplanned",
    )
    return (
        s_complaints.alias("c")
        .join(orders_slim.alias("o"), on="order_number", how="left")
        .select(
            F.col("c.complaint_number"), F.col("c.order_number"),
            F.col("c.complaint_created_date"), F.col("c.complaint_closed_date"),
            F.col("c.complaint_category"), F.col("c.complaint_status"),
            F.col("c.is_open"), F.col("c.resolution_days"),
            F.col("c.complaint_year"), F.col("c.complaint_month"),
            F.col("c.failure_mode_code"), F.col("c.failure_mode_description"),
            F.col("c.article_number"), F.col("c.creating_department"),
            F.col("c.quality_manager_department"), F.col("c.complaint_location"),
            F.col("c.complaint_reason_text"),
            F.col("o.plant_id")               .alias("order_plant_id"),
            F.col("o.order_type"),
            F.col("o.order_quantity")         .alias("order_planned_qty"),
            F.col("o.unit_of_measure")        .alias("order_uom"),
            F.col("o.order_registration_date").alias("order_registered_date"),
            F.col("o.planned_start_date")     .alias("order_planned_start"),
            F.col("o.planned_end_date")       .alias("order_planned_end"),
            F.col("o.scrap_rate_planned")     .alias("order_scrap_rate_planned"),
            F.col("o.scrap_rate_unplanned")   .alias("order_scrap_rate_unplanned"),
        )
        .withColumn("days_order_to_complaint",
            F.when(F.col("complaint_created_date").isNotNull() & F.col("order_registered_date").isNotNull(),
                   F.datediff(F.col("complaint_created_date"), F.col("order_registered_date"))))
        .withColumn("resolution_tier",
            F.when(F.col("is_open"), "OPEN")
             .when(F.col("resolution_days") <= 3, "FAST (<=3 days)")
             .when(F.col("resolution_days") <= 14, "NORMAL (4-14 days)")
             .when(F.col("resolution_days") <= 30, "SLOW (15-30 days)")
             .otherwise("ESCALATED (>30 days)"))
    )


def gold_machine_availability(s_states):
    states_notnull = s_states.filter(F.col("state_date").isNotNull())
    daily = (
        states_notnull
        .groupBy("component_name", "state_date", "state_month")
        .agg(
            F.count("*")                                                            .alias("total_intervals"),
            F.count(F.when(F.col("is_productive"), 1))                             .alias("productive_intervals"),
            F.count(F.when(F.col("is_downtime"), 1))                               .alias("downtime_intervals"),
            F.sum("state_duration_minutes")                                         .alias("total_duration_minutes"),
            F.sum(F.when(F.col("is_productive"), F.col("state_duration_minutes"))) .alias("productive_minutes"),
            F.sum(F.when(F.col("is_downtime"), F.col("state_duration_minutes")))   .alias("downtime_minutes"),
            F.sum(F.when(~F.col("is_productive") & ~F.col("is_downtime"),
                         F.col("state_duration_minutes")))                          .alias("other_minutes"),
            F.avg(F.when(F.col("is_productive"), F.col("state_duration_minutes"))) .alias("avg_productive_interval_min"),
            F.avg(F.when(F.col("is_downtime"), F.col("state_duration_minutes")))   .alias("avg_downtime_interval_min"),
            F.countDistinct("operating_state_short")                                .alias("distinct_states"),
        )
    )
    state_counts = (
        states_notnull
        .groupBy("component_name", "state_date", "operating_state_short")
        .agg(F.count("*").alias("state_count"))
    )
    win = Window.partitionBy("component_name", "state_date").orderBy(
        F.col("state_count").desc(), F.col("operating_state_short").asc())
    top_state = (
        state_counts.withColumn("rn", F.row_number().over(win)).filter(F.col("rn") == 1)
        .select("component_name", "state_date", F.col("operating_state_short").alias("most_frequent_state"))
    )
    return (
        daily.join(top_state, on=["component_name", "state_date"], how="left")
        .withColumn("availability_pct",
            F.when(F.col("total_duration_minutes") > 0,
                   F.col("productive_minutes").cast(DoubleType()) / F.col("total_duration_minutes").cast(DoubleType())))
        .withColumn("downtime_pct",
            F.when(F.col("total_duration_minutes") > 0,
                   F.col("downtime_minutes").cast(DoubleType()) / F.col("total_duration_minutes").cast(DoubleType())))
        .withColumn("_computed_at", F.current_timestamp())
    )


GOLD_PARTITION = {
    "gold_production_quality_kpi": "reporting_month",
    "gold_complaint_analysis": None,
    "gold_machine_availability": None,
}


# ===========================================================================
# Iceberg helpers
# ===========================================================================
def table_exists(spark, fqn: str) -> bool:
    try:
        spark.table(fqn).schema   # resolves the relation only; raises AnalysisException if absent
        return True
    except Exception:  # noqa: BLE001 — missing table or namespace
        return False


def ensure_table(spark, df, fqn: str, partition_col: str | None = None) -> bool:
    """Create an empty Iceberg v2 PARQUET table shaped like *df* if it is missing."""
    if table_exists(spark, fqn):
        return False
    w = (
        df.limit(0).writeTo(fqn)
        .tableProperty("format-version", "2")
        .tableProperty("write.format.default", "parquet")
        .tableProperty("write.merge.mode", "copy-on-write")
        .tableProperty("write.update.mode", "copy-on-write")
        .tableProperty("write.delete.mode", "copy-on-write")
    )
    if partition_col:
        w = w.partitionedBy(_months(partition_col))
    w.create()
    log(f"  [create] {fqn}")
    return True


def merge_into(spark, target: str, source_view: str, key_cols: list[str],
               null_safe: bool = False) -> None:
    op = "<=>" if null_safe else "="
    on = " AND ".join(f"t.`{k}` {op} s.`{k}`" for k in key_cols)
    spark.sql(
        f"MERGE INTO {target} t USING {source_view} s ON {on} "
        f"WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )


def current_snapshot_id(spark, fqn: str):
    rows = spark.sql(
        f"SELECT s.snapshot_id FROM {fqn}.snapshots s "
        f"JOIN {fqn}.history h ON s.snapshot_id = h.snapshot_id "
        f"WHERE h.is_current_ancestor ORDER BY s.committed_at DESC LIMIT 1"
    ).collect()
    return rows[0][0] if rows else None


def snapshot_exists(spark, fqn: str, snapshot_id: int) -> bool:
    """True when the snapshot is still in the table AND an ancestor of the current one."""
    return spark.sql(
        f"SELECT 1 FROM {fqn}.snapshots s JOIN {fqn}.history h ON s.snapshot_id = h.snapshot_id "
        f"WHERE h.is_current_ancestor AND s.snapshot_id = {int(snapshot_id)}"
    ).count() > 0


# --- watermark state ---------------------------------------------------------
def ensure_state_table(spark, fqn: str) -> None:
    if table_exists(spark, fqn):
        return
    spark.sql(
        f"CREATE TABLE {fqn} (entity STRING, landing_table STRING, last_snapshot_id BIGINT, "
        f"last_run_at TIMESTAMP, batch_id STRING, rows_read BIGINT, rows_merged BIGINT) "
        f"USING iceberg TBLPROPERTIES ('format-version'='2','write.format.default'='parquet')"
    )
    log(f"  [create] {fqn}")


def read_watermark(spark, fqn: str, entity: str):
    rows = spark.sql(
        f"SELECT last_snapshot_id FROM {fqn} WHERE entity = '{entity}'").collect()
    return rows[0][0] if rows else None


def write_watermark(spark, fqn, entity, landing, snapshot_id, batch_id, n_read, n_merged) -> None:
    df = spark.createDataFrame(
        [(entity, landing, int(snapshot_id), datetime.now(timezone.utc), batch_id,
          int(n_read), int(n_merged))],
        "entity string, landing_table string, last_snapshot_id bigint, "
        "last_run_at timestamp, batch_id string, rows_read bigint, rows_merged bigint",
    )
    df.createOrReplaceTempView("_wm_src")
    spark.sql(
        f"MERGE INTO {fqn} t USING _wm_src s ON t.entity = s.entity "
        f"WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )


# --- batch read + dedupe -----------------------------------------------------
def read_landing_batch(spark, landing: str, last_snapshot, full: bool, targets_ready: bool):
    # `landing` = the Kafka-written bronze table (name kept from the old landing design).
    """Return (DataFrame|None, end_snapshot_id|None, mode).

    mode: 'empty' (no snapshot), 'up-to-date', 'incremental' or 'full'.
    Incremental = Iceberg start-snapshot-id (exclusive) .. end-snapshot-id (inclusive),
    append snapshots only; a missing/expired/rolled-back start snapshot, a missing
    target table or a full refresh falls back to the whole table at end-snapshot-id
    (safe: MERGE is idempotent).
    """
    cur = current_snapshot_id(spark, landing)
    if cur is None:
        return None, None, "empty"
    if not full and targets_ready and last_snapshot is not None and int(last_snapshot) == int(cur):
        return None, cur, "up-to-date"
    rd = spark.read.format("iceberg")
    if full or not targets_ready or last_snapshot is None or not snapshot_exists(spark, landing, last_snapshot):
        if last_snapshot is not None and not full and targets_ready:
            log(f"  [warn] watermark snapshot {last_snapshot} no longer in {landing}; full re-merge")
        return rd.option("snapshot-id", int(cur)).load(landing), cur, "full"
    return (rd.option("start-snapshot-id", int(last_snapshot))
              .option("end-snapshot-id", int(cur)).load(landing), cur, "incremental")


def ordering_exprs(df):
    """Newest-first ordering of duplicate keys inside one batch.

    Uses the Kafka coordinates when the sink adds them (Iceberg Kafka Connect
    KafkaMetadataTransform -> struct column `_kafka_metadata{topic,partition,offset,
    timestamp}`, or flat `_kafka_offset` / `_kafka_timestamp`). Without them there is
    NO ordering information in an append-only bronze table: ties are broken by a
    row hash (deterministic, arbitrary) and the caller warns.
    """
    cols = {c.lower(): c for c in df.columns}
    if "_kafka_metadata" in cols:
        m = F.col(cols["_kafka_metadata"])
        return [m["offset"].desc_nulls_last(), m["timestamp"].desc_nulls_last()], True
    ordered = []
    for flat in ("_kafka_offset", "_kafka_timestamp"):
        if flat in cols:
            ordered.append(F.col(cols[flat]).desc_nulls_last())
    if ordered:
        return ordered, True
    return [F.xxhash64(*df.columns).desc()], False


def dedupe_by_key(df, key_cols: list[str]):
    order, has_kafka_order = ordering_exprs(df)
    w = Window.partitionBy(*[F.col(k) for k in key_cols]).orderBy(*order)
    return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn"), has_kafka_order


def build_view(df, name: str) -> str:
    df.createOrReplaceTempView(name)
    return name


# ===========================================================================
# Per-entity pipeline: bronze (written by the Kafka sink) -> silver
# ===========================================================================
def process_entity(spark, cfg, entity: str, run_ts, run_ts_lit, batch_id: str, full: bool) -> dict:
    e = ENTITIES[entity]
    cat = cfg["catalog"]
    bronze_t = f"{cat}.{cfg['bronze']}.{e['bronze']}"
    silver_t = f"{cat}.{cfg['silver']}.{e['silver']}"
    state_t = f"{cat}.{cfg['silver']}.{STATE_TABLE}"
    res = {"entity": entity, "mode": "skipped", "read": 0, "merged": 0, "changed": False}

    log(f"\n[{entity}] bronze {bronze_t}")
    if not table_exists(spark, bronze_t):
        log(f"  [skip] bronze table does not exist yet (Kafka Connect has not committed)")
        res["mode"] = "no-bronze-table"
        return res

    last = read_watermark(spark, state_t, entity) if table_exists(spark, state_t) else None
    targets_ready = table_exists(spark, silver_t)
    batch, end_snap, mode = read_landing_batch(spark, bronze_t, last, full, targets_ready)
    res["mode"] = mode
    log(f"  watermark={last} current={end_snap} mode={mode}")
    if batch is None:
        return res

    missing = [c for c in e["bronze_cols"] if c.lower() not in {x.lower() for x in batch.columns}]
    if missing:
        raise RuntimeError(f"{bronze_t} lacks expected columns {missing} (schema drift)")

    batch = batch.persist()
    n_read = batch.count()
    res["read"] = n_read
    log(f"  rows read from bronze: {n_read}")

    if n_read > 0:
        keyed = batch
        for k in e["bronze_key"]:
            keyed = keyed.filter(F.col(k).isNotNull())
        n_null = n_read - keyed.count()
        if n_null:
            log(f"  [warn] {n_null} rows with a NULL business key {e['bronze_key']} ignored")

        latest, has_order = dedupe_by_key(keyed, e["bronze_key"])
        latest = latest.persist()
        n_latest = latest.count()
        res["merged"] = n_latest
        n_dup = (n_read - n_null) - n_latest
        if n_dup > 0:
            log(f"  de-duplicated {n_dup} older versions of the same key inside the batch"
                + ("" if has_order else
                   "  [warn] bronze has no Kafka offset/timestamp column: the winner among "
                   "duplicates is arbitrary (add the KafkaMetadataTransform to the sink)"))

        # ---- silver: same logic as dbt silver. The sink does not write the audit
        # columns the silver functions expect, so they are derived here (in memory;
        # bronze is never modified).
        silver_input = (
            latest.select(*e["bronze_cols"])
            .withColumn("_ingested_at", run_ts_lit)
            .withColumn("_source_file", F.lit(f"kafka/{entity}"))
            .withColumn("_ingest_batch_id", F.lit(batch_id))
        )
        silver_df = SILVER_FN[entity](silver_input, run_ts_lit)
        sk = e["silver_key"]
        n_silver = silver_df.count()
        n_distinct = silver_df.select(*sk).distinct().count()
        if n_silver != n_distinct:
            raise RuntimeError(
                f"{silver_t}: {n_silver - n_distinct} duplicate silver keys {sk} in one batch "
                f"(e.g. raw keys that differ only by whitespace) - MERGE would fail")
        ensure_table(spark, silver_df, silver_t, e["silver_partition"])
        merge_into(spark, silver_t, build_view(silver_df, f"_src_silver_{entity}"), sk)
        log(f"  [OK] MERGE INTO {silver_t}")
        res["changed"] = True
        latest.unpersist()
    batch.unpersist()

    # Advance the watermark only after silver is merged.
    ensure_state_table(spark, state_t)
    write_watermark(spark, state_t, entity, bronze_t, end_snap, batch_id, res["read"], res["merged"])
    log(f"  [OK] watermark -> snapshot {end_snap}")
    return res


# ===========================================================================
# Gold
# ===========================================================================
def build_gold(spark, cfg, entities_done: dict, full: bool) -> list[str]:
    cat = cfg["catalog"]
    gold_schema = cfg["gold"]
    silver_schema = cfg["silver"]
    built = []

    def silver(name):
        return spark.table(f"{cat}.{silver_schema}.{ENTITIES[name]['silver']}")

    for mart, (needs, grain) in GOLD.items():
        target = f"{cat}.{gold_schema}.{mart}"
        inputs_ok = all(table_exists(spark, f"{cat}.{silver_schema}.{ENTITIES[n]['silver']}") for n in needs)
        if not inputs_ok:
            log(f"\n[gold] {mart}: skipped (silver input missing)")
            continue
        touched = any(entities_done.get(n, {}).get("changed") for n in needs)
        if not (touched or full or not table_exists(spark, target)):
            log(f"\n[gold] {mart}: up to date (no new silver rows)")
            continue

        if mart == "gold_production_quality_kpi":
            df = gold_production_quality_kpi(silver("sap_production_orders"))
        elif mart == "gold_complaint_analysis":
            df = gold_complaint_analysis(silver("babtec_complaints"), silver("sap_production_orders"))
        else:
            df = gold_machine_availability(silver("component_state"))

        created = ensure_table(spark, df, target, GOLD_PARTITION[mart])
        df = df.persist()
        n = df.count()
        if grain is None or cfg["gold_mode"] == "overwrite":
            # Atomic full replace in ONE Iceberg snapshot (no unique grain, or requested).
            df.writeTo(target).overwrite(F.lit(True))
            log(f"\n[gold] {mart}: OVERWRITE ({n} rows)")
        else:
            src = build_view(df, f"_src_{mart}")
            merge_into(spark, target, src, grain, null_safe=True)
            # Groups that no longer exist in the recompute (e.g. an order moved to
            # another month) must go; MERGE alone never deletes.
            cond = " AND ".join(f"s.`{k}` <=> t.`{k}`" for k in grain)
            try:
                spark.sql(f"DELETE FROM {target} t WHERE NOT EXISTS (SELECT 1 FROM {src} s WHERE {cond})")
                log(f"\n[gold] {mart}: MERGE INTO on {grain} + stale-group DELETE ({n} groups)")
            except Exception as exc:  # noqa: BLE001 — engine without subquery DELETE support
                log(f"\n[gold] {mart}: MERGE done, stale-group DELETE failed ({type(exc).__name__}); "
                    f"falling back to atomic OVERWRITE ({n} groups)")
                df.writeTo(target).overwrite(F.lit(True))
        df.unpersist()
        built.append(mart)
    return built


# ===========================================================================
def resolve_config() -> dict:
    catalog = os.getenv("WXD_SPARK_CATALOG", "iceberg_data")
    dbt_prefix = os.getenv("WXD_SCHEMA", "dbt_lh")
    spark_prefix = os.getenv("WXD_SPARK_SCHEMA", "spark_lh")
    base = os.getenv("WXD_KAFKA_MERGE_SCHEMA", "kafka_lh")
    cfg = {
        "catalog": catalog,
        "bronze": os.getenv("WXD_KAFKA_SCHEMA", f"{base}_02_bronze"),
        "silver": os.getenv("WXD_KAFKA_MERGE_SILVER_SCHEMA", f"{base}_03_silver"),
        "gold": os.getenv("WXD_KAFKA_MERGE_GOLD_SCHEMA", f"{base}_04_gold"),
        "gold_mode": os.getenv("WXD_KAFKA_MERGE_GOLD_MODE", "merge").strip().lower(),
        "gold_enabled": _flag("WXD_KAFKA_MERGE_GOLD", True),
        "full": _flag("WXD_KAFKA_MERGE_FULL_REFRESH", False),
        "batch_id": os.getenv("WXD_SPARK_INGEST_BATCH_ID", "")
                    or "kafka-merge-" + datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S"),
    }
    if cfg["gold_mode"] not in {"merge", "overwrite"}:
        raise SystemExit(f"WXD_KAFKA_MERGE_GOLD_MODE must be merge|overwrite, got {cfg['gold_mode']!r}")
    wanted = [x.strip() for x in os.getenv("WXD_KAFKA_MERGE_ENTITIES", "").split(",") if x.strip()]
    unknown = [x for x in wanted if x not in ENTITIES]
    if unknown:
        raise SystemExit(f"unknown entities {unknown}; known: {sorted(ENTITIES)}")
    cfg["entities"] = wanted or list(ENTITIES)

    # Safety: never write into the schemas the dbt / Spark tracks own. Bronze is only
    # read here (the sink writes it), so it is not part of the write guard; but it must
    # not be a dbt/spark schema either, or this job would merge another track's data.
    protected = {f"{p}_{x}" for p in (dbt_prefix, spark_prefix)
                 for x in ("01_raw", "02_bronze", "03_silver", "04_gold")}
    clash = [s for s in (cfg["bronze"], cfg["silver"], cfg["gold"]) if s in protected]
    if clash and not _flag("WXD_KAFKA_MERGE_ALLOW_DBT_SCHEMAS", False):
        raise SystemExit(
            f"refusing to use {clash}: these belong to the dbt / Spark tracks. "
            f"Set WXD_KAFKA_MERGE_SCHEMA (or WXD_KAFKA_SCHEMA / the silver and gold "
            f"overrides) or WXD_KAFKA_MERGE_ALLOW_DBT_SCHEMAS=true if you really mean it.")
    return cfg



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
    cfg = resolve_config()
    _a = _cli_overrides()
    cfg["bronze"] = _a.get("bronze_schema", cfg["bronze"])
    cfg["silver"] = _a.get("silver_schema", cfg["silver"])
    cfg["gold"] = _a.get("gold_schema", cfg["gold"])
    cfg["batch_id"] = _a.get("batch_id", cfg["batch_id"])
    cat = cfg["catalog"]

    log("=" * 70)
    log("  Medallion Lakehouse — Kafka bronze -> MERGE INTO silver/gold")
    log("=" * 70)
    log(f"  Bronze schema : {cat}.{cfg['bronze']}  (written by the Kafka sink, read-only here)")
    log(f"  Silver schema : {cat}.{cfg['silver']}")
    log(f"  Gold schema   : {cat}.{cfg['gold']}  (mode {cfg['gold_mode']}, enabled {cfg['gold_enabled']})")
    log(f"  Entities      : {', '.join(cfg['entities'])}")
    log(f"  Full refresh  : {cfg['full']}")
    log(f"  Batch ID      : {cfg['batch_id']}")

    spark = (
        SparkSession.builder
        .appName(APP_NAME)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .getOrCreate()
    )

    for schema in (cfg["silver"], cfg["gold"]):   # bronze belongs to the sink
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {cat}.{schema}")

    # One timestamp for the whole run: silver audit columns agree.
    run_dt = spark.sql("SELECT current_timestamp()").collect()[0][0]
    run_ts_lit = F.lit(run_dt)

    results: dict[str, dict] = {}
    for entity in cfg["entities"]:
        results[entity] = process_entity(spark, cfg, entity, run_dt, run_ts_lit,
                                         cfg["batch_id"], cfg["full"])

    built: list[str] = []
    if cfg["gold_enabled"]:
        built = build_gold(spark, cfg, results, cfg["full"])

    log("\n" + "=" * 70)
    log("  Kafka merge complete.")
    for ent, r in results.items():
        log(f"    {ent:<24} mode={r['mode']:<16} read={r['read']:<8} keys merged={r['merged']}")
    log(f"    gold marts rebuilt: {', '.join(built) if built else 'none'}")
    log("=" * 70)
    spark.stop()


if __name__ == "__main__":
    try:
        main()
    except SystemExit:
        raise
    except Exception as exc:  # noqa: BLE001 — print then re-raise so the app ends FAILED
        print(f"[FATAL] {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
        raise
