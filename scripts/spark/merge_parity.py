#!/usr/bin/env python3
"""EXCEPT parity queries: dbt medallion vs the Kafka MERGE medallion.

Row counts prove nothing (every layer had equal counts while half the rows of a gold
table held different values - see the spark/dbt gold parity note). The only valid test
is a two-way EXCEPT over the shared business columns, cast to VARCHAR, with the
`_`-prefixed audit columns left out. Silver is compared too: a duration bug in silver
only shows in gold as a changed number, and a gold-only check misses it.

    bin/demo ... python scripts/spark/merge_parity.py            # print the SQL (default)
    python scripts/spark/merge_parity.py --run                    # run it on Presto (read only)

Both sides must be loaded from the SAME source rows (the same seed CSVs), otherwise a
mismatch is data, not logic.

Presto trap honoured here: a query that resolves two views (or the same table twice)
fails with `Multiple entries with same key: AccessControlInfo`. gold_complaint_analysis
and gold_machine_availability are dbt VIEWS, so every statement touches exactly one dbt
object and one merge table, and the two EXCEPT directions are separate statements.

Float follow-up (only when a double column is reported): re-check the offending rows with
ABS(a - b) > 1e-6 to separate real drift from formatting before calling it a bug.
Timestamps: the Spark job writes TIMESTAMP (Iceberg timestamptz), dbt writes timestamp
without zone; they are normalised with CAST(CAST(col AS TIMESTAMP) AS VARCHAR).
"""
from __future__ import annotations

import argparse
import os
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # -> scripts/
from lib import tls  # noqa: E402

tls.init()

try:
    from dotenv import load_dotenv
except ImportError:
    load_dotenv = None

ROOT = Path(__file__).resolve().parents[2]

# (layer, table, columns, timestamp columns). Business columns only; audit columns
# (_ingested_at, _source_file, _ingest_batch_id, _transformed_at, _computed_at) and the
# merge-only state_row_id are deliberately absent.
TABLES: list[tuple[str, str, list[str], set[str]]] = [
    ("silver", "silver_sap_production_orders", [
        "order_row_id", "plant_id", "order_number", "order_registration_date", "planned_start_date",
        "planned_end_date", "first_feedback_date", "last_feedback_date", "technical_completion_date",
        "order_quantity", "goods_receipt_quantity", "planned_scrap_qty", "unplanned_scrap_qty",
        "unit_of_measure", "order_type", "planner_id", "production_controller_id", "inspection_lot",
        "order_duration_planned_days", "delivery_delay_days", "scrap_rate_planned",
        "scrap_rate_unplanned", "order_completion_pct"], set()),
    ("silver", "silver_sap_operations", [
        "operation_row_id", "plant_id", "order_number", "operation_number", "work_center",
        "operation_quantity", "confirmed_good_qty", "scrap_qty_for_operation", "total_scrap_confirmed",
        "operation_uom", "operation_description", "scheduled_start_date", "scheduled_end_date",
        "actual_start_date", "actual_end_date", "operation_duration_scheduled_hrs",
        "operation_duration_actual_hrs", "is_operation_started", "is_operation_completed",
        "scrap_rate_operation"],
     {"scheduled_start_date", "scheduled_end_date", "actual_start_date", "actual_end_date"}),
    ("silver", "silver_babtec_complaints", [
        "complaint_row_id", "complaint_number", "order_number", "complaint_created_date",
        "complaint_closed_date", "complaint_category", "complaint_status", "article_number",
        "failure_mode_code", "failure_mode_description", "creating_department",
        "quality_manager_department", "complaint_location", "complaint_reason_text",
        "resolution_days", "is_open", "complaint_year", "complaint_month"], set()),
    ("silver", "silver_opcua_component_states", [
        "component_name", "state_start_ts", "state_end_ts", "operating_state_short",
        "operating_state_description", "state_duration_minutes", "state_category", "is_productive",
        "is_downtime", "state_date", "state_month"], {"state_start_ts", "state_end_ts"}),
    ("gold", "gold_production_quality_kpi", [
        "plant_id", "reporting_month", "order_type", "total_orders", "orders_with_quantity",
        "total_order_qty", "total_goods_receipt_qty", "total_planned_scrap_qty",
        "total_unplanned_scrap_qty", "avg_planned_scrap_rate", "avg_unplanned_scrap_rate",
        "avg_order_completion_pct", "on_time_orders", "late_orders", "orders_with_delay_data",
        "avg_planned_lead_time_days", "avg_delivery_delay_days", "on_time_delivery_pct"], set()),
    ("gold", "gold_complaint_analysis", [
        "complaint_number", "order_number", "complaint_created_date", "complaint_closed_date",
        "complaint_category", "complaint_status", "is_open", "resolution_days", "complaint_year",
        "complaint_month", "failure_mode_code", "failure_mode_description", "article_number",
        "creating_department", "quality_manager_department", "complaint_location",
        "complaint_reason_text", "order_plant_id", "order_type", "order_planned_qty", "order_uom",
        "order_registered_date", "order_planned_start", "order_planned_end",
        "order_scrap_rate_planned", "order_scrap_rate_unplanned", "days_order_to_complaint",
        "resolution_tier"], set()),
    ("gold", "gold_machine_availability", [
        "component_name", "state_date", "state_month", "total_intervals", "productive_intervals",
        "downtime_intervals", "total_duration_minutes", "productive_minutes", "downtime_minutes",
        "other_minutes", "avg_productive_interval_min", "avg_downtime_interval_min",
        "distinct_states", "most_frequent_state", "availability_pct", "downtime_pct"], set()),
]


# Layer -> numbered schema suffix (dbt_lh_03_silver, kafka_lh_04_gold, ...)
LAYER_NO = {"raw": "01", "bronze": "02", "silver": "03", "gold": "04"}


# Computed double columns (averages, rates, percentages, durations). Their last digits depend on
# the summation order of the engine (Presto vs Spark), so 12.60829068341839 vs 12.608290683418389
# is not drift. They are rounded to 6 decimals before the EXCEPT; every other column stays exact.
_FLOAT = re.compile(r"(^avg_|_pct$|_rate|_rate_|minutes|_hrs$|_min$)")


def _expr(c: str, ts: set[str]) -> str:
    if c in ts:
        return f"CAST(CAST({c} AS TIMESTAMP) AS VARCHAR) AS {c}"
    if _FLOAT.search(c):
        return f"CAST(ROUND(CAST({c} AS DOUBLE), 6) AS VARCHAR) AS {c}"
    return f"CAST({c} AS VARCHAR) AS {c}"


def _select(catalog: str, schema: str, table: str, cols: list[str], ts: set[str]) -> str:
    exprs = ",\n       ".join(_expr(c, ts) for c in cols)
    return f"SELECT {exprs}\nFROM {catalog}.{schema}.{table}"


def statements(catalog: str, dbt_prefix: str, others: "dict[str, str] | str") -> list[tuple[str, str]]:
    """[(label, sql)] - dbt against every other track ({name: schema prefix}); a bare string
    is the old single-Kafka form. Each statement reads one dbt object and one other table."""
    if isinstance(others, str):
        others = {"kafka": others}
    out: list[tuple[str, str]] = []
    for layer, table, cols, ts in TABLES:
        dbt_s = f"{dbt_prefix}_{LAYER_NO[layer]}_{layer}"
        a = _select(catalog, dbt_s, table, cols, ts)
        out.append((f"{table}: rows dbt", f"SELECT count(*) FROM {catalog}.{dbt_s}.{table}"))
        for name, base in others.items():
            o_s = f"{base}_{LAYER_NO[layer]}_{layer}"
            b = _select(catalog, o_s, table, cols, ts)
            out.append((f"{table}: rows {name}", f"SELECT count(*) FROM {catalog}.{o_s}.{table}"))
            out.append((f"{table}: dbt EXCEPT {name}", f"{a}\nEXCEPT\n{b}"))
            out.append((f"{table}: {name} EXCEPT dbt", f"{b}\nEXCEPT\n{a}"))
    return out


def _connect():
    import prestodb
    host = os.getenv("WXD_HOST", "").strip()
    if not host:
        raise SystemExit("WXD_HOST not set in .env - run bin/demo setup")
    user = os.getenv("WXD_USER", "ibmlhapikey_cpadmin")
    conn = prestodb.dbapi.connect(
        host=host, port=int(os.getenv("WXD_PORT", "443")), user=user,
        catalog=os.getenv("WXD_SPARK_CATALOG", "iceberg_data"), http_scheme="https",
        http_headers={"LhInstanceId": os.getenv("WXD_INSTANCE_ID", "")},
        auth=prestodb.auth.BasicAuthentication(user, os.getenv("WXD_API_KEY", "")),
    )
    conn._http_session.verify = tls.verify(label="presto")
    return conn


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--run", action="store_true", help="execute on Presto (read only) and report")
    ap.add_argument("--dbt-prefix", help="dbt schema prefix (default WXD_SCHEMA or dbt_lh)")
    ap.add_argument("--kafka-base", help="merge schema prefix (default WXD_KAFKA_MERGE_SCHEMA, else kafka_lh)")
    ap.add_argument("--spark-base", help="Spark track prefix (default WXD_SPARK_SCHEMA, else spark_lh)")
    ap.add_argument("--only", choices=["spark", "kafka"], help="compare dbt with just one track")
    ap.add_argument("--catalog", default=None)
    args = ap.parse_args(argv)
    if load_dotenv is not None:
        load_dotenv(ROOT / ".env")
    dbt_prefix = args.dbt_prefix or os.getenv("WXD_SCHEMA", "dbt_lh")
    kafka_base = args.kafka_base or os.getenv("WXD_KAFKA_MERGE_SCHEMA") or "kafka_lh"
    catalog = args.catalog or os.getenv("WXD_SPARK_CATALOG", "iceberg_data")
    spark_base = args.spark_base or os.getenv("WXD_SPARK_SCHEMA") or "spark_lh"
    others = {"spark": spark_base, "kafka": kafka_base}
    if args.only:
        others = {args.only: others[args.only]}
    stmts = statements(catalog, dbt_prefix, others)

    if not args.run:
        for label, sql in stmts:
            print(f"-- {label}\n{sql};\n")
        return 0

    cur = _connect().cursor()
    bad = 0
    for label, sql in stmts:
        if "EXCEPT" in sql:
            cur.execute(f"SELECT count(*) FROM ({sql})")
            n = cur.fetchall()[0][0]
            flag = "OK" if n == 0 else "DIFF"
            bad += n != 0
            print(f"[{flag:>4}] {label}: {n} rows")
        else:
            cur.execute(sql)
            print(f"[info] {label}: {cur.fetchall()[0][0]}")
    print("PARITY: " + ("exact" if not bad else f"{bad} statement(s) differ"))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
