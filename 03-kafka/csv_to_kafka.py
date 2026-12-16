#!/usr/bin/env python3
# =============================================================================
#  03-kafka/csv_to_kafka.py - produce the 4 manufacturing seed CSVs to
#  Kafka as TYPED Avro (Confluent Schema Registry).
# -----------------------------------------------------------------------------
#  Schemas come from 03-kafka/schemas.py (derived from the raw-table DDL
#  in scripts/ingest/cpdctl_ingest.py), so the Iceberg tables the sink writes
#  have the same columns/types as the cpdctl-ingested raw tables.
#
#    raw_sap_production_orders.csv -> mfg.raw.sap_production_orders
#    raw_sap_operations.csv        -> mfg.raw.sap_operations
#    raw_babtec_complaints.csv     -> mfg.raw.babtec_complaints
#    raw_component_state.csv       -> mfg.raw.component_state
#
#  Key = string (schemas.KEY_COLUMNS); value = Avro, subject <topic>-value.
#  Producer: acks=all, idempotent. Any delivery error -> exit 1.
#
#  Idempotency: .state/kafka.json records sha256 + row count of each produced
#  file. An unchanged file is skipped unless --force (the sink is append-only,
#  so --force WILL duplicate rows in the Iceberg table). --limit runs and
#  --dry-run never write state.
#
#  USAGE
#    .venv/bin/python 03-kafka/csv_to_kafka.py --dry-run     # no broker
#    .venv/bin/python 03-kafka/csv_to_kafka.py [--entity E ...] [--limit N]
#                                                   [--force]
#  ENV: KAFKA_BOOTSTRAP_SERVERS (localhost:39092), SCHEMA_REGISTRY_URL
#       (http://localhost:38081)
#  Lineage is NOT emitted here (opt-in via its own command).
# =============================================================================
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import os
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(HERE))

try:
    from dotenv import load_dotenv
    load_dotenv(ROOT / ".env")
except ImportError:
    pass

import schemas  # noqa: E402
from lib import progress  # noqa: E402

SRC = "kafka"
STATE_FILE = ROOT / ".state" / "kafka.json"

# progress-line cadence per entity (rows)
BATCH = {"sap_operations": 5000, "sap_production_orders": 500,
         "babtec_complaints": 250, "component_state": 100}


# ----------------------------------------------------------------------- state
def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _load_state() -> dict:
    try:
        return json.loads(STATE_FILE.read_text())
    except (OSError, ValueError):
        return {}


def _save_state(state: dict) -> None:
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp = STATE_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2, sort_keys=True))
    os.chmod(tmp, 0o600)
    tmp.replace(STATE_FILE)


# -------------------------------------------------------------------- delivery
class Delivery:
    """Per-run delivery counters (a fresh instance per entity)."""

    def __init__(self) -> None:
        self.ok = 0
        self.errors: list[str] = []

    def __call__(self, err, msg) -> None:  # noqa: ANN001
        if err:
            self.errors.append(f"{msg.topic()}[{msg.key()!r}]: {err}")
        else:
            self.ok += 1


# ------------------------------------------------------------------- row source
def read_records(entity: str, path: Path, limit: int | None):
    """Yield (key, record) typed dicts; raises with file line on a bad cell."""
    with path.open(newline="", encoding="utf-8") as fh:
        reader = csv.reader(fh)
        header = next(reader)
        parse = schemas.make_row_parser(entity, header)
        for n, row in enumerate(reader, start=2):
            if limit is not None and n - 1 > limit:
                return
            try:
                rec = parse(row)
                yield schemas.message_key(entity, rec), rec
            except (ValueError, schemas.CellError) as exc:
                raise SystemExit(f"{path.name} line {n}: {exc}") from None


def count_rows(path: Path) -> int:
    with path.open(newline="", encoding="utf-8") as fh:
        return sum(1 for _ in csv.reader(fh)) - 1


# --------------------------------------------------------------------- produce
def run_entity(entity: str, path: Path, idx: int, total: int, args, producer,
               serializer, parsed_schema) -> tuple[int, int, bool]:
    """Returns (rows, errors, complete)."""
    topic = schemas.topic_for(entity)
    nrows = count_rows(path)
    want = min(nrows, args.limit) if args.limit else nrows
    every = max(1, int(BATCH[entity] * args.batch_scale))
    delivery = Delivery()
    typed_cols = len(schemas.columns(entity))
    seen_keys: set[str] = set()
    dup_keys = 0
    sent = 0

    with progress.step(SRC, entity, index=idx, total=total,
                       record=not args.dry_run) as st:
        t0 = time.monotonic()
        for key, rec in read_records(entity, path, args.limit):
            if key in seen_keys:
                dup_keys += 1
            seen_keys.add(key)
            if args.dry_run:
                if parsed_schema is not None:
                    import fastavro
                    fastavro.schemaless_writer(io.BytesIO(), parsed_schema, rec)
            else:
                from confluent_kafka.serialization import (MessageField,
                                                           SerializationContext)
                value = serializer(rec, SerializationContext(topic, MessageField.VALUE))
                while True:
                    try:
                        producer.produce(topic, key=key.encode(), value=value,
                                         on_delivery=delivery)
                        break
                    except BufferError:
                        producer.poll(0.5)
                producer.poll(0)
            sent += 1
            if sent % every == 0:
                rps = sent / max(time.monotonic() - t0, 1e-9)
                st.tick(f"{sent:,}/{want:,} rows  {rps:,.0f}/s")
        if not args.dry_run:
            left = producer.flush(120)
            if left:
                delivery.errors.append(f"{left} message(s) not acknowledged")
        errors = len(delivery.errors)
        if dup_keys:
            progress.detail(SRC, f"{entity}: {dup_keys} duplicate message key(s)", "WARN")
        if errors:
            for e in delivery.errors[:5]:
                progress.detail(SRC, f"delivery error: {e}", "FAIL")
            st.fail(f"{errors} delivery error(s) after {sent:,} rows")
            return sent, errors, False
        verb = "validated+serialised" if args.dry_run else f"delivered {delivery.ok:,}"
        st.ok(f"{topic}: {sent:,} rows, {typed_cols} typed columns, {verb}")
    return sent, 0, (args.limit is None or sent >= nrows)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Produce seed CSVs to Kafka as typed Avro.")
    ap.add_argument("--entity", action="append", choices=list(schemas.ENTITIES),
                    help="only this entity (repeatable); default all")
    ap.add_argument("--limit", type=int, metavar="N", help="first N rows per entity")
    ap.add_argument("--dry-run", action="store_true",
                    help="validate + serialise only; no broker, no registry, no state")
    ap.add_argument("--force", action="store_true",
                    help="produce even if the file is unchanged (duplicates rows in the sink)")
    ap.add_argument("--bootstrap-servers",
                    default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:39092"))
    ap.add_argument("--schema-registry-url",
                    default=os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:38081"))
    ap.add_argument("--csv-dir", default=str(schemas.SEEDS_DIR))
    ap.add_argument("--batch-scale", type=float, default=1.0, metavar="N",
                    help="scale the progress-line cadence")
    args = ap.parse_args(argv)
    if args.limit is not None and args.limit < 1:
        ap.error("--limit must be >= 1")

    csv_dir = Path(args.csv_dir)
    entities = args.entity or list(schemas.ENTITIES)
    producer = None
    serializers: dict = {}
    parsed: dict = {}

    if args.dry_run:
        try:
            import fastavro
            parsed = {e: fastavro.parse_schema(schemas.avro_schema(e)) for e in entities}
        except ImportError:
            progress.detail(SRC, "fastavro missing: dry-run validates cells only", "WARN")
    else:
        try:
            from confluent_kafka import Producer
            from confluent_kafka.schema_registry import SchemaRegistryClient
            from confluent_kafka.schema_registry.avro import AvroSerializer
        except ImportError as exc:
            print(f"confluent-kafka[avro] (needs fastavro) not installed: {exc}",
                  file=sys.stderr)
            return 1
        sr = SchemaRegistryClient({"url": args.schema_registry_url})
        producer = Producer({
            "bootstrap.servers": args.bootstrap_servers,
            "acks": "all",
            "enable.idempotence": True,
            "compression.type": "lz4",
            "linger.ms": 50,
            "queue.buffering.max.messages": 200_000,
        })
        try:
            serializers = {e: AvroSerializer(sr, schemas.avro_schema_str(e),
                                             conf={"auto.register.schemas": True})
                           for e in entities}
            sr.get_subjects()  # fail fast if the registry is unreachable
        except Exception as exc:  # noqa: BLE001
            print(f"Schema Registry {args.schema_registry_url} unusable: "
                  f"{type(exc).__name__}: {exc}", file=sys.stderr)
            return 1

    progress.banner("Kafka typed-Avro produce" + (" [DRY-RUN]" if args.dry_run else ""), [
        ("Broker", "-" if args.dry_run else args.bootstrap_servers),
        ("Registry", "-" if args.dry_run else args.schema_registry_url),
        ("Entities", ", ".join(entities)),
        ("Limit", args.limit or "all"),
    ])

    state = _load_state()
    files = state.setdefault("files", {})
    total_rows = total_err = skipped = 0
    t0 = time.monotonic()

    for i, entity in enumerate(entities, 1):
        path = csv_dir / schemas.ENTITIES[entity]
        if not path.is_file():
            progress.detail(SRC, f"{entity}: {path} not found", "FAIL")
            total_err += 1
            continue
        sha, nrows = _sha256(path), count_rows(path)
        prev = files.get(entity)
        unchanged = bool(prev and prev.get("sha256") == sha and prev.get("rows") == nrows)
        if unchanged and not args.force and not args.limit:
            if args.dry_run:
                progress.detail(SRC, f"{entity}: already produced (a real run would skip); "
                                     f"validating anyway", "INFO")
            else:
                with progress.step(SRC, entity, index=i, total=len(entities)) as st:
                    st.skip(f"unchanged since {prev.get('ts_iso', '?')} "
                            f"({nrows:,} rows; --force re-produces and duplicates)")
                skipped += 1
                continue
        try:
            rows, errs, complete = run_entity(
                entity, path, i, len(entities), args, producer,
                serializers.get(entity), parsed.get(entity))
        except SystemExit as exc:
            progress.detail(SRC, str(exc), "FAIL")
            total_err += 1
            continue
        total_rows += rows
        total_err += errs
        if not errs and complete and not args.dry_run:
            files[entity] = {"sha256": sha, "rows": nrows,
                             "topic": schemas.topic_for(entity),
                             "ts_iso": time.strftime("%Y-%m-%dT%H:%M:%S%z")}
            _save_state(state)

    progress.summary(SRC, [
        ("Rows", f"{total_rows:,}"), ("Skipped", skipped), ("Errors", total_err),
        ("Time", f"{time.monotonic() - t0:.1f}s"),
    ], ok=not total_err)
    return 1 if total_err else 0


if __name__ == "__main__":
    sys.exit(main())
