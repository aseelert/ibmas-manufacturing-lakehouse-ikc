#!/usr/bin/env python3
"""Plain-python tests (no docker/broker): .venv/bin/python 03-kafka/test_schemas.py"""
import csv
import io
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import schemas  # noqa: E402

EXPECTED_ROWS = {"sap_production_orders": 5552, "sap_operations": 66496,
                 "babtec_complaints": 2329, "component_state": 1000}
fails = 0


def check(name, cond, detail=""):
    global fails
    print(("PASS " if cond else "FAIL ") + name + (f"  {detail}" if detail and not cond else ""))
    fails += 0 if cond else 1


def raises(fn, exc=Exception):
    try:
        fn()
    except exc:
        return True
    return False


# cell parsing
p = schemas.parse_cell
check("empty -> None", p("", "integer") is None and p("", "string") is None)
check("182.0 -> 182", p("182.0", "integer") == 182 and isinstance(p("182.0", "integer"), int))
check("long", p("16776879", "long") == 16776879)
check("double 383.0", p("383.0", "double") == 383.0)
check("german comma", p("12,5", "double") == 12.5 and p("1.234,5", "double") == 1234.5)
check("non-integral int rejected", raises(lambda: p("1.5", "integer"), schemas.CellError))
check("int overflow rejected", raises(lambda: p("3000000000", "integer"), schemas.CellError))
check("garbage rejected", raises(lambda: p("abc", "long"), schemas.CellError))
check("string kept verbatim", p(" Wagen", "string") == " Wagen" and p("STOPPED ", "string") == "STOPPED ")

# schemas
try:
    import fastavro
except ImportError:
    fastavro = None
for e in schemas.ENTITIES:
    sc = schemas.avro_schema(e)
    names = [f["name"] for f in sc["fields"]]
    cols = [n for n, _ in schemas.columns(e)]
    check(f"{e}: schema order == DDL", names == cols)
    check(f"{e}: all nullable w/ default null",
          all(f["type"][0] == "null" and f["default"] is None for f in sc["fields"]))
    check(f"{e}: key columns exist", set(schemas.KEY_COLUMNS[e]) <= set(cols))
    if fastavro:
        fastavro.parse_schema(sc)

# seeds: header vs DDL, typed parse, row counts, unique keys
for e, fname in schemas.ENTITIES.items():
    path = schemas.SEEDS_DIR / fname
    with path.open(newline="", encoding="utf-8") as fh:
        rd = csv.reader(fh)
        header = next(rd)
        parse = schemas.make_row_parser(e, header)
        n = 0
        keys = set()
        for row in rd:
            rec = parse(row)
            if fastavro and n < 200:
                fastavro.schemaless_writer(io.BytesIO(), fastavro.parse_schema(schemas.avro_schema(e)), rec)
            keys.add(schemas.message_key(e, rec))
            n += 1
    check(f"{e}: {n} rows == {EXPECTED_ROWS[e]}", n == EXPECTED_ROWS[e])
    check(f"{e}: keys unique", len(keys) == n, f"{n - len(keys)} duplicates")

check("production_orders: Abschlussdatum null-filled",
      "Abschlussdatum" in [n for n, _ in schemas.columns("sap_production_orders")])
check("unknown CSV column rejected",
      raises(lambda: schemas.make_row_parser("component_state", ["row_id", "bogus"]), ValueError))

print("\nFAILED: %d" % fails if fails else "\nALL PASSED")
sys.exit(1 if fails else 0)
