#!/usr/bin/env python3
"""Single source of truth for the Kafka add-on's Avro schemas.

The column names, order and types are DERIVED from ``TABLE_SCHEMAS`` in
``scripts/ingest/cpdctl_ingest.py`` (the DDL of the cpdctl-ingested raw tables),
so a Kafka-landed ``raw_<entity>`` table has the same shape as the cpdctl one
and the dbt bronze/silver models work unchanged.

Type map (cpdctl/Spark name -> Avro, always a nullable union with default null):

    long -> long    integer -> int    double -> double    string -> string

Dates stay STRING (the raw tables hold them as strings; bronze casts with
try_cast). No logicalType is used on purpose: a ``date`` logical type would
land as an Iceberg date and break the bronze cast.

Seed CSV vs DDL differences (checked against 01-dbt/seeds):

* ``raw_sap_production_orders.csv`` has 23 columns, like the DDL; ``Abschlussdatum``
  (always empty, kept in bronze) is kept in the seed on purpose, because
  cpdctl maps columns by position and a 22-column seed shifted ``TagesDatum``
  into it. Kafka cells are matched to columns BY HEADER NAME, never by position.
* ``raw_component_state.csv`` starts with ``row_id`` (pandas artefact); the DDL
  and ``bronze_sources.yml`` declare it, bronze keeps it. Typed int.
* sap_operations and babtec_complaints match the DDL exactly.

A CSV column unknown to the DDL is an error (schema drift must be decided, not
silently dropped).
"""
from __future__ import annotations

import importlib.util
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SEEDS_DIR = ROOT / "01-dbt" / "seeds"
NAMESPACE = "mfg.raw"
TOPIC_PREFIX = "mfg.raw."

#: entity -> seed CSV file name (also the key into TABLE_SCHEMAS)
ENTITIES: dict[str, str] = {
    "sap_production_orders": "raw_sap_production_orders.csv",
    "sap_operations":        "raw_sap_operations.csv",
    "babtec_complaints":     "raw_babtec_complaints.csv",
    "component_state":       "raw_component_state.csv",
}

#: Stable message key: the unique id column(s) of each entity (joined with "|").
KEY_COLUMNS: dict[str, tuple[str, ...]] = {
    "sap_production_orders": ("AuftragsNummer",),  # autoIncID has 2,055 duplicates here
    "sap_operations":        ("autoIncID",),
    "babtec_complaints":     ("autoIncID",),
    "component_state":       ("row_id",),
}

_AVRO = {"long": "long", "integer": "int", "double": "double", "string": "string"}


def _load_ddl() -> dict:
    path = ROOT / "scripts" / "ingest" / "cpdctl_ingest.py"
    spec = importlib.util.spec_from_file_location("_cpdctl_ingest_ddl", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)  # type: ignore[union-attr]
    return mod.TABLE_SCHEMAS


def topic_for(entity: str) -> str:
    return TOPIC_PREFIX + entity


def columns(entity: str) -> list[tuple[str, str]]:
    """[(column name, ddl type)] in raw-table order."""
    ddl = _load_ddl()[ENTITIES[entity]]
    return [(c["header_name"], c["type"]) for c in ddl]


def avro_schema(entity: str) -> dict:
    fields = []
    for name, typ in columns(entity):
        if typ not in _AVRO:
            raise ValueError(f"{entity}.{name}: unsupported DDL type {typ!r}")
        fields.append({"name": name, "type": ["null", _AVRO[typ]], "default": None})
    return {"type": "record", "name": entity, "namespace": NAMESPACE, "fields": fields}


def avro_schema_str(entity: str) -> str:
    return json.dumps(avro_schema(entity), separators=(",", ":"))


def all_schemas() -> dict[str, dict]:
    return {e: avro_schema(e) for e in ENTITIES}


# ---------------------------------------------------------------- cell parsing
class CellError(ValueError):
    pass


def _num(text: str) -> float:
    t = text.strip()
    # German decimal comma ("12,5" / "1.234,5"): only when a comma is present.
    if "," in t:
        t = t.replace(".", "").replace(",", ".") if "." in t else t.replace(",", ".")
    return float(t)


def parse_cell(text: str | None, typ: str):
    """CSV text -> python value for the declared DDL type ('' -> None)."""
    if text is None or text == "":
        return None
    if typ == "string":
        return text
    try:
        val = _num(text)
    except ValueError as exc:
        raise CellError(f"not a number: {text!r}") from exc
    if typ == "double":
        return val
    if val != val or val in (float("inf"), float("-inf")):
        raise CellError(f"not finite: {text!r}")
    if val != int(val):
        raise CellError(f"non-integral value {text!r} for {typ}")
    iv = int(val)
    lim = 2**31 if typ == "integer" else 2**63
    if not -lim <= iv < lim:
        raise CellError(f"{text!r} out of range for {typ}")
    return iv


def make_row_parser(entity: str, header: list[str]):
    """Return fn(csv_row_list) -> dict in raw-table column order.

    Matches by header name; columns missing from the CSV become None; a CSV
    column that is not in the DDL raises (drift).
    """
    cols = columns(entity)
    names = [n for n, _ in cols]
    unknown = [h for h in header if h not in names]
    if unknown:
        raise ValueError(f"{entity}: CSV columns not in DDL: {unknown}")
    idx = {h: i for i, h in enumerate(header)}
    plan = [(n, t, idx.get(n)) for n, t in cols]

    def parse(row: list[str]) -> dict:
        out = {}
        for n, t, i in plan:
            cell = row[i] if i is not None and i < len(row) else None
            try:
                out[n] = parse_cell(cell, t)
            except CellError as exc:
                raise CellError(f"{n}: {exc}") from None
        return out

    return parse


def message_key(entity: str, record: dict) -> str:
    vals = [record[c] for c in KEY_COLUMNS[entity]]
    if any(v is None for v in vals):
        raise ValueError(f"{entity}: null key column in {record}")
    return "|".join(str(v) for v in vals)


if __name__ == "__main__":
    print(json.dumps(all_schemas(), indent=2))
