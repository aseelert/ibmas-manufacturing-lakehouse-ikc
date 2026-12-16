#!/usr/bin/env bash
# -----------------------------------------------------------------------------
#  drop_schema.sh — Drop the raw schema before a fresh ingestion
#
#  Location  : scripts/ops/drop_schema.sh
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : Medallion Lakehouse — dbt + IKC demo
#
#  WHY
#    cpdctl ingestion writes Iceberg tables into the raw schema. Re-running it
#    over tables that already exist can fail outright or silently keep stale
#    columns from a previous shape. Dropping the raw schema first guarantees the
#    ingest starts from nothing.
#
#    This is a SURGICAL drop: only the raw layer. Bronze, Silver and Gold are
#    left alone, so a `bin/demo dbt run` afterwards rebuilds them from the newly
#    ingested raw tables. For a full wipe use `bin/demo reset`; to reload the raw
#    tables without dropping by hand, `bin/demo ingest --force` does DROP + load.
#
#  USAGE
#    bash scripts/ops/drop_schema.sh [--kafka] [--dry-run] [--yes]
#      --kafka     the OPTIONAL Kafka add-on's three schemas instead of the raw schema:
#                  ${WXD_KAFKA_SCHEMA} (default kafka_lh_02_bronze; the track has no raw layer), plus
#                  kafka_lh_03_silver and kafka_lh_04_gold. Only the add-on's own tables are dropped.
#                  Drops ONLY the known table names: the four bronze_<source> tables the Connect Iceberg
#                  sink creates, the four silver_<source> tables plus merge_state, and the three gold_*
#                  marts the merge job writes. Any other table is kept and named, and then that schema is
#                  kept too. Iceberg tables have no description to carry an owner marker, so the
#                  fixed table names are the ownership test. A Presto DROP leaves the data files in
#                  MinIO (iceberg-bucket/<namespace>/<table>/); this script never touches MinIO.
#      --dry-run   list the schema and its tables, drop nothing
#      --yes, -y   skip the typed DELETE confirmation (required when stdin is not
#                  a terminal — a piped run is refused without it)
#
#  WHICH SCHEMA — read from .env (an exported value wins):
#    WXD_INGEST_SCHEMA, else ${WXD_SCHEMA}_01_raw (WXD_SCHEMA default dbt_lh),
#    in catalog WXD_CATALOG (default iceberg_data). Connection: WXD_HOST, WXD_PORT,
#    WXD_USER, WXD_API_KEY, WXD_INSTANCE_ID; TLS through scripts/lib/tls.py.
#
#  HOW
#    Not DROP SCHEMA ... CASCADE (the old version of this script relied on it
#    through a dbt macro that does not exist, and printed "dropped" either way;
#    CASCADE on Presto's Iceberg connector is [unverified] on this build). It does
#    what dbt's adapter does for bin/demo reset: SHOW TABLES → DROP TABLE IF EXISTS
#    each → DROP SCHEMA IF EXISTS, then SHOW SCHEMAS reads it back. Exit 0 only when the schema is gone (or never
#    existed); 1 when the drop failed or could not be verified; 2 bad option.
# -----------------------------------------------------------------------------

set -euo pipefail

# scripts/ops/drop_schema.sh → repo root is two levels up, not one.
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

DRY_RUN=0 YES=0 KAFKA=0
for _a in "$@"; do
  case "${_a}" in
    --dry-run) DRY_RUN=1 ;;
    --yes|-y)  YES=1 ;;
    --kafka)   KAFKA=1 ;;
    -h|--help) sed -n '2,/^# ----*$/p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "✗ unknown option '${_a}' — usage: $0 [--kafka] [--dry-run] [--yes]" >&2; exit 2 ;;
  esac
done

# .env FIRST: the schema name comes from it, not from whatever the shell has.
# Values already exported win (an explicit override), as everywhere in bin/demo.
if [[ ! -f "${REPO_ROOT}/.env" ]]; then
  echo "✗ ${REPO_ROOT}/.env not found — run bin/demo setup first" >&2
  exit 1
fi
# the three names that decide WHAT is dropped: an exported value wins over .env
_o_schema="${WXD_SCHEMA:-}" _o_ingest="${WXD_INGEST_SCHEMA:-}" _o_catalog="${WXD_CATALOG:-}"
_xt=0; [[ $- == *x* ]] && { _xt=1; set +x; }   # never trace secret assignments
set -a
# shellcheck disable=SC1091
source "${REPO_ROOT}/.env"
set +a
if (( _xt )); then set -x; fi

PREFIX="${_o_schema:-${WXD_SCHEMA:-dbt_lh}}"
RAW_SCHEMA="${_o_ingest:-${WXD_INGEST_SCHEMA:-${PREFIX}_01_raw}}"
CATALOG="${_o_catalog:-${WXD_CATALOG:-iceberg_data}}"
ONLY=""   # empty = every table of the schema (the raw schema is wholly ours)
# DS_TARGETS = ";"-separated "schema|table,table" pairs (empty table list = every table in the schema)
TARGETS="${RAW_SCHEMA}|"
if [[ "${KAFKA}" == "1" ]]; then
  _kbase="${WXD_KAFKA_MERGE_SCHEMA:-kafka_lh}"
  RAW_SCHEMA="${WXD_KAFKA_SCHEMA:-${_kbase}_02_bronze}"
  _kents="sap_production_orders opcua_component_states sap_operations babtec_complaints"
  _kb="" _ks="merge_state" _kg="gold_production_quality_kpi,gold_complaint_analysis,gold_machine_availability"
  for _e in ${_kents}; do _kb="${_kb:+${_kb},}bronze_${_e}"; _ks="${_ks},silver_${_e}"; done
  ONLY="${_kb}"
  TARGETS="${RAW_SCHEMA}|${_kb};${WXD_KAFKA_MERGE_SILVER_SCHEMA:-${_kbase}_03_silver}|${_ks};${WXD_KAFKA_MERGE_GOLD_SCHEMA:-${_kbase}_04_gold}|${_kg}"
fi
PY="${REPO_ROOT}/.venv/bin/python"
[[ -x "${PY}" ]] || { echo "✗ .venv/bin/python not found — run bin/demo setup first" >&2; exit 1; }

echo "  cluster : ${WXD_HOST:-?}  (CPD ${WXD_CPD_HOST:-?})"
if [[ -n "${ONLY}" ]]; then
  echo "  schemas : ${TARGETS//;/  }"
  echo "            (${CATALOG}; only the Kafka add-on's own tables — bronze_*, silver_*, merge_state, gold_* — are dropped,"
  echo "             then each schema if nothing else is in it)"
else
  echo "  schema  : ${CATALOG}.${RAW_SCHEMA}  — every table in it is dropped, then the schema"
fi
if [[ "${DRY_RUN}" == "0" && "${YES}" == "0" ]]; then
  if [[ ! -t 0 ]]; then
    echo "✗ refusing to drop non-interactively without --yes" >&2
    exit 1
  fi
  printf '  Type DELETE to drop it (anything else aborts): ' >&2
  _answer=""
  read -r _answer || _answer=""
  [[ "${_answer}" == "DELETE" ]] || { echo "  aborted — nothing was dropped." >&2; exit 1; }
fi

DS_TARGETS="${TARGETS}" DS_CATALOG="${CATALOG}" DS_DRY="${DRY_RUN}" DS_KAFKA="${KAFKA}" \
  "${PY}" - "${REPO_ROOT}/scripts" <<'PYEOF'
import os, re, sys, time
sys.path.insert(0, sys.argv[1])
from lib import tls  # noqa: E402 — one trust store for every request
tls.init()
import prestodb      # noqa: E402

cat, dry = os.environ["DS_CATALOG"], os.environ["DS_DRY"] == "1"
ident = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
targets = []
for pair in os.environ["DS_TARGETS"].split(";"):
    sch, _, tbls = pair.partition("|")
    targets.append((sch, {t for t in tbls.split(",") if t}))
for sch, _ in targets:
    if not (ident.match(sch) and ident.match(cat)):
        sys.exit(f"✗ refusing an unusual schema/catalog name: {cat}.{sch}")
key = os.environ.get("WXD_API_KEY", "")
user = os.environ.get("WXD_USER") or "ibmlhapikey_cpadmin"

def cursor():
    conn = prestodb.dbapi.connect(
        host=os.environ["WXD_HOST"], port=int(os.environ.get("WXD_PORT") or 443),
        user=user, catalog=cat, http_scheme="https",
        http_headers={"LhInstanceId": os.environ.get("WXD_INSTANCE_ID", "")},
        auth=prestodb.auth.BasicAuthentication(user, key), request_timeout=60)
    conn._http_session.verify = tls.verify(label="drop_schema")
    return conn.cursor()

def run(sql):
    last = None
    for i in range(3):      # the Presto authenticator flaps with a random 500 while RUNNING
        try:
            cur = cursor(); cur.execute(sql); return cur.fetchall()
        except Exception as exc:
            last = exc; time.sleep(1 + 2 * i)
    msg = f"{type(last).__name__}: {last}"
    raise SystemExit(f"✗ {sql.split()[0]} failed: " + (msg.replace(key, "***") if key else msg)[:300])

reload_hint = "bin/demo kafka run" if os.environ.get("DS_KAFKA") == "1" else "bin/demo ingest --wait"
for schema, only in targets:
    print(f"  {cat}.{schema}")
    schemas = {str(r[0]).lower() for r in run(f"SHOW SCHEMAS FROM {cat}")}
    if schema.lower() not in schemas:
        print(f"  {cat}.{schema} does not exist — nothing to drop.")
        continue
    all_tables = [str(r[0]) for r in run(f'SHOW TABLES FROM {cat}."{schema}"')]
    tables = [t for t in all_tables if t in only] if only else all_tables
    kept = [t for t in all_tables if t not in tables]
    print(f"  {len(tables)} table(s): {', '.join(tables) or '-'}")
    if kept:
        print(f"  kept, not ours: {', '.join(kept)} - the schema stays")
    if dry:
        print("  --dry-run: nothing dropped.")
        continue
    for t in tables:
        run(f'DROP TABLE IF EXISTS {cat}."{schema}"."{t}"')
        print(f"    dropped table {t}")
    if kept:
        print(f"  ✓ {len(tables)} table(s) dropped; {cat}.{schema} kept ({len(kept)} foreign table(s)). Data files stay in MinIO.")
        continue
    run(f'DROP SCHEMA IF EXISTS {cat}."{schema}"')
    if schema.lower() in {str(r[0]).lower() for r in run(f"SHOW SCHEMAS FROM {cat}")}:
        sys.exit(f"✗ {cat}.{schema} is still listed after the drop")
    print(f"  ✓ {cat}.{schema} dropped and verified gone. Reload: {reload_hint}"
          "  (a Presto DROP leaves the data files in MinIO)")
PYEOF
