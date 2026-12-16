#!/usr/bin/env bash
# =============================================================================
#  03-kafka/deploy_connectors.sh - deploy the 4 Kafka Connect Iceberg Sink
#  connectors that write the manufacturing topics straight into watsonx.data
# -----------------------------------------------------------------------------
#  Location  : 03-kafka/deploy_connectors.sh
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : Medallion Lakehouse - dbt + IKC demo - Kafka streaming layer
#
#  WHAT IT DOES
#    Each connector (Apache Iceberg Sink 1.9.2) reads one Avro topic and appends
#    to an Iceberg table of the watsonx.data catalog through the MDS Iceberg REST
#    catalog.  Data files go to MinIO (iceberg-bucket), metadata commits go
#    through the MDS.  No Presto register_table: Presto sees the table at once.
#
#      topic                           connector                        table (catalog iceberg_data)
#      mfg.raw.sap_production_orders   mfg-sink-sap-production-orders   ${WXD_KAFKA_SCHEMA}.bronze_sap_production_orders
#      mfg.raw.sap_operations          mfg-sink-sap-operations          ${WXD_KAFKA_SCHEMA}.bronze_sap_operations
#      mfg.raw.babtec_complaints       mfg-sink-babtec-complaints       ${WXD_KAFKA_SCHEMA}.bronze_babtec_complaints
#      mfg.raw.component_state         mfg-sink-component-state         ${WXD_KAFKA_SCHEMA}.bronze_opcua_component_states
#
#    The Kafka path has NO raw layer: the sink writes BRONZE directly (kafka_lh_02_bronze,
#    append-only, so a re-sent message is a duplicate row; the Spark merge job de-duplicates
#    into silver). The tables carry the SAME bronze_<source> names as the dbt and Spark
#    bronze layers; only the schema tells the paths apart.
#
#    Steps: (1) write the credentials file for Connect  (2) check the MDS and
#    create the namespace  (3) wait for Connect + plugin  (4) PUT the 4 configs
#    (create or update)  (5) wait until every connector AND task is RUNNING,
#    exit 1 with the trace when one is FAILED.
#
#  AUTH
#    Authorization: Basic base64(WXD_USER:WXD_API_KEY)  - proven live against the
#    MDS REST (.state/kafka-probe.md); it does not expire.  A Bearer JWT would
#    expire after ~12 h; ZenApiKey -> 400; /v1/oauth/tokens -> 500.  The Java
#    client sends it as the catalog property header.Authorization  [unverified
#    in a live Connect run].  FALLBACK if the Java client misbehaves: put a
#    12-hour "Bearer <JWT>" (bin/demo token) into the authorization= line of
#    .state/kafka-secrets/mds.properties and restart the connectors.
#    The value, and the MinIO keys, live ONLY in .state/kafka-secrets/mds.properties
#    (0600, gitignored) and reach the connectors as ${file:/secrets/mds.properties:key}
#    references (Connect FileConfigProvider) - never in argv, logs, or the config topic.
#    A ROTATED WXD_API_KEY BREAKS THE SINKS: re-run this script (it rewrites the file
#    and the PUT restarts the tasks).
#
#  USAGE
#    bash 03-kafka/deploy_connectors.sh              # deploy + wait
#    bash 03-kafka/deploy_connectors.sh --dry-run    # print the 4 configs (secrets masked), touch nothing
#    bash 03-kafka/deploy_connectors.sh --timeout 300
#
#  ENV (.env; derived defaults in 03-kafka/kafka_env.sh)
#    KAFKA_CONNECT_URL           default http://localhost:38083
#    WXD_MDS_REST_URI            default https://ibm-lh-lakehouse-mds-rest-<ns>.<apps domain>/mds/iceberg
#    WXD_ICEBERG_WAREHOUSE       default WXD_CATALOG, else iceberg_data
#    WXD_KAFKA_SCHEMA            default kafka_lh_02_bronze
#    WXD_USER, WXD_API_KEY, WXD_OBJECT_STORE_ENDPOINT / _ACCESS_KEY / _SECRET_KEY / _REGION
#    KAFKA_ICEBERG_COMMIT_INTERVAL_MS (30000)  KAFKA_ICEBERG_COMMIT_TIMEOUT_MS (60000)
#
#  EXIT  0 all connectors and tasks RUNNING | 1 failed (message names the cause)
#
#  PREREQUISITES  stack up (03-kafka/kafka-compose up -d), topics created
#  (03-kafka/create_topics.sh, also creates the control topic), truststore
#  built (03-kafka/build_truststore.sh; kafka-compose does it on 'up').
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=03-kafka/kafka_env.sh
source "${SCRIPT_DIR}/kafka_env.sh"

DRY_RUN=0
TIMEOUT=180
while [[ $# -gt 0 ]]; do
  case "$1" in
    --dry-run)    DRY_RUN=1 ;;
    --timeout)    TIMEOUT="${2:?--timeout needs seconds}"; shift ;;
    -h|--help)    sed -n '2,/^# ====.*$/p' "${BASH_SOURCE[0]}" | sed -n '2,62p'; exit 0 ;;
    *) error "unknown option: $1 (see --help)"; exit 2 ;;
  esac
  shift
done

kafka_load_env

# entity | connector | topic | bronze table (same bronze_<source> names as dbt/Spark)
ENTITIES=(
  "sap_production_orders|mfg-sink-sap-production-orders|mfg.raw.sap_production_orders|bronze_sap_production_orders"
  "sap_operations|mfg-sink-sap-operations|mfg.raw.sap_operations|bronze_sap_operations"
  "babtec_complaints|mfg-sink-babtec-complaints|mfg.raw.babtec_complaints|bronze_babtec_complaints"
  "component_state|mfg-sink-component-state|mfg.raw.component_state|bronze_opcua_component_states"
)

for v in WXD_MDS_REST_URI WXD_OBJECT_STORE_ENDPOINT; do
  [[ -n "${!v:-}" ]] || { error "${v} is empty - set it in .env (WXD_MDS_REST_URI is derived from WXD_CPD_HOST)"; exit 1; }
done

# ---------------------------------------------------------------------------
#  --dry-run: render only
# ---------------------------------------------------------------------------
if [[ "${DRY_RUN}" == "1" ]]; then
  echo "# dry run - nothing is sent; secrets masked; credentials appear as \${file:...} references"
  echo "# connect=${KAFKA_CONNECT_URL} namespace=${WXD_ICEBERG_WAREHOUSE}.${WXD_KAFKA_SCHEMA}"
  for row in "${ENTITIES[@]}"; do
    IFS='|' read -r _ name topic table <<<"${row}"
    echo "## PUT ${KAFKA_CONNECT_URL}/connectors/${name}/config"
    kafka_pyhelper render "${name}" "${topic}" "${table}" --mask
  done
  exit 0
fi

echo "============================================================"
echo "  Deploying Kafka Connect Iceberg Sink connectors"
echo "  Connect   : ${KAFKA_CONNECT_URL}"
echo "  Catalog   : ${WXD_MDS_REST_URI}  (warehouse ${WXD_ICEBERG_WAREHOUSE})"
echo "  Namespace : ${WXD_KAFKA_SCHEMA}   tables bronze_<source>"
echo "============================================================"

TMP="$(mktemp -d)"
trap 'rm -rf "${TMP}"' EXIT

# ---------------------------------------------------------------------------
#  1-2  credentials file for Connect, MDS check, namespace
# ---------------------------------------------------------------------------
step "Credentials file for Connect"
kafka_pyhelper secrets
step "watsonx.data MDS: reachability and namespace"
kafka_pyhelper namespace

# ---------------------------------------------------------------------------
#  3  Connect ready + plugin installed
# ---------------------------------------------------------------------------
step "Kafka Connect"
deadline=$((SECONDS + TIMEOUT))
until curl -sf -m 5 "${KAFKA_CONNECT_URL}/connectors" >/dev/null 2>&1; do
  if (( SECONDS > deadline )); then
    error "Kafka Connect at ${KAFKA_CONNECT_URL} not ready after ${TIMEOUT}s - check: 03-kafka/kafka-compose logs kafka-connect"
    exit 1
  fi
  sleep 3
done
success "Connect REST is up"
if ! curl -sf -m 10 "${KAFKA_CONNECT_URL}/connector-plugins" | grep -q 'org.apache.iceberg.connect.IcebergSinkConnector'; then
  error "plugin IcebergSinkConnector is not loaded - 03-kafka/connect-plugins/iceberg-kafka-connect-1.9.2 missing? run: 03-kafka/kafka-compose plugin && 03-kafka/kafka-compose up -d"
  exit 1
fi
success "plugin org.apache.iceberg.connect.IcebergSinkConnector loaded"

# ---------------------------------------------------------------------------
#  4  PUT the configs (create or update; retry on 409 = rebalance in progress)
# ---------------------------------------------------------------------------
put_connector() {
  local name="$1" topic="$2" table="$3" cfg code attempt
  cfg="$(kafka_pyhelper render "${name}" "${topic}" "${table}")"
  for attempt in 1 2 3 4 5 6; do
    code="$(printf '%s' "${cfg}" | curl -sS -m 30 -o "${TMP}/put.out" -w '%{http_code}' -X PUT \
              -H 'Content-Type: application/json' --data @- \
              "${KAFKA_CONNECT_URL}/connectors/${name}/config")" || code="000"
    case "${code}" in
      200|201) success "${name}: ${topic} -> ${WXD_KAFKA_SCHEMA}.${table}  (HTTP ${code})"; return 0 ;;
      409)     sleep 5 ;;
      *)       error "${name}: PUT config -> HTTP ${code}: $(head -c 600 "${TMP}/put.out")"; return 1 ;;
    esac
  done
  error "${name}: PUT config still 409 (Connect rebalancing) after ${attempt} tries"
  return 1
}

step "Connectors"
for row in "${ENTITIES[@]}"; do
  IFS='|' read -r _ name topic table <<<"${row}"
  put_connector "${name}" "${topic}" "${table}"
done

# ---------------------------------------------------------------------------
#  5  wait until connector + every task is RUNNING
# ---------------------------------------------------------------------------
# prints "<connector-state> <ntasks> <running> <failed> <trace-head>"
connector_state() {
  curl -sf -m 10 "${KAFKA_CONNECT_URL}/connectors/$1/status" 2>/dev/null | "$(kafka_python)" -c '
import sys, json
try:
    d = json.load(sys.stdin)
except Exception:
    print("UNKNOWN 0 0 0 no-status"); sys.exit()
t = d.get("tasks", [])
bad = [x for x in t if x.get("state") == "FAILED"]
trace = (d.get("connector", {}).get("trace") or (bad[0].get("trace") if bad else "") or "")
trace = " ".join(trace.split())[:300]
print(d.get("connector", {}).get("state", "UNKNOWN"), len(t), sum(x.get("state") == "RUNNING" for x in t), len(bad), trace or "-")
' || echo "UNKNOWN 0 0 0 no-status"
}

step "Waiting for RUNNING (max ${TIMEOUT}s)"
failed=0
for row in "${ENTITIES[@]}"; do
  IFS='|' read -r _ name _ <<<"${row}"
  deadline=$((SECONDS + TIMEOUT))
  while :; do
    read -r cstate ntasks nrun nbad trace <<<"$(connector_state "${name}")"
    if [[ "${cstate}" == "FAILED" || "${nbad}" -gt 0 ]]; then
      error "${name}: FAILED  connector=${cstate} tasks=${nrun}/${ntasks} running  trace: ${trace}"
      failed=1; break
    fi
    if [[ "${cstate}" == "RUNNING" && "${ntasks}" -gt 0 && "${nrun}" -eq "${ntasks}" ]]; then
      success "${name}: connector=RUNNING tasks=${nrun}/${ntasks} RUNNING"
      break
    fi
    if (( SECONDS > deadline )); then
      error "${name}: not RUNNING after ${TIMEOUT}s (connector=${cstate} tasks=${nrun}/${ntasks})"
      failed=1; break
    fi
    sleep 3
  done
done

if [[ "${failed}" != "0" ]]; then
  error "At least one connector failed. Inspect: 03-kafka/kafka-compose logs kafka-connect | tail -100"
  error "Typical causes: control topic missing (create_topics.sh), 'Could not read file' (secrets dir not mounted / unreadable by the container),"
  error "                401/400 from the MDS (API key rotated: re-run this script), PKIX (build_truststore.sh), Schema Registry subject missing (csv_to_kafka.py not run yet is fine)."
  exit 1
fi

echo ""
echo "  Connector status:"
for row in "${ENTITIES[@]}"; do
  IFS='|' read -r _ name _ <<<"${row}"
  read -r cstate ntasks nrun _ _ <<<"$(connector_state "${name}")"
  printf '    %-40s %s  tasks %s/%s\n' "${name}" "${cstate}" "${nrun}" "${ntasks}"
done
echo ""
success "All ${#ENTITIES[@]} connectors deployed and RUNNING."

echo ""
echo "Next steps:"
echo "  1. Produce data:  .venv/bin/python 03-kafka/csv_to_kafka.py"
echo "  2. Wait ~${KAFKA_ICEBERG_COMMIT_INTERVAL_MS:-30000} ms for the first Iceberg commit (tables are created on the first record)"
echo "  3. Verify (Presto, no registration needed):"
echo "       SELECT count(*) FROM ${WXD_ICEBERG_WAREHOUSE}.${WXD_KAFKA_SCHEMA}.bronze_sap_production_orders"
