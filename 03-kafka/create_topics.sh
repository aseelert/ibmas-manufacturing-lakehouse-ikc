#!/usr/bin/env bash
# =============================================================================
#  03-kafka/create_topics.sh - create the Kafka topics of the add-on
# -----------------------------------------------------------------------------
#  Location  : 03-kafka/create_topics.sh
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : Medallion Lakehouse - dbt + IKC demo - Kafka streaming layer
#
#  TOPICS
#    mfg.raw.sap_production_orders   data  (one per seed CSV / raw entity)
#    mfg.raw.sap_operations
#    mfg.raw.babtec_complaints
#    mfg.raw.component_state
#    mfg-iceberg-control             the Iceberg sink's control channel
#                                    (KAFKA_ICEBERG_CONTROL_TOPIC).  The broker has
#                                    auto-create OFF; without this topic every sink
#                                    task fails with "Topic ... not present in
#                                    metadata" and "Coordinator unexpectedly terminated".
#
#  USAGE
#    bash 03-kafka/create_topics.sh
#    KAFKA_TOPIC_PARTITIONS=3 bash 03-kafka/create_topics.sh     # data topics only
#
#  IDEMPOTENT  --if-not-exists.  Runs inside the kafka container (no local Kafka
#  tools needed) through 03-kafka/kafka-compose.  Exit 1 when the broker is not
#  running or a topic could not be created.
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=03-kafka/kafka_env.sh
source "${SCRIPT_DIR}/kafka_env.sh"
kafka_load_env

PARTITIONS="${KAFKA_TOPIC_PARTITIONS:-1}"
INTERNAL_BROKER="kafka:9092"        # always the in-network name: this runs inside the container
CONTROL_TOPIC="${KAFKA_ICEBERG_CONTROL_TOPIC}"

DATA_TOPICS=(
  mfg.raw.sap_production_orders
  mfg.raw.sap_operations
  mfg.raw.babtec_complaints
  mfg.raw.component_state
)

compose() { "${SCRIPT_DIR}/kafka-compose" "$@"; }

echo "============================================================"
echo "  Creating Kafka topics   broker ${INTERNAL_BROKER}"
echo "  data topics: ${#DATA_TOPICS[@]} x ${PARTITIONS} partition(s) + control topic ${CONTROL_TOPIC}"
echo "============================================================"

if ! compose ps --status running --services 2>/dev/null | grep -qx kafka; then
  error "kafka service is not running. Start: 03-kafka/kafka-compose up -d"
  exit 1
fi

rc=0
create() {   # name partitions
  echo -n "  ${1} ... "
  if compose exec -T kafka kafka-topics --bootstrap-server "${INTERNAL_BROKER}" \
       --create --if-not-exists --topic "$1" --partitions "$2" --replication-factor 1 >/dev/null 2>"${TMPERR:=$(mktemp)}"; then
    echo "[OK]"
  else
    echo "[FAILED]"; sed 's/^/      /' "${TMPERR}" >&2; rc=1
  fi
}
trap 'rm -f "${TMPERR:-}"' EXIT

for t in "${DATA_TOPICS[@]}"; do create "${t}" "${PARTITIONS}"; done
# the control channel is always a single partition
create "${CONTROL_TOPIC}" 1

echo ""
echo "  Topics now:"
compose exec -T kafka kafka-topics --bootstrap-server "${INTERNAL_BROKER}" --list \
  | grep -E '^(mfg[.-])' | sed 's/^/    /' || true

if [[ ${rc} -ne 0 ]]; then error "at least one topic could not be created"; exit 1; fi
echo ""
success "All $(( ${#DATA_TOPICS[@]} + 1 )) topics ready."
