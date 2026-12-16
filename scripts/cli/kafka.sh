#!/usr/bin/env bash
# shellcheck shell=bash
# scripts/cli/kafka.sh — bin/demo module: the OPTIONAL Kafka streaming add-on.
# Sourced by bin/demo (shares its shell, globals and `set -euo pipefail`); never run directly.
#
#   CSV seeds -> Kafka topics (Avro + Schema Registry) -> Kafka Connect Iceberg sink
#             -> iceberg_data.${WXD_KAFKA_SCHEMA}.bronze_<source>   (straight into the
#                watsonx.data MDS REST catalog; no register_table in the data path;
#                the Kafka track has no raw layer - the sink output IS its bronze)
#
# Deliberately NOT a run-all stage: the medallion chain never needs Kafka. All usage text
# lives in help.sh (`bin/demo help kafka`); this file only dispatches. The stack is a
# separate compose project (03-kafka/kafka-compose.yml), so `bin/demo docker` never touches it.

KAFKA_COMPOSE_FILE="${REPO_ROOT}/03-kafka/kafka-compose.yml"
# the project name is whatever the compose file's top-level `name:` says (volumes are <project>_<volume>)
KAFKA_PROJECT="$(awk '/^name:/ {print $2; exit}' "${KAFKA_COMPOSE_FILE}" 2>/dev/null || true)"
KAFKA_PROJECT="${KAFKA_PROJECT:-ibmas-lakehouse-demo-kafka-addon}"
# touched by `kafka up`: "the add-on was started in this checkout" (status/preflight/reset read it)
KAFKA_MARKER="${REPO_ROOT}/.state/kafka-addon"
# the produce manifest csv_to_kafka.py keeps (sha256 + rows per CSV)
KAFKA_PRODUCE_STATE="${REPO_ROOT}/.state/kafka.json"

# _kc <compose args> — compose for the add-on stack, through the container runtime bin/demo chose
# (docker or podman). It goes through 03-kafka/kafka-compose: the compose file refuses to start
# without the variables that wrapper derives (MDS/MinIO host + IP for extra_hosts, truststore password).
_kc() {
  _ctr_ok || err "${CTR_WHY:-no container runtime is running (docker / podman)}"
  CTR_BIN="${CTR_BIN}" bash "${REPO_ROOT}/03-kafka/kafka-compose" "$@"
}

# _kafka_in_use — the add-on is configured or has been started here (reset reads this)
_kafka_in_use() {
  [[ -f "${KAFKA_MARKER}" || -f "${KAFKA_PRODUCE_STATE}" ]] && return 0
  local k
  for k in KAFKA_BOOTSTRAP_SERVERS SCHEMA_REGISTRY_URL KAFKA_CONNECT_URL WXD_KAFKA_SCHEMA; do
    _env_has "${k}" && return 0
  done
  return 1
}

_kafka_need_runtime() {
  _ctr_ok || err "${CTR_WHY:-no container runtime is running (docker / podman)} — start it, then: bin/demo kafka up"
  _ctr_compose_ok || err "\`${CTR_BIN}\` has no compose plugin — install it (OrbStack / Docker Desktop include it)"
  [[ -f "${KAFKA_COMPOSE_FILE}" ]] || err "03-kafka/kafka-compose.yml not found — the Kafka add-on is not in this checkout"
}

# the same typed-DELETE gate as `docker down -v`: an explicit --yes, or DELETE at a terminal.
# DEMO_ASSUME_YES is deliberately not enough.
_kafka_delete_gate() {  # _kafka_delete_gate <yes:0|1> <what>
  local yes="$1" what="$2" answer=""
  info "${what}"
  if [[ "${yes}" != "1" ]]; then
    if [[ -t 0 && -t 2 ]]; then
      printf '  Type DELETE to continue: ' >&2
      read -r answer || answer=""
      [[ "${answer}" == "DELETE" ]] || err "aborted — nothing was removed"
    else
      err "refusing without --yes (non-interactive) — add --yes to confirm"
    fi
  fi
}

# _kafka_prepare — everything the python/bash helpers expect: .env loaded, no oc login
_kafka_prepare() {
  _require_env
  _load_env_once
}

# _kafka_http_up <url> — 2xx/3xx from a GET within 3 s
_kafka_http_up() { curl -sf --max-time 3 -o /dev/null "$1" 2>/dev/null; }

# ---------------------------------------------------------------------------
# up
# ---------------------------------------------------------------------------
_kafka_up() {
  local wait_secs=300 no_wait=0 pull=0
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --no-wait) no_wait=1 ;;
      --pull)    pull=1 ;;
      --wait)    wait_secs="${2:?--wait needs seconds}"; shift ;;
      --wait=*)  wait_secs="${1#--wait=}" ;;
      *) err "kafka up: unknown argument '$1'  (--no-wait | --wait SECS | --pull)" ;;
    esac
    shift
  done
  _is_uint "${wait_secs}" || err "kafka up: --wait needs a number of seconds, got '${wait_secs}'"
  _kafka_prepare
  _kafka_need_runtime
  # the compose file mounts certs/cacerts.jks (JVM trust of the MinIO route): a missing file
  # is created by the runtime as a DIRECTORY and the sink then fails with an opaque TLS error
  if grep -q 'cacerts' "${KAFKA_COMPOSE_FILE}" 2>/dev/null && [[ ! -f "${REPO_ROOT}/certs/cacerts.jks" ]]; then
    info "certs/cacerts.jks is missing (blank start or after a reset) — building it: 03-kafka/build_truststore.sh"
    bash "${REPO_ROOT}/03-kafka/build_truststore.sh" \
      || err "certs/cacerts.jks could not be built — run it by hand:  bash 03-kafka/build_truststore.sh"
    [[ -f "${REPO_ROOT}/certs/cacerts.jks" ]] || err "certs/cacerts.jks still missing after build_truststore.sh"
  fi
  if grep -q 'WXD_OBJECT_STORE_ENDPOINT' "${KAFKA_COMPOSE_FILE}" 2>/dev/null && ! _env_has WXD_OBJECT_STORE_ENDPOINT; then
    warn "WXD_OBJECT_STORE_ENDPOINT is not set in .env — the sink cannot reach MinIO (bash 03-kafka/expose_minio_route.sh)"
  fi
  info "Starting the Kafka add-on (${KAFKA_PROJECT}) with ${CTR_LABEL:-${CTR_BIN}} ..."
  local -a up_args=(up -d)
  [[ "${pull}" == "1" ]] && up_args+=(--pull always)
  if ! _kc "${up_args[@]}" >&2; then
    err "compose up failed — see the output above. If it names the 'lakehouse' network, start the main stack once: bin/demo docker up"
  fi
  mkdir -p "${REPO_ROOT}/.state"
  : > "${KAFKA_MARKER}"
  if [[ "${no_wait}" == "1" ]]; then
    info "Not waiting (--no-wait). Check:  bin/demo kafka status"
  else
    local connect_url="${KAFKA_CONNECT_URL:-http://localhost:38083}" registry_url="${SCHEMA_REGISTRY_URL:-http://localhost:38081}"
    local waited=0
    info "Waiting up to ${wait_secs}s for Schema Registry and Kafka Connect (the first start installs the sink connector) ..."
    while (( waited < wait_secs )); do
      if _kafka_http_up "${registry_url}/subjects" && _kafka_http_up "${connect_url}/connectors"; then
        ok "Schema Registry (${registry_url}) and Kafka Connect (${connect_url}) answer"
        break
      fi
      sleep 5; waited=$((waited + 5))
    done
    if (( waited >= wait_secs )); then
      warn "not ready after ${wait_secs}s — look at: bin/demo kafka status ; ${CTR_BIN} compose -f 03-kafka/kafka-compose.yml logs kafka-connect"
    fi
  fi
  info "UIs (127.0.0.1 only): Kafka UI http://localhost:38080 · Schema Registry ${SCHEMA_REGISTRY_URL:-http://localhost:38081} · Connect ${KAFKA_CONNECT_URL:-http://localhost:38083}"
  info "Next: bin/demo kafka topics · produce · deploy · verify   (or: bin/demo kafka run)"
}

# ---------------------------------------------------------------------------
# down — -v/--volumes and --rmi delete data/images: typed DELETE (or --yes)
# ---------------------------------------------------------------------------
_kafka_down() {
  local destructive=0 yes=0 volumes=0
  local -a args=()
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --yes|-y)         yes=1 ;;
      -v|--volumes)     destructive=1; volumes=1; args+=("$1") ;;
      --rmi)            destructive=1; args+=("$1"); [[ $# -gt 1 ]] && { args+=("$2"); shift; } ;;
      --rmi=*)          destructive=1; args+=("$1") ;;
      --remove-orphans) args+=("$1") ;;
      *) err "kafka down: unknown argument '$1'  (-v | --rmi all|local | --remove-orphans | --yes)" ;;
    esac
    shift
  done
  [[ -f "${REPO_ROOT}/.env" ]] && _load_env_once
  _kafka_need_runtime
  if [[ "${destructive}" == "1" ]]; then
    _kafka_delete_gate "${yes}" "kafka down with -v/--volumes/--rmi DELETES the add-on's volumes (${KAFKA_PROJECT}_*: broker log, topics, connector offsets) and/or its images"
  fi
  info "Stopping the Kafka add-on ..."
  _kc down ${args[@]+"${args[@]}"} >&2
  if [[ "${volumes}" == "1" ]]; then
    # the broker is empty now: a produce manifest saying "unchanged, skip" would starve the next run
    if [[ -f "${KAFKA_PRODUCE_STATE}" ]]; then
      rm -f "${KAFKA_PRODUCE_STATE}"
      info "removed .state/kafka.json (the produce manifest; the topics it described are gone)"
    fi
    rm -f "${KAFKA_MARKER}"
    info "Iceberg tables Connect already wrote stay in iceberg_data.${WXD_KAFKA_SCHEMA:-kafka_lh_02_bronze} until: bin/demo reset (or scripts/ops/drop_schema.sh --kafka); their data files stay in MinIO"
  fi
}

# ---------------------------------------------------------------------------
# topics / produce / deploy / verify / status / lineage
# ---------------------------------------------------------------------------
_kafka_topics() {
  [[ $# -eq 0 ]] || err "kafka topics takes no arguments — got: $*"
  _kafka_prepare
  _kafka_need_runtime
  info "Creating the four mfg.raw.* topics (idempotent) ..."
  bash "${REPO_ROOT}/03-kafka/create_topics.sh" >&2
}

_kafka_produce() {
  _require_venv
  _kafka_prepare
  if _has_arg --dry-run "$@"; then
    info "Kafka produce, dry run: no broker is contacted, nothing is written ..."
  else
    info "Producing the seed CSVs to Kafka as Avro — unchanged files are skipped (--force re-sends; the sink is append-only) ..."
  fi
  "${PYTHON}" "${REPO_ROOT}/03-kafka/csv_to_kafka.py" "$@"
}

_kafka_deploy() {
  _kafka_prepare
  if _has_arg --dry-run "$@"; then
    info "Kafka Connect connectors, dry run: the configs that would be PUT ..."
  else
    info "Deploying the four Iceberg sink connectors (PUT, idempotent; re-run it after an API key rotation) ..."
  fi
  bash "${REPO_ROOT}/03-kafka/deploy_connectors.sh" "$@" >&2
}

_kafka_verify() {
  _require_venv
  _kafka_prepare
  info "Comparing the Kafka-landed tables with the cpdctl raw tables (read-only) ..."
  local rc=0
  "${PYTHON}" "${REPO_ROOT}/03-kafka/verify_kafka_landing.py" "$@" || rc=$?
  return "${rc}"
}

_kafka_status() {
  local py="${PYTHON}"
  [[ -x "${py}" ]] || py="$(_demo_python)" || err "python3 not found on PATH — install Python >= 3.10"
  # exit 0 even with the stack down: an absent optional stack is a normal state
  "${py}" "${REPO_ROOT}/scripts/lib/kafka_probe.py" "$@"
}

# No hand-built OpenLineage events for this path (CLAUDE.md allows exactly one: the DataStage
# workaround). Connect has no OpenLineage integration; what is real is dbt's lineage.
_kafka_lineage() {
  # --emit [--dry-run]: send the ASSERTED producer + sink events (opt-in; never from run-all)
  if [[ "${1:-}" == "--emit" ]]; then
    shift
    _require_venv
    _kafka_prepare
    "${PYTHON}" "${REPO_ROOT}/scripts/lineage/emit_kafka_lineage.py" "$@"
    return $?
  fi
  [[ $# -eq 0 ]] || err "kafka lineage takes no arguments except --emit [--dry-run] [--entity E] — got: $*"
  cat >&2 <<'EOF'

  Lineage for the Kafka path
    Kafka Connect and csv_to_kafka.py have no OpenLineage integration, so by default bin/demo
    sends NO events for them. `bin/demo kafka lineage --emit` sends ASSERTED events (labelled as
    such in the job documentation facet): csv -> topic for what .state/kafka.json says was produced,
    topic -> kafka bronze for a connector that Connect reports RUNNING. Opt-in by this command only;
    run-all, dbt and every other script never send them. Job namespace kafka_lh (apart from dbt_lh
    and spark_lh). Targets: Manta, local Marquez and the OpenShift Marquez, each only if it answers.
    What is real: the dbt and Spark tracks emit their own, genuine events (dbt: namespace
    presto://host:port; the Spark merge job through openlineage-spark when OPENLINEAGE_URL is
    set) to Manta / Marquez like for any other job. The Kafka silver/gold are written by the
    Spark merge job, reading iceberg_data.<WXD_KAFKA_SCHEMA>.bronze_*.
    Check it:  bin/demo preflight --only lineage ; .state/lineage.json

EOF
}

# ---------------------------------------------------------------------------
# run — up -> topics -> produce -> deploy -> verify
# ---------------------------------------------------------------------------
_kafka_run() {
  local dry=0 yes=0 force=0 limit="" wait_secs="${KAFKA_VERIFY_WAIT:-300}"
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --dry-run)   dry=1 ;;
      --yes|-y)    yes=1 ;;
      --force)     force=1 ;;
      --limit)     limit="${2:?--limit needs a row count}"; shift ;;
      --limit=*)   limit="${1#--limit=}" ;;
      --wait)      wait_secs="${2:?--wait needs seconds}"; shift ;;
      --wait=*)    wait_secs="${1#--wait=}" ;;
      *) err "kafka run: unknown argument '$1'  (--dry-run | --limit N | --wait SECS | --force | --yes)" ;;
    esac
    shift
  done
  _is_uint "${wait_secs}" || err "kafka run: --wait needs a number of seconds, got '${wait_secs}'"
  [[ -z "${limit}" ]] || _is_uint "${limit}" || err "kafka run: --limit needs a number, got '${limit}'"
  local -a pargs=()
  [[ -n "${limit}" ]] && pargs+=(--limit "${limit}")
  [[ "${force}" == "1" ]] && pargs+=(--force)
  : "${yes}"   # accepted for symmetry with the other chains: nothing in run asks a question

  sep
  info "kafka run: up -> topics -> produce -> deploy -> verify   (optional add-on, not part of run-all)"
  sep
  if [[ "${dry}" == "1" ]]; then
    info "[1/5] up       would start 03-kafka/kafka-compose.yml (${KAFKA_PROJECT})"
    info "[2/5] topics   would create mfg.raw.{sap_production_orders,sap_operations,babtec_complaints,component_state}"
    _kafka_produce --dry-run ${pargs[@]+"${pargs[@]}"}
    _kafka_deploy --dry-run
    _kafka_verify --plan
    return 0
  fi
  info "[1/5] up";      _kafka_up
  info "[2/5] topics";  _kafka_topics
  info "[3/5] produce"; _kafka_produce ${pargs[@]+"${pargs[@]}"}
  info "[4/5] deploy";  _kafka_deploy
  info "[5/5] verify (waiting up to ${wait_secs}s for the sink's commit interval)"
  local rc=0
  _kafka_verify --wait "${wait_secs}" || rc=$?
  if [[ "${rc}" -eq 3 ]]; then
    warn "Kafka bronze is not identical yet (exit 3) — the sink commits on an interval; re-check: bin/demo kafka verify --wait 300"
  elif [[ "${rc}" -ne 0 ]]; then
    warn "verify could not run (exit ${rc}) — the data path itself finished; retry: bin/demo kafka verify"
  else
    ok "Kafka bronze is identical to the cpdctl raw tables"
  fi
  return "${rc}"
}

# ---------------------------------------------------------------------------
# Command: kafka
# ---------------------------------------------------------------------------
cmd_kafka() {
  local sub="${1:-status}"
  shift || true
  case "${sub}" in
    up)      _kafka_up "$@" ;;
    down)    _kafka_down "$@" ;;
    topics)  _kafka_topics "$@" ;;
    produce) _kafka_produce "$@" ;;
    deploy)  _kafka_deploy "$@" ;;
    verify)  _kafka_verify "$@" ;;
    status)  _kafka_status "$@" ;;
    lineage) _kafka_lineage "$@" ;;
    run)     _kafka_run "$@" ;;
    help)    _cmd_doc kafka ;;
    *) err "Unknown kafka subcommand: ${sub}  (up | down | topics | produce | deploy | verify | status | lineage | run)" ;;
  esac
}
