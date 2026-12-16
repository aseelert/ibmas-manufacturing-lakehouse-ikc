#!/usr/bin/env bash
# shellcheck shell=bash
# scripts/cli/reset.sh — bin/demo module: reset: full clean wipe.
# Sourced by bin/demo (shares its shell, globals and `set -euo pipefail`); never run directly.

# ---------------------------------------------------------------------------
# Named volumes this project owns, as Docker sees them: <project>_<volume>.
#
# Enumerated FROM COMPOSE so a volume added to docker/docker-compose.yml is
# wiped by `bin/demo reset` without anyone editing this file.
#
# `--profile '*'` is load-bearing: `docker compose config --volumes` renders
# only services in ACTIVE profiles, so a service parked behind an inactive
# profile would drop out of this list and reset would silently leave its data
# behind. docker-compose.yml declares no profiles today (deliberately, and its
# header says why); '*' keeps this correct if that ever changes.
#
# The literal list is the fallback for when compose itself cannot be run
# (Docker down, file missing). Keep it in sync with the `volumes:` block.
# ---------------------------------------------------------------------------
_reset_volume_names() {
  local v out=()
  while IFS= read -r v; do
    [[ -n "${v}" ]] && out+=("${COMPOSE_PROJECT}_${v}")
  done < <(_cx compose -f "${COMPOSE_FILE}" --profile '*' config --volumes 2>/dev/null || true)
  if [[ ${#out[@]} -eq 0 ]]; then
    out=(
      "${COMPOSE_PROJECT}_marquez-db-data"
      "${COMPOSE_PROJECT}_metabase-db-data"
      "${COMPOSE_PROJECT}_om-mysql-data"
      "${COMPOSE_PROJECT}_om-es-data"
      "${COMPOSE_PROJECT}_om-ingestion-dag-airflow"
      "${COMPOSE_PROJECT}_om-ingestion-dags"
      "${COMPOSE_PROJECT}_om-ingestion-tmp"
    )
  fi
  printf '%s\n' "${out[@]}"
}

# ---------------------------------------------------------------------------
# .env value reader for this module. Uses the shared _env_get (common.sh) when
# it exists; otherwise a local equivalent. Either way: strips an unquoted
# inline "# comment" and surrounding quotes, prints empty (rc 0) when the key
# or file is absent, never fails under `set -e`, never echoes anything else.
# ---------------------------------------------------------------------------
_reset_env() {
  if declare -F _env_get >/dev/null 2>&1; then
    _env_get "$1" "${REPO_ROOT}/.env" || true
    return 0
  fi
  [[ -f "${REPO_ROOT}/.env" ]] || return 0
  local line v
  line="$(grep -m1 "^$1=" "${REPO_ROOT}/.env" 2>/dev/null || true)"
  v="${line#*=}"
  if [[ "${v}" == \"*\" || "${v}" == \'*\' ]]; then
    v="${v#?}"; v="${v%?}"
  else
    v="${v%%[[:space:]]#*}"
    v="${v%"${v##*[![:space:]]}"}"
  fi
  printf '%s\n' "${v}"
}

# Record a "what was removed" line once (DID is the single source for the
# end-of-run summary).
_reset_did() {
  local x
  for x in ${DID[@]+"${DID[@]}"}; do [[ "${x}" == "$1" ]] && return 0; done
  DID+=("$1")
}

# ---------------------------------------------------------------------------
# Temp files the demo leaves (or older versions left) outside the repo, one glob per
# line. Some hold secrets: ol_manta_*.yaml carries ZenApiKey base64(user:API key) — the
# key that never expires — and the *-ingestion-*.yaml recipes carry the API key, the
# Metabase password and the OM JWT. Current code removes its own on exit; these are
# what a killed run or an older version left behind. Only the caller's own files can
# be removed from a shared /tmp (sticky bit), so this never touches other users'.
# ---------------------------------------------------------------------------
_reset_tmp_globs() {
  local t="${TMPDIR:-/tmp}" f now mt
  t="${t%/}"
  printf '%s\n' /tmp/om-jwt-*.txt /tmp/manifest-p*.json /tmp/catalog-*.json /tmp/om-ingest-* \
    /tmp/*-ingestion-presub.yaml /tmp/*-ingestion-rendered.yaml /tmp/ol_manta_*.yaml
  [[ "${t}" != "/tmp" ]] && printf '%s\n' "${t}"/ol_manta_*.yaml
  # mktemp names of runs that may still be going on (another checkout): only when
  # older than an hour — a live run removes its own on exit
  now="$(date +%s)"
  for f in "${t}"/om-ingest.* "${t}"/dbt-om.* "${t}"/demo-oc.*; do
    [[ -e "${f}" ]] || continue
    mt="$(_mtime "${f}")"
    _is_uint "${mt}" && (( now - mt > 3600 )) && printf '%s\n' "${f}"
  done
  return 0
}

# ---------------------------------------------------------------------------
# Local delete targets, after the KEEP_* filters. Fills RS_DIRS / RS_FILES and
# the counts the inventory prints. Reads the caller's (cmd_reset) locals through
# bash dynamic scope — that is deliberate: one set of KEEP_* booleans feeds the
# inventory, the deletion and the summary.
# ---------------------------------------------------------------------------
# shellcheck disable=SC2154
_reset_collect_local() {
  RS_DIRS=(); RS_FILES=()
  RS_SEED_N=0; RS_PYC_N=0; RS_TMP_N=0
  RS_HAS_TARGET=false; RS_HAS_CERTS=false; RS_HAS_CPDCTL=false; RS_HAS_ENV=false
  local seed_csv pycache t
  [[ -d "${REPO_ROOT}/target" || -d "${REPO_ROOT}/01-dbt/logs" ]] && RS_HAS_TARGET=true
  [[ -d "${REPO_ROOT}/certs"       ]] && RS_HAS_CERTS=true
  [[ -f "${REPO_ROOT}/bin/cpdctl"  ]] && RS_HAS_CPDCTL=true
  [[ -f "${REPO_ROOT}/.env"        ]] && RS_HAS_ENV=true
  for seed_csv in "${REPO_ROOT}/01-dbt/seeds"/raw_*.csv; do
    [[ -f "${seed_csv}" ]] && RS_SEED_N=$(( RS_SEED_N + 1 ))
  done

  # .venv and .venv-intelligence are PREREQUISITES, not demo state (the patched
  # intelligence venv takes minutes to rebuild). Only --wipe-venv removes them.
  if [[ "${WIPE_VENV}" == "true" ]]; then
    [[ -d "${REPO_ROOT}/.venv"              ]] && RS_DIRS+=(".venv")
    [[ -d "${REPO_ROOT}/.venv-intelligence" ]] && RS_DIRS+=(".venv-intelligence")
  fi
  if [[ "${KEEP_TARGET}" != "true" ]]; then
    [[ -d "${REPO_ROOT}/target"      ]] && RS_DIRS+=("target")
    [[ -d "${REPO_ROOT}/01-dbt/logs" ]] && RS_DIRS+=("01-dbt/logs")
  fi
  if [[ "${KEEP_CERTS}" != "true" ]]; then
    [[ -d "${REPO_ROOT}/certs" ]] && RS_DIRS+=("certs")
  fi
  if [[ "${KEEP_UPLOAD}" != "true" ]]; then
    for seed_csv in "${REPO_ROOT}/01-dbt/seeds"/raw_*.csv; do
      [[ -f "${seed_csv}" ]] && RS_FILES+=("01-dbt/seeds/$(basename "${seed_csv}")")
    done
    [[ "${RS_HAS_CPDCTL}" == "true" ]] && RS_FILES+=("bin/cpdctl")
  fi
  [[ "${KEEP_ENV}" != "true" && "${RS_HAS_ENV}" == "true" ]] && RS_FILES+=(".env")
  if [[ "${KEEP_CACHE}" != "true" ]]; then
    [[ -f "${REPO_ROOT}/01-dbt/profiles/.user.yml" ]] && RS_FILES+=("01-dbt/profiles/.user.yml")
    # Python caches — skip the venvs (thousands of caches) and target/.
    while IFS= read -r -d '' pycache; do
      RS_DIRS+=("${pycache#"${REPO_ROOT}"/}")
      RS_PYC_N=$(( RS_PYC_N + 1 ))
    done < <(find "${REPO_ROOT}" -type d -name '__pycache__' \
        -not -path "${REPO_ROOT}/.venv/*" \
        -not -path "${REPO_ROOT}/.venv-intelligence/*" \
        -not -path "${REPO_ROOT}/target/*" \
        -print0 2>/dev/null || true)
    while IFS= read -r t; do
      [[ -e "${t}" && -O "${t}" ]] && RS_TMP_N=$(( RS_TMP_N + 1 ))
    done < <(_reset_tmp_globs)
  fi
  return 0
}

# What is about to be deleted, with facts. One line per call of `info`.
# shellcheck disable=SC2154
_reset_delete_lines() {
  local vols="" v
  if [[ "${KEEP_WXD}" != "true" ]]; then
    if [[ "${KEEP_DATA_REAL}" == "true" ]]; then
      info "  watsonx.data   iceberg_data.${RS_PFX}_{02_bronze,03_silver,04_gold}   — tables AND schemas (${RS_PFX}_01_raw kept)"
    else
      info "  watsonx.data   iceberg_data.${RS_PFX}_{01_raw,02_bronze,03_silver,04_gold}   — tables AND schemas"
    fi
  fi
  if [[ "${KEEP_SPARK}" != "true" ]]; then
    info "  watsonx.data   iceberg_data.${RS_SPFX}_{01_raw,02_bronze,03_silver,04_gold}   — tables AND schemas"
  fi
  if [[ "${_KAFKA_DROP}" == "true" ]]; then
    info "  Kafka add-on   iceberg_data.${RS_KSCHEMA} + the kafka_lh silver and gold schemas — only the add-on's own"
    info "                 tables (bronze_*, silver_*, merge_state, gold_*), then each schema if nothing else is in"
    info "                 it (other tables are kept and named). The data files"
    info "                 stay in MinIO (iceberg-bucket/<namespace>/<table>/): a Presto DROP does not remove them"
  fi
  if [[ "${KEEP_IKC}" != "true" ]]; then
    info "  IKC governance categories, business terms, classifications, data classes"
    info "                 and rules under the governance root"
  fi
  if [[ "${KEEP_CPD}" != "true" ]]; then
    local _cat _proj
    _cat="$(_reset_env WXD_CPD_CATALOG)";  _cat="${_cat:-ibmas-dlh-medallion-catalog}"
    _proj="$(_reset_env WXD_CPD_PROJECT)"; _proj="${_proj:-ibmas-dlh-medallion-project}"
    info "  CPD            catalog '${_cat}', project '${_proj}' and everything it owns:"
    info "                 data assets, metadata import + enrichment, their jobs and runs,"
    info "                 DataStage flows/jobs built in it; the Presto platform connection + DSD"
    if _reset_drops_probe_dsd; then
      local _demo; _demo="$(_reset_env DEMO_NAME)"
      info "                 and the DataStage probe DSD '${_demo:-ibmas-lakehouse-demo} - DataStage Native Lineage Probe'"
    fi
    info "  CPD reporting  IKC reporting registration, the PostgreSQL connection + DSD and"
    info "                 the cpd-postgres namespace (pod + data)"
    local _mq_ns; _mq_ns="$(_reset_env MARQUEZ_NAMESPACE)"
    info "  OpenShift      the Marquez namespace '${_mq_ns:-lakehouse-marquez}' (only when it carries our owner label)"
  fi
  if [[ "${KEEP_DOCKER}" != "true" ]]; then
    local n=0
    while IFS= read -r v; do
      [[ -z "${v}" ]] && continue
      n=$(( n + 1 )); vols="${vols:+${vols}, }${v#"${COMPOSE_PROJECT}"_}"
    done < <(_reset_volume_names || true)
    info "  Docker         all project containers + ${n} named volumes"
    info "                 (${vols})"
    info "                 = all local lineage + metadata: Marquez events, OpenMetadata, Metabase"
    if [[ "${_KAFKA_USE}" == "true" ]]; then
      info "  Docker         Kafka add-on (${KAFKA_PROJECT:-kafka add-on}): containers + the broker volume (compose down -v)"
      info "                 and .state/kafka.json (the produce manifest of the topics that go with it)"
    fi
  fi
  [[ "${WIPE_VENV}" == "true" ]] && \
    info "  Local          .venv/  .venv-intelligence/   (--wipe-venv)"
  if [[ "${KEEP_TARGET}" != "true" && "${RS_HAS_TARGET}" == "true" ]]; then
    info "  Local          target/  01-dbt/logs/"
  fi
  if [[ "${KEEP_CERTS}" != "true" && "${RS_HAS_CERTS}" == "true" ]]; then
    info "  Local          certs/  (CA bundle — recreated by bin/demo setup)"
  fi
  if [[ "${KEEP_UPLOAD}" != "true" ]]; then
    [[ "${RS_SEED_N}" -gt 0 ]] && \
      info "  Local          01-dbt/seeds/raw_*.csv  (${RS_SEED_N} files — regenerated by setup)"
    [[ "${RS_HAS_CPDCTL}" == "true" ]] && \
      info "  Local          bin/cpdctl  (re-downloaded by setup)"
  fi
  if [[ "${KEEP_ENV}" != "true" && "${RS_HAS_ENV}" == "true" ]]; then
    info "  Local          .env  (backed up to ${_ENV_BAK##*/} first; a minimal bootstrap .env is rewritten)"
  fi
  if [[ "${KEEP_CACHE}" != "true" ]]; then
    info "  Local          ${RS_PYC_N} __pycache__ dirs, 01-dbt/profiles/.user.yml, ${RS_TMP_N} temp files"
    info "                 (/tmp and \$TMPDIR: OM recipes, OM JWTs, ol_manta_*.yaml with the API key)"
  fi
}

# What stays. Prints bare lines on stdout so both the inventory (info) and the
# end summary (bullets) render the same facts.
# shellcheck disable=SC2154
_reset_keep_lines() {
  [[ "${KEEP_WXD}"   == "true" ]] && echo "watsonx.data dbt schemas iceberg_data.${RS_PFX}_*"
  [[ "${KEEP_SPARK}" == "true" ]] && echo "watsonx.data Spark schemas iceberg_data.${RS_SPFX}_*"
  [[ "${KEEP_IKC}"   == "true" ]] && echo "IKC governance model"
  [[ "${KEEP_CPD}"   == "true" ]] && echo "CPD catalog, project, connections, DSDs and reporting PostgreSQL"
  [[ "${KEEP_DOCKER}" == "true" ]] && echo "Docker containers and named volumes"
  if [[ "${_KAFKA_USE}" == "true" ]]; then
    [[ "${KEEP_DOCKER}" == "true" ]] && echo "Kafka add-on containers and broker volume"
    if [[ "${KEEP_WXD}" == "true" || "${KEEP_DATA_REAL}" == "true" ]]; then
      echo "Kafka bronze schema iceberg_data.${RS_KSCHEMA}"
    fi
  fi
  if [[ "${KEEP_ENV}" == "true" ]]; then
    if [[ "${RS_HAS_ENV}" == "true" && -n "${_ENV_BAK}" ]]; then
      echo ".env  (kept as is; backup still written: ${_ENV_BAK##*/})"
    elif [[ "${RS_HAS_ENV}" == "true" ]]; then
      echo ".env  (kept as is)"
    fi
  fi
  [[ "${KEEP_DATA_REAL}" == "true" ]] && echo "ingested raw tables iceberg_data.${RS_PFX}_01_raw"
  if [[ "${KEEP_UPLOAD}" == "true" ]]; then
    echo "upload data: 01-dbt/seeds/raw_*.csv (${RS_SEED_N} files)$( [[ "${RS_HAS_CPDCTL}" == "true" ]] && echo ', bin/cpdctl')"
  fi
  [[ "${KEEP_CERTS}"  == "true" && "${RS_HAS_CERTS}"  == "true" ]] && echo "certs/"
  [[ "${KEEP_TARGET}" == "true" && "${RS_HAS_TARGET}" == "true" ]] && echo "target/  01-dbt/logs/"
  [[ "${KEEP_CACHE}"  == "true" ]] && echo "__pycache__ dirs, temp files"
  [[ "${WIPE_VENV}" != "true" ]] && echo ".venv/ and .venv-intelligence/"
  echo ".env.example, data/input/, scripts/, docker/, governance/, 01-dbt/ (models, macros)"
  echo ".env.backup.* files from earlier runs"
  return 0
}

# Does `catalog --drop` (provision_cpd_catalog.drop_cpd_chain) delete the DataStage probe
# DSD? It does once it names it through lib/names.py; older versions left it behind.
_reset_drops_probe_dsd() {
  grep -q "datastage_probe_dsd_name" "${REPO_ROOT}/scripts/governance/provision_cpd_catalog.py" 2>/dev/null
}

# Remote objects the repo creates that NO reset step removes, whatever is kept.
# Listed in the inventory and the end summary so "clean" is never read as "blank
# cluster". Bare lines on stdout, like _reset_keep_lines; never fails.
# shellcheck disable=SC2154
_reset_untouched_lines() {
  local bucket prefix demo ds_proj cpd_proj
  bucket="$(_reset_env WXD_SPARK_ASSET_BUCKET)"; bucket="${bucket:-iceberg-bucket}"
  prefix="$(_reset_env WXD_SPARK_ASSET_PREFIX)"; prefix="${prefix:-lakehouse_demo}"
  prefix="${prefix#/}"; prefix="${prefix%/}"
  demo="$(_reset_env DEMO_NAME)";                demo="${demo:-ibmas-lakehouse-demo}"
  ds_proj="$(_reset_env WXD_DATASTAGE_PROJECT_NAME)"
  cpd_proj="$(_reset_env WXD_CPD_PROJECT)";      cpd_proj="${cpd_proj:-ibmas-dlh-medallion-project}"
  echo "MinIO s3://${bucket}/${prefix}/{raw,app}/ — uploaded CSVs + Spark app (reset never touches"
  echo "    object storage; bin/demo upload skips unchanged files). Remove with the MinIO console/mc."
  if [[ "${_KAFKA_USE}" == "true" ]]; then
    echo "MinIO data files of the Kafka bronze tables (iceberg-bucket/<namespace>/<table>/) — a Presto DROP"
    echo "    unregisters the tables but leaves the Parquet files; remove them with the MinIO console/mc."
  fi
  echo "Spark applications on the Spark engine — stop a running one before reset, or it can"
  echo "    recreate ${RS_SPFX}_* after the drop (bin/demo spark status <application-id>)."
  echo "Manta lineage in WKC from dbt/OpenLineage runs — its nodes keep naming the dropped assets."
  echo "CPD group 'ibmas-demo-reporting' and the roles reporting-db added to cpadmin — kept on"
  echo "    purpose (the users API replaces the whole role list); Administration > Access control."
  if ! _reset_drops_probe_dsd; then
    echo "DataStage probe DSD '${demo} - DataStage Native Lineage Probe' (Platform assets catalog,"
    echo "    from datastage-demo / datastage-native-scan) — the verify step notes it while it exists."
  fi
  if [[ -n "${ds_proj}" && "${ds_proj}" != "${cpd_proj}" ]]; then
    echo "DataStage project '${ds_proj}' (not WXD_CPD_PROJECT): its flows/jobs go with"
    echo "    bin/demo datastage-demo --drop; the probe connection + metadata import by hand."
  fi
  return 0
}

# IKC dropped, CPD kept: the kept metadata enrichment still names the deleted
# glossary's categories and its columns keep assignments to deleted terms. Nothing is
# lost — `bin/demo catalog --run` notices a scope that names no live category and
# recreates the enrichment (after its runs finish) — but it is worth knowing.
# shellcheck disable=SC2154
_reset_note_lines() {
  if [[ "${KEEP_IKC}" != "true" && "${KEEP_CPD}" == "true" ]]; then
    echo "IKC is dropped but the CPD project is kept: its metadata enrichment still points at the"
    echo "    deleted glossary. After 'bin/demo governance' re-imports it, 'bin/demo catalog --run'"
    echo "    recreates the enrichment automatically (its category scope names no live category)."
  fi
  return 0
}

# Both --dry-run and the gated path print this, so the preview is the real thing.
# shellcheck disable=SC2154
_reset_inventory() {
  echo "" >&2
  info "Will delete:"
  _reset_delete_lines
  echo "" >&2
  info "Will keep:"
  local line
  while IFS= read -r line; do
    [[ -n "${line}" ]] && info "  ${line}"
  done < <(_reset_keep_lines)
  echo "" >&2
  info "Not removed by reset (remove by hand for a blank cluster):"
  while IFS= read -r line; do
    [[ -n "${line}" ]] && info "  ${line}"
  done < <(_reset_untouched_lines)
  if [[ -n "$(_reset_note_lines)" ]]; then
    echo "" >&2
    info "Note:"
    while IFS= read -r line; do
      [[ -n "${line}" ]] && info "  ${line}"
    done < <(_reset_note_lines)
  fi
  echo "" >&2
  local _host="${WXD_CPD_HOST:-$(_reset_env WXD_CPD_HOST)}"
  info "  Cluster: ${_host:-(WXD_CPD_HOST not set in .env — no CPD host for the remote steps)}"
  if [[ "${DRY_RUN}" != "true" ]]; then
    info "  Preview it first with:  bin/demo reset --dry-run"
  fi
  echo "" >&2
}

# Atomic write of .state/reset.json. The orchestrator reads it to decide which
# stage records a reset invalidated. Never holds credentials. Never fatal.
#   _reset_write_state <clean:true|false> <remote_wiped:true|false>
# shellcheck disable=SC2154
_reset_write_state() {
  local clean="$1" wiped="$2" kept="" k dir tmp
  for k in wxd spark ikc cpd docker env upload data certs target local cache; do
    local var
    case "${k}" in
      wxd) var="${KEEP_WXD}" ;;       spark) var="${KEEP_SPARK}" ;;
      ikc) var="${KEEP_IKC}" ;;       cpd) var="${KEEP_CPD}" ;;
      docker) var="${KEEP_DOCKER}" ;; env) var="${KEEP_ENV}" ;;
      upload) var="${KEEP_UPLOAD}" ;; data) var="${KEEP_DATA_REAL}" ;;
      certs) var="${KEEP_CERTS}" ;;   target) var="${KEEP_TARGET}" ;;
      local) var="${KEEP_LOCAL}" ;;   cache) var="${KEEP_CACHE}" ;;
    esac
    [[ "${var}" == "true" ]] && kept="${kept:+${kept},}\"${k}\""
  done
  dir="${REPO_ROOT}/.state"
  mkdir -p "${dir}" 2>/dev/null || return 0
  tmp="${dir}/.reset.json.$$"
  if printf '{"ts": %s, "iso": "%s", "kept": [%s], "remote_wiped": %s, "clean": %s}\n' \
        "$(date +%s)" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "${kept}" "${wiped}" "${clean}" \
        > "${tmp}" 2>/dev/null; then
    mv -f "${tmp}" "${dir}/reset.json" 2>/dev/null || rm -f "${tmp}" 2>/dev/null || true
  else
    rm -f "${tmp}" 2>/dev/null || true
  fi
  return 0
}

cmd_reset() {
  DRY_RUN=false
  YES=false
  local KEEP_WXD=false KEEP_SPARK=false KEEP_IKC=false KEEP_CPD=false KEEP_DOCKER=false
  local KEEP_LOCAL=false KEEP_ENV=false KEEP_UPLOAD=false KEEP_DATA=false KEEP_DATA_REAL=false
  local KEEP_CERTS=false KEEP_TARGET=false KEEP_CACHE=false SOFT=false
  local WIPE_VENV=false
  local FLAGS_GIVEN=false
  local REMOTE_STATE=""
  local RS_PFX RS_SPFX RS_KSCHEMA
  local _KAFKA_USE=false _KAFKA_DROP=false   # the OPTIONAL Kafka add-on (kafka.sh): in use here / schema to drop
  local RS_DIRS=() RS_FILES=()
  local RS_SEED_N=0 RS_PYC_N=0 RS_TMP_N=0
  local RS_HAS_TARGET=false RS_HAS_CERTS=false RS_HAS_CPDCTL=false RS_HAS_ENV=false
  local _ENV_BAK=""
  local WARNED=false REMOTE_WIPED=false
  local DROP_DBT DROP_SPARK
  DID=()

  local arg
  for arg in "$@"; do
    case "${arg}" in
      --dry-run)            DRY_RUN=true ;;
      --yes|-y)             YES=true; FLAGS_GIVEN=true ;;
      --confirm-delete-all) YES=true; FLAGS_GIVEN=true ;;
      --skip-wxd|--keep-wxd)       KEEP_WXD=true;    FLAGS_GIVEN=true ;;
      --skip-ikc|--keep-ikc)       KEEP_IKC=true;    FLAGS_GIVEN=true ;;
      --skip-cpd|--keep-cpd)       KEEP_CPD=true;    FLAGS_GIVEN=true ;;
      --skip-spark|--keep-spark)   KEEP_SPARK=true;  FLAGS_GIVEN=true ;;
      --skip-docker|--keep-docker) KEEP_DOCKER=true; FLAGS_GIVEN=true ;;
      --skip-local)         KEEP_LOCAL=true;  FLAGS_GIVEN=true ;;
      --keep-governance)    KEEP_IKC=true; KEEP_CPD=true; FLAGS_GIVEN=true ;;
      --keep-remote)        KEEP_WXD=true; KEEP_IKC=true; KEEP_CPD=true; KEEP_SPARK=true; FLAGS_GIVEN=true ;;
      --keep-env)           KEEP_ENV=true;    FLAGS_GIVEN=true ;;
      --keep-upload)        KEEP_UPLOAD=true; FLAGS_GIVEN=true ;;
      --keep-data)          KEEP_DATA=true;   FLAGS_GIVEN=true ;;
      --keep-certs)         KEEP_CERTS=true;  FLAGS_GIVEN=true ;;
      --keep-target)        KEEP_TARGET=true; FLAGS_GIVEN=true ;;
      --soft)               SOFT=true;        FLAGS_GIVEN=true ;;
      --wipe-venv)          WIPE_VENV=true ;;
      -h|--help)            info "usage: bin/demo help reset"; return 0 ;;
      *) err "Unknown option for reset: ${arg}  (see: bin/demo help reset)" ;;
    esac
  done

  # Presets and implications, applied once so every later decision reads the
  # same booleans.
  _reset_normalise() {
    if [[ "${SOFT}" == "true" ]]; then
      KEEP_ENV=true; KEEP_UPLOAD=true; KEEP_CERTS=true; KEEP_TARGET=true
    fi
    # --keep-data = the slow part stays: the upload inputs (seeds + bin/cpdctl, i.e.
    # --keep-upload) AND the ingested raw Iceberg tables (drop_demo_schemas keep_raw=true).
    # MinIO objects are never removed by reset, so they need no flag.
    # Everything downstream (bronze/silver/gold, governance, catalog) is still wiped.
    if [[ "${KEEP_DATA}" == "true" ]]; then
      KEEP_UPLOAD=true
      KEEP_DATA_REAL=true
    fi
    [[ "${KEEP_UPLOAD}" == "true" ]] && KEEP_ENV=true
    if [[ "${KEEP_LOCAL}" == "true" ]]; then
      KEEP_ENV=true; KEEP_UPLOAD=true; KEEP_CERTS=true; KEEP_TARGET=true; KEEP_CACHE=true
      WIPE_VENV=false
    fi
  }
  _reset_normalise

  local _reset_started
  _reset_started="$(date +%s)"
  RS_PFX="$(_reset_env WXD_SCHEMA)";       RS_PFX="${RS_PFX:-dbt_lh}"
  RS_SPFX="$(_reset_env WXD_SPARK_SCHEMA)"; RS_SPFX="${RS_SPFX:-spark_lh}"
  RS_KSCHEMA="$(_reset_env WXD_KAFKA_SCHEMA)"; RS_KSCHEMA="${RS_KSCHEMA:-kafka_lh_02_bronze}"
  if declare -F _kafka_in_use >/dev/null 2>&1 && _kafka_in_use; then _KAFKA_USE=true; fi

  sep
  if [[ "${DRY_RUN}" == "true" ]]; then
    info "💥  DRY RUN — reset preview (nothing will be deleted)"
  else
    info "💥  bin/demo reset — clean wipe (local + watsonx.data), minus what you keep"
  fi
  sep
  if [[ "${KEEP_DATA}" == "true" ]]; then
    info "  --keep-data: the upload inputs (seeds, bin/cpdctl, .env) AND the ingested"
    info "               iceberg_data.${RS_PFX}_01_raw tables stay; 'bin/demo run-all' then skips"
    info "               upload and ingest (unchanged files, matching row counts) and rebuilds the rest."
    info "               (MinIO objects are never removed by reset, with or without this flag.)"
  fi

  # ── Checklist (TTY, no selection flags) ──────────────────────────────────
  # One screen instead of a DELETE plus a y/N per step. Needs the dialog
  # primitives from menu.sh; without them (or without a TTY) the flag-driven
  # flow below is the only path.
  if [[ "${DRY_RUN}" != "true" && "${FLAGS_GIVEN}" != "true" ]] \
     && declare -F _ui_is_interactive >/dev/null 2>&1 \
     && declare -F _ui_toggle_list >/dev/null 2>&1 \
     && _ui_is_interactive; then
    local _sel="" _venv_def=0
    [[ "${WIPE_VENV}" == "true" ]] && _venv_def=1
    if ! _sel="$(_ui_toggle_list "What should reset delete? (toggle with the numbers)" \
          "dbt|watsonx.data dbt schemas ${RS_PFX}_*|1" \
          "spark|watsonx.data Spark schemas ${RS_SPFX}_*|1" \
          "ikc|IKC governance model|1" \
          "cpd|CPD catalog, project and connection|1" \
          "docker|Docker containers and volumes|1" \
          "local|local files: target/, logs, certs/, caches, temp|1" \
          "env|.env (backed up, minimal bootstrap .env rewritten)|1" \
          "upload|upload data: seeds raw_*.csv + bin/cpdctl|0" \
          "venv|.venv and .venv-intelligence (slow to rebuild)|${_venv_def}")"; then
      echo "" >&2
      info "Aborted — nothing was deleted."
      return 1
    fi
    _reset_picked() { case $'\n'"${_sel}"$'\n' in *$'\n'"$1"$'\n'*) return 0 ;; *) return 1 ;; esac; }
    _reset_picked dbt    || KEEP_WXD=true
    _reset_picked spark  || KEEP_SPARK=true
    _reset_picked ikc    || KEEP_IKC=true
    _reset_picked cpd    || KEEP_CPD=true
    _reset_picked docker || KEEP_DOCKER=true
    if ! _reset_picked local; then KEEP_TARGET=true; KEEP_CERTS=true; KEEP_CACHE=true; fi
    _reset_picked env    || KEEP_ENV=true
    _reset_picked upload || KEEP_UPLOAD=true
    if _reset_picked venv; then WIPE_VENV=true; else WIPE_VENV=false; fi
    unset -f _reset_picked
    _reset_normalise
    FLAGS_GIVEN=true
  fi

  # ── Inventory (shared by --dry-run and the gated path) ───────────────────
  if [[ "${KEEP_LOCAL}" != "true" && -f "${REPO_ROOT}/.env" ]]; then
    _ENV_BAK="${REPO_ROOT}/.env.backup.$(date +%Y%m%d-%H%M%S)"
  fi
  _reset_collect_local

  DROP_DBT=true;  [[ "${KEEP_WXD}"   == "true" ]] && DROP_DBT=false
  # the Kafka bronze schema is re-producible source data like the raw layer: --keep-data spares it
  [[ "${_KAFKA_USE}" == "true" && "${KEEP_WXD}" != "true" && "${KEEP_DATA_REAL}" != "true" ]] && _KAFKA_DROP=true
  DROP_SPARK=true; [[ "${KEEP_SPARK}" == "true" ]] && DROP_SPARK=false
  # drop_demo_schemas `include` — the drop (RS1) and the read-back (RS4) use the same one.
  local _INCLUDE="all"
  [[ "${DROP_SPARK}" == "false" ]] && _INCLUDE="dbt"
  [[ "${DROP_DBT}"   == "false" ]] && _INCLUDE="spark"
  local _local_n=$(( ${#RS_DIRS[@]} + ${#RS_FILES[@]} + RS_TMP_N ))
  if [[ "${DROP_DBT}" == "false" && "${DROP_SPARK}" == "false" && "${KEEP_IKC}" == "true" \
        && "${KEEP_CPD}" == "true" && "${KEEP_DOCKER}" == "true" && "${_local_n}" -eq 0 ]]; then
    _reset_inventory
    ok "Everything is kept — nothing to delete. The cluster and the repo are as they were."
    sep
    return 0
  fi

  # ── Confirmation gate ────────────────────────────────────────────────────
  # reset destroys REMOTE state (Iceberg schemas and the IKC governance model
  # on a shared cluster) as well as local files. None of it is recoverable from
  # this repo, so the default path states exactly what goes and waits.
  # Only reset's OWN --yes / --confirm-delete-all satisfies this gate.
  _reset_inventory
  if [[ "${DRY_RUN}" != "true" && "${YES}" != "true" ]]; then
    if [[ ! -t 0 ]]; then
      # err() exits the script — a non-interactive reset must not fall through.
      err "Refusing to reset non-interactively without --yes (or --confirm-delete-all)."
    fi
    printf "  Type DELETE to proceed (anything else aborts): " >&2
    local _ANSWER=""
    read -r _ANSWER || _ANSWER=""
    if [[ "${_ANSWER}" != "DELETE" ]]; then
      echo "" >&2
      info "Aborted — nothing was deleted."
      return 1
    fi
    echo "" >&2
  fi
  # The one DELETE (or --yes) covers the final selection: no per-step re-asking.
  YES=true

  # Step counter: only steps that actually run get a banner, numbered 1..N.
  local RS_I=0 RS_TOTAL=0 _rs_remote=false _rs_probe=""
  [[ "${DROP_DBT}" == "true" || "${DROP_SPARK}" == "true" ]] && { _rs_remote=true; RS_TOTAL=$(( RS_TOTAL + 1 )); }
  [[ "${KEEP_IKC}" != "true" ]] && RS_TOTAL=$(( RS_TOTAL + 1 ))
  [[ "${KEEP_CPD}" != "true" ]] && RS_TOTAL=$(( RS_TOTAL + 1 ))
  [[ "${_rs_remote}" == "true" ]] && _rs_probe="schemas"
  [[ "${KEEP_IKC}" != "true" ]] && _rs_probe="${_rs_probe:+${_rs_probe},}governance"
  [[ "${KEEP_CPD}" != "true" ]] && _rs_probe="${_rs_probe:+${_rs_probe},}catalog,project"
  [[ -n "${_rs_probe}" ]] && RS_TOTAL=$(( RS_TOTAL + 1 ))
  [[ "${KEEP_DOCKER}" != "true" ]] && RS_TOTAL=$(( RS_TOTAL + 1 ))
  [[ "${KEEP_LOCAL}" != "true" ]] && RS_TOTAL=$(( RS_TOTAL + 1 ))
  [[ "${KEEP_CACHE}" != "true" ]] && RS_TOTAL=$(( RS_TOTAL + 1 ))
  RS_TOTAL=$(( RS_TOTAL + 1 ))   # verify clean state
  _rs_begin() {   # <handle> <label>
    RS_I=$(( RS_I + 1 ))
    echo "" >&2
    step_start "$1" reset "$2" "${RS_I}" "${RS_TOTAL}"
  }

  # ── 1. watsonx.data: drop ${WXD_SCHEMA}_* schemas via dbt macro ──────────
  # Uses the project's own `drop_demo_schemas` macro (01-dbt/macros/drop_demo_schemas.sql).
  # dbt constructs proper Relation objects and calls the adapter's drop_schema
  # which: lists tables via information_schema → DROP TABLE each → DROP SCHEMA.
  if [[ "${_rs_remote}" == "true" ]]; then
    _rs_begin RS1 "watsonx.data: drop Iceberg schemas"
    if [[ ! -f "${REPO_ROOT}/.env" ]]; then
      info "  WARNING: .env not found — cannot connect to Presto."
      info "           Use --keep-wxd for a local-only reset, then re-run after bin/demo setup."
      WARNED=true
    elif [[ ! -x "${REPO_ROOT}/.venv/bin/dbt" ]]; then
      info "  WARNING: .venv/bin/dbt not found — cannot drop schemas via dbt."
      info "           Use --keep-wxd for a local-only reset, then re-run after bin/demo setup."
      WARNED=true
    else
      local s
      if [[ "${DRY_RUN}" == "true" ]]; then
        info "  [DRY] would run: bin/demo dbt run-operation drop_demo_schemas"
        info "  [DRY] schemas that would be dropped:"
        if [[ "${DROP_DBT}" == "true" ]]; then
          for s in "${RS_PFX}_01_raw" "${RS_PFX}_02_bronze" "${RS_PFX}_03_silver" "${RS_PFX}_04_gold"; do
            if [[ "${KEEP_DATA_REAL}" == "true" && "${s}" == "${RS_PFX}_01_raw" ]]; then
              info "    KEEP iceberg_data.${s} (raw tables, --keep-data)"; continue
            fi
            info "    DROP all tables in iceberg_data.${s} → DROP SCHEMA iceberg_data.${s}"
          done
        fi
        if [[ "${DROP_SPARK}" == "true" ]]; then
          for s in "${RS_SPFX}_01_raw" "${RS_SPFX}_02_bronze" "${RS_SPFX}_03_silver" "${RS_SPFX}_04_gold"; do
            info "    DROP all tables in iceberg_data.${s} → DROP SCHEMA iceberg_data.${s}"
          done
        fi
        if [[ "${_KAFKA_DROP}" == "true" ]]; then
          info "  [DRY] Kafka add-on: scripts/ops/drop_schema.sh --kafka (read-only listing follows)"
          bash "${REPO_ROOT}/scripts/ops/drop_schema.sh" --kafka --dry-run 2>&1 | sed 's/^/    /' >&2 || true
        fi
      else
        info "  Running: dbt run-operation drop_demo_schemas (include=${_INCLUDE})"
        # dbt's own exit code decides, not the pipeline's: the filter can end
        # non-zero by itself (grep -v with every line filtered out). The adapter
        # drops with IF EXISTS, so an absent schema never fails — non-zero is a
        # real failure (Presto authenticator flap, rejected API key, paused engine).
        local _dbt_rc=0
        bash "${REPO_ROOT}/scripts/setup/dbt_env.sh" run-operation drop_demo_schemas \
              --args "{include: ${_INCLUDE}, keep_raw: ${KEEP_DATA_REAL}}" \
              --project-dir "${REPO_ROOT}/01-dbt" 2>&1 | \
            { grep -v '^\[dbt_env\]\|^$' | grep -v 'Running with dbt\|Registered adapter\|Found.*models\|Concurrency' | \
              sed 's/^/  [dbt] /' >&2; true; } || _dbt_rc=${PIPESTATUS[0]}
        if [[ "${_dbt_rc}" -eq 0 ]]; then
          ok "  Iceberg schemas dropped via dbt"
          _reset_did "watsonx.data schemas (${_INCLUDE}) — Iceberg tables + Parquet files"
          REMOTE_WIPED=true
        else
          local _again="bin/demo reset --keep-ikc --keep-cpd --keep-docker --skip-local"
          [[ "${DROP_SPARK}" == "false" ]] && _again="${_again} --keep-spark"
          [[ "${DROP_DBT}"   == "false" ]] && _again="${_again} --keep-wxd"
          [[ "${KEEP_DATA_REAL}" == "true" ]] && _again="${_again} --keep-data"
          info "  WARNING: dbt drop_demo_schemas failed (exit ${_dbt_rc}) — Iceberg schemas may remain."
          info "           Usual causes: Presto authenticator flap, rejected API key, paused engine."
          info "           Re-run only this drop:  ${_again}"
          WARNED=true
        fi
        if [[ "${_KAFKA_DROP}" == "true" ]]; then
          # only the four tables Connect creates, then the schema when nothing else is in it;
          # the DELETE above covered this, hence --yes
          if bash "${REPO_ROOT}/scripts/ops/drop_schema.sh" --kafka --yes 2>&1 | sed 's/^/  [kafka] /' >&2 \
             && [[ "${PIPESTATUS[0]}" -eq 0 ]]; then
            _reset_did "Kafka bronze, silver and gold tables (iceberg_data.${RS_KSCHEMA} and its silver/gold siblings; MinIO files remain)"
            REMOTE_WIPED=true
          else
            info "  WARNING: the Kafka schema drop did not complete — tables may remain."
            info "           Re-run only this drop:  bash scripts/ops/drop_schema.sh --kafka"
            WARNED=true
          fi
        fi
      fi
    fi
    if [[ "${WARNED}" == "true" ]]; then step_warn RS1; else step_ok RS1; fi
  fi

  # ── 1b. IKC: drop the governance artifacts ──────────────────────────────
  # Deliberately before the local wipe: that removes .venv/ and certs/ when asked,
  # and the provisioner needs the interpreter and the cluster CA bundle.
  # Scoped by category ID under the governance root declared in the CSV, so
  # IBM's built-in data classes and any other demo sharing the instance are untouched.
  if [[ "${KEEP_IKC}" != "true" ]]; then
    _rs_begin RS2 "IKC: drop the governance model"
    if [[ ! -f "${REPO_ROOT}/.env" ]]; then
      info "  WARNING: .env not found — cannot reach IKC. Use --keep-ikc, or re-run after bin/demo setup."
      WARNED=true
    elif [[ ! -x "${REPO_ROOT}/.venv/bin/python" ]]; then
      info "  WARNING: .venv/bin/python not found — cannot drop IKC artifacts."
      info "           Run bin/demo setup first, or use --keep-ikc."
      WARNED=true
    else
      local _GOV_ROOT
      _GOV_ROOT="$(_governance_root_from_csv)"
      if [[ "${DRY_RUN}" == "true" ]]; then
        info "  [DRY] OpenShift Marquez namespace (read-only: owner label check, nothing deleted):"
        ( cd "${REPO_ROOT}" && _load_env && \
          ./.venv/bin/python scripts/governance/drop_marquez_ocp.py --dry-run 2>&1 \
          | sed 's/^/    /' >&2 ) || true
        info "  [DRY] bin/demo governance --drop-only --drop-root '${_GOV_ROOT}' --drop-workers ${IKC_DROP_WORKERS:-4} --dry-run"
        ( cd "${REPO_ROOT}" && _load_env && \
          ./.venv/bin/python scripts/governance/provision_ikc.py \
            --drop-only --drop-root "${_GOV_ROOT}" \
            --drop-workers "${IKC_DROP_WORKERS:-4}" --dry-run 2>&1 \
          | sed 's/^/    /' >&2 ) || true
      else
        # OpenShift Marquez: its own namespace (MARQUEZ_NAMESPACE, default lakehouse-marquez), deleted
        # only when it carries this demo's part-of label. Absent = nothing to do. Never the CPD namespace.
        if ! ( cd "${REPO_ROOT}" && _load_env && \
               ./.venv/bin/python scripts/governance/drop_marquez_ocp.py --yes 2>&1 \
               | sed 's/^/    /' >&2 ); then
          info "  WARNING: OpenShift Marquez namespace teardown incomplete (oc login?)."
          info "           Finish with:  docker/ocp/install-marquez-ocp.sh --uninstall"
          WARNED=true
        fi
        if ( cd "${REPO_ROOT}" && _load_env && \
             # --yes: the DELETE confirmation above already covered this.
             ./.venv/bin/python scripts/governance/provision_ikc.py \
               --drop-only --drop-root "${_GOV_ROOT}" \
               --drop-workers "${IKC_DROP_WORKERS:-4}" --yes 2>&1 \
             | sed 's/^/    /' >&2 ); then
          info "  IKC governance model removed. [OK]"
          _reset_did "IKC governance model"
          REMOTE_WIPED=true
        else
          # Not fatal: a reset must still clear everything local even when the
          # cluster is unreachable or the token has expired.
          info "  WARNING: the IKC drop did not complete — artifacts may remain."
          info "           Re-run later with:  bin/demo governance --drop-only --drop-root '${_GOV_ROOT}'"
          WARNED=true
        fi
      fi
    fi
    step_ok RS2
  fi

  # ── 1c. CPD: drop the catalogue chain ────────────────────────────────────
  # The governance artifacts above are instance-wide vocabulary. THIS is the
  # per-project furniture: the governed catalog, the project and everything it
  # owns (data assets, jobs, the metadata import and the enrichment), and the
  # platform connection. Without this step a reset leaves them behind and the
  # next provisioning run adopts them by name.
  if [[ "${KEEP_CPD}" != "true" ]]; then
    _rs_begin RS3 "CPD: drop catalog, project and connection"
    if [[ ! -f "${REPO_ROOT}/.env" ]]; then
      info "  WARNING: .env not found — cannot reach CPD. Use --keep-cpd, or re-run after bin/demo setup."
      WARNED=true
    elif [[ ! -x "${REPO_ROOT}/.venv/bin/python" ]]; then
      info "  WARNING: .venv/bin/python not found — cannot drop the CPD chain."
      WARNED=true
    else
      if [[ "${DRY_RUN}" == "true" ]]; then
        info "  [DRY] bin/demo catalog --drop   (would delete catalog, project, connection)"
      else
        # Reporting PostgreSQL first: registration, connection, DSD, and the
        # cpd-postgres pod. It needs no .env keys of its own; failure is a
        # warning here and the verify step still reads the rest back.
        if ! ( cd "${REPO_ROOT}" && _load_env && \
               ./.venv/bin/python scripts/governance/provision_reporting_pg.py --drop --yes 2>&1 \
               | sed 's/^/    /' >&2 ); then
          info "  WARNING: reporting PostgreSQL teardown incomplete (oc login?)."
          info "           Finish with:  bin/demo reporting-db --drop --yes"
          WARNED=true
        fi
        if ( cd "${REPO_ROOT}" && _load_env && \
             # --yes: the DELETE confirmation above already covered this.
             ./.venv/bin/python scripts/governance/provision_cpd_catalog.py --drop --yes 2>&1 \
             | sed 's/^/    /' >&2 ); then
          info "  CPD chain removed and verified. [OK]"
          _reset_did "CPD catalog, project, connections, DSDs and reporting PostgreSQL"
          REMOTE_WIPED=true
        else
          info "  WARNING: the CPD drop reported a failure — objects may remain."
          info "           Re-run later with:  bin/demo catalog --drop"
          WARNED=true
        fi
      fi
    fi
    step_ok RS3
  fi

  # ── 1d. Read the cluster back, while we still can ────────────────────────
  # The local wipe may remove .venv and .env, so this is the last moment the
  # cluster can be asked anything. The answer is carried to the verify step in
  # REMOTE_STATE. RS_PROBE limits the probe to what this run actually dropped,
  # so a kept catalog or governance model is never reported as a leftover.
  if [[ -n "${_rs_probe}" ]]; then
    _rs_begin RS4 "verify the remote drops took effect"
    if [[ "${DRY_RUN}" == "true" ]]; then
      info "  [DRY] would re-read (${_rs_probe}) from the cluster"
    elif [[ -x "${REPO_ROOT}/.venv/bin/python" && -f "${REPO_ROOT}/.env" ]]; then
      REMOTE_STATE=$( cd "${REPO_ROOT}" && _load_env && \
        RS_PROBE="${_rs_probe}" RS_INCLUDE="${_INCLUDE}" RS_KEEP_RAW="${KEEP_DATA_REAL}" \
        RS_KAFKA="$([[ "${_KAFKA_DROP}" == "true" ]] && echo "${RS_KSCHEMA}" || true)" \
        ./.venv/bin/python - <<'PYCHECK' 2>/dev/null
# Prints ONE verdict line, last: CLEAN | LEFT <what>[; not verified: <what>] |
# UNKNOWN <what (why)>, each optionally followed by "; kept, not ours: …" (same-named
# objects without this demo's owner marker — the drops leave those alone on purpose, so
# they are not leftovers) and "; note: …" (things reset does not remove).
# A lookup that got no real answer (5xx, 401, timeout, no oc) is UNKNOWN, never "gone":
# only a successful read that finds nothing counts as clean.
import ast, importlib.util, os, subprocess, shutil, sys, time
from pathlib import Path
sys.path.insert(0, "scripts")
from lib import tls          # noqa: E402 — before anything imports requests/urllib3
tls.init()
probe = set(os.environ.get("RS_PROBE", "catalog,project,governance").split(","))
left, unknown, foreign, noted = [], [], [], []
_key = os.environ.get("WXD_API_KEY", "")

def _why(exc) -> str:
    msg = f"{type(exc).__name__}: {exc}".replace("\n", " ")
    return (msg.replace(_key, "***") if _key else msg)[:90]

def verdict() -> str:
    extra = (("; kept, not ours: " + ", ".join(foreign)) if foreign else "") \
          + (("; note: " + ", ".join(noted)) if noted else "")
    if left:
        return "LEFT " + ", ".join(left) + (("; not verified: " + ", ".join(unknown)) if unknown else "") + extra
    return ("UNKNOWN " + ", ".join(unknown) + extra) if unknown else "CLEAN" + extra

def _const(path: str, name: str, default):
    """A module-level constant read with ast — never by importing the module:
    provision_reporting_pg.py logs in with oc as an import side effect."""
    try:
        for n in ast.parse(Path(path).read_text()).body:
            if isinstance(n, ast.Assign) and any(getattr(t, "id", "") == name for t in n.targets):
                return ast.literal_eval(n.value)
    except Exception:
        pass
    return default

def iceberg_schemas() -> None:
    # The exact list drop_demo_schemas was asked to drop (01-dbt/macros/drop_demo_schemas.sql):
    # never a bare LIKE '<prefix>%', which would also match the kept raw schema.
    pre = os.environ.get("WXD_SCHEMA") or "dbt_lh"
    spre = os.environ.get("WXD_SPARK_SCHEMA") or "spark_lh"
    layers = (("01", "raw"), ("02", "bronze"), ("03", "silver"), ("04", "gold"))
    inc = os.environ.get("RS_INCLUDE", "all")
    want = []
    if inc in ("all", "dbt"):
        want += [f"{pre}_{n}_{x}" for n, x in layers]
    if inc in ("all", "spark"):
        want += [os.environ.get(f"WXD_SPARK_{x.upper()}_SCHEMA") or f"{spre}_{n}_{x}"
                 for n, x in layers]
    if os.environ.get("RS_KEEP_RAW") == "true":
        spared = {f"{pre}_01_raw", os.environ.get("WXD_INGEST_SCHEMA") or f"{pre}_01_raw",
                  f"{spre}_01_raw", os.environ.get("WXD_SPARK_RAW_SCHEMA") or f"{spre}_01_raw"}
        want = [s for s in want if s not in spared]
    try:
        import prestodb
        cat = os.environ.get("WXD_CATALOG") or "iceberg_data"
        user = os.environ.get("WXD_USER") or "ibmlhapikey_cpadmin"
        have, last = None, None
        for i in range(3):   # the authenticator flaps with a random 500 while RUNNING: retry
            try:
                conn = prestodb.dbapi.connect(
                    host=os.environ["WXD_HOST"], port=int(os.environ.get("WXD_PORT") or 443),
                    user=user, catalog=cat, http_scheme="https",
                    http_headers={"LhInstanceId": os.environ.get("WXD_INSTANCE_ID", "")},
                    auth=prestodb.auth.BasicAuthentication(user, os.environ["WXD_API_KEY"]),
                    request_timeout=30)
                conn._http_session.verify = tls.verify(label="reset")
                cur = conn.cursor()
                cur.execute(f"SHOW SCHEMAS FROM {cat}")   # read-only
                have = {str(r[0]).lower() for r in cur.fetchall()}
                break
            except Exception as exc:
                last = exc
                if i < 2:
                    time.sleep(1 + 2 * i)
        if have is None:
            raise last
        still = [s for s in want if s.lower() in have]
        if still:
            left.append("schemas " + " ".join(still))
        ks = os.environ.get("RS_KAFKA", "")
        if ks and ks.lower() in have:
            # only our four tables are dropped: a surviving schema holds tables that are not ours
            noted.append(f"Kafka schema {ks} still exists (foreign tables kept - see the drop output)")
    except Exception as exc:
        unknown.append(f"schemas ({_why(exc)})")

def cpd_objects() -> None:
    spec = importlib.util.spec_from_file_location("pc", "scripts/governance/provision_cpd_catalog.py")
    pc = importlib.util.module_from_spec(spec); sys.modules["pc"] = pc; spec.loader.exec_module(pc)
    pc._build_names()   # names are blank until built: without this every lookup below matched nothing
    host = os.environ.get("WXD_CPD_HOST", "")
    try:
        token = pc.resolve_token(
            auth_url=os.environ.get("WXD_CPD_AUTH_URL", f"https://{host}/icp4d-api/v1/authorize"),
            cpd_host=host, username=os.environ.get("WXD_CPD_USERNAME", "cpadmin"),
            verify=pc._ssl_verify(), env_path=Path(".env"), method="auto")
        api = pc.CPD(host, token, pc._ssl_verify())
    except Exception as exc:
        unknown.append(f"CPD ({_why(exc)})"); return
    # The finders raise on any answer that is neither 2xx nor 404 (pc._lookup_ok). As a
    # backstop for one that does not, every such answer is also recorded here, so a 503
    # can never read as "gone".
    errs = []
    _request = api.request
    def _seen(method, path, **kw):
        r = _request(method, path, **kw)
        if r is not None and not (200 <= r.status_code < 300) and r.status_code != 404:
            errs.append(f"HTTP {r.status_code}")
        return r
    api.request = _seen

    pg_legacy = tuple(_const("scripts/governance/provision_reporting_pg.py", "PG_LEGACY_MARKERS",
                             ("scripts/governance/provision_reporting_pg.py",
                              "docs/operations/reporting-database.md")))

    def chk(label, fn, ours=None):
        """fn() -> the object or None. ours(obj) -> was it created by this demo? A
        same-named object without the owner marker is what --drop KEEPS (it belongs to
        another demo on the same cluster): reported, but not as a leftover."""
        n = len(errs)
        try:
            hit = fn()
        except Exception as exc:          # a finder that raises on a bad answer
            unknown.append(f"{label} ({_why(exc)})"); return
        if hit:
            mine = True
            if ours is not None:
                try:
                    mine = bool(ours(hit))
                except Exception:
                    mine = True           # cannot tell: count it, never hide it
            (left if mine else foreign).append(label)
        elif len(errs) > n:
            unknown.append(f"{label} ({errs[-1]})")

    def _desc_entity(o): return (o.get("entity") or {}).get("description")
    def _desc_meta(o):   return (o.get("metadata") or {}).get("description")

    if "catalog" in probe:
        chk("catalog", lambda: pc.find_catalog(api, pc.TARGET_CATALOG_NAME), pc.catalog_is_ours)
    if "project" in probe:
        chk("project", lambda: pc.find_project_obj(api, pc.PROJECT_NAME),
            lambda o: pc.is_ours(_desc_entity(o), generator=(o.get("entity") or {}).get("generator")))
    if "catalog" in probe:
        # DSDs and platform connections live in the Platform assets catalog; the reporting
        # PostgreSQL adds a connection + DSD of its own and a namespace with the pod.
        _pl = None
        try:
            _pl = pc.platform_catalog_guid(api)
            if not _pl:
                unknown.append("Platform assets connections/DSDs (Platform assets catalog not listed)")
        except Exception as exc:
            unknown.append(f"Platform assets connections/DSDs ({_why(exc)})")
        if _pl:
            _pgc = os.environ.get("WXD_CPD_PG_CONNECTION", "").strip() or "ibmas-reporting-postgres-con"
            _pgd = os.environ.get("WXD_CPD_PG_DSD", "").strip() or "ibmas-reporting-postgres-dsd"
            chk("presto connection", lambda: pc.find_connection_obj(api, pc.CONNECTION_NAME, catalog_id=_pl),
                lambda o: pc.is_ours(_desc_entity(o)))
            chk("postgres connection", lambda: pc.find_connection_obj(api, _pgc, catalog_id=_pl),
                lambda o: pc.is_ours(_desc_entity(o), legacy=pg_legacy))
            chk("presto DSD", lambda: pc.find_dsd_obj(api, pc.DSD_NAME, _pl),
                lambda o: pc.is_ours(_desc_meta(o)))
            chk("postgres DSD", lambda: pc.find_dsd_obj(api, _pgd, _pl),
                lambda o: pc.is_ours(_desc_meta(o), legacy=pg_legacy))
            # The DataStage probe DSD (datastage-demo / datastage-native-scan): `catalog --drop`
            # deletes it when provision_cpd_catalog.py names it (lib/names.py
            # datastage_probe_dsd_name); a version that does not is a note, not a leftover.
            _probe_name_fn = getattr(pc, "datastage_probe_dsd_name", None)
            if callable(_probe_name_fn):
                _probe_legacy = tuple(getattr(pc, "DATASTAGE_PROBE_LEGACY_MARKERS", ()) or ())
                chk("DataStage probe DSD", lambda: pc.find_dsd_obj(api, _probe_name_fn(), _pl),
                    lambda o: pc.is_ours(_desc_meta(o), legacy=_probe_legacy))
            else:
                _probe_dsd = f"{pc._demo_name()} - DataStage Native Lineage Probe"
                try:
                    if pc.find_dsd_obj(api, _probe_dsd, _pl):
                        noted.append("DataStage probe DSD still present (reset does not remove it)")
                except Exception:
                    pass
        # oc runs on the private .env kubeconfig (_load_env). Only NotFound means gone; a
        # namespace without our part-of label is someone else's and is kept by the drop.
        _lbl_key = _const("scripts/governance/provision_reporting_pg.py", "NS_OWNER_LABEL",
                          "app.kubernetes.io/part-of")
        _lbl_val = _const("scripts/governance/provision_reporting_pg.py", "NS_OWNER_VALUE",
                          "ibmas-lakehouse-demo")
        if not shutil.which("oc"):
            unknown.append("namespace cpd-postgres (oc not installed)")
        else:
            try:
                _jp = "{.metadata.labels." + _lbl_key.replace(".", "\\.") + "}"
                _p = subprocess.run(["oc", "get", "namespace", "cpd-postgres", "-o", f"jsonpath={_jp}"],
                                    capture_output=True, text=True, timeout=60)
                if _p.returncode == 0:
                    (left if _p.stdout.strip() == _lbl_val else foreign).append("namespace cpd-postgres")
                elif "notfound" not in _p.stderr.lower().replace(" ", ""):
                    unknown.append(f"namespace cpd-postgres (oc: {_p.stderr.strip()[:50]})")
            except Exception as exc:
                unknown.append(f"namespace cpd-postgres ({_why(exc)})")
            # OpenShift Marquez: own namespace, same ownership rule (lib/names.py is the one definition)
            try:
                from lib import names as _nm
                _mq = _nm.marquez_namespace()
                _jp2 = "{.metadata.labels." + _nm.NS_OWNER_LABEL.replace(".", "\\.") + "}"
                _p2 = subprocess.run(["oc", "get", "namespace", _mq, "-o", f"jsonpath={_jp2}"],
                                     capture_output=True, text=True, timeout=60)
                if _p2.returncode == 0:
                    (left if _p2.stdout.strip() == _nm.NS_OWNER_VALUE else foreign).append(f"namespace {_mq}")
                elif "notfound" not in _p2.stderr.lower().replace(" ", ""):
                    unknown.append(f"namespace {_mq} (oc: {_p2.stderr.strip()[:50]})")
            except Exception as exc:
                unknown.append(f"namespace marquez ({_why(exc)})")
    for kind in (("data_class", "glossary_term", "category") if "governance" in probe else ()):
        try:
            r = api.post("/v3/search", json={"query": {"bool": {"must": [
                    {"match": {"metadata.artifact_type": kind}}]}}, "size": 1000})
        except Exception as exc:
            unknown.append(f"{kind} ({_why(exc)})"); continue
        if not pc.CPD.ok(r):
            unknown.append(f"{kind} (HTTP {getattr(r, 'status_code', '?')})"); continue
        # Match by OWNERSHIP, never by bare name. The instance hosts other demos
        # that use the same generic category names — "Data Governance" also exists
        # under "Retail Medallion Lakehouse" — so a name match reported someone
        # else's artifact as our leftover and nearly had it deleted.
        # Ours = the MFG-prefixed artifacts, plus anything whose primary category
        # matches the governance root.
        _demo_root = os.environ.get("DEMO_NAME", "")
        _gov_root = os.environ.get("DEMO_GOVERNANCE_ROOT", "Manufacturing Lakehouse")
        ours = []
        for x in r.json().get("rows", []):
            nm = str(x.get("metadata", {}).get("name", ""))
            parent = (x.get("categories") or {}).get("primary_category_name") or ""
            if nm.startswith("MFG ") or nm == _gov_root or parent == _gov_root \
                    or (_demo_root and (nm == _demo_root or parent == _demo_root)):
                ours.append(nm)
        if ours:
            left.append(f"{len(ours)} {kind} ({', '.join(ours[:4])})")

try:
    if "schemas" in probe:
        iceberg_schemas()
    if probe & {"catalog", "project", "governance"}:
        try:
            cpd_objects()
        except Exception as exc:
            unknown.append(f"CPD ({_why(exc)})")
    print(verdict())
except Exception as exc:
    print(f"UNKNOWN probe failed: {_why(exc)}")
PYCHECK
      ) || REMOTE_STATE="UNKNOWN probe failed"
      # resolve_token() prints "using the bearer token from .env" on stdout, so the
      # verdict is the LAST line, not the whole capture. Without this trim every
      # run matched the catch-all case and reported a survivor that was not there.
      REMOTE_STATE="${REMOTE_STATE##*$'\n'}"
      [[ -n "${REMOTE_STATE}" ]] || REMOTE_STATE="UNKNOWN probe printed no verdict"
      case "${REMOTE_STATE}" in
        CLEAN*)   ok "  Cluster confirms: what was dropped is gone (${_rs_probe})"
                  [[ "${REMOTE_STATE}" == "CLEAN; "* ]] && info "  ${REMOTE_STATE#CLEAN; }" ;;
        UNKNOWN*) info "  NOT verified — ${REMOTE_STATE#UNKNOWN }" ;;
        *)        info "  ${REMOTE_STATE}" ;;
      esac
    else
      info "  skipped — no .venv/.env to reach the cluster with"
    fi
    case "${REMOTE_STATE}" in
      CLEAN*) step_ok RS4 ;;
      *)      if [[ "${DRY_RUN}" == "true" ]]; then step_ok RS4; else step_warn RS4; fi ;;
    esac
  fi

  # ── 2. Docker compose down + volumes ──────────────────────────────────────
  local _docker_down=false
  if [[ "${KEEP_DOCKER}" != "true" ]]; then
    _rs_begin RS5 "docker: stop containers, remove volumes"
    # Captured separately from the branch decision below: piping straight into
    # `grep -q .` discards docker compose's own exit code, so a permission-denied
    # or daemon-unreachable failure reads as an empty service list and reset moves
    # on believing containers/volumes are gone when they were never queried.
    local _ps_out=""
    if ! _ctr_ok; then
      # no runtime (not installed, OrbStack not started, wedged daemon): nothing to query —
      # say that, not a permissions problem
      info "  WARNING: ${CTR_WHY} — containers/volumes NOT checked"
      info "  WARNING: start it and re-run, or leave the local stack alone with --keep-docker"
      WARNED=true
    # capped (20 s): a daemon that answers `info` and then hangs on compose must not stall reset
    # -a: STOPPED containers count too. Plain `ps` lists only running ones, so a stack that was stopped
    # (docker down without -v, a reboot) fell into the "nothing running" branch below, where
    # `volume rm` fails on the exited containers that still reference the volumes: containers and data
    # survived a reset that reported success.
    elif ! _ps_out="$(CTR_TRY_SECS=20 _ctr_try "${CTR_BIN}" compose -f "${COMPOSE_FILE}" ps -a --services 2>&1)"; then
      info "  WARNING: could not query Docker — ${_ps_out}"
      info "  WARNING: containers/volumes NOT verified removed — check Docker permissions (docker group membership / sudo) and re-run"
      WARNED=true
    elif [[ -n "${_ps_out}" ]]; then
      if [[ "${DRY_RUN}" == "true" ]]; then
        info "  [DRY] ${CTR_BIN:-docker} compose -f docker/docker-compose.yml down --volumes --remove-orphans"
        info "  [DRY] volumes that would be removed:"
        _reset_volume_names | sed 's/^/    - /' >&2 || true
      else
        _cx compose -f "${COMPOSE_FILE}" down --volumes --remove-orphans 2>&1 | \
          sed 's/^/  [docker] /' >&2 || true
        ok "  Docker: all containers + volumes removed"
        _reset_did "Docker containers + named volumes (no leftover DB state)"
        _docker_down=true
      fi
    else
      info "  Docker: no running services found — compose project: ${COMPOSE_PROJECT}"
      if [[ "${DRY_RUN}" != "true" ]]; then
        # Still try to remove orphaned volumes by name in case they exist from a prior run
        local vol
        while IFS= read -r vol; do
          [[ -z "${vol}" ]] && continue
          if _cx volume inspect "${vol}" &>/dev/null; then
            if _cx volume rm "${vol}" &>/dev/null; then
              info "  Removed orphaned volume: ${vol}"
              _reset_did "Docker named volumes (orphaned)"
            fi
          fi
        done < <(_reset_volume_names)
        _docker_down=true
      fi
    fi
    if [[ "${_KAFKA_USE}" == "true" && -f "${KAFKA_COMPOSE_FILE}" ]]; then
      if ! _ctr_ok; then
        info "  WARNING: Kafka add-on containers/volume NOT checked (no container runtime)"
        WARNED=true
      elif [[ "${DRY_RUN}" == "true" ]]; then
        info "  [DRY] ${CTR_BIN} compose -f 03-kafka/kafka-compose.yml down --volumes --remove-orphans   (project ${KAFKA_PROJECT})"
        [[ -f "${KAFKA_PRODUCE_STATE}" ]] && info "  [DRY] rm .state/kafka.json"
      else
        _kc down --volumes --remove-orphans 2>&1 | sed 's/^/  [kafka] /' >&2 || true
        rm -f "${KAFKA_PRODUCE_STATE}" "${KAFKA_MARKER}"
        ok "  Docker: Kafka add-on containers + broker volume removed"
        _reset_did "Kafka add-on containers + broker volume"
      fi
    fi
    step_ok RS5
  fi

  # ── 3. Generated files — seeds CSVs, target/, certs/, .env ───────────────
  local d f
  if [[ "${KEEP_LOCAL}" != "true" ]]; then
    _rs_begin RS6 "generated files: target/, logs/, certs/, seeds, .env"

    # ── Preserve what setup cannot rediscover ───────────────────────────────
    # A full timestamped backup is ALWAYS taken (also when .env is kept). When
    # .env is deleted, a minimal one is rewritten that carries forward every
    # durable value — OpenShift + CPD logins, the API key, host, schema
    # prefixes, object-store and bucket settings, the WXD_CPD_* object names —
    # and drops only the short-lived bearer token. Lines are copied verbatim
    # from the old file; no value is ever printed.
    # WXD_OPENSHIFT_CONTEXT is legacy (oc runs on .state/kubeconfig) and is not carried;
    # .state/ocp-ca.<host>.pem (the pinned OpenShift CA) is outside reset's reach and stays.
    local _carry_keys="WXD_OPENSHIFT_API WXD_OPENSHIFT_CA WXD_OPENSHIFT_NAMESPACE WXD_OPENSHIFT_CONSOLE
      WXD_OC_USER WXD_OC_PASSWORD WXD_OC_TOKEN WXD_CPD_HOST WXD_CPD_AUTH_URL WXD_CPD_USERNAME WXD_CPD_PASSWORD
      WXD_API_KEY WXD_SSL_VERIFY WXD_CATALOG WXD_SCHEMA WXD_INGEST_SCHEMA WXD_SPARK_SCHEMA
      WXD_SPARK_ASSET_BUCKET WXD_SPARK_ASSET_PREFIX
      WXD_OBJECT_STORE_ENDPOINT WXD_OBJECT_STORE_INTERNAL_ENDPOINT WXD_OBJECT_STORE_ACCESS_KEY
      WXD_OBJECT_STORE_SECRET_KEY WXD_OBJECT_STORE_REGION WXD_OBJECT_STORE_SSL_VERIFY
      WXD_OBJECT_STORE_AUTO_PORT_FORWARD WXD_OBJECT_STORE_SERVICE WXD_OBJECT_STORE_SERVICE_PORT
      WXD_OBJECT_STORE_SECRET_NAME WXD_OBJECT_STORE_ACCESS_KEY_NAME WXD_OBJECT_STORE_SECRET_KEY_NAME
      DEMO_NAME WXD_DATASTAGE_PROJECT_NAME
      KAFKA_BOOTSTRAP_SERVERS SCHEMA_REGISTRY_URL KAFKA_CONNECT_URL WXD_KAFKA_SCHEMA WXD_MDS_REST_URI WXD_ICEBERG_WAREHOUSE
      WXD_CPD_PROJECT WXD_CPD_CATALOG WXD_CPD_CONNECTION WXD_CPD_DSD WXD_CPD_MDI WXD_CPD_MDE
      WXD_CPD_MDI_DBT WXD_CPD_MDE_DBT WXD_CPD_MDI_SPARK WXD_CPD_MDE_SPARK WXD_CPD_MDI_KAFKA WXD_CPD_MDE_KAFKA
      WXD_CPD_PG_CONNECTION WXD_CPD_PG_DSD WXD_REPORTING_PG_HOST WXD_REPORTING_PG_PORT
      WXD_REPORTING_PG_DB WXD_REPORTING_PG_USER WXD_REPORTING_PG_SCHEMA WXD_REPORTING_PG_PASSWORD
      WXD_REPORTING_PG_ZONE_SCHEMA DEMO_GOVERNANCE_ROOT MB_SETUP_EMAIL MB_SETUP_PASSWORD"
    local _carry_lines="" _k _line
    if [[ -f "${REPO_ROOT}/.env" && "${KEEP_ENV}" != "true" ]]; then
      for _k in ${_carry_keys}; do
        _line="$(grep -m1 "^${_k}=" "${REPO_ROOT}/.env" 2>/dev/null || true)"
        [[ -n "${_line}" ]] && _carry_lines="${_carry_lines}${_line}"$'\n'
      done
    fi

    if [[ "${DRY_RUN}" == "true" ]]; then
      info "  [DRY] directories that would be removed:"
      for d in ${RS_DIRS[@]+"${RS_DIRS[@]}"}; do info "    rm -rf ${d}"; done
      info "  [DRY] files that would be removed:"
      for f in ${RS_FILES[@]+"${RS_FILES[@]}"}; do info "    rm -f  ${f}"; done
      if [[ -n "${_ENV_BAK}" ]]; then
        info "  [DRY] .env would be backed up to ${_ENV_BAK##*/}"
        if [[ "${KEEP_ENV}" == "true" ]]; then
          info "  [DRY] .env itself would be kept"
        elif [[ -n "${_carry_lines}" ]]; then
          info "  [DRY] a minimal .env would be rewritten (bearer token dropped, everything durable kept)"
        fi
      fi
    else
      # Backup first (before anything is touched); 0600 — it holds secrets.
      if [[ -n "${_ENV_BAK}" ]]; then
        if ( umask 077; cp "${REPO_ROOT}/.env" "${_ENV_BAK}" ) 2>/dev/null; then
          chmod 600 "${_ENV_BAK}" 2>/dev/null || true
          ok "  .env backed up: ${_ENV_BAK##*/}"
        else
          info "  WARNING: could not write the .env backup — .env will NOT be deleted"
          KEEP_ENV=true; _carry_lines=""
          local _filtered=() _x
          for _x in ${RS_FILES[@]+"${RS_FILES[@]}"}; do [[ "${_x}" == ".env" ]] || _filtered+=("${_x}"); done
          # shellcheck disable=SC2206
          RS_FILES=(${_filtered[@]+"${_filtered[@]}"})
          WARNED=true
        fi
      fi
      # The dbt drop in step 1 recreates target/ and 01-dbt/logs after the plan was
      # made, so re-check them now instead of trusting the earlier inventory.
      if [[ "${KEEP_TARGET}" != "true" ]]; then
        for d in target 01-dbt/logs; do
          [[ -d "${REPO_ROOT}/${d}" ]] || continue
          case " ${RS_DIRS[*]-} " in *" ${d} "*) ;; *) RS_DIRS+=("${d}") ;; esac
        done
      fi
      for d in ${RS_DIRS[@]+"${RS_DIRS[@]}"}; do
        rm -rf "${REPO_ROOT:?}/${d}"
        info "  Removed dir:  ${d}"
        case "${d}" in
          .venv|.venv-intelligence) _reset_did ".venv/ and .venv-intelligence/ (--wipe-venv)" ;;
          target|01-dbt/logs)       _reset_did "target/ and 01-dbt/logs/ (dbt artifacts)" ;;
          certs)                    _reset_did "certs/ (watsonxdata-ca.pem — recreated by bin/demo setup)" ;;
          *__pycache__)             _reset_did "__pycache__/ dirs" ;;
        esac
      done
      for f in ${RS_FILES[@]+"${RS_FILES[@]}"}; do
        rm -f "${REPO_ROOT:?}/${f}"
        info "  Removed file: ${f}"
        case "${f}" in
          01-dbt/seeds/raw_*) _reset_did "01-dbt/seeds/raw_*.csv (regenerated by setup)" ;;
          bin/cpdctl)         _reset_did "bin/cpdctl (re-downloaded by setup)" ;;
          .env)               _reset_did ".env (backup ${_ENV_BAK##*/}; recreate or let setup rebuild)" ;;
          *.user.yml)         _reset_did "01-dbt/profiles/.user.yml" ;;
        esac
      done
      if [[ -n "${_carry_lines}" && ! -f "${REPO_ROOT}/.env" ]]; then
        local _tmp_env="${REPO_ROOT}/.env.reset.$$"
        # umask 077: the file holds passwords and the API key — never 0644, not
        # even for the moment between the write and the chmod.
        ( umask 077
          {
            echo "# Rewritten by 'bin/demo reset' — durable values only (bearer token dropped)."
            echo "# Everything else is regenerated by:  bin/demo setup"
            echo "# Full pre-reset .env: ${_ENV_BAK##*/}"
            echo ""
            printf '%s' "${_carry_lines}"
          } > "${_tmp_env}" )
        chmod 600 "${_tmp_env}" 2>/dev/null || true
        mv -f "${_tmp_env}" "${REPO_ROOT}/.env"
        ok "  .env rewritten with the durable values — 'bin/demo setup' can run"
      fi
      ok "  Generated files removed"
    fi
    step_ok RS6
  fi

  # ── 4. Temp files ─────────────────────────────────────────────────────────
  if [[ "${KEEP_CACHE}" != "true" ]]; then
    _rs_begin RS7 "temp files (/tmp)"
    local _t
    if [[ "${DRY_RUN}" == "true" ]]; then
      info "  [DRY] temp files that would be removed (${RS_TMP_N} present, own files only):"
      while IFS= read -r _t; do
        [[ -e "${_t}" && -O "${_t}" ]] && info "    rm -rf ${_t}"
      done < <(_reset_tmp_globs)
    else
      while IFS= read -r _t; do
        [[ -e "${_t}" && -O "${_t}" ]] || continue
        rm -rf "${_t}" 2>/dev/null || true
      done < <(_reset_tmp_globs)
      ok "  Temp files removed"
      [[ "${RS_TMP_N}" -gt 0 ]] && _reset_did "temp files in /tmp (${RS_TMP_N})"
    fi
    step_ok RS7
  fi

  # ── 5. Verify clean state ─────────────────────────────────────────────────
  _rs_begin RS8 "verify clean state"
  local clean=true
  [[ "${WARNED}" == "true" ]] && clean=false
  if [[ "${DRY_RUN}" == "true" ]]; then
    info "  [DRY] would check the removed paths, Docker and the remote probe result"
  else
    if [[ "${WIPE_VENV}" == "true" ]]; then
      [[ -d "${REPO_ROOT}/.venv" ]] && { info "  WARNING: .venv still present"; clean=false; }
    fi
    if [[ "${KEEP_TARGET}" != "true" && -d "${REPO_ROOT}/target" ]]; then
      info "  WARNING: target/ still present"; clean=false
    fi
    if [[ "${KEEP_CERTS}" != "true" && -d "${REPO_ROOT}/certs" ]]; then
      info "  WARNING: certs/ still present"; clean=false
    fi
    # NOT a warning when .env is rewritten: the minimal bootstrap copy is the
    # point. Absence of .env when one existed IS the problem.
    if [[ "${RS_HAS_ENV}" == "true" && ! -f "${REPO_ROOT}/.env" ]]; then
      info "  WARNING: .env missing — setup cannot bootstrap (restore ${_ENV_BAK##*/})"; clean=false
    fi
    if [[ "${KEEP_DOCKER}" != "true" ]]; then
      local _ps_out2=""
      if ! _ctr_ok; then
        info "  WARNING: ${CTR_WHY:-no container runtime} — Docker state not verified"; clean=false
      elif ! _ps_out2="$(CTR_TRY_SECS=20 _ctr_try "${CTR_BIN}" compose -f "${COMPOSE_FILE}" ps -a --services 2>&1)"; then
        info "  WARNING: could not query Docker to verify — ${_ps_out2}"; clean=false
      elif [[ -n "${_ps_out2}" ]]; then
        info "  WARNING: some Docker services still appear running"; clean=false
      fi
    fi
    # Remote state was probed BEFORE the local wipe — by now the interpreter and
    # credentials needed to ask the cluster may be gone, so the answer is carried.
    # Unverified is NOT clean: only a read that answered and found nothing is.
    if [[ -n "${_rs_probe}" ]]; then
      case "${REMOTE_STATE}" in
        CLEAN*)   ok "  Remote clean (${_rs_probe}): nothing of ours left on the cluster"
                  [[ "${REMOTE_STATE}" == "CLEAN; "* ]] && info "  ${REMOTE_STATE#CLEAN; }" ;;
        "")       info "  WARNING: remote state UNKNOWN (cluster unreachable, or no .venv/.env)"; clean=false ;;
        UNKNOWN*) info "  WARNING: remote state UNKNOWN — ${REMOTE_STATE#UNKNOWN }"; clean=false ;;
        *)        info "  WARNING: still on the cluster — ${REMOTE_STATE#LEFT }"; clean=false ;;
      esac
    fi

    if [[ "${clean}" == "true" ]]; then
      ok "  Clean state confirmed — selected items removed and verified"
    else
      info "  NOT clean — see the warnings above; re-run the matching drop"
    fi
  fi
  if [[ "${clean}" == "true" ]]; then step_ok RS8; else step_warn RS8; fi

  # Bookkeeping: a reset where nothing was deleted records nothing at all (so it
  # cannot invalidate stage results); otherwise the history row is honest.
  if [[ "${DRY_RUN}" != "true" && ${#DID[@]} -gt 0 ]]; then
    local _ok_flag=1 _wiped=false
    [[ "${clean}" == "true" ]] || _ok_flag=0
    [[ "${REMOTE_WIPED}" == "true" && "${WARNED}" != "true" ]] && _wiped=true
    _demo_record reset "$(( $(date +%s) - _reset_started ))" "${_ok_flag}"
    _reset_write_state "${clean}" "${_wiped}"
  fi

  # ── 6. Summary + next steps ───────────────────────────────────────────────
  echo "" >&2
  sep
  if [[ "${DRY_RUN}" == "true" ]]; then
    info "DRY RUN complete — re-run without --dry-run to actually reset"
  else
    if [[ ${#DID[@]} -eq 0 ]]; then
      ok "Nothing was deleted — every step was skipped or there was nothing to remove."
      echo "" >&2
      echo "  The cluster and the repo are exactly as they were." >&2
      sep
      return 0
    fi
    if [[ "${clean}" == "true" ]]; then
      ok "Reset complete — the selected items were removed and verified."
    else
      info "Reset finished WITH WARNINGS — see above; recorded as not clean."
    fi
    echo "" >&2
    echo "  What was removed:" >&2
    for d in "${DID[@]}"; do echo "    • ${d}" >&2; done
    echo "" >&2
    echo "  What was kept:" >&2
    local _kl
    while IFS= read -r _kl; do
      [[ -n "${_kl}" ]] && echo "    • ${_kl}" >&2
    done < <(_reset_keep_lines)
    echo "" >&2
    echo "  Not removed by reset (by hand, if you need a blank cluster):" >&2
    while IFS= read -r _kl; do
      case "${_kl}" in
        "") ;;
        "    "*) echo "  ${_kl}" >&2 ;;
        *)       echo "    • ${_kl}" >&2 ;;
      esac
    done < <(_reset_untouched_lines)
    if [[ -n "$(_reset_note_lines)" ]]; then
      echo "" >&2
      echo "  Note:" >&2
      while IFS= read -r _kl; do
        case "${_kl}" in
          "") ;;
          "    "*) echo "  ${_kl}" >&2 ;;
          *)       echo "    • ${_kl}" >&2 ;;
        esac
      done < <(_reset_note_lines)
    fi
    echo "" >&2
    local _next="bin/demo run-all --from setup"
    [[ "${KEEP_UPLOAD}" == "true" ]] && _next="${_next} --skip upload"
    [[ "${KEEP_DATA_REAL}" == "true" ]] && _next="${_next} --skip ingest"
    echo "  To rebuild:" >&2
    if [[ ! -f "${REPO_ROOT}/.env" ]]; then
      echo "    cp .env.example .env && chmod 600 .env   # fill in WXD_OPENSHIFT_API, WXD_OC_USER, WXD_OC_PASSWORD" >&2
    fi
    echo "    ${_next}" >&2
    echo "    (or:  bin/demo run-all --resume   — redoes only what the reset invalidated)" >&2
  fi
  sep
}
