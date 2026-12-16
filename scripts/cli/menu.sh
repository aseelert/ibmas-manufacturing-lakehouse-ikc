#!/usr/bin/env bash
# shellcheck shell=bash
# scripts/cli/menu.sh — bin/demo module: dialog primitives + guided run-all + interactive menu.
# Sourced by bin/demo (shares its shell, globals and `set -euo pipefail`); never run directly.
#
# Bash 3.2 compatible. Every prompt and every piece of UI goes to stderr; only the
# machine-readable result of a primitive goes to stdout, so callers can use $(...).
# Every `read` is guarded with `|| ...` — EOF must never abort the script under set -e.
#
# Primitives (callers in reset.sh / run_all.sh guard with `declare -F <fn> >/dev/null`):
#   _ui_is_interactive                         0 only on a TTY (stdin + stderr) and DEMO_UI != none
#   _ui_confirm "question" [Y|N]               0 = yes, 1 = no / EOF
#   _ui_pick_one "title" "name|label" ...      prints the chosen name; rc 1 on cancel/EOF
#   _ui_toggle_list "title" "name|label|0|1"   prints the selected names, one per line; rc 1 on cancel
#   _dialog_run_all                            prints run-all arguments one per line; rc 3 = cancelled

# ---------------------------------------------------------------------------
# Primitives
# ---------------------------------------------------------------------------
_ui_is_interactive() {
  [[ "${DEMO_UI:-plain}" != "none" && -t 0 && -t 2 ]]
}

# _ui_confirm "question" [Y|N]  — default answer on Enter; EOF is always "no".
_ui_confirm() {
  local q="$1" def="${2:-N}" hint ans
  case "${def}" in Y|y) hint="[Y/n]"; def="Y" ;; *) hint="[y/N]"; def="N" ;; esac
  while true; do
    printf '  %s %s ' "${q}" "${hint}" >&2
    read -r ans || { echo "" >&2; return 1; }
    case "${ans}" in
      "")        [[ "${def}" == "Y" ]] && return 0; return 1 ;;
      y|Y|yes|YES|Yes) return 0 ;;
      n|N|no|NO|No)    return 1 ;;
      *) echo "  please answer y or n" >&2 ;;
    esac
  done
}

# _ui_pick_one "title" "name|label" ...  — numbered list, prints the chosen name.
_ui_pick_one() {
  local title="$1"; shift
  local -a names=() labels=()
  local item
  for item in "$@"; do
    names+=("${item%%|*}")
    labels+=("${item#*|}")
  done
  local n=${#names[@]}
  (( n > 0 )) || return 1
  local i ans
  while true; do
    echo "" >&2
    echo "  ${title}" >&2
    for (( i = 0; i < n; i++ )); do
      printf '   %2d) %s\n' "$((i + 1))" "${labels[$i]}" >&2
    done
    printf '  number (q = cancel) > ' >&2
    read -r ans || { echo "" >&2; return 1; }
    case "${ans}" in
      q|Q|0|"") return 1 ;;
    esac
    if [[ "${ans}" =~ ^[0-9]+$ ]] && (( ans >= 1 && ans <= n )); then
      printf '%s\n' "${names[$((ans - 1))]}"
      return 0
    fi
    echo "  not a valid choice" >&2
  done
}

# _ui_toggle_list "title" "name|label|default" ...
# Numbers flip [x]/[ ] (several per line allowed), a = all, n = none, d = defaults,
# Enter accepts, q cancels. Selected names are printed one per line on stdout.
_ui_toggle_list() {
  local title="$1"; shift
  local -a names=() labels=() defs=() sel=()
  local item rest
  for item in "$@"; do
    names+=("${item%%|*}")
    rest="${item#*|}"
    labels+=("${rest%|*}")
    defs+=("${rest##*|}")
    sel+=("${rest##*|}")
  done
  local n=${#names[@]}
  (( n > 0 )) || return 0
  local i line tok
  local -a toks
  while true; do
    echo "" >&2
    echo "  ${title}" >&2
    for (( i = 0; i < n; i++ )); do
      if [[ "${sel[i]}" == "1" ]]; then
        printf '   %2d) [x] %s\n' "$((i + 1))" "${labels[$i]}" >&2
      else
        printf '   %2d) [ ] %s\n' "$((i + 1))" "${labels[$i]}" >&2
      fi
    done
    printf '  numbers flip · a all · n none · d defaults · Enter accept · q cancel > ' >&2
    read -r line || { echo "" >&2; return 1; }
    case "${line}" in
      "")  break ;;
      q|Q) return 1 ;;
      a|A) for (( i = 0; i < n; i++ )); do sel[i]=1; done; continue ;;
      n|N) for (( i = 0; i < n; i++ )); do sel[i]=0; done; continue ;;
      d|D) for (( i = 0; i < n; i++ )); do sel[i]="${defs[i]}"; done; continue ;;
    esac
    toks=()
    read -r -a toks <<< "${line//,/ }" || true
    for tok in ${toks[@]+"${toks[@]}"}; do
      if [[ "${tok}" =~ ^[0-9]+$ ]] && (( tok >= 1 && tok <= n )); then
        if [[ "${sel[tok - 1]}" == "1" ]]; then sel[tok - 1]=0; else sel[tok - 1]=1; fi
      else
        echo "  ignored: ${tok}" >&2
      fi
    done
  done
  for (( i = 0; i < n; i++ )); do
    [[ "${sel[i]}" == "1" ]] && printf '%s\n' "${names[$i]}"
  done
  return 0
}

# ---------------------------------------------------------------------------
# Formatting helpers
# ---------------------------------------------------------------------------
_ui_fmt_secs() {   # 75 -> 1m15s ; empty/non-numeric -> ?
  local s="${1:-}"
  if [[ ! "${s}" =~ ^[0-9]+$ ]]; then printf '?'; return 0; fi
  if (( s >= 3600 )); then printf '%dh%02dm' $((s / 3600)) $(( (s % 3600) / 60 ))
  elif (( s >= 60 )); then printf '%dm%02ds' $((s / 60)) $((s % 60))
  else printf '%ds' "${s}"; fi
}

_ui_fmt_age() {    # seconds -> "3h ago" ; empty -> "-"
  local s="${1:-}"
  if [[ ! "${s}" =~ ^[0-9]+$ ]]; then printf -- '-'; return 0; fi
  if (( s >= 86400 )); then printf '%dd ago' $((s / 86400))
  elif (( s >= 3600 )); then printf '%dh ago' $((s / 3600))
  elif (( s >= 60 )); then printf '%dm ago' $((s / 60))
  else printf '%ds ago' "${s}"; fi
}

# ---------------------------------------------------------------------------
# Guided run-all — prints the arguments for `bin/demo run-all`, one per line.
# Never runs anything itself and never emits --yes.   rc 0 = go, rc 3 = cancelled.
# ---------------------------------------------------------------------------
_dialog_run_all() {
  if ! declare -F _ra_stages >/dev/null || ! declare -F _ra_stage_state >/dev/null; then
    echo "  [demo] guided run-all needs the stage table (_ra_stages) — not available" >&2
    return 3
  fi

  local -a items=() args=() chosen=() optional=()
  local -a stage_lines=()
  local usecase
  # The engines (dbt, spark, kafka) are alternative use cases with their own schemas: one per run.
  usecase="$(_ui_pick_one "Which use case? (one per run; each writes its own schemas)" \
    "dbt|dbt    - Presto SQL models   -> dbt_lh_01_raw ... 04_gold   (fastest, ~2m)" \
    "spark|spark  - PySpark job         -> spark_lh_01_raw ... 04_gold (~10m)" \
    "kafka|kafka  - Kafka -> Iceberg    -> kafka_lh_02_bronze ... 04_gold (~7m)")" || return 3
  case "${usecase}" in
    spark) args+=(spark) ;;
    kafka) args+=(kafka) ;;
  esac
  local line name rest desc dflt st age est state_s rc label pre
  local force_upload=0 force_ingest=0
  local sel_total=0 est_sum=0 est_unknown=0 e

  echo "" >&2
  echo "  Guided run-all — stage        last state        age        estimate" >&2
  # Collect first: the loop body prompts, and must read the terminal, not the stage list.
  while IFS= read -r line; do
    [[ -n "${line}" ]] && stage_lines+=("${line}")
  done < <(_ra_stages 2>/dev/null || true)
  for line in ${stage_lines[@]+"${stage_lines[@]}"}; do
    name="${line%%|*}"; rest="${line#*|}"
    desc="${rest%%|*}"; rest="${rest#*|}"
    dflt="${rest%%|*}"
    st="$(_ra_stage_state "${name}" 2>/dev/null || true)"
    state_s="${st%%$'\t'*}"; rest="${st#*$'\t'}"
    age="${rest%%$'\t'*}"; est="${rest#*$'\t'}"
    [[ "${st}" == *$'\t'* ]] || { state_s="${state_s:-never}"; age=""; est=""; }
    [[ "${est}" == *$'\t'* ]] && est=""
    printf '    %-12s %-9s %-10s %s\n' "${name}" "${state_s:-never}" "$(_ui_fmt_age "${age}")" "$(_ui_fmt_secs "${est}")" >&2

    # the two engines that are not the chosen use case are not offered at all
    case "${name}" in
      dbt|spark|kafka) [[ "${name}" == "${usecase}" ]] || continue ;;
    esac
    # the chosen engine is part of the main list even though spark/kafka are off in the default chain
    if [[ "${dflt}" == "off" && "${name}" != "${usecase}" ]]; then
      optional+=("${name}|${name} — ${desc} (optional)|0")
      continue
    fi

    # upload / ingest: ask keep-or-redo when `--check` says everything is current.
    # A probe, not a run: no log, no last-status.json, and never the dialog's terminal.
    if [[ "${name}" == "upload" || "${name}" == "ingest" ]]; then
      rc=0
      DEMO_NO_LOG=1 DEMO_SKIP_VALIDATE=1 "${DEMO_SELF}" "${name}" --check </dev/null >/dev/null 2>&1 || rc=$?
      if (( rc == 0 )); then
        if _ui_confirm "${name}: everything unchanged - keep (skip)?" Y; then
          info "${name}: kept"
        else
          [[ "${name}" == "upload" ]] && force_upload=1 || force_ingest=1
          items+=("${name}|${name} — ${desc} (forced)|1")
        fi
        continue
      elif (( rc == 3 )); then
        items+=("${name}|${name} — ${desc} (changes pending)|1")
        continue
      fi
      # any other rc: --check unavailable, fall through to the generic toggle
    fi

    pre=1
    [[ "${state_s}" == "ok" ]] && pre=0
    label="${name} — ${desc} [${state_s:-never}, $(_ui_fmt_age "${age}")]"
    items+=("${name}|${label}|${pre}")
  done

  if (( ${#items[@]} + ${#optional[@]} == 0 )); then
    echo "  [demo] nothing selectable" >&2
    return 3
  fi

  local picked
  if (( ${#items[@]} > 0 )); then
    picked="$(_ui_toggle_list "Stages to run (failed / never / stale are pre-selected)" "${items[@]}")" || return 3
    while IFS= read -r line; do [[ -n "${line}" ]] && chosen+=("${line}"); done <<< "${picked}"
  fi
  if (( ${#optional[@]} > 0 )); then
    picked="$(_ui_toggle_list "Optional stages (off by default)" "${optional[@]}")" || return 3
    while IFS= read -r line; do [[ -n "${line}" ]] && chosen+=("${line}"); done <<< "${picked}"
  fi

  # forced stages that the user then un-ticked lose their force flag
  local c have
  for c in upload ingest; do
    have=0
    local x
    for x in ${chosen[@]+"${chosen[@]}"}; do [[ "${x}" == "${c}" ]] && have=1; done
    if (( have == 0 )); then
      [[ "${c}" == "upload" ]] && force_upload=0
      [[ "${c}" == "ingest" ]] && force_ingest=0
    fi
  done

  if (( ${#chosen[@]} == 0 )); then
    echo "  [demo] no stage selected — cancelled" >&2
    return 3
  fi

  # selection -> arguments
  local csv="" opt_csv="" is_opt o
  for c in ${chosen[@]+"${chosen[@]}"}; do
    is_opt=0
    for o in ${optional[@]+"${optional[@]}"}; do [[ "${o%%|*}" == "${c}" ]] && is_opt=1; done
    if (( is_opt )); then opt_csv="${opt_csv:+${opt_csv},}${c}"; else csv="${csv:+${csv},}${c}"; fi
  done
  if [[ -n "${csv}" ]]; then args+=(--only "${csv}"); fi
  if [[ -n "${opt_csv}" ]]; then args+=(--with "${opt_csv}"); fi
  # governance/catalog/reporting travel as --with; a pure run-all <use case> word needs no --only for the engine
  (( force_upload )) && args+=(--force-upload)
  (( force_ingest )) && args+=(--force-ingest)
  # kept stages are simply absent from --only

  if ! _ui_confirm "run preflight first?" Y; then
    args+=(--skip-preflight)
  fi

  # estimate: sum of per-stage history, '?' where none
  for c in ${chosen[@]+"${chosen[@]}"}; do
    sel_total=$((sel_total + 1))
    e=""
    if declare -F _demo_estimate_seconds >/dev/null; then
      e="$(_demo_estimate_seconds "stage:${c}" 2>/dev/null || true)"
    fi
    if [[ "${e}" =~ ^[0-9]+$ ]]; then est_sum=$((est_sum + e)); else est_unknown=$((est_unknown + 1)); fi
  done
  local est_txt
  est_txt="$(_ui_fmt_secs "${est_sum}")"
  (( est_unknown > 0 )) && est_txt="${est_txt}+ (${est_unknown} of ${sel_total} stages without history)"

  echo "" >&2
  echo "  Equivalent command:" >&2
  echo "    bin/demo run-all ${args[*]}" >&2
  echo "  Estimated time: ${est_txt}" >&2
  _ui_confirm "go?" Y || return 3

  for line in "${args[@]}"; do printf '%s\n' "${line}"; done
  return 0
}

# ---------------------------------------------------------------------------
# Interactive menu — a loop; only `quit` leaves it. Commands run as a child call
# of this script (never exec), so a failing command returns here.
# ---------------------------------------------------------------------------
_menu_hint() {   # _menu_hint <history-key> -> " (slow ~4m)" when history says >= 60s
  local key="$1" s
  [[ -n "${key}" ]] && declare -F _demo_estimate_seconds >/dev/null || return 0
  s="$(_demo_estimate_seconds "${key}" 2>/dev/null || true)"
  if [[ "${s}" =~ ^[0-9]+$ ]] && (( s >= 60 )); then
    printf ' (slow ~%dm)' $(( (s + 30) / 60 ))
  fi
  return 0
}

_menu_header() {
  local host="" last="" f="${REPO_ROOT}/logs/last-status.json"
  if declare -F _env_get >/dev/null; then
    host="$(_env_get WXD_CPD_HOST 2>/dev/null || true)"
  fi
  if [[ -f "${f}" ]]; then
    local c a x fin
    c="$(sed -n 's/.*"command":"\([^"]*\)".*/\1/p' "${f}" 2>/dev/null | head -1 || true)"
    a="$(sed -n 's/.*"args":"\([^"]*\)".*/\1/p' "${f}" 2>/dev/null | head -1 || true)"
    x="$(sed -n 's/.*"exit_code":\([0-9-]*\).*/\1/p' "${f}" 2>/dev/null | head -1 || true)"
    fin="$(sed -n 's/.*"finished":"\([^"]*\)".*/\1/p' "${f}" 2>/dev/null | head -1 || true)"
    if [[ -n "${c}" ]]; then
      last="${c}${a:+ ${a}} -> $([[ "${x}" == "0" ]] && echo ok || echo "exit ${x:-?}")${fin:+ at ${fin}}"
    fi
  fi
  echo "" >&2
  echo "  ======================================================================" >&2
  echo "    Medallion Lakehouse -- bin/demo interactive menu" >&2
  echo "  ======================================================================" >&2
  echo "    cluster : ${host:-(WXD_CPD_HOST not set)}" >&2
  echo "    last run: ${last:-(none recorded)}" >&2
  # a run holding the lock (runtime.sh) — a mutating pick would be refused while it runs
  local lpid lcmd lstage
  lpid="$(_demo_lock_field pid 2>/dev/null || true)"
  if [[ -n "${lpid}" ]] && _demo_pid_alive "${lpid}"; then
    lcmd="$(_demo_lock_field cmd)"; lstage="$(_demo_lock_field stage)"
    echo "    RUNNING : bin/demo ${lcmd} (pid ${lpid}${lstage:+, stage ${lstage}}) — tail -f logs/latest.log" >&2
  fi
  echo "" >&2
}

cmd_menu() {
  # "command|description|history-key" - the command is split on whitespace.
  # A line starting with "§" is a section header (printed, not selectable); numbering skips it.
  local -a ENTRIES=(
    "§CHECK AND PREPARE"
    "preflight|Read-only readiness check: tools, files, CPD, lineage routing, containers|"
    "status|Live dashboard: what exists, what is missing, the command that fixes it|"
    "setup|First time: .venv, .env, certs, cpdctl; needs only the OpenShift url, user, password|setup"
    "setup --only-env|Refresh .env only (fast path)|"
    "data status|Upload manifest vs remote, raw row counts, state ages|"
    "§RUN ONE USE CASE  (one engine per run; each writes its own schemas)"
    "run-all dbt|dbt:    setup > upload > ingest > dbt models         -> dbt_lh_01_raw ... 04_gold|stage:dbt"
    "run-all spark|Spark:  setup > upload > ingest > Spark job + lineage relay -> spark_lh_*|stage:spark"
    "run-all kafka|Kafka:  setup > upload > ingest > Kafka landing + Spark MERGE -> kafka_lh_*|stage:kafka"
    "run-all -i|Guided: pick the use case, then tick the stages (keeps fresh ones)|"
    "run-all --resume|Continue the last use case: only failed / never / stale stages|"
    "run-all --plan|Preview: card with options, inputs, lineage targets, stage table (runs nothing)|"
    "§SINGLE STEPS  (by hand, same code as the stages)"
    "upload|CSVs and the Spark apps to object storage (unchanged files are skipped)|upload"
    "upload --force|Re-upload everything|"
    "ingest --wait|Raw CSVs into Iceberg via cpdctl|ingest"
    "dbt run|dbt: bronze > silver > gold|dbt"
    "dbt test|dbt: data tests|"
    "spark submit --submit|Spark: medallion job (without --submit it is a dry run)|spark"
    "spark relay|Spark: copy the last run's captured lineage events to Manta (once each)|"
    "kafka run|Kafka: up, topics, produce, deploy, verify|kafka"
    "kafka status|Kafka: containers, connectors, bronze rows|"
    "kafka lineage --emit|Kafka: asserted producer + sink lineage events (opt-in)|"
    "§OPTIONAL - GOVERNANCE (IKC)  (off in run-all; add --enable-governance)"
    "run-all dbt --enable-governance|dbt use case, then governance > catalog > reporting|"
    "governance|Import + publish the IKC glossary artifacts|governance"
    "catalog --run|Connection > project > metadata import > enrichment > terms|catalog"
    "catalog --status|CPD catalogue state, changes nothing|"
    "§OPTIONAL - LOCAL SERVICES  (off in run-all; add --enable-docker)"
    "docker up|Start Marquez + Metabase + OpenMetadata (Metabase: localhost:3003)|"
    "docker restart|Restart the stack|"
    "docker down|Stop the stack (volumes are kept)|"
    "om-ingest|Push lineage + profiling to OpenMetadata|"
    "§MAINTENANCE"
    "mcp-check|Which cluster each MCP server targets|"
    "features|watsonx.data switches: semantic layer, OpenTelemetry, Manta lineage (status)|"
    "ru-metric|RU / VPC licence metering per service + totals (License Service, UMS)|"
    "ru-metric monitor --open|The same as an HTML page|"
    "rotate --status-only|Credential state, changes nothing|"
    "rotate|Refresh the CPD API key and every downstream service - asks first|"
    "reset|Full clean wipe - runs its own confirmation gates|"
    "help|The full command reference|"
  )
  local -a ITEMS=()          # the selectable entries, in order
  for entry in "${ENTRIES[@]}"; do [[ "${entry}" == "§"* ]] || ITEMS+=("${entry}"); done
  local choice entry label desc key i n target rc
  local -a argv
  while true; do
    _menu_header
    i=0
    for entry in "${ENTRIES[@]}"; do
      if [[ "${entry}" == "§"* ]]; then
        printf '\n  %s\n' "${entry#§}" >&2
        continue
      fi
      i=$((i + 1))
      label="${entry%%|*}"; desc="${entry#*|}"; key="${desc#*|}"; desc="${desc%%|*}"
      printf '   %2d) %-34s %s%s\n' "${i}" "${label}" "${desc}" "$(_menu_hint "${key}")" >&2
    done
    printf '    0) quit\n' >&2
    echo "" >&2
    printf '  Choice: number · ?number for help on it · or a raw command e.g. "dbt run --select bronze_babtec_complaints"\n  > ' >&2
    read -r choice || { echo "" >&2; info "bye"; return 0; }

    # "?3" or "? 3" explains entry 3 (its command's full help) and stays in the menu
    if [[ "${choice}" =~ ^\?[[:space:]]*([0-9]+)$ ]]; then
      n="${BASH_REMATCH[1]}"
      if (( n >= 1 && n <= ${#ITEMS[@]} )); then
        target="${ITEMS[$((n - 1))]%%|*}"
        _cmd_doc "${target%% *}" || true
      else
        info "no entry ${n} — pick 1-${#ITEMS[@]}"
      fi
      printf '\n  Press Enter for the menu ' >&2
      read -r _ || { echo "" >&2; info "bye"; return 0; }
      continue
    fi
    if [[ -z "${choice}" || "${choice}" == "0" || "${choice}" == "q" || "${choice}" == "quit" ]]; then
      info "bye"
      return 0
    fi
    if [[ "${choice}" =~ ^[0-9]+$ ]] && (( choice >= 1 && choice <= ${#ITEMS[@]} )); then
      target="${ITEMS[$((choice - 1))]%%|*}"
    else
      target="${choice}"
    fi
    argv=()
    read -r -a argv <<< "${target}" || true
    (( ${#argv[@]} > 0 )) || continue
    info "Running: bin/demo ${argv[*]}"
    rc=0
    "${DEMO_SELF}" "${argv[@]}" || rc=$?
    if (( rc != 0 )); then
      info "exit code ${rc}"
    fi
    printf '\n  Press Enter for the menu ' >&2
    read -r _ || { echo "" >&2; info "bye"; return 0; }
  done
}
