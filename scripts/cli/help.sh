#!/usr/bin/env bash
# shellcheck shell=bash
# scripts/cli/help.sh — bin/demo module: the command registry and ALL usage text.
# Sourced by bin/demo (shares its shell, globals and `set -euo pipefail`); never run directly.
#
# This is the single source of truth for what commands exist and how they are
# documented. `bin/demo help`, `bin/demo help <cmd>`, `bin/demo <cmd> --help`,
# the did-you-mean hint and the interactive menu all read from here, so a new
# command is added in ONE place (the registry below + a `_cmd_doc` case).

# name|group|summary — order is display order
# shellcheck disable=SC2016  # literal text, nothing to expand
_CMD_REGISTRY='
menu|Pipeline|interactive menu: pick a command, ask for help (?N), redo or skip stages
run-all|Pipeline|run-all [dbt|spark|kafka]: setup → upload → ingest → the engine; governance/catalog/reporting/docker via --enable-*; resumable, skip-aware
preflight|Pipeline|read-only readiness check: tools, files, CPD, lineage routing, containers
status|Pipeline|live dashboard: required vs existing (runtime, credentials, endpoints, files, IKC, cluster data) + gap summary
setup|Prepare|create .venv, install packages, bootstrap .env, download cpdctl
env|Prepare|re-run the .env bootstrap only (no service updates)
excel|Data|convert Excel files to upload-ready CSVs
data|Data|what upload/ingest would do: local CSVs, recorded state, remote comparison (read-only)
upload|Data|upload CSVs and the Spark app to object storage (unchanged files are skipped)
ingest|Data|load raw CSVs into Iceberg tables via cpdctl (matching tables are skipped)
dbt|Data|run dbt with .env loaded (bronze → silver → gold) and emit lineage
spark|Data|submit / check the Spark medallion job; `spark monitor [start|stop|restart|status]` = live web UI of all applications
governance|Governance|import and publish the IKC glossary artifacts
reporting-db|Governance|PostgreSQL in the cluster + CPD connection/DSD/roles + IKC reporting (run-all: with --enable-governance)
catalog|Governance|connection → project → metadata import → enrichment → terms
mcp-check|Governance|which cluster each MCP server targets (.env wins)
ru-metric|Governance|RU / VPC / MAU licence metering per service + totals (License Service, Usage Metering); `ru-metric monitor` = HTML page
features|Governance|watsonx.data Configurations switches: semantic layer, OpenTelemetry (with Prometheus) and IBM Manta Data lineage (status / enable / disable)
docker|Services|start/stop/restart the local Marquez + Metabase + OpenMetadata stack
kafka|Services|OPTIONAL Kafka streaming add-on: CSV -> Kafka -> Connect -> Iceberg, verified against the cpdctl raw tables (run-all kafka)
om-ingest|Services|run all OpenMetadata ingestion passes
metabase-repair|Services|repair Metabase credentials and truststore
datastage-demo|DataStage|build + run the DataStage demo flow
datastage-export|DataStage|download the live flow from CPD to flows/
datastage-import|DataStage|re-deploy flows/ back to CPD
datastage-lineage|DataStage|re-push the OpenLineage event of the demo flow to Manta (the workaround path)
datastage-native-scan|DataStage|native Manta lineage scan of the DataStage flow (fails on this CPD build)
token|Credentials|refresh the bearer token; never mints a new API key unless asked
rotate|Credentials|refresh credentials (new key only if rejected), then repair Metabase/OpenMetadata
reset|Maintenance|full clean wipe (asks you to type DELETE)
delete-all|Maintenance|the same teardown as reset
lint|Maintenance|bash -n + shellcheck over bin/demo and scripts/cli/*.sh
help|Maintenance|this text; `help <command>` or `help <topic>` for more
'

_cmd_known() { printf '%s\n' "${_CMD_REGISTRY}" | awk -F'|' 'NF>2 {print $1}'; }
_cmd_exists() { _cmd_known | grep -qx -- "$1"; }

# ---------------------------------------------------------------------------
# help [command|topic]
# ---------------------------------------------------------------------------
cmd_help() {
  local what="${1:-}"
  case "${what}" in
    "")                 _help_overview ;;
    --help|-h)          _cmd_doc help ;;   # `bin/demo help --help`
    first-run|rotation|lineage|logs|options|troubleshooting) _help_topic "${what}" ;;
    *) if _cmd_exists "${what}"; then _cmd_doc "${what}"
       else err "help: no command or topic '${what}' — try: bin/demo help"; fi ;;
  esac
}

_help_overview() {
  cat >&2 <<'EOF'

  bin/demo — one entry point for the Medallion Lakehouse demo
  (dbt + watsonx.data Presto/Iceberg + IBM Knowledge Catalog + lineage)

  USAGE
    bin/demo [global options] <command> [command options]
    bin/demo                       interactive menu (when run in a terminal)
    bin/demo run-all -i            guided dialog: tick the stages to run, skip the rest
    bin/demo help <command>        details, options, examples for one command
    bin/demo <command> --help      the same

  GLOBAL OPTIONS   (before the command; work for every command)
    -h, --help         show help (after a command: help for that command)
    --debug            DEMO_DEBUG=1 everywhere + full shell trace with timestamps
                       (trace goes to the .trace file next to the log; bash >= 4.1 — on
                       macOS /bin/bash 3.2 it goes to stderr, through the log's secret mask)
    --log FILE         write the run log to FILE (default logs/demo-<time>-<cmd>.log);
                       --log=FILE works too
    --no-log           do not write a log or status file
    --no-timestamps    drop the [HH:MM:SS] prefix on progress lines
                       (DEMO_TIMESTAMPS=elapsed adds +MM:SS since the run started)
    --skip-preflight   skip the container-runtime gate, the preflight table, the CPD reachability probe
                       and setup's input check (DEMO_SKIP_PREFLIGHT=1; DEMO_SKIP_CPD_CHECK=1 skips only the probe)
    --no-color         plain text on the terminal (NO_COLOR is honoured too)
    --ascii            ASCII markers instead of emoji

  EVERY RUN is logged (stderr, secrets masked, colours stripped) to logs/ and
  summarised in logs/last-status.json. logs/latest.log is the newest log. Read-only
  forms (--check, --status, --dry-run, …) write logs/last-readonly.json instead.
  ONE AT A TIME   commands that change something take .state/demo.lock; a second one exits 75.
  EXIT CODES      0 ok · 1 failed · 2 unknown command, option or run-all stage name (nothing was
                  run; `help <unknown>` is the exception and exits 1)
                  · 75 another bin/demo run holds the lock (nothing was run; try again later)
                  · 130/143/129 interrupted (Ctrl-C/TERM/HUP; run-all records the stage as failed)
                  Some commands add their own (setup/env 4, catalog --strict 3/4, upload/ingest --check 3,
                  datastage-lineage 2): see `bin/demo <command> --help`.
  RUN LOCK        setup, env, upload, ingest, dbt, governance, catalog, reporting-db, docker, kafka (up, down,
                  topics, produce, deploy, run), spark (a real submit), rotate, reset, delete-all and run-all
                  take .state/demo.lock. Everything else never does: status, preflight, lint, menu, data,
                  token, excel, mcp-check, om-ingest, metabase-repair, datastage-*, kafka status|verify|lineage,
                  and the read-only forms (--check, --status, --dry-run, …).
  .env            holds passwords and the API key: bin/demo sets it to mode 0600 when it is
                  readable by others (and says so).
  Container runtime: docker (incl. OrbStack) or podman — DEMO_CONTAINER_CLI=… forces one.
  oc: every `oc` call uses .state/kubeconfig, logged in with the .env credentials —
  never your current kubeconfig context. The login happens in setup, env, upload, reset/delete-all,
  datastage-* and reporting-db (not under --dry-run); every other command reuses the file without
  a network call.

EOF
  local group="" g n s
  while IFS='|' read -r n g s; do
    [[ -n "${n}" ]] || continue
    if [[ "${g}" != "${group}" ]]; then printf '\n  %s\n' "$(printf '%s' "${g}" | tr '[:lower:]' '[:upper:]')" >&2; group="${g}"; fi
    printf '    %-22s %s\n' "${n}" "${s}" >&2
  done <<<"${_CMD_REGISTRY}"
  cat >&2 <<'EOF'

  TOPICS   bin/demo help first-run | rotation | lineage | logs | options | troubleshooting

  START HERE (nothing set up yet — details: bin/demo help first-run)
    cp .env.example .env && chmod 600 .env
                                    # set WXD_OPENSHIFT_API, WXD_OC_USER, WXD_OC_PASSWORD
                                    # (+ WXD_CPD_PASSWORD if the platform secret is not readable)
    bin/demo preflight              # shows what is missing and what setup will create
    bin/demo run-all                # the whole chain; resumable with --from <stage> or --resume
    bin/demo run-all -i             or pick the stages in a dialog

EOF
}

_help_topic() {
  case "$1" in
  first-run) cat >&2 <<'EOF'

  FIRST RUN   (blank laptop, blank cluster)
    NEEDS  Python >= 3.10 (setup builds .venv with it), curl, and the OpenShift CLI `oc`.
    1. cp .env.example .env && chmod 600 .env, then set
         WXD_OPENSHIFT_API   full API URL, e.g. https://api.<cluster>:6443
         WXD_OC_USER         a cluster-admin user (default kubeadmin)
         WXD_OC_PASSWORD     its password            (or WXD_OC_TOKEN instead of user + password)
         WXD_CPD_PASSWORD    optional — else read from the platform-auth-idp-credentials secret
       WXD_CPD_USERNAME is optional (default cpadmin). No .env at all and a terminal? Then
       `bin/demo setup` runs a wizard that asks for these.
    2. bin/demo preflight           what is present, what `setup` will create, what blocks
    3. bin/demo run-all             setup → upload → ingest → dbt   (run-all spark | kafka: the other engines)
                                    --enable-governance adds governance → catalog → reporting
                                    (reporting deploys PostgreSQL into the cluster)
       or step by hand:
         bin/demo setup · bin/demo docker up · bin/demo upload · bin/demo ingest --wait
         bin/demo dbt run --threads 1 · bin/demo dbt test · bin/demo governance
         bin/demo catalog --run · bin/demo reporting-db
         bin/demo dbt docs generate · bin/demo om-ingest       (local OpenMetadata, optional)
    4. bin/demo status              verify, and see how to redo any stage
  WHAT SETUP DISCOVERS   It first checks every input in ~1 s (Python, .env keys, oc) and
    lists all that is missing. Then it logs in to OpenShift with the .env user (into
    .state/kubeconfig only; the cluster CA is pinned in .state/ocp-ca.<host>.pem on first
    contact — or set WXD_OPENSHIFT_CA), finds the CPD host from the `cpd` route, the CPD
    password from the platform secret, builds watsonx_data/instance_details.json and
    spark_details.json from the cluster API, then the CA bundle, engines, object store
    keys, and the API key (one is minted only when .env has none that works).
  FALLBACK without `oc`   export the Presto connection JSON from the watsonx.data UI
    (Infrastructure > Engines > Presto > Connection info > Copy JSON) into
    watsonx_data/instance_details.json, set WXD_CPD_PASSWORD, run `bin/demo setup --no-oc`.

EOF
  ;;
  rotation) cat >&2 <<'EOF'

  KEY ROTATION
    WXD_API_KEY never expires; the bearer token does. On CPD 5.3 the only way to GET a key
    mints a new one and kills the old one for every holder: Metabase, OpenMetadata, running
    MCP servers, other checkouts, the CPD connection asset (561 on every import until
    `bin/demo catalog --refresh-credentials`). So nothing here mints one silently.
    bin/demo token      refresh the bearer token with the current key. A rejected (401) or
                        missing key STOPS with a hint; it mints only with --allow-rotate, or
                        with --refresh-key (asks first; --yes / DEMO_ASSUME_YES=1).
    bin/demo rotate     asks, backs up .env, refreshes the token — minting a new key only when
                        the current one is rejected — then repairs Metabase (sentinel +
                        truststore) and OpenMetadata (Pass 1), prints a ✓/✗ table and runs
                        mcp-check. dbt and Spark read .env live; restart running MCP servers.
    bin/demo setup --rotate-api-key   mint a new key on purpose (asks first)
    A 401 somewhere? First check whether another checkout rotated the key — copy that key
    into .env — before minting a new one.

EOF
  ;;
  lineage) cat >&2 <<'EOF'

  LINEAGE — where does it go?
    dbt (after every successful `dbt run|build`) emits OpenLineage events to EACH backend
    that is configured in .env AND passes its check — independently, one after the other
    (Manta, then Marquez):
      OPENLINEAGE_MANTA_URL   IBM Manta on CPD: scanner-service reachable, API key accepted,
                              Presto DSD present (WXD_CPD_DSD, created by `catalog`); TLS
                              through the repo trust store — never sent unverified unless
                              WXD_SSL_VERIFY=false
      OPENLINEAGE_URL         Marquez.  localhost/127.* = local Docker stack (UI :3002)
                              anything else = a remote Marquez (e.g. the OpenShift route)
    Both set + both up  → both receive events.   One down → skipped with a warning.
    Neither set         → plain dbt, no lineage.
    RESULT    one `lineage: manta=… marquez=…` line; per backend in .state/lineage.json.
              Emitter exit: 0 ok · 1 artifacts/library missing · 2 a backend did not get the
              events · 3 Manta skipped: the Presto DSD does not exist yet (first run-all: dbt
              runs before catalog creates it — re-emit afterwards with
              .venv/bin/python scripts/lineage/emit_openlineage.py --project-dir 01-dbt
              --target-path target --backend manta; --no-dsd-check sends anyway, the nodes
              then carry no technology association). Not delivered = a WARNING only;
              LINEAGE_STRICT=1 makes `bin/demo dbt run|build` exit 1 for it.
    run-all   does this itself: with OPENLINEAGE_MANTA_URL set and no WXD_DSD_ID in .env, the dbt
              stage first runs `catalog --dsd-only`; after the catalog stage the last dbt run's
              events are re-sent to Manta (when dbt ran in this run, or the last Manta emission
              was not ok) — now the DSD and the catalog assets the nodes link to both exist.
    Spark     sends to Manta when OPENLINEAGE_MANTA_URL is set, else to OPENLINEAGE_SPARK_URL
              (default: the in-cluster Marquez — a different instance from dbt's).
    DataStage the native scan (datastage-native-scan) fails on this CPD build with
              `getDatasourceDefinitionInfo() is null`. Workaround, opt-in by command: only
              datastage-demo, datastage-import --run and datastage-lineage push a hand-built
              OpenLineage START+COMPLETE pair to Manta (when OPENLINEAGE_MANTA_URL is set) —
              never run-all or dbt. It shows as an "OpenLineage Job" node, not as the
              DataStage flow (docs/governance/lineage-options.md).
    reset never removes lineage already in Manta.
    See it before you run:  bin/demo preflight --only lineage   (or  run-all --list)

EOF
  ;;
  logs) cat >&2 <<'EOF'

  LOGS AND STATUS
    logs/demo-<YYYYmmdd-HHMMSS>-<command>.log   stderr of the run: plain text, secrets masked
    logs/latest.log                             symlink to the newest log (a log inside logs/)
    logs/last-status.json                       {command,args,exit_code,seconds,started,finished,log,debug,
                                                stage,stages_done}  (stage = the run-all stage that was running
                                                when it ended, "" otherwise; stages_done = stages finished)
    logs/last-readonly.json                     the same for read-only forms (--check, --status,
                                                --dry-run incl. reporting-db --dry-run, governance
                                                check, mcp-check, dbt --help, dbt docs serve, docker
                                                ps/logs, a spark dry run); they never repoint
                                                latest.log, rewrite last-status.json, add history
                                                or take the run lock
    logs/demo-….trace                           shell trace, only with --debug (bash >= 4.1), masked
    logs/run-history.jsonl                      per-stage timings; `status` and run-all's estimate read it
    .state/demo.lock/owner                      the running command: pid, cmd, started, log, stage
  Not logged at all: status, preflight, lint, menu, data status, run-all --plan/--list.
  Masking: values of .env keys ending in _KEY/_TOKEN/_PASSWORD/_PASSWD/_SECRET (wherever they
  appear), key=value / key: value / JSON fields with such names, Bearer/ZenApiKey/Basic headers,
  JWTs, and values after --*password*/--*token*/--*secret*/--*api-key* flags (also in
  last-status.json's args). Plain prose ("password login", "primary_key …") is left as is.
  logs/ is 0700, its files 0600. Still read a log or trace before you share it.
  Only stderr is logged: stdout carries data (e.g. `token --export`), never put it in a file.
  Options: --log FILE · --no-log (or DEMO_NO_LOG=1) · DEMO_LOG=FILE (relative paths are made absolute)

EOF
  ;;
  options) cat >&2 <<'EOF'

  OPTION CONVENTIONS
    --dry-run      show what would happen, change nothing        (reset, governance, spark, …)
    --yes | -y     skip a confirmation prompt (destructive commands still print their inventory)
    --from S       run-all: resume at stage S          --only A,B   run just these stages
    --skip A,B     leave stages out                    --redo A,B   re-run these stages (= --only)
    --list|--plan  print what would run (state, age, estimate, action per stage), then stop
                   (no log, no lock, no oc login)
    --resume       run-all: skip stages whose last run was ok and is fresher than --max-age,
                   unless an upstream stage re-runs or its inputs changed
    --force        upload/ingest: redo even when nothing changed     --check   plan only
    --keep-data    run-all: skip upload + ingest · ingest: never DROP · reset: keep the uploaded
                   inputs AND the ingested raw tables
    --keep-*       reset: keep that part (--keep-env, --keep-upload, --keep-remote, --soft, …)
    Combined shortcuts on run-all: --rerun-ikc (governance + catalog), --rerun-data (upload,
    ingest, dbt; forces upload + ingest), --rerun-dbt (each also spelled --re-run-…). They can
    be combined with --skip/--from/--until.
    Environment: DEMO_DEBUG · DEMO_COLOR · DEMO_ASCII · DEMO_TIMESTAMPS (1|0|elapsed) · DEMO_NO_LOG · DEMO_LOG
                 DEMO_CONTAINER_CLI (docker|podman) · DEMO_GOVERNANCE_ROOT
                 DEMO_UI=plain|none (none = never prompt: dialog and menu refuse, like no terminal)
                 DEMO_SKIP_PREFLIGHT · DEMO_SKIP_CPD_CHECK · DEMO_ASSUME_YES (set by run-all --yes)
                 DEMO_SKIP_VALIDATE=1 (bypass option validation — debugging only)
                 DEMO_NO_ENV_BACKUP=1 (no .env.backup.<ts> from setup, env, token, rotate, docker up)
                 DEMO_NO_HISTORY=1 (record nothing in logs/run-history.jsonl)
                 WXD_RA_FRESH_HOURS (run-all --resume window, default 24)
                 WXD_UPLOAD_FORCE=1 · WXD_INGEST_FORCE=1 (same as upload/ingest --force)
                 IKC_DROP_WORKERS (reset: parallel IKC deletes, default 4)
                 IKC_PUBLISH_WAIT_SECONDS (governance publish gate budget, default 300)
                 LINEAGE_STRICT=1 (dbt run|build exits 1 when lineage was not delivered)
                 The full variable list: docs/reference/env-vars.md and .env.example.
    Exit codes and the run lock: bin/demo help (overview).

EOF
  ;;
  troubleshooting) cat >&2 <<'EOF'

  TROUBLESHOOTING
    "NOT READY"                  bin/demo preflight prints the item and the command that fixes it
    "setup cannot start"         setup's input check lists every missing input with its fix
    token expired                bin/demo token  (never mints a key by itself)
    401 / key rejected           another checkout rotated it? copy that key into .env. Otherwise
                                 bin/demo rotate (mints a new key, repairs Metabase/OpenMetadata),
                                 then bin/demo catalog --refresh-credentials
    "TLS failure"                the CA bundle does not match: bin/demo setup rewrites certs/,
                                 or set WXD_SSL_VERIFY to the right PEM
    OpenShift CA "changed"       the API/OAuth certificate differs from the one pinned in
                                 .state/ocp-ca.<host>.pem: check it, then delete that file
    "another bin/demo … running" exit 75: wait, or remove .state/demo.lock if that pid is gone
    setup exit 4                 .env was written but no working WXD_API_KEY: check WXD_CPD_PASSWORD and
                                 WXD_CPD_HOST in .env, then `bin/demo setup --skip-pip`
    run-all stage `warn`         catalog exit 3 (a CPD job still running) or 4 (finished with problems), docker,
                                 reporting: the run went on; `--resume` revisits them
    Marquez "unreachable"        bin/demo docker up   (or point OPENLINEAGE_URL at a remote Marquez)
    lineage: manta=skipped (DSD) bin/demo catalog --dsd-only, then re-emit (bin/demo help lineage)
    run-all stopped at <stage>   fix, then: bin/demo run-all --from <stage>   (or --resume)
    upload/ingest take too long  they skip unchanged data; `run-all --keep-data` skips both
    need the full trace          bin/demo --debug <command>, then logs/latest.trace
    what ran, what is missing    bin/demo status

EOF
  ;;
  esac
}

# ---------------------------------------------------------------------------
# Per-command documentation
# ---------------------------------------------------------------------------
_doc_head() {
  local name="$1" summary
  summary="$(printf '%s\n' "${_CMD_REGISTRY}" | awk -F'|' -v n="${name}" '$1==n {print $3}')"
  printf '\n  bin/demo %s — %s\n\n' "${name}" "${summary}" >&2
}

_cmd_doc() {
  local name="$1"
  _doc_head "${name}"
  case "${name}" in
  run-all) cat >&2 <<'EOF'
  USAGE     bin/demo run-all [dbt|spark|kafka] [options]

  USE CASE  one word picks the medallion engine (default dbt); only that path runs, and ONLY ONE per run
            (dbt, spark and kafka write different schemas; --with/--only naming two of them exits 2):
              run-all dbt      upload → ingest → dbt                        dbt_lh_01_raw … 04_gold
              run-all spark    upload → ingest --target spark → spark       spark_lh_01_raw … 04_gold
              run-all kafka    upload → ingest → kafka run → spark MERGE    kafka_lh_02_bronze … 04_gold
            IKC governance and local services are OFF unless you ask:
              --enable-governance               governance + catalog + reporting
              --enable-docker[=metabase,marquez,openmetadata]   local services (default: all three)
            e.g.  bin/demo run-all kafka --enable-docker=metabase      bin/demo run-all --enable-governance
            Metabase then builds the dashboards of that use case (MB_USE_CASES) and leaves the other use
            cases' dashboards alone (MB_ARCHIVE_UNSELECTED=true archives them).
            The engine is the use case word, else the stage --with/--only names (`--with spark --skip dbt`):
            it picks the ingest target (spark: --target spark, history key stage:ingest:spark, so a Spark raw
            load is not mistaken for the dbt one) and what the catalog stage depends on.
            spark and kafka refuse WXD_SPARK_WAIT=false (the next stage needs the job's final state).

  STAGES    setup → docker → upload → ingest → dbt → spark → kafka → governance → catalog → reporting
            (docker, spark, kafka, governance, catalog and reporting are off by default)
            What each one runs:
              setup       bin/demo setup   (with --no-oc-login when .env already has WXD_CPD_HOST and
                          WXD_API_KEY: no second OpenShift login)
              docker      bin/demo docker up; no container runtime or a failure = `warn`
              upload      bin/demo upload [--force]
              ingest      bin/demo ingest --wait [--force]
              dbt         bin/demo dbt run --threads 1
              spark       bin/demo spark submit --submit [--spark-args], then bin/demo spark relay (non-zero = `warn`)
              kafka       bin/demo kafka run, then bin/demo spark submit --mode merge --submit, then spark relay
              governance  bin/demo governance
              catalog     bin/demo catalog --strict --run --no-deep-keys --refresh-credentials [--yes]
                          (the deep key analysis is left out: `bin/demo catalog --relationships`)
              reporting   bin/demo reporting-db --strict
            reporting is OFF by default (--enable-governance): it deploys PostgreSQL into namespace cpd-postgres (needs a
            cluster-admin `oc` login), registers it in CPD + IKC reporting and grants cpadmin roles.
            Never fatal (a failure is `warn`, retried by --resume).
            catalog runs with --strict: a CPD job still running (3) or a run that finished with
            problems (4) is recorded as `warn` (not ok: --resume revisits it) and the run goes on;
            any other failure stops the run. Afterwards it re-sends the dbt lineage to Manta.
            dbt, spark, kafka: with Manta configured and no WXD_DSD_ID in .env, `catalog --dsd-only` runs
            first so the Presto DSD exists before the lineage is sent (a failure there only warns).
            After the catalog stage the dbt lineage, and the Spark/Kafka relay, are sent to Manta again
            when that engine ran in this run or its last Manta record was not ok.
            A stage name that is not one of the ten exits 2 before anything runs.
            Before every run a plan table prints: stage, state, age, estimate, action, what.
            Actions: RUN · FORCE · SKIP-flag (you excluded it) · SKIP-done (--resume found it fresh).
  SELECT
    --from STAGE       start at STAGE (resume after a failure; the failure message prints this)
    --until STAGE      stop after STAGE
    --only A,B         run just these stages
    --skip A,B         leave these stages out
    --with A,B         enable stages that are off by default (docker, spark, kafka, governance, catalog, reporting)
                       (--only, --skip, --with and --redo may each be given more than once; the lists add up)
    --resume           drop stages whose last run was ok and fresher than --max-age   (alias: --skip-done)
                       — except a stage whose upstream re-runs (ingest←upload, dbt←ingest,
                       catalog←<engine>,governance) or whose inputs changed (data/input, seeds, dbt
                       models/macros/dbt_project.yml, governance/ikc/*.csv, 02-spark/spark/*.py and
                       scripts/spark/submit_job.py for upload/spark, 03-kafka for kafka); run-all spark also
                       asks `ingest --target spark --check` before skipping ingest; the plan says why
    --max-age HOURS    freshness window for --resume, a number (default $WXD_RA_FRESH_HOURS, else 24)
    --redo A,B         force these stages even under --resume; alone it means "run only A,B"
    --rerun-ikc        governance + catalog             (alias: --re-run-ikc)
    --rerun-data       upload + ingest + dbt, upload and ingest forced   (alias: --re-run-data)
    --rerun-dbt        dbt only                         (alias: --re-run-dbt)
  DATA (the slow part)
    --keep-data        = --skip upload,ingest; if dbt or spark runs, warns when the raw tables look incomplete
                       (`ingest --check`, with --target spark for run-all spark)
    --force-upload     upload --force                   --force-ingest   ingest --force (drop and reload every raw table)
    --force-data       both
  PASS-THROUGH       (word-split, appended after the stage defaults)
    --dbt-args "…"  --ingest-args "…"  --upload-args "…"  --catalog-args "…"  --spark-args "…"
                       (--spark-args goes to `spark submit` in the spark and kafka stages, e.g. --spark-args "--force")
  PLAN AND CHECKS
    -i, --interactive  guided dialog (needs a terminal), then runs with the arguments it built
    --list | --plan    print the plan table + preflight plan, run nothing  (--dry-run is the same;
                       no log, no lock, no oc login; --skip-preflight leaves the preflight plan out)
    --list-stages      machine-readable: name, description, default, state, age_seconds, est_seconds (TAB)
    --strict           preflight --strict gates the run (configured-but-down lineage = stop when
                       dbt runs); checked again after the setup stage
    --no-preflight     skip the preflight table
    --skip-preflight   skip the runtime gate, the table and the CPD reachability probe
    --skip-cpd-check   skip only the reachability probe
  FIRST CHECK        before any stage, when the `docker` stage is selected (--with docker / --only docker) the
                     container runtime must be installed, its daemon answering and compose present — else the run
                     stops in ~1s with the reason and the fix (`status --require-runtime` is the same check).
                     With the `dbt` stage and a LOCAL OPENLINEAGE_URL it only warns: Marquez emission is skipped.
    --yes, -y          forwarded to `catalog --run`; also sets DEMO_ASSUME_YES=1 for the run
                       (never forwarded to reset)
  NEEDS     .env. Without one, run-all prints the preflight list and stops before any stage —
            unless the setup stage is selected and stdin is a terminal: then setup's first-run
            wizard asks for the OpenShift login (see `bin/demo help first-run`).
            See `bin/demo preflight --stages …` — run-all validates exactly the selected stages
            (a selected docker stage counts: --strict does not stop on a local Marquez it will
            start), and again for the remaining ones after setup has filled .env
  EXAMPLES
    bin/demo run-all                          everything, from nothing
    bin/demo run-all --resume                 pick up where the last run stopped, redo nothing fresh
    bin/demo run-all --keep-data              keep uploaded + ingested data, redo the rest
    bin/demo run-all --from dbt               resume after upload/ingest were fine
    bin/demo run-all --rerun-ikc              redo the governance import and the catalog
    bin/demo run-all --resume --redo dbt      everything stale, plus dbt regardless
    bin/demo run-all --with docker --only docker,dbt
    bin/demo run-all --plan                   what would run, why, and how long it took before
    bin/demo run-all -i                       choose in a dialog
  DIALOG    Lists every stage with state, age and estimate. Failed, never-run and stale stages are
            pre-ticked; fresh ones are not. Type numbers to toggle (a = all, n = none, d = defaults,
            Enter = accept, q = cancel). For upload and ingest it first runs `<stage> --check`:
            unchanged data asks "keep (skip)?"; changed data is pre-selected. Then it asks about
            optional stages, whether to run preflight, prints the equivalent command line and
            the summed estimate, and asks "go?". Nothing runs on cancel.
  RESULT    A summary table (stage, status, start, duration, vs estimate, log pointer for a failure).
            Status: ok · ok-unchanged · skipped-flag · skipped-done · failed · not-run · warn.
            A failed stage stops the chain and prints the --from / --only / --resume commands.
            docker and reporting failures, and catalog exit 3/4, are `warn` and never stop the chain.
            Exit: 0 (also with warnings, and "--resume: nothing to do") · 1 a stage failed, or no stage
            selected · 2 unknown option or stage name · 75 lock held · 130/143/129 interrupted.
            Ctrl-C / TERM / HUP record the running stage as failed and exit 130 / 143 / 129.
            To stop a run from elsewhere, signal its process group (kill -TERM -<pid>): a TERM
            sent to the bin/demo pid alone is handled only once the running tool exits (bash).
  NOTES     Partial runs are not recorded as a full run. A `reset` invalidates what it wiped.
            `--resume` without a reset marker trusts only records inside --max-age.
            One run per checkout: a second mutating bin/demo command exits 75 (.state/demo.lock);
            `run-all -i` checks the lock before the dialog. While run-all runs, a separate
            `bin/demo docker up` waits for it too — use --with docker instead.
            The oc login happens only for setup (prepare_env.py) and upload; other stages use
            .state/kubeconfig.

EOF
  ;;
  menu) cat >&2 <<'EOF'
  USAGE     bin/demo menu          (also: bin/demo with no arguments, in a terminal)
  Numbered list of the common commands. Type a number to run it, `?N` for that command's help,
  a raw command (split on whitespace, no quoting) to run anything, 0/q/quit/Enter/EOF to quit.
  A non-zero exit code is shown, then Enter returns to the menu. Commands that take long show
  "(slow ~Xm)" once history exists. It never adds --yes; destructive commands still ask.
  The header shows the cluster host and the last result (read from logs/last-status.json),
  and a RUNNING line while another bin/demo command holds the run lock.
  The menu itself neither logs nor locks; each entry logs and locks like a direct call.
  First entries: run-all -i (guided) · run-all --resume · run-all --list · run-all.
  DEMO_UI=none disables it, like running without a terminal.

EOF
  ;;
  preflight) cat >&2 <<'EOF'
  USAGE     bin/demo preflight [options]      (read-only: every probe is a GET)

  OPTIONS
    --stages A,B       validate only what these stages need (default: setup,upload,ingest,dbt,governance,
                       catalog; docker, reporting and kafka are accepted, a selected docker stage only tells the
                       lineage check that Marquez will be started; any other name exits 2)
    --only SECTION     prereq | cpd | lineage | docker | plan | state | kafka
    --plan             prereq + lineage + services + run plan (what `run-all --list` prints)
    --strict           a configured lineage backend that is down becomes a failure — only when
                       dbt is in --stages; a local Marquez the docker stage will start is info
    --doctor           deeper read-only diagnosis (.env placeholders, connection JSON vs .env, CA cert, API key
                       token, container runtime) with the command that fixes each warning; prints warnings
                       only — its exit code is always 0
  CHECKS
    prereq    tools (curl, container runtime, oc), the Python setup builds .venv with (>= 3.10;
              an existing .venv must run >= 3.10 with pip — not preflight's own interpreter),
              Python packages in .venv, files and directories each stage needs, input data,
              .env keys — and which of them the `setup` stage will create when it is part of
              the run. Bootstrap keys: WXD_OPENSHIFT_API, WXD_OC_USER, WXD_OC_PASSWORD; a
              .env.example placeholder counts as unset. "setup input" lines block exactly when
              `bin/demo setup` would stop (the same rules as its input check).
    cpd       host reachable (a certificate problem says "TLS failure", not "unreachable"),
              API key authenticates, Presto engine present
    lineage   Marquez (local or remote) + Manta, probed like dbt does — for Manta that includes one
              authenticated read (GET /v2/catalogs with the API key): a rotated key shows as down
    docker    each compose service: running / completed / missing (docker or podman)
    kafka     the OPTIONAL Kafka add-on: containers, connectors, Schema Registry. Only with --only kafka,
              --stages kafka, or when a KAFKA_* key is in .env / `kafka up` ran; never with --plan; never blocks
    state     last result per stage from logs/run-history.jsonl; a RUNNING line (pid, stage, log) while
              another bin/demo command holds .state/demo.lock (the "last command" line is hidden then;
              a lock whose pid is gone is named as stale); the last lineage emit per backend from
              .state/lineage.json (a failed one is a warning with the re-emit command)
  EXIT      0 ready (warnings allowed) · 1 a required item is missing/failed · 2 unknown stage or option
  EXAMPLES
    bin/demo preflight --stages dbt,governance
    bin/demo preflight --only lineage --strict
    bin/demo preflight --doctor

EOF
  ;;
  status) cat >&2 <<'EOF'
  USAGE     bin/demo status [--section NAME[,NAME]] [--no-live] [--json] [--strict] [--timeout SECS] [--check-password]

  A read-only dashboard of what the chain REQUIRES against what EXISTS, ending in a GAP SUMMARY: what is
  missing or stale, in run-all stage order, each with the exact command that fixes it. Nothing is created,
  rotated or deleted; probes run in parallel with short timeouts (~5-10s live, hard stop --timeout).
  Safe to repeat. Secrets are never printed (the API key and tokens only travel in request headers).
  OPTIONS
    --section NAME[,NAME]   only these sections (below); several are comma-separated
    --no-live               local files only: no container, network or cluster call
    --json                  machine-readable result on stdout (verdict, exit_code, gaps, every item), no dashboard
    --strict                optional gaps (warnings) also make the exit code 1
    --timeout SECS          hard stop for the whole run, default 15; a section still running is reported as timed out
    --check-password        also try the CPD password login (POST authorize; creates a session token only)
    --require-runtime       the gate run-all runs first: exit 1 with the reason and the fix unless a container
                            runtime is installed, its daemon answers and compose exists (DEMO_CONTAINER_CLI forces one)
  SECTIONS
    runtime       container runtime (installed, daemon answering, compose) and the local Marquez / Metabase /
                  OpenMetadata containers with their published URLs, each probed over HTTP
    credentials   .env, WXD_API_KEY (WORKING / REJECTED / UNREACHABLE via one authenticated GET), bearer token
                  expiry (decoded locally), optional password login
    endpoints     CPD host, Presto route + engine, MinIO (/minio/health/live, https required), Marquez, Manta
                  (scanner-service + an authenticated read: a rejected key is down), reporting PostgreSQL via
                  `oc` (only when oc points at this cluster) — HTTP status + latency
    local         input data, seeds, upload manifest vs local files, ingest state, dbt project, CA bundle,
                  watsonx_data JSON vs .env, .venv packages, cpdctl
    ikc           governance CSVs + abbreviation file; the glossary on the cluster (published vs the CSVs, per
                  name); catalog, project, connection, DSD, MDI, MDE by their WXD_CPD_* names
    cluster       Iceberg schemas, tables vs the dbt models, raw row counts vs the local CSVs (read-only SELECT)
    state         last recorded result per stage (logs/run-history.jsonl) and how to redo it — not a live check;
                  the last lineage emit per backend (.state/lineage.json; a failed one is an optional dbt gap)
    kafka         the OPTIONAL Kafka add-on, one line each for containers, connectors, Schema Registry, topic and
                  landing row counts. Printed as "not in use" unless a KAFKA_* key is in .env or `kafka up` ran;
                  a stack that is not running is never a gap (only a connector that is up but failing is, optional)
  RUNNING   While another bin/demo command holds .state/demo.lock, a RUNNING line (command, pid, stage,
            start, `tail -f` of its log) prints first, above every section (`--json`: "running"), and the
            stage results below predate it.
  EXIT      0 no required gap (or only optional ones) · 1 a required gap (--strict: any gap)
            · 2 bad option or unknown --section.  --require-runtime: 0 runtime usable · 1 not
            Required = something the chain cannot run without; optional = local services, lineage backends,
            a stale token, a failed past run.
  EXAMPLES  bin/demo status                      everything
            bin/demo status --no-live            files only, offline
            bin/demo status --section credentials,endpoints
            bin/demo status --json | jq .gaps    for scripts
  Related: `preflight` (is the chain ready to START), `catalog --status` (CPD side in depth), `data status`.

EOF
  ;;
  setup) cat >&2 <<'EOF'
  USAGE     bin/demo setup [options]

  0  input check (~1 s, offline): Python >= 3.10, .env and its login keys (placeholders count
     as unset), `oc`, the Presto JSON or a way to build it — every gap listed at once with its
     fix, before anything is installed. The global option skips it:
     bin/demo --skip-preflight setup   (it goes BEFORE the command word)
  1  .venv: kept only when it runs Python >= 3.10 with pip (a missing pip is repaired with
     ensurepip); otherwise rebuilt with the newest python3.13 … python3.10 (pyenv first).
  2  pip install (skipped while requirements.txt is unchanged)
  3  cpdctl into bin/ (checked against a pinned SHA-256; a cpdctl already on PATH or a working
     bin/cpdctl is reused; nothing is written to /usr/local/bin — an old symlink there can be
     deleted; `bin/demo ingest` puts bin/ on PATH itself; IBM ships no linux/arm64 build)
  4/5 Excel / CSV → seeds
  6  .env from the cluster: oc login into .state/kubeconfig (never ~/.kube/config) →
     CPD host, CPD password, watsonx_data/*.json built from the API, certs/, engines, object
     store, API key + bearer token. An existing working API key is KEPT.
     No .env on a terminal: a wizard asks for the OpenShift URL, user and password first.
  Safe to repeat: .env is backed up (.env.backup.<ts>, newest 5 kept, only when content
  changed) and written atomically with mode 0600.
  OPTIONS   (bash-owned; anything else is passed to scripts/setup/prepare_env.py)
    --skip-pip                     skip pip install
    --reinstall                    pip install even if the requirements hash is unchanged
    --skip-cpdctl                  skip the cpdctl download
    --skip-convert                 skip the Excel/CSV → seeds conversion
    --only-env                     just the .env step (fast; needs an existing .venv)
    --no-docker-refresh            do not re-provision Metabase when .env stack keys changed
    --no-backup                    no .env backup (DEMO_NO_ENV_BACKUP=1 does the same)
  OPTIONS   (passed to scripts/setup/prepare_env.py)
    --no-oc-login                  no login: use .state/kubeconfig as it is (never ~/.kube/config)
    --no-oc                        no `oc` at all (needs the Presto JSON file + WXD_CPD_PASSWORD)
    --no-fetch-tokens              do not fetch API key / bearer token
    --rotate-api-key               mint a NEW key (invalidates other holders) — asks first
    --presto-json PATH · --spark-json PATH   the connection JSONs (default watsonx_data/…)
    --cpd-password-stdin           CPD password for this run from the first line of stdin (a
                                   terminal prompts without echo) — never in argv, e.g.
                                   printf '%s\n' "$PW" | bin/demo setup --cpd-password-stdin
    --cpd-password PW              the same, but visible to `ps` and shell history (it warns);
                                   prefer --cpd-password-stdin or WXD_CPD_PASSWORD in .env
    --oc-login · --fetch-tokens    the defaults, spelled out (undo --no-oc-login / --no-fetch-tokens)
    --dry-run · --overwrite · -v/--verbose · -y/--yes · --env-file FILE · --cert-file FILE
                                   (--dry-run checks .venv without repairing it and writes nothing)
  NEEDS     WXD_OPENSHIFT_API, WXD_OC_USER, WXD_OC_PASSWORD in .env (or the wizard), `oc`
            (see bin/demo help first-run). Optional: WXD_CPD_PASSWORD, WXD_OC_TOKEN,
            WXD_OPENSHIFT_CA (CA bundle for the API + OAuth route; else pinned on first contact
            in .state/ocp-ca.<host>.pem — a changed certificate is refused).
  WRITES    WXD_SPARK_DRY_RUN=true on a new .env (an existing `false` is kept, with a notice);
            WXD_DATASTAGE_PROJECT_NAME = WXD_CPD_PROJECT unless you set it.
            CPD object names (WXD_CPD_PROJECT/CATALOG/CONNECTION/DSD/MDI/MDE, WXD_CPD_PG_*) that
            .env does not set: a fresh .env (no WXD_INSTANCE_ID yet) derives <DEMO_NAME>-project,
            -catalog, -presto-con, -presto-dsd, -mdi, -mde, -reporting-pg-con, -reporting-pg-dsd;
            an older .env gets the names its objects already have (ibmas-dlh-medallion-*,
            ibmas-watsonx-data-presto-con/-dsd). A value bash would expand or split ($, `, \,
            blanks, #, ") is written single-quoted (one holding a ' is left as is, with a warning).
  EXIT      0 ok · 1 failed (the input check, or prepare_env) · 4 .env written but no working
            WXD_API_KEY was obtained (upload/ingest/dbt would fail later) · 75 another run holds the
            lock (nothing was done; `setup --dry-run` takes no lock)
  EXAMPLES  bin/demo setup --no-oc --no-fetch-tokens     rebuild only the venv (.env already filled)
            bin/demo setup --only-env --dry-run          what would change in .env, nothing written

EOF
  ;;
  env) cat >&2 <<'EOF'
  USAGE     bin/demo env [prepare_env.py options]      re-run the .env bootstrap, no service updates
            (--no-backup skips the .env.backup.<ts>; the write is atomic, mode 0600)
  Same step as setup's step 6 (oc login into .state/kubeconfig only); exit 4 = no working API key
  (75 = another bin/demo run holds the lock; `env --dry-run` takes no lock). Options are prepare_env.py's own — the
  "passed to scripts/setup/prepare_env.py" list on `bin/demo setup --help`; setup's bash-only
  flags (--skip-pip, --only-env, …) are refused here.
  SEE ALSO  setup · token · rotate

EOF
  ;;
  excel) cat >&2 <<'EOF'
  USAGE     bin/demo excel                              (takes no options)
  Converts data/input/excel/*.xlsx|xls to CSVs under data/input/csv/ with a normalised
  name (date prefix and "_generated" suffix stripped, CamelCase → snake_case). No Excel file is
  not an error (it says so and exits 0). `bin/demo setup` runs the same conversion in step 4.

EOF
  ;;
  data) cat >&2 <<'EOF'
  USAGE     bin/demo data status [--no-remote]       (`bin/demo data` alone is the same)
  Read-only; no log, no lock. Always exits 0 — what the two checks found is printed, not returned
  (use `upload --check` / `ingest --check` for exit 3). Shows the local CSV sizes, what .state/upload.json and .state/ingest.json recorded
  (with ages), then runs `upload --check` and `ingest --check` against MinIO and Presto.
  --no-remote skips those two checks and shows local and recorded data only.
  SEE ALSO  upload · ingest · run-all --keep-data

EOF
  ;;
  upload) cat >&2 <<'EOF'
  USAGE     bin/demo upload [--force] [--check] [--print-env] [--bucket NAME] [--prefix PREFIX]
            (defaults: $WXD_SPARK_ASSET_BUCKET / _PREFIX)
  Uploads data/input/csv/*.csv and the Spark app to the watsonx.data object store. A file is
  skipped when .state/upload.json matches its sha256 and size AND the remote object has the same
  size, so a wiped bucket re-uploads. A changed host/bucket/prefix counts as everything changed.
  OPTIONS
    --force            re-upload everything       (alias: --force-upload; env WXD_UPLOAD_FORCE=1)
    --check            plan only, write nothing.  Exit 0 = all current, 3 = something would upload
    --print-env        always print the WXD_SPARK_APPLICATION / WXD_SPARK_INPUT_BASE lines
                       (default: only when they differ from .env)
  NEEDS     WXD_OBJECT_STORE_* in .env (created by setup), at least one CSV in data/input/csv;
            `oc` only for a localhost endpoint's port-forward / secret read — logged in with the
            .env credentials (.state/kubeconfig)

EOF
  ;;
  ingest) cat >&2 <<'EOF'
  USAGE     bin/demo ingest [--wait] [--table T] [--parallel 1-4] [--status] [--batch ID]
                            [--interval S] [--timeout S] [--force] [--keep-data] [--check]
  Creates the raw Iceberg tables from the uploaded CSVs via cpdctl ingestion jobs. A table is
  skipped when it exists, its remote count(*) equals the CSV rows (header excluded) and
  .state/ingest.json holds the same CSV hash. If Presto cannot be reached the table is reloaded,
  never treated as missing. A DROP that fails aborts that attempt (never appends onto old rows);
  a submit or wait that timed out is not retried; --wait polls only accepted jobs, treats a job as
  gone only after 2 "not found" answers in a row, and gives up on a job after ~3 min of only
  "unknown" answers.
  OPTIONS
    --wait             after submitting (or with --status) poll until every job finishes
    --status           submit nothing, report the jobs of the batch given with --batch ID
    --batch ID         batch id to check (default: the current Unix time, env WXD_INGEST_BATCH_ID)
    --table T          only this table: raw_babtec_complaints, raw_opcua_component_states, raw_sap_operations,
                       raw_sap_production_orders
    --parallel N       jobs at once, 1-4 (default 2; 4 = all tables, contends for Spark executors)
    --interval S       seconds between polls with --wait (default 20)
    --timeout S        longest wait for all jobs (default 900)
    --force            DROP and reload every table      (env WXD_INGEST_FORCE=1)
    --keep-data        never DROP: skip existing tables, warn on a row-count mismatch,
                       load only missing ones. Conflicts with --force
    --check            plan only, via Presto; no cpdctl sync, no schema creation.
                       Exit 0 = current, 3 = would load
  EXAMPLES  bin/demo ingest --wait        wait for every job      bin/demo ingest --status   list jobs
            bin/demo ingest --check       is a reload needed?
  NEEDS     cpdctl (not for --check), a working API key, upload done

EOF
  ;;
  dbt) cat >&2 <<'EOF'
  USAGE     bin/demo dbt <dbt command and args>         (always through this wrapper, never bare dbt)
  After a successful `run` or `build` the wrapper emits OpenLineage events to every
  configured backend that is up and prints one `lineage: manta=… marquez=…` line
  (see: bin/demo help lineage). Undelivered lineage is a warning, not a failure.
  BEFORE    run, build, test, seed, snapshot and compile first probe that the CPD host answers (~8 s, fails
            with exit 1 when it does not); --skip-preflight / DEMO_SKIP_CPD_CHECK=1 skips the probe.
            run-all's dbt stage is `dbt run --threads 1` (more with --dbt-args).
  HELP      only `bin/demo dbt --help` shows this page; `bin/demo dbt run --help` is dbt's own.
  EXAMPLES
    bin/demo dbt debug · bin/demo dbt run --threads 1 · bin/demo dbt run --select silver+
    bin/demo dbt test · bin/demo dbt build --select bronze_babtec_complaints
  ENV       LINEAGE_STRICT=1   exit 1 when dbt succeeded but lineage was not delivered
            OM_AUTO_INGEST=1   also runs `dbt docs generate` and OpenMetadata Pass 2 afterwards
                               (keeps the run's run_results.json; skipped with a reason when
                               catalog.json was not refreshed)

EOF
  ;;
  spark) cat >&2 <<'EOF'
  USAGE     bin/demo spark submit [--submit] [--dry-run] [--validate-config] [--poll-interval S] [--poll-timeout S]
            bin/demo spark relay [--dry-run] [--use-case spark|kafka] [--since ISO] [--keep-dataset-names]
            bin/demo spark status <application-id>
            bin/demo spark monitor [start|stop|restart|status] [--port N] [--host H] [--no-open] [--check]
            bin/demo spark                        no subcommand: lists them (exit 0)
  OPTIONS   --poll-interval S  seconds between state polls after a real submit (default 15)
            --poll-timeout S   longest wait for a terminal state (default 1800)
            --validate-config  check the local Spark application path, print the payload, submit nothing
            Only a real submit (and the deprecated `spark upload`) takes the run lock and a normal log.
  Optional second path to the same medallion tables (gold must match dbt exactly).
  DRY RUN BY DEFAULT: `submit` prints the redacted payload. --submit really submits; so does
  WXD_SPARK_DRY_RUN=false typed on the command line. A `false` stored in .env alone does NOT
  submit (it warns). --submit with --dry-run/--validate-config is an error.
  NEEDS     for a real submit: WXD_SPARK_APPLICATIONS_ENDPOINT and WXD_INSTANCE_ID in .env (from
            bin/demo setup; the engine id is WXD_SPARK_ENGINE_ID or the endpoint's /spark_engines/<id>/
            segment) — there are no built-in engine defaults; without them it stops and names the
            variable. A dry run works on a blank system: it prints the payload with <unset: VAR>
            placeholders and a WARN.
  LINEAGE   The job sends to ONE backend, the OpenShift Marquez (the composite transport to Manta + Marquez
            delivered nothing in three runs). `spark relay` then copies that run's CAPTURED events to Manta,
            once each (.state/lineage-relay.json): job namespace -> watsonx.data-spark://<app>/<ns>, dataset
            names -> presto://host:port + catalog.schema.table like dbt. run-all spark|kafka does it after the
            job (a failure only warns). It skips itself when the job sends to Manta itself
            (OPENLINEAGE_SPARK_COMPOSITE=true | OPENLINEAGE_SPARK_PRIMARY=manta).
  MONITOR   A read-only local web UI (http://127.0.0.1:8791, WXD_SPARK_MONITOR_PORT) for the engine
            WXD_SPARK_ENGINE_ID: running / completed / failed counts, every application with its name,
            script and an inferred "what it does", and per application the conf (credentials redacted),
            jobs / stages / executors / SQL (Spark UI proxy, RUNNING applications only unless the history
            server is started) and the engine pods + logs (oc, private kubeconfig). Runs until Ctrl-C and
            takes no lock; it never stops or submits anything.
            --check   one pass against the engine, print the counts, exit (0 ok, 1 unreachable)
            --no-open do not open a browser (start always passes it)
            start | stop | restart | status   manage a BACKGROUND copy: pid in .state/spark-monitor.pid, log
            logs/spark-monitor.log; stop only ever signals a process that is this repo's server.py; status exits 3
            when it is not running. With no action word the monitor runs in the foreground until Ctrl-C.
            --no-open do not open the browser
  `spark upload` is deprecated: use bin/demo upload.

EOF
  ;;
  governance) cat >&2 <<'EOF'
  USAGE     bin/demo governance [options]
            bin/demo governance check       read-only: CSVs vs what is published in IKC
  Imports governance/ikc/*.csv (hand-edited, the source of truth) and publishes after each stage.
  STAGES    in order: categories → classifications → terms → data_classes → term_relationships
            (always ONE bulk request, whatever --mode says) → reference_data (optional, skipped: no
            CSV) → rules → reference values → data protection rules (held back while
            06_data_protection_rules.json is absent) → share categories → verify.
  PUBLISH GATE  after categories, classifications and terms the run waits until every artifact of the
            stage is PUBLISHED per the artifact API (poll 5 s, budget IKC_PUBLISH_WAIT_SECONDS, default
            300). Not confirmed → exit 1 BEFORE the next stage (also with --keep-going); re-run with
            --stage <name>. A category the API cannot list is "not confirmable", not missing.
  LINK CHECK  after data_classes every class is read back and its Classifications + Related Terms are
            compared with the CSV; a class with a gap is re-imported once and re-checked, still
            missing → stage failure. Classifications must be the FULL path
            (Manufacturing Lakehouse >> Data Governance >> Intern): a bare name is silently dropped.
  EXIT      0 ok · 1 failure, unpublished artifacts, gate stop, or verify mismatch · 130 Ctrl-C
  OPTIONS   (passed to scripts/governance/provision_ikc.py)
    --dry-run · --verify-only · --publish-only · --no-publish
    --drop | --drop-only [--drop-root NAME] [--drop-workers N]
                         delete the subtree (scoped by category id; asks; needs DELETE). The
                         read-back counts as clean only when search AND the artifact API agree;
                         otherwise exit 1 ("unverified"). --drop-root defaults to
                         DEMO_GOVERNANCE_ROOT, else the first top-level category of
                         governance/ikc/01_categories.csv (here "Manufacturing Lakehouse"); --drop-workers
                         defaults to 1 (reset uses 4)
    --keep-going · -y/--yes (alias --confirm-delete-all, skips the DELETE prompt)
    --stage NAME         categories|classifications|terms|data_classes|term_relationships|reference_data|rules
                         (repeatable; default: all in order) · --mode per-artifact|bulk (default per-artifact)
    --auth auto|token|api-key|password   auto (default) mints a token from WXD_CPD_PASSWORD, then tries
                         WXD_API_KEY, the stored bearer token last
    --env-file PATH · -v/--verbose (every HTTP status)
    --skip-dpr           do not create the data protection (masking) rules
    --dpr-native PATH    POST this pre-built native enforcement payload instead of the DSL transform
    --dpr-dump-existing PATH   write the instance's current data protection rules to PATH, then exit
    --no-share-categories      do not add ALLUSERS as viewer on each category [unverified endpoint]
    --save-api-key       deprecated, does nothing (use bin/demo setup --rotate-api-key)
  SCOPE     publishing, waiting and --verify-only's draft count touch only drafts under the
            governance root (DEMO_GOVERNANCE_ROOT / --drop-root), never another demo's drafts
  CHECK     bin/demo governance check [options of scripts/governance/check_ikc_sources.py]
    Read-only (scripts/governance/check_ikc_sources.py). Every CSV row must exist in CPD,
    be PUBLISHED and match: category path, description, tags, abbreviations,
    classifications, related terms, enabled flag, data-class value/column regex.
    Related Terms / Synonyms are symmetric in IKC: a reverse link on the cluster is fine, a MISSING own
    link is a difference ("missing related term X"), an extra no CSV row explains is a low-severity
    note that never changes the exit code. Type of / Part of compare the stated direction only. A
    missing classification link IS a difference. Exit 0 = the cluster matches the CSVs; exit 1 on any
    difference, with one line per difference.
  REDO      bin/demo run-all --rerun-ikc      governance + catalog in one go
  AFTER     a delete + recreate gives new artifact ids: run bin/demo catalog --run --recreate-enrichment
  NEEDS     01/02/03/04 CSVs (02b, 05 and 06 are optional), a working CPD login

EOF
  ;;
  catalog) cat >&2 <<'EOF'
  USAGE     bin/demo catalog [options]
  Connection → project → metadata import → enrichment → terms on columns (idempotent: it
  adopts objects by name). One project; one import + one enrichment per build path (dbt, Spark,
  Kafka), told apart by the schema prefix. A path whose schemas are not on the lakehouse (Kafka is
  optional) is skipped, not failed.
  OPTIONS   (passed to scripts/governance/provision_cpd_catalog.py)
    --run                          do it (default is to show the plan)
    --use-case dbt|spark|kafka|all only this build path (default all). Names: base WXD_CPD_MDI/MDE, per path
                                   WXD_CPD_MDI_DBT/_SPARK/_KAFKA and WXD_CPD_MDE_DBT/_SPARK/_KAFKA (default <base>-dbt|-spark|-kafka;
                                   the base names alone are never used as an object name). A named path must exist, else exit 1.
    --dry-run                      print every write, perform none
    --status                       what exists in CPD and how far it got
    --publish [--catalog NAME]     publish silver + gold to the governed catalog — ONE build path
                                   (--use-case, else dbt): the paths share table names and a publish
                                   overwrites same-named catalog assets
    --include-raw                  also import the raw schema — on a NEW metadata import only; an
                                   existing one whose scope differs is reported as drift, not changed
    --no-document                  skip pushing the dbt docs onto the assets
    --rerun-unenriched             run enrichment again for assets that have none
    --recreate-enrichment          rebuild the enrichment area (an enrichment whose category scope
                                   names no live category is recreated automatically). REQUIRED after
                                   governance terms/classes were deleted and re-created (reset, --drop):
                                   the assets keep the OLD artifact ids and are not re-resolved; a plain
                                   re-run only processes un-enriched assets
    --refresh-credentials          rewrite the stored connection credential (after a key rotation)
    --settings · --relationships   re-apply enrichment defaults only / run the deep key analysis only
    --no-deep-keys                 --run normally ends with the deep primary/foreign key analysis;
                                   this leaves it out (run-all does)
    --sampling-percent N           records the deep analysis samples, 0 = all (default 50)
    --skip-dsd · --dsd-only        leave the Presto DSD alone / create just the DSD and stop
    --auth auto|token|api-key|password   auto (default) mints a token from WXD_CPD_PASSWORD, then tries
                                   WXD_API_KEY, the stored bearer token last
    --strict                       exit 3 when an import/enrichment run was left unfinished,
                                   4 when the run (or a --dry-run) finished with problems
                                   (default: exit 0)
    --adopt-foreign                write into same-named objects without this demo's owner marker
                                   (default: a foreign project is refused, a foreign DSD or
                                   connection credential is left alone with a WARN)
    --mark-owned                   claim same-named objects that ARE this demo's but lack the marker
                                   (made by hand, via MCP, or before the marker existed): appends
                                   "[owner:<DEMO_NAME>]" to the project, catalog, platform connection
                                   and Presto DSD descriptions after a typed MINE (--yes skips; refused
                                   non-interactively without it), then reads each back; exit 1 if one
                                   is not marked (--dry-run prints the writes). From then on --drop
                                   and reset DELETE them.
                                   (Description PATCH contracts [unverified] — see the ikc-rest-api skill)
    --drop                         delete the CPD chain this demo owns, incl. the DataStage probe DSD
                                   (asks for DELETE) · -y/--yes
  OWNERSHIP Objects created here carry "[owner:<DEMO_NAME>]" in their description (older ones are
            recognised by the quoted DEMO_NAME). --drop deletes only those and lists same-named
            foreign ones as KEEP; a lookup answering 401/403/5xx stops the command instead of
            reading as "absent".
  RE-RUNS   An unfinished earlier import or enrichment run is waited on, never started twice.
            Import scope/connection drift, documentation failures and a glossary that is not
            published yet (enrichment skipped) are listed as problems at the end.
  TERMS     Terms reach columns through data classes (class-based) plus name, ML and rule methods; Gen AI term
            assignment is on by default, WXD_CPD_MDE_LLM_TERMS=false turns it off (needs the platform AI
            service; behaviour without it [unverified]). Its suggestions stay below the 0.9 assign threshold.
  DOCS      Descriptions come from 01-dbt/models/*/schema.yml; 03-kafka/catalog_docs.yml documents the
            Kafka-only objects (merge_state, _kafka_metadata).
  DURATION  about 44 min for three paths with --no-deep-keys (docs/reference/durations.md)
  EXAMPLES  bin/demo catalog --status · bin/demo catalog --run --no-deep-keys · bin/demo catalog --dsd-only
            bin/demo catalog --run --recreate-enrichment      after a governance reset/recreate

EOF
  ;;
  reporting-db) cat >&2 <<'EOF'
  USAGE     bin/demo reporting-db [options]
  Optional extra: the run-all stage `reporting` runs it with --enable-governance.
  PostgreSQL 18 in namespace cpd-postgres (plain Deployment, no operator; needs a cluster-admin
  `oc` login from .env), registered in CPD as a connection + DSD named like the Presto ones,
  cpadmin granted the reporting roles, and the connection registered as the IKC reporting data
  mart with a zone for the project and governed catalog. Every step is idempotent:
    - the deploy script runs every time: Secret, role password and both schemas are re-synced
      even when the pod is already running; a cpd-postgres namespace without the
      app.kubernetes.io/part-of=ibmas-lakehouse-demo label is refused
    - an existing registration whose zone misses the project or catalog is reset and registered
      again; if that register then fails, IKC reporting is OFF (the database keeps its data)
      until `bin/demo reporting-db --register-only` succeeds
  PASSWORD  WXD_REPORTING_PG_PASSWORD. Empty: a random one is generated, written to .env and synced
            into the database role and the CPD connection. Never the CPD admin password.
            Secrets never go on a command line.
  EXIT      a failed step is printed and the other steps still run. Without --strict bin/demo
            still exits 0; with --strict it exits non-zero (run-all passes it and records `warn`).
  OPTIONS   (passed to scripts/governance/provision_reporting_pg.py)
    --dry-run        print the writes instead of doing them (read-only: no run lock, no
                     last-status.json, no oc login; also with --drop)
    --skip-deploy    the database already exists (refused while no password is set)
    --skip-roles · --roles-only    leave cpadmin's roles alone / only grant them
    --skip-register  do not set up the IKC reporting data mart
    --register-only  only register the connection with the reporting service and start the sync
    --reset          reset the reporting registration first (after a FAILED sync)
    --strict         pass the failure on as the exit code (see EXIT)
    --drop [--yes]   tear it all down: reporting registration (only when it uses OUR connection),
                     connection (and its project reference), DSD, and the cpd-postgres namespace
                     (only with the part-of label). DELETE gate without --yes (-y); bin/demo reset runs it.
  NAMES     WXD_CPD_PG_CONNECTION · WXD_CPD_PG_DSD — a fresh .env gets <DEMO_NAME>-reporting-pg-con /
            -dsd from setup; unset: ibmas-reporting-postgres-con / -dsd.
            WXD_REPORTING_PG_ZONE_SCHEMA (default manufacturing)
  KEPT      --drop keeps the 'ibmas-demo-reporting' group and cpadmin's added roles on purpose and
            prints where to remove them (Administration > Access control)
  DOCS      docs/operations/reporting-database.md

EOF
  ;;
  mcp-check) cat >&2 <<'EOF'
  USAGE     bin/demo mcp-check [--fix] [--quiet]
  Shows which cluster each MCP server targets. `.env` wins; `--fix` syncs only the active
  server's credentials from .env and never repoints a host. --quiet prints only problems.
  Without --fix it is read-only (own log, no run lock). EXIT  0 unambiguous · 1 problems found.

EOF
  ;;
  features) cat >&2 <<'EOF'
  USAGE     bin/demo features [status|enable|disable] [--only semantic,otel,lineage] [--dry-run] [--yes] [--json] [--resend]
  What      the semantic layer, OpenTelemetry and IBM Manta Data lineage switches of the watsonx.data UI page Configurations, driven
            by the same REST calls the page makes. Host, instance id, engine, API key and cluster login come from
            .env: nothing is typed by hand.
              semantic  enable = POST /sal_integration with the Zen API key and the Presto engine from .env (what the
                        page asks for); disable = DELETE /sal_integration ("Remove registration"). A registration
                        after a removal fails once on a leftover hidden catalog; enable deletes exactly that
                        catalog (named in the failure, only if it is "SAL integration <instance>") and retries
              otel      enable = our small Prometheus in namespace lakehouse-otel + tool + metrics diagnostic; the
                        operator then restarts the Presto engine with a collector sidecar (minutes). Enable only
                        succeeds when the collector reports running AND fresh Presto series are in that Prometheus.
                        disable = diagnostic off, tool and our namespace removed (only if owner-labelled)
              lineage   disable/enable = PATCH /integrations/<id> state inactive|active (the "Disable" button);
                        enable also checks the scanner worker and repairs its queue; --resend sends dbt/Spark/Kafka
                        lineage again. Events and the graph stay either way.
  status    (default) ON / OFF / PENDING per switch; OpenTelemetry is ON only with fresh data in Prometheus.
            `--json` adds the detail (tools, collector, series, newest sample age, graph counts per use case)
  enable    switch on; idempotent. `build` is the old name.
  disable   asks you to type DISABLE (`--yes` skips; refused without a terminal otherwise). `revert` is the old name.
  --dry-run prints what would happen, changes nothing (no lock, no prompt)
  Verify in the UI: https://<WXD_CPD_HOST>/watsonx-data/#/configurations?instanceId=<WXD_INSTANCE_ID>
  State: .state/features.json. status and --dry-run take no run lock; enable/disable do.
  EXIT      0 ok · 1 a switch failed or aborted · 2 unknown feature.

EOF
  ;;
  ru-metric) cat >&2 <<'EOF'
  USAGE     bin/demo ru-metric [show|check|monitor] [--days N] [--json] [--out FILE] [--open] [--no-status-page] [--serve] [--port N]
            [--api URL --user U (--password-stdin|--token-stdin)]
  show      (default) checks first, then prints RU and VPC per service (with the bundled products that make
            each one up), the totals, and the Usage Metering Service series (MAU). Exit 1 if a check failed.
  check     only the availability check and the URLs the data is read from (what is missing, and what is
            expected there).
  monitor   the same data as one HTML page, .state/ru-metrics.html (--out FILE). Understand: Overview (guided
            story), Bundled parts (VPC -> RU, ceil(VPC x b / a), checked against the licence information),
            Stack (bundled vs supporting vs not counted, per licence, filled from the cluster), Integration /
            DataStage / Databand (why integration shows 0), Licence terms (the three LIs:
            supporting programs, restrictions, ratios). Evidence: Timeline, Every product (current / add-on /
            platform / history), UMS, Validation, Cluster (OCP, nodes, all installed product CRs, pods ILS
            skipped). Source: Manual commands (curl or httpie + jq, with the key step), Raw input (collapsible JSON
            tree), Sources + Connection, License Service page.
            --open shows it. 'Export PDF / JSON' on the page: PDF report, native API answers, support bundle.
            --api URL --user U --password-stdin|--token-stdin   read another cluster than .env's: one OAuth
                     login over verified TLS, only the token is kept (.state/ru-monitor.kubeconfig, 0600,
                     removed on exit); the secret comes from stdin, never from argv. With --serve the same
                     login is a Connection form on the page (127.0.0.1 only).
            --serve  instead of a file, serve it on http://127.0.0.1:PORT/ (default 8793, loopback only,
                     Host header checked) with a Refresh button that re-reads the cluster; Ctrl-C stops it.
  --days N  window of the peak search, 1-365 (default 30)    --json  the collected data instead of text
  SOURCES   IBM License Service (ns ibm-licensing, route ibm-licensing-service-instance): RU and VPC as the
            PEAK day of each product. IBM Usage Metering Service (ibmusagemetering in cpd-instance):
            adoption metrics and MAU, from ConfigMap ibm-usage-metering-events. MAU exists only for
            products that integrate with UMS; none does on this cluster today.
  HOW       `oc` against the private kubeconfig only. The ILS route has a self-signed certificate, so the
            API is queried inside the ILS pod over loopback (oc exec; the reader token goes in on stdin) -
            no TLS check is switched off. Read-only: no run lock, own log.
  NOTE      Each figure is a product's own peak day: the RU total is an upper bound, not one day's reading.
            WXD_LICENSING_NAMESPACE (default ibm-licensing) and WXD_OPENSHIFT_NAMESPACE override the namespaces.
  EXIT      0 all checks ok · 1 something missing (the output names it) · 2 bad option

EOF
  ;;
  docker) cat >&2 <<'EOF'
  USAGE     bin/demo docker [up|down|restart|pull|logs|ps|status|urls] [options] [compose args]
  Starts/stops the local Marquez (API :5020, UI :3002), Metabase (:3003) and OpenMetadata
  (:8595) stack with docker or podman compose. Needed only for LOCAL lineage / the BI demo.
  Every port is bound to 127.0.0.1 (no LAN access). .env is loaded first; a raw
  `docker compose -f docker/docker-compose.yml` call needs `--env-file .env`. Metabase gets no
  .env and mounts only certs/. Container probes give up after ~6 s (a wedged daemon).
  up        idempotent: if every long-running service is running and healthy, nothing is called;
            otherwise `up -d` starts only what is missing. When .env changed (fingerprint in
            .state/stack-env-fp), metabase, metabase-provision, openmetadata-server and
            om-ingestion are force-recreated.
    --no-wait · --wait SECS (default 60) · --pull · --recreate · --show-credentials · --show-urls
    --show-credentials PRINTS the login of every UI service (name, URL, username, password: Metabase from
    MB_SETUP_PASSWORD in .env, OpenMetadata and its Airflow admin/admin, Marquez/Elasticsearch/Kafka UIs "no
    login"). Terminal only (stdout): the run log holds stderr, so the password is never written to logs/.
    Also printed once on the first creation of a stack.
    --show-urls prints a table of every published endpoint (Marquez, Metabase, OpenMetadata, Airflow,
    Elasticsearch and the Kafka add-on incl. kafbat UI): URL, host port -> container port (read from the
    running containers, else the compose default), the in-network name:port and the HTTP status right now
    (3 s timeout). Alone (`up --show-urls`) it is read-only: starts nothing, no run lock, no runtime needed
    beyond the port lookup. With other flags it runs after the normal up. Other args go to compose.
    A NEW stack (no Metabase database volume, no MB_SETUP_PASSWORD in .env) gets a random
    Metabase admin password, written to .env as MB_SETUP_PASSWORD (backed up first, never
    printed); an existing Metabase keeps its own (admin12345 for older stacks).
    up/restart/pull stop with the reason when the runtime is down or has no `compose`.
  urls      read-only: same table as --show-urls; `urls --show-credentials` adds the logins. No lock.
  down      -v/--volumes and --rmi delete data/images: refused without --yes (or a typed DELETE
            on a terminal); DEMO_ASSUME_YES is not enough.
  restart [svc] · pull [svc]
  logs [svc]   follows the log (compose logs -f); ps | status   list the containers (read-only)
  No subcommand = up. up, down, restart, pull take the run lock; logs, ps, status do not.
  EXAMPLES  bin/demo docker up · bin/demo docker restart metabase · bin/demo docker logs marquez-api

EOF
  ;;
  kafka) cat >&2 <<'EOF'
  USAGE     bin/demo kafka <subcommand> [options]            (default: status)

  OPTIONAL add-on, NOT a run-all stage and never started by one. Streaming "shift-left" track next to
  the cpdctl ingest, with NO raw layer:  seed CSV -> Kafka topic (Avro, Schema Registry) -> Kafka Connect
  Iceberg sink -> iceberg_data.${WXD_KAFKA_SCHEMA}.bronze_<source>, written straight into the watsonx.data
  MDS Iceberg REST catalog (no register_table step; Presto sees a commit at once). The sink output IS the
  Kafka bronze layer. Default schema kafka_lh_02_bronze (WXD_KAFKA_SCHEMA; the common bronze_<source> table
  names, plus the _kafka_metadata column); entities sap_production_orders, sap_operations,
  babtec_complaints, component_state; topics mfg.raw.<entity>. The sink is append-only, so bronze can hold
  duplicates; the Spark merge de-duplicates on the way into silver. The stack is its own compose project
  (03-kafka/kafka-compose.yml, ports on 127.0.0.1) - `bin/demo docker` never touches it.

  SUBCOMMANDS
    up [--no-wait] [--wait SECS] [--pull]   start the stack (needs certs/cacerts.jks: 03-kafka/build_truststore.sh);
                                            waits for Schema Registry + Connect (default 300 s). Run lock.
    down [-v] [--rmi all|local] [--yes]     stop it. -v/--rmi delete the broker volume / images: typed DELETE or
                                            --yes (DEMO_ASSUME_YES is not enough). -v also removes
                                            .state/kafka.json, the produce manifest of the data it deletes.
    topics                                  create the four mfg.raw.* topics (idempotent). Run lock.
    produce [--entity E] [--limit N] [--dry-run] [--force]
                                            send the seed CSVs as Avro; unchanged files are skipped. --force
                                            duplicates rows (the sink is append-only). Run lock (not --dry-run).
    deploy [--dry-run]                      PUT the four sink connectors (idempotent). The sink authenticates
                                            with a non-expiring Basic header built from WXD_USER + WXD_API_KEY,
                                            so there is no token to refresh: re-run `deploy` after an API key
                                            rotation (bin/demo rotate). Run lock (not --dry-run).
    verify [--wait SECS] [--entity E] [--no-except] [--plan] [--json]
                                            read-only, through Presto: Kafka bronze tables vs the cpdctl raw tables -
                                            existence, column names/types, row counts, EXCEPT both ways.
                                            --wait polls for the sink's commit interval. Presto unreachable:
                                            a message and the plan, no traceback.
    status [--json] [--no-landing] [--no-live]
                                            containers, connector + task states, Schema Registry, topic and
                                            bronze row counts. Read-only; exit 0 with the stack down.
    lineage [--emit [--dry-run] [--entity E]]
                                            without --emit: why there are no captured Kafka lineage events.
                                            --emit: send ASSERTED OpenLineage events for the producer
                                            (csv -> topic) and the Iceberg sink (topic -> bronze), job
                                            namespace kafka_lh, to Manta / local Marquez / OpenShift Marquez
                                            (each only if it answers). Opt-in; run lock unless --dry-run.
    run [--dry-run] [--limit N] [--wait SECS] [--force]
                                            up -> topics -> produce -> deploy -> verify (verify waits
                                            $KAFKA_VERIFY_WAIT, default 300 s). Run lock; --dry-run prints
                                            each step's plan and takes none.
  EXIT      0 ok - 1 failed (also: verify could not reach Presto) - 2 unknown subcommand/option -
            3 verify: Kafka bronze not identical yet (work pending or differences) - 75 lock held.
  ENV       KAFKA_BOOTSTRAP_SERVERS (localhost:39092), SCHEMA_REGISTRY_URL (http://localhost:38081),
            KAFKA_CONNECT_URL (http://localhost:38083), WXD_KAFKA_SCHEMA, WXD_MDS_REST_URI,
            WXD_ICEBERG_WAREHOUSE. Any of the first four in .env (or `kafka up`) makes `status` and
            `preflight` show the add-on; otherwise it costs them nothing.
  LINEAGE   No hand-built OpenLineage events: the only ones this repo may send are the DataStage
            workaround's, and Kafka Connect has no OpenLineage integration of its own. The dbt track emits
            genuine events for what it runs; the Kafka silver/gold come from the Spark merge job.
  RESET     `bin/demo reset` lists the add-on in its inventory (behind the DELETE gate): it drops the
            known four bronze_* tables and the then-empty ${WXD_KAFKA_SCHEMA} schema through Presto (tables not
            ours are kept and named) and runs `kafka down -v`. A Presto DROP leaves the data files in
            MinIO (iceberg-bucket/<namespace>/<table>/): reset never touches MinIO.
  NEXT STEP the Spark MERGE from the Kafka bronze into silver/gold (not a kafka subcommand; dry run unless --submit):
            bin/demo spark submit --mode merge      reads kafka_lh_02_bronze, writes kafka_lh_03_silver|04_gold,
                                                    never the dbt or Spark schemas; bronze is never rewritten

  EXAMPLES  bin/demo kafka run --limit 500          small end-to-end smoke test
            bin/demo kafka run                      everything
            bin/demo kafka verify --wait 300        wait for the sink, then compare
            bin/demo kafka down                     stop, keep the data

EOF
  ;;
  om-ingest) cat >&2 <<'EOF'
  USAGE     bin/demo om-ingest       (no options)
  Pass 1 service register (every existing dbt / Spark / Kafka schema) → Pass 2 dbt ingest → Pass 3 BI lineage
  → Pass 4 container profiler + PII (background by default; OM_PROFILE_BACKGROUND=0 waits for it, =skip turns it off)
  → Pass 5 scripts/lineage/seed_om_all.py + seed_om_glossary.py: asks Presto which paths exist and
  fills descriptions, lineage (+ Kafka topics), table/column profiles, sample data, data quality test cases
  with results + a suite per path, column lineage, pipelines, owner team, certification, confidentiality tags,
  data products, domains per path, and mirrors the IKC glossary (terms, relations, column assignments).
  Details and gotchas: docs/lineage/openmetadata.md.
  Either seed script also runs alone: .venv/bin/python scripts/lineage/seed_om_all.py [--only a,b].
  NEEDS     the docker stack up (bin/demo docker up) and fresh dbt artifacts:
            run `bin/demo dbt docs generate` first (Pass 2 reads target/catalog.json). A missing
            manifest.json or catalog.json stops it before any container work; a catalog.json older than
            manifest.json warns. OpenMetadata must answer at OPENMETADATA_URL (default http://localhost:8595).
  Runs on docker or podman like bin/demo (CTR_BIN / DEMO_CONTAINER_CLI); rendered configs with
  secrets live in a private temp dir that is removed on exit.

EOF
  ;;
  metabase-repair) cat >&2 <<'EOF'
  USAGE     bin/demo metabase-repair     (no options)
  Fixes the Metabase Presto connection (API key sentinel) and restarts Metabase when the CA
  certificate is newer than the running container (rebuilds the JKS truststore).

EOF
  ;;
  datastage-demo) cat >&2 <<'EOF'
  USAGE     bin/demo datastage-demo [--build] [--drop [--yes]]
  Builds and runs a DataStage flow (bronze → silver summary table), verifies real data,
  refreshes the metadata import, then pushes a hand-built OpenLineage event to Manta for the
  combined graph (when OPENLINEAGE_MANTA_URL is set — the workaround path, bin/demo help lineage;
  the node is an "OpenLineage Job", not DataStage's own lineage).
  Re-running deletes and recreates only its own assets, by exact name (the flow, its job and
  the compiler's "<flow>.DataStage job").
  The wrapper always passes --create --run --verify to the flow script (it posts, compiles, runs
  and checks the target table through Presto), then your options.
  OPTIONS
    --build          also writes the flow JSON locally; --create does that anyway, so this changes
                     nothing here (it only matters for scripts/datastage/create_complaints_status_summary_flow.py)
    --drop           list and delete this demo's flow/job assets, then stop (nothing is built or run);
                     asks for a typed DELETE (refused non-interactively without --yes)
    --yes, -y        with --drop: skip the confirmation
  PROJECT   WXD_DATASTAGE_PROJECT_NAME, else WXD_CPD_PROJECT, else ibmas-dlh-medallion-project; the
            project must already exist on the cluster (catalog --run creates it)
  NEEDS     `bin/demo dbt run` and `bin/demo catalog --run` first

EOF
  ;;
  datastage-export) cat >&2 <<'EOF'
  USAGE     bin/demo datastage-export        download the live flow to flows/ (after editing in the UI)
            (takes no options; the flow must already exist in the project)

EOF
  ;;
  datastage-import) cat >&2 <<'EOF'
  USAGE     bin/demo datastage-import [--run]    re-deploy flows/; --run also compiles and runs it, and
                                                 pushes the hand-built lineage event (when OPENLINEAGE_MANTA_URL is set)

EOF
  ;;
  datastage-lineage) cat >&2 <<'EOF'
  USAGE     bin/demo datastage-lineage [--dry-run] [--dump]
  Re-pushes the hand-built OpenLineage event for the demo flow to Manta without re-running it
  (the workaround while the native scan fails on this build). --dump prints the event JSON.
  Exit 0 sent (or --dry-run) · 1 OPENLINEAGE_MANTA_URL unset or no Presto namespace · 2 Manta did not
  take it (rejected, or no TLS trust). The outcome is recorded in .state/lineage.json (datastage).
  NEEDS     OPENLINEAGE_MANTA_URL and WXD_HOST in .env

EOF
  ;;
  datastage-native-scan) cat >&2 <<'EOF'
  USAGE     bin/demo datastage-native-scan [--dry-run] [--status] [--force-recreate]
  Native DataStage → Manta lineage scan (connection + lineage metadata import + job run),
  independent of OpenLineage. --status lists existing scans; --force-recreate deletes and
  recreates the connection and import. Creates the '<DEMO_NAME> - DataStage Native Lineage
  Probe' DSD in the Platform assets catalog when it is missing (`catalog --drop` / reset
  delete it).
  KNOWN     on this CPD build the lineage import reaches WKC and fails with
            `getDatasourceDefinitionInfo() is null` (every connector type) — use
            datastage-lineage for the graph.

EOF
  ;;
  token) cat >&2 <<'EOF'
  USAGE     bin/demo token [--no-backup] [--allow-rotate] [--refresh-key [--yes]] [--env-file PATH]
            (--export is always passed: the token goes into .env)
  Refreshes WXD_SPARK_BEARER_TOKEN with the current WXD_API_KEY and checks the instance
  (zen-data service instance + its Presto engines). A rejected (401) or missing key STOPS with a
  hint and leaves .env alone — see bin/demo help rotation.
  OPTIONS
    --allow-rotate   on a rejected/missing key: password login and a NEW key into .env
    --refresh-key    mint a NEW key even though the current one works — asks first, refused
                     non-interactively without --yes (or DEMO_ASSUME_YES=1)
    --yes, -y        confirm --refresh-key
    --env-file PATH  the .env to read and write (default: the repo's)
    --no-backup      no .env backup before the first write (DEMO_NO_ENV_BACKUP=1 does the same)
  A new key breaks every other holder; afterwards run bin/demo catalog --refresh-credentials.

EOF
  ;;
  rotate) cat >&2 <<'EOF'
  USAGE     bin/demo rotate [--yes] [--dry-run] [--status-only] [--skip-metabase] [--skip-om] [--no-backup]
            see: bin/demo help rotation
  WARNING   mints a NEW API key when the current one is rejected or missing (it passes
            --allow-rotate to the token step, after its own confirmation); everything else holding
            the old one stops working (the CPD connection credential too: catalog --refresh-credentials).
  OPTIONS
    --yes, -y          skip the confirmation (also DEMO_ASSUME_YES=1, which run-all --yes sets);
                       non-interactive use without either is refused. Answering no exits 1
    --dry-run          print the R0–R4 plan, change nothing
    --status-only      the read-only status table only: no token fetch, no backup, no writes
    --skip-metabase    leave Metabase alone       --skip-om   leave OpenMetadata alone
    --no-backup        no .env backup (DEMO_NO_ENV_BACKUP=1 does the same)
  NOTES     Unknown options are an error. .env is backed up first. The OpenMetadata service name
            comes from docker/openmetadata/ingestion/metadata-ingestion.yaml (OM_SERVICE_NAME overrides).
            It ends with a read-only mcp-check; restart running MCP servers afterwards.

EOF
  ;;
  reset|delete-all) cat >&2 <<'EOF'
  USAGE     bin/demo reset [options]            (delete-all is the same command)
  DESTRUCTIVE. Prints "Will delete" / "Will keep" with real facts (cluster host, schemas,
  volumes, file counts, the .env backup name) and asks for the word DELETE ONCE; the old per-step
  y/N prompts are gone. --yes skips the prompt; non-interactive input without --yes is refused.
  If everything is kept it says so and exits 0 without asking.
  On a terminal with no selection flag (any of --keep-*, --skip-*, --soft, --yes, --confirm-delete-all;
  --dry-run and --wipe-venv do not count), a checklist comes first: dbt, spark, ikc, cpd, docker, local
  files and .env are ticked; upload and venv are not (venv is, with --wipe-venv). Cancel = nothing deleted.
  DELETES   (unless kept) dbt + Spark Iceberg schemas · the IKC governance subtree · the CPD
            catalog + project (data assets, MDI/MDE with jobs and runs, DataStage flows/jobs in
            it), the Presto connection + DSD, the DataStage probe DSD · the reporting PostgreSQL
            (registration, connection, DSD, cpd-postgres namespace) · Docker containers + volumes
            (all local lineage and metadata) · generated local files and .env (backed up,
            rewritten minimal). Only objects carrying this demo's owner marker are deleted.
  NEVER     MinIO objects (uploaded CSVs + Spark app), running Spark applications, Manta lineage,
            the 'ibmas-demo-reporting' group + cpadmin roles, a separate DataStage project —
            listed under "Not removed by reset" with how to remove each.
  KEEP      (nothing is deleted for what you keep)
    --keep-wxd             ONLY the dbt schemas ${WXD_SCHEMA}* (alias --skip-wxd) — NOT local-only:
                           Spark, IKC, CPD, reporting and Docker are still deleted
    --keep-spark · --keep-ikc · --keep-cpd · --keep-docker
                           (aliases --skip-spark · --skip-ikc · --skip-cpd · --skip-docker).
                           --keep-cpd also keeps the reporting PostgreSQL (registration, connection, DSD,
                           cpd-postgres namespace): there is no separate flag for it
    --keep-governance      --keep-ikc + --keep-cpd
    --keep-remote          --keep-wxd --keep-spark --keep-ikc --keep-cpd (Docker volumes still go)
    --keep-env             keep .env (a backup is still written)
    --keep-upload          keep 01-dbt/seeds/raw_*.csv, bin/cpdctl and .env (implies --keep-env)
    --keep-data            --keep-upload AND the ingested raw tables (${WXD_SCHEMA}_01_raw and
                           WXD_INGEST_SCHEMA); bronze/silver/gold and the rest are dropped.
                           Rebuild: bin/demo run-all --from setup --skip upload --skip ingest
    --keep-certs · --keep-target     keep certs/ · keep target/ and 01-dbt/logs/
    --soft                 --keep-env --keep-upload --keep-certs --keep-target:
                           wipes remote + docker and caches only
    --skip-local           keep every local file, including .env; cancels --wipe-venv
  LOCAL-ONLY  bin/demo reset --keep-remote --keep-docker   (nothing on the cluster, no volumes)
  OTHER
    --dry-run                 show the inventory and what would be removed, delete nothing
    --yes, -y · --confirm-delete-all   skip the DELETE prompt (the only thing that does; DEMO_ASSUME_YES
                                       is ignored)
    --wipe-venv               also remove .venv and .venv-intelligence (kept by default)
  VERIFY    After the drops it reads everything back (Iceberg schemas via a read-only SHOW SCHEMAS,
            CPD and IKC objects, the cpd-postgres namespace): CLEAN, LEFT <what> or UNKNOWN. LEFT or
            UNKNOWN (an answer other than 2xx/404, oc missing, …) ends the reset NOT clean, and a
            failed dbt schema drop is a warning that is not recorded as wiped. Same-named objects
            WITHOUT this demo's owner marker (another demo's — the drops keep them) are listed as
            "kept, not ours", not as leftovers.
  NOTE      --keep-cpd while IKC is dropped: the kept enrichment still names the old glossary;
            `bin/demo catalog --run` recreates it automatically once the glossary is back.
  TEMP      own leftovers in /tmp and $TMPDIR: OM recipes and JWTs, ol_manta_*.yaml (they carry
            the API key), and stale om-ingest.*/dbt-om.*/demo-oc.* work files older than 1 h.
  RECORDS   .env.backup.<ts> (mode 0600) is written before anything is deleted; if it cannot be,
            .env stays. A minimal .env (logins incl. WXD_OC_TOKEN/WXD_OPENSHIFT_CA, cluster, API
            key, schema and object names, the Metabase login) is rewritten with mode 0600 — run
            setup on it; do NOT copy .env.example over it. The pinned OpenShift CA in .state/ stays.
            .state/reset.json records what was kept and whether it is clean, so `run-all --resume`
            re-runs what was wiped.
  EXAMPLES  bin/demo reset --dry-run · bin/demo reset --soft · bin/demo reset --keep-remote --keep-docker
            bin/demo reset --keep-upload      then: bin/demo run-all --from setup --skip upload
            bin/demo reset --keep-data        then: bin/demo run-all --from setup --skip upload --skip ingest

EOF
  ;;
  lint) cat >&2 <<'EOF'
  USAGE     bin/demo lint       bash -n + shellcheck over bin/demo and scripts/cli/*.sh (what CI runs)
  Takes no options. Without shellcheck installed only the syntax check runs (and says so). EXIT 0 clean · 1 findings.

EOF
  ;;
  help) cat >&2 <<'EOF'
  USAGE     bin/demo help [command|topic]       topics: first-run rotation lineage logs options troubleshooting

EOF
  ;;
  esac
  printf '  Global options (--debug, --log, --no-log, …): bin/demo help options\n\n' >&2
}

# ---------------------------------------------------------------------------
# Argument validation — runs BEFORE anything is done
# ---------------------------------------------------------------------------
# Why: a mistyped flag must stop the command, not change what it does. Before
# this existed `bin/demo reset --dry-runn --yes` ignored the unknown flag and
# did the REAL wipe; `bin/demo setup --no-oc-logn` installed the venv and
# downloaded cpdctl and only then let Python reject the flag.
#
# How, per command (see _cmd_argspec):
#   none            takes no arguments at all
#   static:<flags>  bash-owned parser; <flags> lists them, `name=` takes a value
#   script:<path>   forwarded to a Python script — the allowed flags are read from
#                   that script's own `--help`, so this never drifts from argparse
#   free            forwarded verbatim to another tool (dbt, compose)
_cmd_argspec() {
  case "$1" in
    run-all)  echo "static:--yes -y --from= --until= --only= --redo= --skip= --with= --max-age= --dbt-args= --ingest-args= --upload-args= --catalog-args= --spark-args= --rerun-ikc --re-run-ikc --rerun-data --re-run-data --rerun-dbt --re-run-dbt --resume --skip-done --keep-data --force-upload --force-ingest --force-data --strict --no-preflight --skip-preflight --skip-cpd-check --list --list-stages --plan --dry-run --interactive -i --enable-governance --enable-docker" ;;
    reset|delete-all) echo "static:--dry-run --yes -y --confirm-delete-all --skip-wxd --skip-ikc --skip-cpd --wipe-venv --skip-spark --skip-docker --skip-local --keep-wxd --keep-spark --keep-ikc --keep-cpd --keep-docker --keep-governance --keep-remote --keep-env --keep-upload --keep-data --keep-certs --keep-target --soft" ;;
    rotate)           echo "static:--yes -y --dry-run --skip-metabase --skip-om --status-only --no-backup" ;;
    menu)             echo "none" ;;
    data)             echo "static:--no-remote" ;;
    lint|excel|om-ingest|metabase-repair|datastage-export) echo "none" ;;
    status)           echo "script:scripts/setup/status_dashboard.py" ;;
    datastage-demo)   echo "static:--build --drop --yes -y" ;;
    datastage-import) echo "static:--run" ;;
    setup)            echo "setup" ;;
    env)              echo "script:scripts/setup/prepare_env.py" ;;
    token)            echo "script:scripts/setup/get_token.py" ;;
    upload)           echo "script:scripts/data/upload_assets.py" ;;
    ingest)           echo "script:scripts/ingest/cpdctl_ingest.py" ;;
    governance)       echo "governance" ;;
    catalog)          echo "script:scripts/governance/provision_cpd_catalog.py" ;;
    reporting-db)     echo "script:scripts/governance/provision_reporting_pg.py" ;;
    preflight)        echo "script:scripts/setup/preflight.py" ;;
    mcp-check)        echo "script:scripts/setup/check_mcp_cluster.py" ;;
    ru-metric)        echo "script:scripts/ops/ru_metrics.py" ;;
    features)         echo "script:scripts/ops/features.py" ;;
    datastage-lineage)       echo "script:scripts/datastage/emit_datastage_lineage.py" ;;
    datastage-native-scan)   echo "script:scripts/datastage/manta_data_lineage_scan.py" ;;
    spark)  echo "spark" ;;
    docker) echo "docker" ;;
    kafka)  echo "kafka" ;;
    *)      echo "free" ;;
  esac
}

# flags a script accepts, from its argparse --help (one per line). Empty = could
# not be introspected (venv missing, script has no argparse, import error).
# `--help` imports the script, and a script that calls oc_env.use() at import time
# (provision_reporting_pg.py) would log in with oc and rewrite .state/kubeconfig just
# to print its usage. So the introspection runs with an OpenShift API that refuses at
# once (127.0.0.1:9, no proxy): oc_env gives up after one local connect and touches
# nothing. Nothing else runs under `--help`.
# argparse wraps its help at hyphens ("--cpd-password-" / "stdin"), and such a
# fragment would be accepted here and then prefix-matched by argparse to the real
# flag (`catalog --mark-` → --mark-owned). So the help is rendered unwrapped
# (COLUMNS) and any token still ending in "-" is dropped: no real flag ends that way.
# Only the usage block and the option lines ("  -y, --yes   help…", cut at the first
# double space) count: a flag named in help PROSE ("what `run-all --list` shows",
# "use bin/demo setup --rotate-api-key") is not this script's, and accepting it here
# would start logging and the lock before argparse refuses it.
_script_flags() {
  local py="${PYTHON}"
  [[ -x "${py}" ]] || py="$(command -v python3 || true)"
  [[ -n "${py}" && -f "${REPO_ROOT}/$1" ]] || return 0
  WXD_OPENSHIFT_API="https://127.0.0.1:9" WXD_OC_TOKEN="" HTTPS_PROXY="" https_proxy="" \
    ALL_PROXY="" all_proxy="" DEMO_NO_HISTORY=1 COLUMNS=10000 \
    "${py}" "${REPO_ROOT}/$1" --help 2>/dev/null </dev/null \
    | awk '/^usage:/ {u=1} u && /^[[:space:]]*$/ {u=0} u {print; next}
           /^  -/ {s=substr($0,3); sub(/  .*/,"",s); print s}' \
    | grep -oE -- '(^|[ ,\[|])--?[A-Za-z][A-Za-z0-9-]*' | tr -d ' ,[|' | grep -v -- '-$' | sort -u
}

_bad_arg() {
  # _bad_arg <command> <arg> <allowed...>  — stops with a did-you-mean
  local cmd="$1" bad="$2" a guess=""; shift 2
  for a in "$@"; do
    a="${a%=}"
    if [[ "${a}" == "${bad%%=*}"* || "${bad%%=*}" == "${a}"* \
       || "${a}" == *"${bad#--}"* || "${a:0:5}" == "${bad:0:5}" ]]; then guess+="${a} "; fi
  done
  echo "  [demo] ✗  ${cmd}: unknown option '${bad}'${guess:+ — did you mean: ${guess% }?}" >&2
  echo "  [demo]    nothing was run.  Options: bin/demo ${cmd} --help" >&2
  exit 2
}

# _check_flags <command> <allowed-flags...> -- <args...>
# Every dash-argument must be allowed. `flag=` entries consume the next argument
# (or accept --flag=value). Bare words are accepted only after a value flag.
_check_flags() {
  local cmd="$1"; shift
  local -a allowed=() args=()
  while [[ $# -gt 0 && "$1" != "--" ]]; do allowed+=("$1"); shift; done
  shift
  args=("$@")
  local i=0 a name expect_value=false f is_known
  for a in "${args[@]+"${args[@]}"}"; do
    if [[ "${expect_value}" == "true" ]]; then expect_value=false; continue; fi
    if [[ "${a}" == -* ]]; then
      name="${a%%=*}"
      is_known=false
      for f in "${allowed[@]}"; do
        if [[ "${f}" == "${name}" || "${f}" == "${name}=" ]]; then
          is_known=true
          [[ "${f}" == *= && "${a}" != *=* ]] && expect_value=true
          break
        fi
      done
      [[ "${is_known}" == "true" ]] || _bad_arg "${cmd}" "${a}" "${allowed[@]}"
    fi
    i=$((i + 1))
  done
  if [[ "${expect_value}" == "true" ]]; then
    echo "  [demo] ✗  ${cmd}: '${args[$((${#args[@]} - 1))]}' needs a value" >&2
    echo "  [demo]    nothing was run.  Options: bin/demo ${cmd} --help" >&2
    exit 2
  fi
}

# _validate_args <command> <args...> — exits 2 on the first bad option or stray word.
_validate_args() {
  local cmd="$1"; shift
  local spec kind rest
  spec="$(_cmd_argspec "${cmd}")"; kind="${spec%%:*}"; rest="${spec#*:}"
  local a
  case "${kind}" in
    none)
      [[ $# -eq 0 ]] || { echo "  [demo] ✗  ${cmd} takes no arguments — got: $*" >&2
                          echo "  [demo]    nothing was run.  Help: bin/demo ${cmd} --help" >&2; exit 2; }
      ;;
    static)
      # shellcheck disable=SC2086  # word-split the flag list on purpose
      _check_flags "${cmd}" ${rest} -- "$@"
      # a bare word is only valid as a flag's value — run-all/reset have no positionals
      local expect=false
      for a in "$@"; do
        if [[ "${expect}" == "true" ]]; then expect=false; continue; fi
        if [[ "${a}" == -* ]]; then
          # shellcheck disable=SC2086
          for f in ${rest}; do
            if [[ "${f}" == "${a%%=*}=" && "${a}" != *=* ]]; then expect=true; fi
          done
        elif [[ "${cmd}" == "data" && "${a}" == "status" ]]; then
          :  # the one subcommand of `data`
        elif [[ "${cmd}" == "run-all" && ( "${a}" == "dbt" || "${a}" == "spark" || "${a}" == "kafka" ) ]]; then
          :  # the use case: bin/demo run-all kafka
        else
          echo "  [demo] ✗  ${cmd}: unexpected argument '${a}'" >&2
          echo "  [demo]    nothing was run.  Help: bin/demo ${cmd} --help" >&2; exit 2
        fi
      done
      ;;
    script)
      local -a flags=()
      while IFS= read -r a; do if [[ -n "${a}" ]]; then flags+=("${a}"); fi; done < <(_script_flags "${rest}")
      # Could not introspect (no venv yet, no argparse): the script's own parser is the backstop.
      [[ ${#flags[@]} -gt 0 ]] || return 0
      # Values are unknowable from --help, so only dash-words are checked; every
      # declared flag may or may not take a value.
      for a in "$@"; do
        [[ "${a}" == -* ]] || continue
        local name="${a%%=*}" known=false f
        for f in "${flags[@]}" -h --help --export; do
          if [[ "${f}" == "${name}" ]]; then known=true; fi
        done
        [[ "${known}" == "true" ]] || _bad_arg "${cmd}" "${a}" "${flags[@]}"
      done
      ;;
    spark)
      local sub="${1:-}"
      case "${sub}" in
        submit|status|monitor|upload|relay|help|"") ;;
        *) echo "  [demo] ✗  spark: unknown subcommand '${sub}' (submit | relay | status <id> | monitor [start|stop|restart|status])" >&2; exit 2 ;;
      esac
      if [[ "${sub}" == "relay" ]]; then _check_flags "spark relay" --dry-run --use-case= --since= --keep-dataset-names -- "${@:2}"; fi
      if [[ "${sub}" == "submit" ]]; then _validate_script_args spark "scripts/spark/submit_job.py" "${@:2}"; fi
      ;;
    setup)
      # bash-owned flags first; whatever else is left must be a prepare_env.py flag
      local -a rest_args=()
      for a in "$@"; do
        case "${a}" in
          --skip-pip|--reinstall|--skip-cpdctl|--skip-convert|--only-env|--no-docker-refresh) ;;
          *) rest_args+=("${a}") ;;
        esac
      done
      _validate_script_args "${cmd}" "scripts/setup/prepare_env.py" "${rest_args[@]+"${rest_args[@]}"}"
      ;;
    docker)
      case "${1:-up}" in
        up|down|restart|pull|logs|ps|status|urls) ;;
        *) echo "  [demo] ✗  docker: unknown subcommand '$1' (up | down | restart | pull | logs | ps | urls)" >&2; exit 2 ;;
      esac
      ;;
    kafka)
      local ksub="${1:-status}"
      case "${ksub}" in
        up)      _check_flags "kafka up" --no-wait --wait= --pull -- "${@:2}" ;;
        down)    _check_flags "kafka down" -v --volumes --rmi= --remove-orphans --yes -y -- "${@:2}" ;;
        deploy)  _check_flags "kafka deploy" --dry-run -- "${@:2}" ;;
        run)     _check_flags "kafka run" --dry-run --limit= --wait= --force --yes -y -- "${@:2}" ;;
        lineage) _check_flags "kafka lineage" --emit --dry-run --entity= -- "${@:2}" ;;
        topics|help) _check_flags "kafka ${ksub}" -- "${@:2}" ;;
        produce) _validate_script_args "kafka produce" "03-kafka/csv_to_kafka.py" "${@:2}" ;;
        verify)  _validate_script_args "kafka verify" "03-kafka/verify_kafka_landing.py" "${@:2}" ;;
        status)  _validate_script_args "kafka status" "scripts/lib/kafka_probe.py" "${@:2}" ;;
        *) echo "  [demo] ✗  kafka: unknown subcommand '${ksub}' (up | down | topics | produce | deploy | verify | status | lineage | run)" >&2
           echo "  [demo]    nothing was run.  Options: bin/demo kafka --help" >&2
           exit 2 ;;
      esac
      ;;
    governance)
      # `governance check …` is check_ikc_sources.py; everything else provision_ikc.py
      if [[ "${1:-}" == "check" ]]; then
        _validate_script_args "${cmd} check" "scripts/governance/check_ikc_sources.py" "${@:2}"
      else
        _validate_script_args "${cmd}" "scripts/governance/provision_ikc.py" "$@"
      fi
      ;;
    free) ;;
  esac
}

_validate_script_args() {
  local cmd="$1" script="$2"; shift 2
  local -a flags=(); local a name f known
  while IFS= read -r a; do if [[ -n "${a}" ]]; then flags+=("${a}"); fi; done < <(_script_flags "${script}")
  [[ ${#flags[@]} -gt 0 ]] || return 0
  for a in "$@"; do
    [[ "${a}" == -* ]] || continue
    name="${a%%=*}"; known=false
    for f in "${flags[@]}" -h --help; do
      if [[ "${f}" == "${name}" ]]; then known=true; fi
    done
    [[ "${known}" == "true" ]] || _bad_arg "${cmd}" "${a}" "${flags[@]}"
  done
}
