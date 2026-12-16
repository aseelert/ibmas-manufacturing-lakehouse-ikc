# Command Reference

This page is the full reference of every `bin/demo` command with its options, plus the order of commands for a complete run from scratch, including a full wipe. It is for readers who know what they want to do and need the exact command. For a guided walk with example output, read the [Quick start](../quickstart.md) or the [full clean run](../operations/clean-run.md) first.

The settings used on this page live in `.env`; the complete file is in the [Full .env example](../configure.md#full-env-example).

For the narrative version with example output per step, see
[Full Clean Run](../operations/clean-run.md).

---

## Step 0 — before anything else

!!! danger "Back up `.env` first"
    `bin/demo reset` replaces `.env` with a minimal one (logins, cluster, API key,
    schema and object names). It writes its own `.env.backup.<timestamp>` (mode 0600)
    first, but take your own copy too — that file is the only place the API key,
    the CPD password and the [MinIO](https://min.io/docs/minio/linux/index.html) secrets exist.

```bash
cp .env ~/env-backup-$(date +%F-%H%M)
grep -cE '^WXD_API_KEY=|^WXD_CPD_PASSWORD=|^WXD_OBJECT_STORE_(ACCESS|SECRET)_KEY=' ~/env-backup-*
```

The second line must print `4`. If it prints less, stop — the backup is
incomplete and a reset would lose credentials that cannot be regenerated without
a real `WXD_OC_PASSWORD`.

---

## Before you run — `preflight`, `status`, and how options are checked

```bash
bin/demo preflight                       # read-only: is everything the chain needs there?
bin/demo preflight --stages dbt,catalog  # only what those stages need
bin/demo run-all --list                  # stages + where lineage goes + what is missing; runs nothing
bin/demo status                          # live dashboard: required vs existing, ends in a gap summary + exit code
bin/demo run-all --plan                  # the same plan table: state, age, estimate, action per stage
bin/demo run-all -i                      # guided dialog: tick the stages, skip the rest
bin/demo menu                            # numbered menu of the common commands
```

`preflight` checks, without changing anything: tools (the Python `.venv` runs or
that setup would build it with — **≥ 3.10**, not preflight's own interpreter; `curl`,
`awk`, `tar`; optional `perl`, `oc`, `shellcheck`), the container runtime
(**docker incl. OrbStack, or podman** — `DEMO_CONTAINER_CLI=docker|podman` forces
one), the Python packages in `.venv` against `requirements.txt`, the files and
input data each stage needs, the `.env` keys, CPD reachability + API key +
Presto engine, the lineage backends, and each compose service. When the `setup`
stage is part of the run, things it creates (`.venv`, [cpdctl](https://github.com/IBM/cpdctl), certs, derived
`.env` keys) show as *will be created by the setup stage* instead of blocking, so
a first run on an empty checkout can pass — but every input `setup` itself cannot
create (the three [OpenShift](https://docs.redhat.com/en/documentation/openshift_container_platform) keys, `oc`, Python ≥ 3.10) blocks, by the same rules as
setup's own input check; a `.env.example` placeholder counts as unset. A certificate
problem is reported as "TLS failure", not "unreachable". Exit code 1 = a required item
is missing, 2 = an unknown `--stages` name or option (`--stages` takes the six checked stages
`setup,upload,ingest,dbt,governance,catalog`, and also `docker` and `reporting`, for which nothing is
probed — a selected `docker` only tells the lineage check that [Marquez](https://marquezproject.ai/docs/quickstart) will be started); `--strict`
also fails when a *configured* lineage backend is down and `dbt` is in the run (a local Marquez the
`docker` stage will start is only info). `--doctor` prints warnings with the command that fixes each
and always exits 0.

**Where lineage goes** is printed before anything runs. [dbt](https://docs.getdbt.com/) emits to every
backend that is configured **and** passes its check, independently and one after
the other ([Manta](https://www.ibm.com/docs/en/manta-data-lineage), then Marquez): `OPENLINEAGE_MANTA_URL` → Manta (reachable, API key
accepted, Presto DSD present), `OPENLINEAGE_URL` → Marquez (`localhost` = local Docker
stack, anything else = remote). Both up → both receive events. The result is one
`lineage: manta=… marquez=…` line and `.state/lineage.json`. See `bin/demo help lineage`.

**Every option is validated before anything runs.** A mistyped flag stops the
command (exit 2, "nothing was run", with a did-you-mean) instead of changing what
it does. Bash-owned commands (`run-all`, `reset`, …) use a fixed list; commands
forwarded to a Python script read the allowed flags from that script's own
`--help`; `dbt` and extra `docker` arguments are passed straight to those tools.

**Help is built in:** `bin/demo help`, `bin/demo <command> --help`, and
`bin/demo help first-run|rotation|lineage|logs|options|troubleshooting`. All
usage text lives in `scripts/cli/help.sh`.

### Global options (before the command)

| Option | Effect |
|---|---|
| `--debug` | `DEMO_DEBUG=1` for every helper, plus a timestamped shell trace in `logs/<log>.trace` (bash ≥ 4.1; on macOS `/bin/bash` 3.2 it goes to stderr) |
| `--log FILE` (`--log=FILE`) / `--no-log` | choose or disable the run log |
| `--no-timestamps`, `--no-color`, `--ascii` | output formatting (`DEMO_TIMESTAMPS=elapsed` adds `+MM:SS` since the run started) |
| `--skip-preflight` | skip the container-runtime gate, the preflight table, the CPD reachability probe and setup's input check (`DEMO_SKIP_PREFLIGHT=1`; `DEMO_SKIP_CPD_CHECK=1` skips only the probe) |

### Run log and status file

Every command except `status`, `preflight`, `lint`, `menu`, `data status` and the
read-only `run-all` plan flags (`--list`, `--plan`, `--dry-run`, `--list-stages`) writes **stderr** to
`logs/demo-<YYYYmmdd-HHMMSS>-<command>.log` — colours stripped, secrets masked by key
(`*_KEY`, `*_TOKEN`, `*_PASSWORD`, `*_SECRET`, JSON fields, Bearer/ZenApiKey headers) and by
value (the secret values in `.env`), values after `--*password*`/`--*token*`/`--*secret*`/
`--*api-key*` flags redacted (stdout is never logged, it carries data such as
`token --export`). `logs/` is 0700 and its files 0600; the `--debug` trace goes through the
same mask. `logs/latest.log` points at the newest log and
`logs/last-status.json` records `{command, args, exit_code, seconds, started,
finished, log, debug, stage, stages_done}`. Per-stage timings go to `logs/run-history.jsonl`, which
`status` and run-all's duration estimate read. `DEMO_LOG=FILE` (or `--log FILE`) picks the
log file; relative paths are made absolute.

**Read-only forms** — `--check`, `--status`, `--dry-run` (including `reporting-db --dry-run`,
also with `--drop`), `--verify-only`, `governance check`, `mcp-check` without `--fix`,
`dbt --help`, `dbt docs serve`, `docker ps|logs|status`, a `spark submit` dry run, `spark monitor`
(a read-only web UI, runs until Ctrl-C) — keep their
own log but write `logs/last-readonly.json`, never repoint `logs/latest.log`, never overwrite
`logs/last-status.json`, add no run history and take no run lock: looking at a failure does
not hide it.

**`.env` permissions.** `.env` holds the OpenShift password and the API key. Whenever
`bin/demo` reads it (every command except `help`) and finds group or other permission bits,
it sets it to mode `0600` and says so once. Setup, `env` and `reset` write it `0600` from the
start; create a new one with `cp .env.example .env && chmod 600 .env`.

### Run lock, interrupts and exit codes

Commands that change the checkout, `.env` or the cluster (`run-all`, `reset`, `delete-all`,
`setup`, `env`, `upload`, `ingest`, `dbt`, `governance`, `catalog`, `reporting-db`, `docker`,
`spark`, `rotate`) take `.state/demo.lock` — `spark` only for a real submit or the deprecated `spark upload`;
`docker ps|logs|status|urls`, `docker up --show-urls` (alone) and every `--check`/`--status`/`--dry-run` form below never lock. Not locked at all:
`status`, `preflight`, `lint`, `menu`, `data`, `token`, `excel`, `mcp-check`, `ru-metric`, `features` (`status` / `--dry-run` only), `om-ingest`,
`metabase-repair` and `datastage-*`. A second one exits **75** (`EX_TEMPFAIL`, "try again
later") naming the holder's pid, start time and stage, and writes no log. A lock whose pid is
gone is taken over with a warning; the takeover is itself guarded, so two processes can never
both take it. Read-only forms never lock. `run-all -i` checks the lock before the dialog starts.
While `run-all` runs, a separate `bin/demo docker up` is refused too — use `run-all --with
docker`. The menu header, `bin/demo status` and `preflight --only state` show a `RUNNING` line
while the lock is held.

| Exit | Meaning |
|---|---|
| 0 | ok |
| 1 | failed |
| 2 | unknown command, bad option or `run-all` stage name — nothing was run (`bin/demo help <unknown>` is the one exception: exit 1). `status` also answers 2 for an unknown `--section`, `preflight` for an unknown `--stages` name |
| 3 | `upload --check` / `ingest --check` would do something; `catalog --strict` left a job running |
| 4 | `setup` / `env` wrote `.env` but got no working API key; `catalog --strict` finished with problems (a `--dry-run` that collected problems too) |
| 75 | another `bin/demo` command holds the run lock — nothing was run; try again later. Never 4: that already means "no API key" (setup) or "finished with problems" (catalog), and a wrapper must tell "busy" from "broken" |
| 130 / 143 / 129 | interrupted by Ctrl-C / TERM / HUP — run-all records the running stage as failed and prints the resume command |

### `oc` — always the `.env` login

Every `oc` call uses `.state/kubeconfig`, logged in with `WXD_OPENSHIFT_API` +
`WXD_OC_USER`/`WXD_OC_PASSWORD` (or `WXD_OC_TOKEN`) through the OpenShift OAuth flow over
verified TLS — never `~/.kube/config` or your current context. The OpenShift CA is
`WXD_OPENSHIFT_CA`, else pinned on first contact in `.state/ocp-ca.<api-host>.pem`; a
changed certificate is refused until that file is deleted. Only `setup`, `env`, `upload`,
`reset`, `delete-all`, `datastage-*` and `reporting-db` (its script logs in when it needs `oc`; never
under `--dry-run`) log in — and `run-all` when the setup or upload stage runs; everything else reuses
the file without a network call.

---

## The full sequence

| # | Command | What it does |
|---|---|---|
| 1 | `bin/demo reset --dry-run` | Preview the wipe. Deletes nothing |
| 2 | `bin/demo reset --yes` | Wipe: 8 schemas, IKC subtree, CPD chain, reporting PostgreSQL, 7 Docker volumes, `certs`, seeds; `.env` rewritten minimal (`.venv` kept unless `--wipe-venv`) |
| 3 | `cp .env.backup.<ts> .env` | Restore the full `.env` — see the note below |
| 4 | `bin/demo setup --no-oc --no-fetch-tokens` | venv, packages, cpdctl, seeds, CA cert |
| 5 | `bin/demo dbt debug` | **Gate** — must pass before continuing |
| 6 | `bin/demo docker up` | Marquez + Metabase + OpenMetadata (9 containers) |
| 7 | `bin/demo upload` | Seeds + Spark app → MinIO |
| 8 | `bin/demo ingest --wait` | 4 cpdctl jobs → `dbt_lh_01_raw` — **10–30 min** |
| 9 | `bin/demo dbt run` | 12 models → bronze / silver / gold |
| 10 | `bin/demo dbt test` | 87 tests — expect `PASS=86 WARN=1 ERROR=0` |
| 11 | `bin/demo governance` | IKC categories → classifications → terms → data classes → term relationships → rules |
| 12 | `bin/demo spark submit --submit` | Spark medallion (optional; without `--submit` a dry run) |
| 13 | `bin/demo dbt docs generate` | Writes `catalog.json` — **required before 14** |
| 14 | `bin/demo om-ingest` | 4 OpenMetadata ingestion passes |

**50–75 minutes total.** Steps 11, 12 and 13–14 are independent once step 10
passes. Step 8 dominates the runtime — start it first if you are timeboxed.

!!! note "When step 3 is needed"
    Reset rewrites a minimal `.env` keeping the OpenShift and CPD logins, the API key and
    the object names, so `bin/demo setup` (or `run-all --from setup`) can always run on it —
    do **not** copy `.env.example` over it. Setup rediscovers the rest through the oc login,
    which needs a **real** password. Only while `WXD_OC_PASSWORD` is still
    `replace-with-kubeadmin-password`, restore the full backup and use `--no-oc` instead.

---

## Commands and their options

### `reset`

Wipes the demo. Backs `.env` up first, then rewrites a minimal one so setup can
still run. Every part can be kept.

| Option | Meaning |
|---|---|
| `--dry-run` | Preview everything; delete nothing |
| `--yes`, `-y` / `--confirm-delete-all` | Skip the `DELETE` prompt — the only thing that does; `DEMO_ASSUME_YES` (set by `run-all --yes`) is not consulted |
| `--keep-wxd` (`--skip-wxd`) | Keep **only** the dbt schemas `${WXD_SCHEMA}*` — not a local-only reset |
| `--keep-spark`, `--keep-ikc`, `--keep-cpd`, `--keep-docker` (aliases `--skip-*`) | Keep that part. `--keep-cpd` also keeps the reporting PostgreSQL (registration, connection, DSD, `cpd-postgres` namespace) — it has no flag of its own |
| `--keep-governance` | `--keep-ikc` + `--keep-cpd` |
| `--keep-remote` | `--keep-wxd --keep-spark --keep-ikc --keep-cpd` (Docker volumes still go; add `--keep-docker` for a **local-only** reset) |
| `--keep-env` | Keep `.env` (the backup is still written) |
| `--keep-upload` | Keep `01-dbt/seeds/raw_*.csv`, `bin/cpdctl` and `.env` (implies `--keep-env`) |
| `--keep-data` | `--keep-upload` **and** the ingested raw tables (`${WXD_SCHEMA}_raw`, `WXD_INGEST_SCHEMA`); bronze/silver/gold and the rest are dropped. Rebuild with `run-all --from setup --skip upload --skip ingest` |
| `--keep-certs`, `--keep-target` | Keep `certs/` / `target/` and `01-dbt/logs/` |
| `--soft` | `--keep-env --keep-upload --keep-certs --keep-target`: wipes remote and docker and caches only |
| `--skip-local` | Keep every local file, including `.env`; cancels `--wipe-venv` |
| `--wipe-venv` | Also remove `.venv` and `.venv-intelligence` |

!!! danger "It asks once, and it asks properly"
    The run prints "Will delete" and "Will keep" with real facts (cluster hostname,
    schemas, volumes, file counts, the `.env` backup name) and waits for the word
    **`DELETE`** once. `y`, `yes` and `delete` all abort. Piped input with no `--yes`
    is refused. If everything is kept it says so and exits 0. On a terminal with no selection
    flag (any `--keep-*`, `--skip-*`, `--soft`, `--yes`, `--confirm-delete-all`; `--dry-run` and
    `--wipe-venv` do not count) a checklist comes first (cancel = nothing deleted): dbt, spark, ikc,
    cpd, docker, local files and `.env` are ticked; upload and venv are not (venv is, with
    `--wipe-venv`). The IKC drop runs `IKC_DROP_WORKERS` parallel deletes (default 4).

**What it removes** (unless kept)

| Target | Detail |
|---|---|
| watsonx.data | 12 schemas — `dbt_lh_`, `spark_lh_`, `kafka_lh_` × `01_raw`, `02_bronze`, `03_silver`, `04_gold` |
| IKC | the governance artifacts under the governance root — `DEMO_GOVERNANCE_ROOT`, else the first top-level category of `governance/ikc/01_categories.csv` (here `Manufacturing Lakehouse`) |
| CPD | the catalog and project with everything they own (data assets, MDI/MDE with jobs and runs, DataStage flows/jobs), the Presto platform connection + DSD, and the DataStage probe DSD `<DEMO_NAME> - DataStage Native Lineage Probe` (`catalog --drop`) — only objects that carry this demo's owner marker |
| Reporting | the IKC reporting registration (when it uses our connection), the PostgreSQL connection + DSD, the `cpd-postgres` namespace (pod, PVC, Secret) |
| Docker | 7 named volumes, so Marquez lineage, Metabase dashboards and the OM catalog go too |
| Local | `.venv/` (only with `--wipe-venv`), `certs/`, `target/`, `01-dbt/logs/`, the generated seeds, `.env` (rewritten minimal), `.user.yml`, caches |
| Temp files | your own (owner-checked) leftovers in `/tmp` and `$TMPDIR`: OpenMetadata recipes and JWTs, `ol_manta_*.yaml` (they carry the API key), `/tmp/*-ingestion-presub.yaml` / `-rendered.yaml`, and `om-ingest.*` / `dbt-om.*` / `demo-oc.*` work files older than one hour |

**Never removed** (listed as "Not removed by reset", each with how to remove it): the MinIO
objects under `s3://$WXD_SPARK_ASSET_BUCKET/$WXD_SPARK_ASSET_PREFIX/` (uploaded CSVs + [Spark](https://spark.apache.org/docs/latest/)
app), running Spark applications (stop them first — they can recreate the Spark schemas),
Manta lineage, the `ibmas-demo-reporting` group and the CPD admin user's added roles, and a DataStage
project other than `WXD_CPD_PROJECT` (its flows go with `datastage-demo --drop`).

**Note when [IKC](https://www.ibm.com/docs/en/software-hub/5.3.x?topic=services-knowledge-catalog) is dropped but CPD is kept** (`--keep-cpd`): the kept metadata enrichment
still names the deleted glossary. Nothing is lost — after `bin/demo governance` re-imports the
glossary, `bin/demo catalog --run` sees a category scope that names no live category and
recreates the enrichment. The inventory and the summary print this as a `Note:`.

**Verify.** After the drops reset reads everything back: the [Iceberg](https://iceberg.apache.org/docs/latest/) schemas through a
read-only `SHOW SCHEMAS` (against exactly the list it was asked to drop), the CPD and IKC
objects and the `cpd-postgres` namespace. The verdict is `CLEAN`, `LEFT <what>` or
`UNKNOWN <what>` (any answer other than 2xx/404, `oc` missing, …). Anything but `CLEAN`
ends the reset as **NOT clean** (`.state/reset.json` `clean=false`). A failed dbt schema
drop is a warning with a re-run hint and is not recorded as wiped. Same-named objects
**without** this demo's owner marker — another demo's, which the drops keep, including a
`cpd-postgres` namespace without the `app.kubernetes.io/part-of=ibmas-lakehouse-demo` label —
are appended as `; kept, not ours: …` and do not make the reset unclean; a `; note: …` suffix
is informational too.

**Records.** The `.env` backup is `.env.backup.<ts>` (mode 0600), written before anything is
deleted; if it cannot be written, `.env` stays. The rewritten `.env` is 0600 too (written under
`umask 077`) and carries the logins (`WXD_OPENSHIFT_API`, `WXD_OC_USER`/`_PASSWORD`,
`WXD_OC_TOKEN`, `WXD_OPENSHIFT_CA`, the CPD login), the cluster, the API key, the object store,
the schema and CPD object names (`WXD_CPD_*`, `WXD_CPD_PG_*`, `WXD_REPORTING_PG_*`,
`DEMO_NAME`, `DEMO_GOVERNANCE_ROOT`) and the [Metabase](https://www.metabase.com/docs/latest/) login (`MB_SETUP_EMAIL`,
`MB_SETUP_PASSWORD`) — no longer the legacy `WXD_OPENSHIFT_CONTEXT`. The pinned OpenShift
CA in `.state/` stays.
`.state/reset.json` records what was kept and whether the result is clean, and
`run-all --resume` uses it. The summary ends with the rebuild command, for example
`bin/demo run-all --from setup --skip upload`.

**Kept:** `data/input/`, `watsonx_data/*.json`, `governance/`, all source code.

### `run-all`

`bin/demo run-all [dbt|spark|kafka] [options]` — one word picks the medallion engine (default `dbt`);
only that path runs. The ten stages, in order: `setup → docker → upload → ingest → dbt → spark →
kafka → governance → catalog → reporting`. **On by default: setup, upload, ingest, dbt.** The rest is
off: `spark` and `kafka` run for their use case, `governance`, `catalog` and `reporting` come with
`--enable-governance`, `docker` with `--enable-docker[=metabase,marquez,openmetadata]`. `reporting`
deploys [PostgreSQL](https://www.postgresql.org/docs/18/) into the cluster (namespace `cpd-postgres`, needs a cluster-admin `oc` login) and
registers it in CPD and IKC reporting; it never stops the run (a failure is `warn`, which `--resume`
retries). Before every run a card lists the options given, the stages left out (with the reason), the
inputs and the lineage targets. What each stage runs:

| Stage | Runs |
|---|---|
| `setup` | `bin/demo setup`, with `--no-oc-login` when `.env` already has `WXD_CPD_HOST` and `WXD_API_KEY` (no second OpenShift login) |
| `docker` | `bin/demo docker up` — no container runtime or a failure is `warn` |
| `upload` | `bin/demo upload` (`--force` with `--force-upload`/`--force-data`/`--rerun-data`) |
| `ingest` | `bin/demo ingest --wait` (`--force` likewise) |
| `dbt` | `bin/demo dbt run --threads 1` (preceded by `catalog --dsd-only` when Manta is on and `.env` has no `WXD_DSD_ID`) |
| `spark` | `bin/demo spark submit --submit`, then `bin/demo spark relay --use-case spark` (copies the captured events to Manta; exit 2 = Manta rejected, 3 = nothing relayed although expected: the stage is recorded as `warn`). With Manta on and no `WXD_DSD_ID`, `catalog --dsd-only` runs first, as for dbt; `--spark-args` is appended to the submit |
| `kafka` | `bin/demo kafka run`, then `bin/demo spark submit --mode merge --submit`, then `bin/demo spark relay --use-case kafka` |
| `governance` | `bin/demo governance` |
| `catalog` | `bin/demo catalog --strict --run --no-deep-keys --refresh-credentials` (plus `--yes` when given). The deep key analysis is left out of the run: `bin/demo catalog --relationships` |
| `reporting` | `bin/demo reporting-db --strict` |

A stage name that is none of the ten exits 2 before anything runs, also inside `--from`,
`--until`, `--only`, `--skip`, `--redo` and `--with`. A failed stage stops the chain and prints
the commands that resume it (`--from`, `--only`, `--resume`). After the setup stage it re-runs the CPD probe and preflight for the remaining
stages (and `--strict` gates that too). The oc login happens only for setup (inside
`prepare_env.py`) and for upload when setup is not part of the run.

**Without `.env`** run-all prints the preflight list (what is missing, what setup would
create) and stops before the banner — "nothing was run". The exception: when the `setup`
stage is selected and stdin is a terminal, it goes on to setup's first-run wizard, which asks
for the OpenShift URL, user and password.

**The catalog stage** runs `bin/demo catalog --strict --run …`. Exit 0 is `ok`; exit 3 (a CPD
import or enrichment run is still running — `--resume` revisits it) and exit 4 (the run
finished with problems — re-run `bin/demo catalog --run`) are recorded as `warn`, not ok, and
the chain goes on; any other non-zero exit stops the run as `failed`.

**Lineage order on a first run.** dbt emits its [OpenLineage](https://openlineage.io/docs/) events right after `dbt run`, but
Manta only accepts them once the Presto DSD exists, which the catalog stage creates. So, when
`OPENLINEAGE_MANTA_URL` is set and `.env` has no `WXD_DSD_ID`, the dbt stage first runs
`bin/demo catalog --dsd-only` (a failure only warns). After the catalog stage, the last dbt
run's events are sent to Manta again (`emit_openlineage.py --backend manta`) when dbt ran in
this run or `.state/lineage.json` says the last Manta emission was not ok — now the DSD and the
catalog assets the nodes link to both exist. This re-send never fails the stage: emitter exit 3
is info, other codes a warning.

Before every run a **plan table** prints: stage, state (`ok` / `stale` / `failed` / `never`),
age, estimate, action and what it does. Actions: `RUN`, `FORCE`, `SKIP-flag` (you excluded
it), `SKIP-done` (`--resume` found it fresh). `--plan` prints it and stops.

**Selecting stages**

| Option | Meaning |
|---|---|
| `--from STAGE` / `--until STAGE` | start at / stop after a stage |
| `--only A,B` | run just these stages |
| `--skip A,B` | leave stages out |
| `--with A,B` | enable stages that are off by default (`docker`, `spark`, `kafka`, `governance`, `catalog`, `reporting`) |
| *(repetition)* | `--only`, `--skip`, `--with` and `--redo` may each be given more than once; the lists add up. `--max-age` must be a number |
| `--resume` (`--skip-done`) | drop stages whose last run was ok and fresher than `--max-age` — except a stage whose upstream re-runs (ingest ← upload, dbt ← ingest, catalog ← dbt + governance) or whose inputs changed (`data/input`, seeds, dbt models/macros/`dbt_project.yml`, `governance/ikc/*.csv`); the plan prints a `resume: <stage> re-runs: <why>` line |
| `--max-age HOURS` | freshness window for `--resume` (default `WXD_RA_FRESH_HOURS`, else 24) |
| `--redo A,B` | force these stages even under `--resume`; on its own it means "run only A,B" |
| `--rerun-ikc` (`--re-run-ikc`) | governance + catalog |
| `--rerun-data` | upload + ingest + dbt, with upload and ingest forced |
| `--rerun-dbt` | dbt only |

**Keeping the slow data steps**

| Option | Meaning |
|---|---|
| `--keep-data` | same as `--skip upload,ingest`; if dbt runs, warns when `ingest --check` says the raw tables are not current |
| `--force-upload` / `--force-ingest` / `--force-data` | pass `--force` to upload / ingest / both (`--redo upload` and `--redo ingest` force them too) |

Without these, upload and ingest still **skip what is unchanged** on their own (see
`upload` and `ingest`) and the summary shows them as `ok-unchanged`.

**Plan, checks, pass-through**

| Option | Meaning |
|---|---|
| `-i`, `--interactive` | guided dialog (needs a terminal; refused when piped or with `DEMO_UI=none`), then runs with the arguments it built and prints the equivalent command line. Typed options and stage names are validated before the dialog starts |
| `--list` / `--plan` / `--dry-run` | print the plan table and preflight plan (`--skip-preflight` leaves the latter out), run nothing (no log, no lock, no oc login) |
| `--list-stages` | one TAB-separated line per stage on stdout: name, description, default (`on`/`off`), state, age_seconds, est_seconds |
| `--strict` | `preflight --strict` gates the run, and again after the setup stage. Selected `docker` and `reporting` stages are passed to preflight too, so a local Marquez the `docker` stage will start is info, not a stop |
| `--no-preflight` | skip the preflight table |
| `--skip-preflight` | skip the runtime gate, the table and the CPD reachability probe |
| `--skip-cpd-check` | skip only the reachability probe |
| *(first check, no flag)* | before any stage, when the `docker` stage is selected the container runtime must be installed, answering and have compose — otherwise the run stops in about a second with the reason and the fix (`bin/demo status --require-runtime` is the same check). With `dbt` selected and a local `OPENLINEAGE_URL` it only warns that Marquez emission will be skipped. `--skip-preflight` bypasses it |
| `--dbt-args`, `--ingest-args`, `--upload-args`, `--catalog-args`, `--spark-args "…"` | word-split and appended after that stage's defaults (`--spark-args` goes to `spark submit` in the spark and kafka stages) |
| `--yes`, `-y` | forwarded to `catalog --run`; also sets `DEMO_ASSUME_YES=1` for the run (never forwarded to `reset`) |

```bash
bin/demo run-all --resume                 # continue where the last run stopped
bin/demo run-all --keep-data              # keep uploaded + ingested data, redo the rest
bin/demo run-all --resume --redo dbt      # all stale stages, plus dbt regardless
bin/demo run-all --with docker --only docker,dbt
bin/demo run-all --dbt-args "--select silver+" --only dbt
```

**The dialog** (`run-all -i`) lists every stage with state, age and estimate. Failed,
never-run and stale stages are pre-ticked, fresh ones are not. Type numbers to toggle
(`a` all, `n` none, `d` defaults, Enter accept, `q` cancel). For upload and ingest it first
runs `<stage> --check`: unchanged data asks "keep (skip)?", changed data is pre-selected.
It then offers the optional stages, asks whether to run preflight, shows the summed
estimate and asks "go?". Cancelling runs nothing.

**The summary** after a run lists stage, status, start, duration, "vs estimate" and a log
pointer for a failure. Status is one of `ok`, `ok-unchanged`, `skipped-flag`,
`skipped-done`, `failed`, `not-run`, `warn`. `docker` and `reporting` failures, and `catalog`
exit 3 / 4, are `warn`: the run goes on and ends with exit 0 plus a warning line.
`--resume` with nothing left to do prints "nothing to do" and exits 0 (`--plan --resume`
still prints the plan); without `--resume`, a selection that leaves no stage is an error
(exit 1). A failed stage ends the run with that command's exit code (normally 1). Ctrl-C / TERM / HUP record the running
stage as failed and exit 130 / 143 / 129; a TERM sent to the `bin/demo` pid alone is handled
only once the running tool exits — signal the process group (`kill -TERM -<pid>`) to stop at once.

A partial run is not recorded as a full run, so it does not skew the duration estimate.
`--opt=value` works for the value options. A `reset` invalidates what it wiped
(`.state/reset.json`), so `--resume` redoes those stages.

### `menu`

`bin/demo menu` (also plain `bin/demo` in a terminal) is a loop over the common commands:
a number runs one, `?N` shows that command's help, a typed command line runs anything
(split on whitespace, quotes are not preserved), `0` / `q` / Enter / EOF quits. A non-zero
exit is shown before returning to the menu. It never adds `--yes`. `DEMO_UI=none` disables
it like a missing terminal. The menu itself neither logs nor locks; each entry logs and locks
like a direct call, and the header shows a `RUNNING` line while another command holds the lock.

### `data`

`bin/demo data status [--no-remote]` is read-only: local CSV sizes, what
`.state/upload.json` and `.state/ingest.json` recorded (with ages), then `upload --check`
and `ingest --check` against MinIO and Presto. `--no-remote` skips those two. `bin/demo data`
alone is the same as `data status`. It writes no log, takes no lock and always exits 0: the two
checks are reported in text, use `upload --check` / `ingest --check` for their exit code 3.

### `preflight`, `status`, `lint`

| Command | Options | Meaning |
|---|---|---|
| `preflight` | `--stages A,B`, `--only prereq\|cpd\|lineage\|docker\|plan\|state`, `--plan`, `--strict`, `--doctor` | read-only readiness check; `--doctor` is a deeper read-only diagnosis with the fixing command per problem |
| `status` | `--section NAME[,NAME]`, `--no-live`, `--json`, `--strict`, `--timeout SECS`, `--check-password`, `--require-runtime` | live dashboard, read-only, ~5-10s: required vs existing, ending in a gap summary in run-all stage order with the fixing command; exit 0 / 1 (required gap) — details below |
| `lint` | — | `bash -n` + `shellcheck` over `bin/demo` and `scripts/cli/*.sh` (CI runs the same; without `shellcheck` only the syntax check runs). Exit 1 on findings |

**`status` in detail.** Sections (`--section`): `runtime` (container runtime installed / daemon answering /
compose, plus the Marquez, Metabase and [OpenMetadata](https://docs.open-metadata.org/) containers with their published URLs probed over HTTP),
`credentials` (`.env`, `WXD_API_KEY` WORKING / REJECTED / UNREACHABLE through one authenticated
`GET /v2/catalogs?limit=1`, bearer-token expiry decoded locally), `endpoints` (CPD, Presto route and engine,
MinIO `/minio/health/live` with the https check, Marquez, Manta — the scanner-service plus one authenticated read, so a
rejected key shows as down — reporting PostgreSQL via `oc` when `oc` points at this cluster), `local` (input data, seeds, upload manifest vs local files, ingest state, dbt, CA bundle,
`watsonx_data/*.json`, `.venv`, `cpdctl`), `ikc` (governance CSVs, abbreviation file, published-vs-CSV per name,
catalog / project / connection / DSD / MDI / MDE by `WXD_CPD_*` name), `cluster` (Iceberg schemas, tables vs dbt
models, raw row counts vs local CSVs) and `state` (last recorded result per stage, and the last lineage emit per
backend from `.state/lineage.json` — a failed one is an optional `dbt` gap with the re-emit command). While another
command holds `.state/demo.lock`, a `RUNNING` line (command, pid, stage, start, `tail -f` of its log) prints first,
the stale "last command" line is hidden, and `--json` carries a `running` object. The run ends with a GAP SUMMARY
in run-all stage order, each gap with its command. Exit 0 = no required gap, 1 = a required gap (`--strict`: any
gap), 2 = bad option or unknown `--section`. `--require-runtime` replaces the dashboard with the runtime gate (exit 0
usable, 1 not). `--no-live` makes no process, network or cluster call; `--json` prints the whole result on
stdout without secrets; `--timeout` (default 15) is the hard stop; `--check-password` also tries the CPD password
login; `--require-runtime` is the gate `run-all` runs first. Shared probes live in `scripts/lib/health.py`.

### `setup`

Creates the environment. The options in this first table go to `scripts/setup/prepare_env.py`
(the bash-owned ones, listed after the steps, are peeled off first; anything else is rejected
with exit 2 before the first step runs).

| Option | Meaning |
|---|---|
| `--no-oc` | Skip all `oc`-based discovery — needs `watsonx_data/instance_details.json` (UI export) and `WXD_CPD_PASSWORD`; **use when the password is a placeholder** |
| `--no-fetch-tokens` | Do not derive a new API key or bearer token |
| `--oc-login` | Log in (the default) — always into `.state/kubeconfig` |
| `--no-oc-login` | No login: use `.state/kubeconfig` as it is (never `~/.kube/config` or the current context) |
| `--cpd-password-stdin` | CPD password for this run from the first line of stdin (a terminal prompts without echo) — never in argv: `printf '%s\n' "$PW" \| bin/demo setup --cpd-password-stdin`. Not combinable with `--cpd-password` |
| `--cpd-password PASSWORD` | The same, but visible in `ps` and shell history (it warns); else `.env`, else the platform secret |
| `--fetch-tokens` | Force fresh token derivation |
| `--presto-json PATH` | Override `watsonx_data/instance_details.json` |
| `--spark-json PATH` | Override `watsonx_data/spark_details.json` |
| `--cert-file PATH` | Where to write the CA certificate |
| `--env-file PATH` | Target `.env` file |
| `--overwrite` | Replace existing non-secret values (default: only fill gaps) |
| `--dry-run` | Show what would change, write nothing |
| `--verbose`, `-v` | DEBUG logging |
| `--rotate-api-key` | Mint a **new** API key (invalidates other holders; asks first, `--yes`/`-y` skips) |
| `--yes`, `-y` | Do not prompt (for `--rotate-api-key` in scripts and CI) |

**Steps:** 0 input check → 1 venv → 2 `pip install -r requirements.txt` → 3 cpdctl →
4/5 convert `data/input/` into seeds → 6 bootstrap `.env` and write the CA cert.

- **0 — input check** (~1 s, offline, before anything is installed): Python ≥ 3.10 for
  `.venv`, `.env` and its login keys (a `.env.example` placeholder counts as unset), `oc`
  on a first run, the Presto JSON or a way to build it. Every gap is listed at once with
  its fix. `--skip-preflight` (`DEMO_SKIP_PREFLIGHT=1`) skips it. No `.env` on a terminal:
  prepare_env's wizard asks for the OpenShift URL, user and password.
- **1 — venv**: an existing `.venv` is kept only when it runs Python ≥ 3.10 with pip (a
  missing pip is repaired with `ensurepip`); otherwise it is rebuilt with `pyenv which
  python3` or the newest `python3.13` … `python3.10`. A failed `python -m venv` removes the
  half-built directory and names the Debian/Ubuntu `python3.X-venv` package.
- **3 — cpdctl** into `bin/` only, checked against a pinned SHA-256 per platform and run once
  before it counts; an existing working `bin/cpdctl` is reused. Nothing is written to
  `/usr/local/bin` any more (an old `/usr/local/bin/cpdctl` symlink into the repo can be
  deleted). linux/ppc64le and s390x are supported; IBM ships no linux/arm64 build.
- **6 — `.env`**: oc login into `.state/kubeconfig` → CPD host from the `cpd` route → CPD
  password from `.env` or the platform secret → `watsonx_data/instance_details.json` and
  `spark_details.json` built from the cluster API (every run) → CA bundle → engines, object
  store → API key (kept while it works; minted only when there is none) + bearer token.
  New `.env` files get `WXD_SPARK_DRY_RUN=true` and `WXD_DATASTAGE_PROJECT_NAME` = the
  `WXD_CPD_PROJECT` value. CPD object names `.env` does not set yet: a **fresh** `.env` (no
  `WXD_INSTANCE_ID` — setup never completed) derives them from `DEMO_NAME`
  (`<DEMO_NAME>-project`, `-catalog`, `-presto-con`, `-presto-dsd`, `-mdi`, `-mde`,
  `-reporting-pg-con`, `-reporting-pg-dsd`); an older `.env` without these keys gets the names
  its objects already have (`ibmas-dlh-medallion-*`, `ibmas-watsonx-data-presto-con/-dsd`); a
  value already set is always kept. `.env` is always written with mode 0600. A value bash
  would expand or split (`$`, a backtick, a backslash, blanks, `#`, `"`) is written
  single-quoted, so `source .env` and python-dotenv read the same thing; one containing a `'`
  is left as it is and warned about by key name. Secrets are masked in setup's output by key
  name (`*_KEY`, `*_TOKEN`, `*_PASSWORD`, `*_PASSWD`, `*_SECRET`, Fernet keys).

**Exit:** 0 ok · 1 failed (input check or prepare_env) · 4 `.env` was written but no
working `WXD_API_KEY` was obtained · 75 another `bin/demo` run holds the lock (nothing was
done; `setup --dry-run` takes no lock).

It is safe to repeat: pip is skipped while `requirements.txt` is unchanged (hash in
`.venv/.req-hash`), `.env` is backed up (`.env.backup.<ts>`, newest 5 kept, only when the
content changed) and written atomically. These bash-owned flags are peeled off before the
rest goes to `prepare_env.py`:

| Option | Meaning |
|---|---|
| `--skip-pip` | Skip pip install |
| `--reinstall` | Run pip even if the requirements hash is unchanged |
| `--skip-cpdctl` | Skip the cpdctl download |
| `--skip-convert` | Skip the Excel/CSV → seeds conversion |
| `--only-env` | Just the `.env` step (fast; needs an existing `.venv`) |
| `--no-docker-refresh` | Do not re-provision Metabase when `.env` stack keys changed |
| `--no-backup` | No `.env` backup (`DEMO_NO_ENV_BACKUP=1` does the same) |

### `ingest`

Loads the seed CSVs from MinIO into Iceberg via cpdctl. A table that is loaded is dropped
first, so re-running is always safe.

| Option | Meaning |
|---|---|
| `--wait` | Block until every job reaches a terminal state — **always use this** |
| `--status` | Report an existing batch's status; submit nothing |
| `--batch ID` | Which batch `--status` should check (default: the current Unix time; `WXD_INGEST_BATCH_ID`) |
| `--table NAME` | Ingest a single table only: `raw_babtec_complaints`, `raw_opcua_component_states`, `raw_sap_operations` or `raw_sap_production_orders` |
| `--parallel N` | Concurrent jobs, 1–4 (default `2`; `4` = all tables at once, which contends for Spark executor slots) |
| `--interval N` | Seconds between status polls (default `20`) |
| `--timeout N` | Maximum seconds to wait (default `900`) |
| `--force` | DROP and reload every table (`WXD_INGEST_FORCE=1`) |
| `--keep-data` | Never DROP: skip existing tables, warn on a row-count mismatch, load only missing ones; conflicts with `--force` |
| `--check` | Plan only, via Presto; no cpdctl sync, no schema creation. Exit 0 = current, 3 = would load, other = error |

By default a table is **skipped** when it exists, its remote `count(*)` equals the CSV
rows (header excluded) and `.state/ingest.json` holds the same CSV hash. If Presto cannot
be reached the table is reloaded, never treated as missing. The first run after this
feature reloads everything because there is no state yet.

A `DROP TABLE` that fails aborts that attempt unless a recount shows the table is gone —
rows are never appended onto the old ones. A submit or wait that timed out is not
retried (the retry would drop the table under a job that may still run). `--wait` polls
only accepted jobs, treats a job as gone only after **two** "not found" answers in a row (one
transient cpdctl error that happens to say "404" does not end the wait), and gives up on a job
after about 3 minutes of only "unknown" answers; a table with no accepted job fails the run.
`cpdctl` comes from `PATH`, else `bin/cpdctl` (setup installs it there; `ingest` puts `bin/` on
`PATH` itself).

!!! warning "Verify by row count, not exit code"
    `cpdctl ingestion create` blocks while the job runs, so a table whose Spark
    job outlives its submit timeout can report a client-side failure even though
    the server completed it. The exit code now follows job status, but the row
    counts remain the real check:

    ```sql
    SELECT count(*) FROM iceberg_data.dbt_lh_01_raw.raw_sap_production_orders;  -- 5552
    SELECT count(*) FROM iceberg_data.dbt_lh_01_raw.raw_sap_operations;         -- 66496
    SELECT count(*) FROM iceberg_data.dbt_lh_01_raw.raw_babtec_complaints;      -- 2329
    SELECT count(*) FROM iceberg_data.dbt_lh_01_raw.raw_opcua_component_states;        -- 1000
    ```

### `governance`

Imports and publishes the IKC model from `governance/ikc/*.csv` (hand-edited, the source of truth;
`build_artifacts.py` no longer overwrites them). Each stage is published before the next runs, because
IKC resolves a reference only against a published artifact.

**Stages, in order:** `categories` → `classifications` → `terms` → `data_classes` → `term_relationships`
(always ONE bulk request, whatever `--mode` says: one term at a time with `merge_option=all` replaces each
term's whole set and loses symmetric links) → `reference_data` (optional, skipped: no CSV here) → `rules` →
reference values → data protection rules (held back while `06_data_protection_rules.json` is absent) → share
categories → `verify`.

**Publish gate.** After categories, classifications and terms the run waits until every artifact of that
stage is PUBLISHED per the artifact API (poll every 5 s, budget `IKC_PUBLISH_WAIT_SECONDS`, default 300).
If that is not confirmed it stops with exit 1 *before* the next stage, also with `--keep-going`, and names
the stage to re-run: `bin/demo governance --stage <name>`. A category the API cannot list is "not
confirmable", not missing.

**Data class link check.** After `data_classes` every class is read back and its `Classifications` and
`Related Terms` are compared with the CSV; a class with a gap is re-imported once and re-checked; still
missing is a stage failure. `Classifications` must be the full `>>` path
(`Manufacturing Lakehouse >> Data Governance >> Intern`): a bare name is silently dropped on import.

**Exit codes:** 0 ok; 1 failure, unpublished artifacts, publish-gate stop or verify mismatch; 130 Ctrl-C.
After artifacts were deleted and re-created (reset, `--drop`) run `bin/demo catalog --run
--recreate-enrichment`: the assets keep the old artifact ids.

| Option | Meaning |
|---|---|
| `--dry-run` | Show every write, perform none |
| `--verify-only` | Read-only inventory per artifact type — **the pass check** |
| `--publish-only` | Publish existing drafts without re-importing |
| `--no-publish` | Import only, leave everything in draft |
| `--drop` | Delete everything under `--drop-root`, then provision fresh |
| `--drop-only` | Delete and stop |
| `--yes`, `-y` / `--confirm-delete-all` | Skip the `DELETE` prompt that `--drop*` requires |
| `--drop-root NAME` | Subtree that `--drop` removes (default `DEMO_GOVERNANCE_ROOT`, else the first top-level category in `01_categories.csv` — here `Manufacturing Lakehouse` — else `DEMO_NAME`) |
| `--stage NAME` | Run one stage (`categories`, `classifications`, `terms`, `data_classes`, `term_relationships`, `reference_data`, `rules`); repeatable. Default: all, in that order. The way to resume after a publish-gate stop |
| `--mode per-artifact` | *(default)* one artifact per call — precise error attribution |
| `--mode bulk` | One import per artifact type — fewer calls, coarser errors (`term_relationships` is bulk in either mode) |
| `--auth auto\|token\|api-key\|password` | Credential to use. `auto` (default) mints a token from `WXD_CPD_PASSWORD`, then tries `WXD_API_KEY`, the stored bearer token last |
| `--save-api-key` | Deprecated, does nothing — minting a key is `bin/demo setup --rotate-api-key` |
| `--keep-going` | Continue to the next stage after one fails (not past a publish-gate stop) |
| `--skip-dpr` | Do not create data protection (masking) rules |
| `--dpr-native PATH` | POST this pre-built native enforcement payload instead of the DSL transform |
| `--dpr-dump-existing PATH` | Write the instance's current data protection rules to PATH, then exit |
| `--no-share-categories` | Do not add ALLUSERS as viewer on each category (endpoint `[unverified]`) |
| `--drop-workers N` | Parallel deletes during `--drop` (default 1; `reset` uses 4) |
| `-v`, `--verbose` | Log every HTTP status |
| `--env-file PATH` | Target `.env` |

!!! note "`--drop` is scoped by category ID, not name"
    The instance is shared and carries ~180 IBM built-in data classes plus
    another demo's artifacts. Dropping by ID means only the governance-root
    subtree (`Manufacturing Lakehouse`) is touched — a name filter would reach into the other demo, which
    has its own category also called `Data Governance`. The same scope applies to
    publishing, waiting and the `--verify-only` draft count: only drafts under the
    governance root count. After a drop, "no root" is clean only when search **and**
    the artifact API agree; otherwise it exits 1 ("unverified").

`bin/demo governance check [--env-file PATH] [-v]` (its options are validated against
`check_ikc_sources.py`, not `provision_ikc.py`) is the read-only diff: every CSV row must
exist in IKC, be published and match (category path, description, tags, abbreviations,
classifications, related terms, enabled flag, data-class value/column regex). Related Terms and
Synonyms are symmetric in IKC: a reverse link on the cluster is fine, a missing own link is a difference
(`missing related term X`), and an extra link no CSV row explains is a low-severity note that never changes
the exit code. Type of / Part of compare the stated direction only. A missing classification link is a
difference. Exit 0 = the cluster matches the CSVs; exit 1 on any difference, one line per difference
(`scripts/governance/check_ikc_sources.py`).

### `spark`

| Subcommand | Meaning |
|---|---|
| `spark submit` | Submit the medallion job |
| `spark status <app_id>` | Check one application's state |
| `spark relay` | Copy a run's captured OpenLineage events from the OpenShift Marquez to Manta |
| `spark monitor [start\|stop\|restart\|status]` | Read-only local web UI for the Spark engines (see below) |

| Option | Meaning |
|---|---|
| `--submit` | Really submit the application |
| `--dry-run` | Print the redacted submission payload without contacting CPD |
| `--validate-config` | Validate the application path and config only |
| `--poll-interval S`, `--poll-timeout S` | Polling after a real submit (default 15 s / 1800 s) |

!!! warning "Dry run is the default"
    `bin/demo spark submit` only prints the payload. To actually submit:

    ```bash
    bin/demo spark submit --submit
    # or, the older form — on the command line only:
    WXD_SPARK_DRY_RUN=false bin/demo spark submit
    ```

    A `WXD_SPARK_DRY_RUN=false` stored in `.env` alone does **not** submit; it prints a
    warning. Setup writes `true`; an existing `false` is kept with a notice.
    A real submit needs `WXD_SPARK_APPLICATIONS_ENDPOINT` and `WXD_INSTANCE_ID` in `.env` (the
    engine id is `WXD_SPARK_ENGINE_ID`, else the endpoint's `/spark_engines/<id>/` segment) —
    there are no built-in engine defaults; without them it stops and names the variable. A dry
    run works on a blank system: it prints the payload with `<unset: VAR>` placeholders and a
    WARN. Spark lineage goes to Manta when `OPENLINEAGE_MANTA_URL` is set, else to
    `OPENLINEAGE_SPARK_URL`. `spark upload` is deprecated (`bin/demo upload`).

#### Spark monitor

`bin/demo spark monitor` serves a read-only web UI on `http://127.0.0.1:8791/` (`WXD_SPARK_MONITOR_PORT`)
for every Spark engine of the instance (`WXD_SPARK_ENGINE_IDS`; the one in `WXD_SPARK_ENGINE_ID` is the
default). It takes no lock and never submits or stops anything. `start` runs a background copy (pid in
`.state/spark-monitor.pid`, log `logs/spark-monitor.log`), `stop` ends it, `--check` prints one pass of the
counts and exits.

**Runs** lists every application with its name, script, an inferred "what it does", queue and run time and
state; running ones are pinned on top, and the cards show the latest run per script:

A click on an application opens its detail: the queued/running timeline, return code, Spark version, the
script on object storage, and tabs for the script, logs, Spark conf (credentials redacted), the Spark UI proxy
(running applications only) and the engine pods:

### `dbt`

Passes every argument to dbt, with `.env` loaded and `--project-dir 01-dbt`
applied. Fires two post-run hooks on `run` and `build`: OpenLineage emission to Manta
(`OPENLINEAGE_MANTA_URL`) and Marquez (`OPENLINEAGE_URL`), whichever is configured and up,
and OpenMetadata Pass 2 (only when `OM_AUTO_INGEST=1`; it runs `dbt docs generate` first).
`run`, `build`, `test`, `seed`, `snapshot` and `compile` first probe that the CPD host answers (about 8 s;
exit 1 when it does not; `--skip-preflight` / `DEMO_SKIP_CPD_CHECK=1` skips the probe). The `run-all`
dbt stage is `dbt run --threads 1`, plus whatever `--dbt-args` adds.
Undelivered lineage is a warning; `LINEAGE_STRICT=1` makes it exit 1. Manta is skipped (exit
3 of the emitter, not an error) while the Presto DSD does not exist yet — on a first
`run-all` dbt runs before `catalog` creates it; re-emit afterwards with
`.venv/bin/python scripts/lineage/emit_openlineage.py --project-dir 01-dbt --target-path target --backend manta`
(`--no-dsd-check` sends anyway). Only `bin/demo dbt --help` shows the wrapper page;
`bin/demo dbt run --help` is dbt's own help.

| Common usage | Purpose |
|---|---|
| `bin/demo dbt debug` | Verify the Presto connection |
| `bin/demo dbt run` | Build all 12 models |
| `bin/demo dbt run --select silver+` | One layer and everything downstream |
| `bin/demo dbt test` | Run the 87 data-quality tests |
| `bin/demo dbt docs generate` | Query the live catalog → `catalog.json` |
| `bin/demo dbt run-operation drop_demo_schemas --args '{dry_run: true}'` | Preview the schema drop |

### `token`, `env`, `rotate`

| Command | Options | Meaning |
|---|---|---|
| `token` | `--allow-rotate`, `--refresh-key`, `--yes`/`-y`, `--env-file`, `--no-backup` | Refresh the bearer token with the current key; never mints a key unless asked |
| `env` | `prepare_env.py`'s own (the "passed to prepare_env.py" options of `setup`) | Re-run the `.env` bootstrap without touching the venv (exit 4 = no working API key). Setup's bash-only flags (`--skip-pip`, `--only-env`, …) are refused with exit 2 |
| `rotate` | `--yes`/`-y`, `--dry-run`, `--status-only`, `--skip-metabase`, `--skip-om`, `--no-backup` | Refresh credentials — a new key only when the current one is rejected — **and** push them into Metabase and OpenMetadata |

!!! warning "A new API key breaks every other holder"
    On CPD 5.3 the only way to get a key mints a new one and invalidates the old one for
    Metabase, OpenMetadata, running MCP servers, other checkouts and the CPD connection
    asset (561 on every import until `bin/demo catalog --refresh-credentials`). So:

    - `bin/demo token` with a rejected (401) or missing key **stops** with a hint and leaves
      `.env` alone. `--allow-rotate` lets it log in with the password and mint a new key.
    - `--refresh-key` mints a new key even though the current one works: it asks first and
      is refused non-interactively without `--yes` (or `DEMO_ASSUME_YES=1`).
    - A 401? First check whether another checkout rotated the key and copy that one into
      `.env`.

`rotate` lists what a rotation breaks (other checkouts, running MCP servers) and asks;
non-interactive use without `--yes` (or `DEMO_ASSUME_YES=1`) is refused, and answering no exits 1. `--dry-run` prints the R0–R4 plan,
`--status-only` prints the read-only status table without any token fetch or write. `.env`
is backed up first (`--no-backup` / `DEMO_NO_ENV_BACKUP=1` skips it); unknown options are an
error. It ends with a read-only `mcp-check`: restart running MCP servers afterwards.

### `upload`

`bin/demo upload [--force] [--check] [--print-env] [--bucket NAME] [--prefix PREFIX]` — push
seeds + the Spark app to MinIO. Defaults come from `WXD_SPARK_ASSET_BUCKET` / `WXD_SPARK_ASSET_PREFIX`.

| Option | Meaning |
|---|---|
| `--force` (`--force-upload`) | Re-upload everything (`WXD_UPLOAD_FORCE=1`) |
| `--check` | Plan only, write nothing. Exit 0 = all current, 3 = something would upload |
| `--print-env` | Always print the `WXD_SPARK_APPLICATION` / `WXD_SPARK_INPUT_BASE` lines (default: only when they differ from `.env`) |

A file is skipped when `.state/upload.json` matches its sha256 and size **and** the remote
object has the same size, so a wiped bucket re-uploads. A changed host, bucket or prefix
counts as everything changed. The manifest is written after each object, so an interrupted
run keeps its progress. The first run after this feature uploads everything.

### `kafka` (optional add-on)

`bin/demo kafka [up|down|topics|produce|deploy|verify|status|token|run]`. [Kafka](https://kafka.apache.org/documentation/) Connect writes the four
`bronze_<source>` tables straight into `kafka_lh_02_bronze` on the [watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata) MDS Iceberg REST catalog
(shift left: no Kafka raw layer); `bin/demo spark submit --mode merge` then merges silver and gold. dbt is
not involved. Runs as the `kafka` stage of `bin/demo run-all kafka` (off in the default chain). Sources live in `03-kafka/`. Bronze landing verified live; see [Kafka add-on](../kafka.md)
and `bin/demo help kafka` for the real option list.

### `docker`

`bin/demo docker [up|down|restart|pull|logs|ps|status|urls]`, docker or podman compose.

| Subcommand / option | Meaning |
|---|---|
| `up` | Idempotent: when every long-running service is running and healthy, compose is not called; otherwise `up -d` starts only what is missing |
| `up --no-wait`, `--wait SECS` | Skip / set the health wait (default 60) |
| `up --pull`, `--recreate` | Pull images first / force-recreate everything |
| `up --show-credentials` | PRINT the login of every UI service (service, URL, username, password): Metabase (`MB_SETUP_EMAIL` / `MB_SETUP_PASSWORD` from `.env`), OpenMetadata `admin@open-metadata.org` / `admin`, its Airflow `admin` / `admin`; Marquez, Elasticsearch and the Kafka add-on UIs show "no login". Goes to stdout only, so the password never reaches `logs/` (the log holds stderr). Also printed on first creation. Opt-in: the terminal output contains secrets |
| `up --show-urls` | Table of every published endpoint (Marquez, Metabase, OpenMetadata, Airflow, Elasticsearch, Kafka add-on incl. kafbat UI): URL, host port -> container port (read from the running containers, else the compose default), the in-network `service:port`, and the HTTP status now (3 s timeout). Alone it is read-only: starts nothing, takes no run lock. With other flags it runs after the normal `up` |
| `urls [--show-credentials]` | Same table as `up --show-urls` (plus the logins); read-only, no run lock |
| `down` | Stop; `-v`/`--volumes`/`--rmi` delete data or images and need `--yes` (or a typed `DELETE`) — `DEMO_ASSUME_YES` is not enough |
| `restart [svc]`, `pull [svc]` | Restart / pull one service or all |
| `logs [svc]` | Follows the log (`compose logs -f`); no run lock |
| `ps`, `status` | `compose ps` — the two are the same; no run lock |
| *(none)* | `bin/demo docker` is `docker up` |

When `.env` changed since the last `up` (fingerprint in `.state/stack-env-fp`), metabase,
metabase-provision, openmetadata-server and om-ingestion are force-recreated. Other
arguments go to compose. `up`, `restart` and `pull` stop with the runtime's reason when no
runtime answers, and with "compose is not available" when its compose plugin is missing.

**Metabase admin password.** A **new** stack — no Metabase database volume yet and no
`MB_SETUP_PASSWORD` in `.env` — gets a random password (24 characters) written to `.env` as
`MB_SETUP_PASSWORD` (`.env` is backed up first and stays 0600; the value is never printed).
If the runtime does not answer the volume probe, nothing is generated. An existing Metabase
keeps the password it was created with — its own earlier password for stacks created before this
(the compose default when `MB_SETUP_PASSWORD` is empty).

Every published port is bound to `127.0.0.1` — there is no LAN access to Marquez,
Metabase, OpenMetadata, [Airflow](https://airflow.apache.org/docs/) or [Elasticsearch](https://www.elastic.co/docs/solutions/search). `bin/demo docker …` loads `.env` first;
a raw `docker compose -f docker/docker-compose.yml …` needs `--env-file .env`. Metabase gets
no `.env` and mounts only `certs/`. Container probes give up after about 6 s, so a wedged
daemon is reported instead of hanging the run.

### `catalog`

`bin/demo catalog [options]` — connection → project → metadata import → enrichment → terms on
columns (`scripts/governance/provision_cpd_catalog.py`; full contracts in
[CPD catalog API](../governance/cpd-catalog-api.md)). Idempotent: objects are adopted by name.
`bin/demo catalog --help` lists every option.

| Option | Meaning |
|---|---|
| *(none)* / `--dry-run` | Show the plan / print every write, perform none |
| `--run` | Create everything and run the import and enrichment to completion |
| `--status` | What exists and how many terms really landed (read-only) |
| `--use-case dbt\|spark\|kafka\|all` | Limit the run to one build path (default `all`: every path whose schemas exist; others are skipped). Each path has its own MDI + MDE named `<base>-dbt\|-spark\|-kafka` (`WXD_CPD_MDI_DBT\|_SPARK\|_KAFKA`, `WXD_CPD_MDE_…`; `WXD_CPD_MDI` / `_MDE` are base names only) in the one project |
| `--publish [--catalog NAME]` | Publish the connection and silver + gold of ONE path (the `--use-case` one, else dbt) to the governed catalog (`--catalog` default: `WXD_CPD_CATALOG`, else `ibmas-dlh-medallion-catalog`) |
| `--include-raw` | Also import the raw schema — applies to a **new** metadata import only; an existing one with another scope is reported as drift, not changed |
| `--no-document` | Skip pushing the dbt docs onto the assets |
| `--refresh-credentials` | Rewrite the stored connection credential (after a key rotation) |
| `--recreate-enrichment`, `--rerun-unenriched` | Rebuild the enrichment / re-enrich assets without a profile. `--recreate-enrichment` is **required** after governance terms/classes were deleted and re-created: assets keep the old ids and a plain re-run only processes un-enriched assets |
| `--settings` | Write the project's default enrichment settings and change nothing else |
| `--relationships` | Run the deep primary/foreign key analysis over the existing enrichment and change nothing else |
| `--no-deep-keys` | `--run` normally ends with that deep analysis; this leaves it out (the `run-all` catalog stage does) |
| `--sampling-percent N` | Records the deep analysis samples, `0` = all (default `50`) |
| `--skip-dsd`, `--dsd-only` | Leave the Presto DSD alone / only create it |
| `--auth auto\|token\|api-key\|password` | Credential to use; `auto` (default) mints a token from `WXD_CPD_PASSWORD`, then tries `WXD_API_KEY`, the stored bearer token last |
| `--strict` | Exit 3 when an import/enrichment run was left unfinished, 4 when the run finished with problems (default: exit 0) |
| `--adopt-foreign` | Write into same-named objects without this demo's owner marker |
| `--mark-owned [--yes]` | Claim same-named objects that are this demo's but carry no marker (see below) |
| `--drop [--yes]` | Delete the CPD chain this demo owns, including the DataStage probe DSD `<DEMO_NAME> - DataStage Native Lineage Probe` in the Platform assets catalog (asks for `DELETE`) |

**Term assignment.** Terms reach columns through data classes (class-based) plus name, ML and rule methods;
Gen AI term assignment (`term_assignment.llm_based_assignments`) is on by default, `WXD_CPD_MDE_LLM_TERMS=false`
turns it off (needs the platform AI service; behaviour without it `[unverified]`). Descriptions come from the dbt
`schema.yml`; `03-kafka/catalog_docs.yml` documents the Kafka-only objects (`merge_state`, `_kafka_metadata`).
Reference run: about 44 min for three paths with `--no-deep-keys` ([durations](durations.md)).

**Ownership.** Objects created here carry `[owner:<DEMO_NAME>]` in their description (older
ones are recognised by the quoted `DEMO_NAME`). A same-named project without the marker is
refused, a foreign DSD or platform-connection credential is left unchanged with a WARN —
unless `--adopt-foreign`. `--drop` never deletes unmarked objects; it lists them as KEEP.
A lookup that answers 401/403/5xx raises instead of reading as "absent", so a drop that
cannot tell what exists deletes nothing.

**`--mark-owned`** is the one-step repair for objects that *are* this demo's but have no
marker — created by hand, through an MCP tool, or before the marker existed. It lists the
same-named project, governed catalog, platform connection and Presto DSD, appends
`[owner:<DEMO_NAME>]` to the description of each one that lacks it after you type **`MINE`**
(`--yes` skips; refused non-interactively without it; `--dry-run` prints the writes), and
reads each one back: exit 1 when one is not marked. From then on `catalog --drop` and
`bin/demo reset` **delete** those objects, so only claim what no other demo uses. The
description writes (`PATCH /v2/projects/{guid}`, `PATCH /v2/catalogs/{guid}`, a json-patch on
the connection and on the DSD) are `[unverified]` live — see the `ikc-rest-api` skill.

**Re-runs.** An unfinished earlier import or enrichment run is waited on, never started
twice (`Canceling`/`Paused` count as busy). An enrichment whose saved category scope names
no live category (the glossary was dropped and re-imported) is recreated automatically.
Problems — import scope or connection drift, a project connection pointing at another
platform connection, no published governance categories (the enrichment is then
skipped), a non-`Completed` enrichment, documentation writes that failed, catalog settings
— are listed at the end; `--strict` turns them into exit codes (also for a `--dry-run` that
collected problems: exit 4).

### `reporting-db`

`bin/demo reporting-db [options]` (`scripts/governance/provision_reporting_pg.py`) —
PostgreSQL 18 in namespace `cpd-postgres`, a CPD connection + DSD, the reporting roles for
the CPD admin user, and the IKC reporting data-mart registration. It is the `reporting` stage of
`run-all`, **on by default**. Details: [Reporting database](../operations/reporting-database.md).

| Option | Meaning |
|---|---|
| `--dry-run` | Print the writes instead of doing them — read-only: no run lock, no `last-status.json`, no oc login (also with `--drop`) |
| `--skip-deploy` | The database already exists (refused while no password is set) |
| `--skip-roles`, `--roles-only` | Leave the CPD admin user's roles alone / only grant them |
| `--skip-register`, `--register-only` | No IKC reporting registration / only that |
| `--reset` | Reset the reporting registration first (after a FAILED sync) |
| `--strict` | Pass a failed step on as the exit code (run-all passes it and records `warn`) |
| `--drop [--yes]` | Remove registration (only when it uses our connection), connection, DSD and the namespace (only with the `app.kubernetes.io/part-of=ibmas-lakehouse-demo` label) |

The deploy script runs every time (it re-syncs the Secret, role password and both schemas
even when the pod is running) and refuses a `cpd-postgres` namespace without the part-of
label. The password is `WXD_REPORTING_PG_PASSWORD`; when it is empty a random one is
generated into `.env` — never the CPD admin password, never on a command line. A
registration whose zone does not cover the project and governed catalog is reset and
registered again; if that register then fails, IKC reporting is **off** (the data in the
database is kept) until `bin/demo reporting-db --register-only` succeeds — the error says so.
The zone schema is `WXD_REPORTING_PG_ZONE_SCHEMA` (default `manufacturing`). The names are
`WXD_CPD_PG_CONNECTION` / `WXD_CPD_PG_DSD` (a fresh `.env` gets
`<DEMO_NAME>-reporting-pg-con` / `-dsd` from setup; unset they are
`ibmas-reporting-postgres-con` / `-dsd`). `--drop` keeps the `ibmas-demo-reporting` group and
the roles added to the CPD admin user and prints where to remove them. Without `--strict`,
`bin/demo reporting-db` exits 0 even when a step failed.

### `mcp-check`

`bin/demo mcp-check [--fix] [--quiet]` shows which cluster every MCP server in `.mcp.json`,
`.bob/mcp.json` and `.codex/config.toml` targets, and which client reads each file. `.env`
(`WXD_CPD_HOST`) wins; `--fix` syncs only the active server's credentials from `.env` and
never repoints a host; `--quiet` prints only problems. Without `--fix` it is read-only (own log, no
run lock). Exit 0 = unambiguous and matching `.env`, 1 = problems found.

### `ru-metric`

`bin/demo ru-metric [show|check|monitor] [--days N] [--json] [--out FILE] [--open] [--no-status-page] [--serve] [--port N] [--api URL --user U (--password-stdin|--token-stdin)]`
reads the licence metering of the watsonx services from the IBM License Service (RU and VPC, the peak
day of each product and of its bundled products) and the Usage Metering Service (adoption metrics, MAU).
It checks first and says what is missing and where it is expected. `show` (default) prints RU and VPC
per service, the totals and the UMS series; `check` prints only the availability and the URLs; `monitor`
writes `.state/ru-metrics.html` (Understand: guided overview, bundled parts with the VPC -> RU conversion
`ceil(VPC x b / a)` checked against the licence information, integration / DataStage / Databand, the three
licence documents with supporting programs and restrictions; Evidence: timeline, every product, UMS,
re-computed validation, cluster and all installed product custom resources; Source: raw input as a
collapsible JSON tree, sources and connection, the License Service status page; `--open` shows it). The
**Stack** page draws each licence as principal / bundled / supporting / not-counted boxes filled from the cluster, and
answers the Records rounding rule of the intelligence LI (1000 Records : 40 RU, rounded up to the next 1000). **Manual commands** gives the same requests as copy-paste `curl` or `httpie` + `jq` recipes (route address, the reader-token secret
`ibm-licensing-default-reader-token`, pinning the route's self-signed certificate instead of `-k`, products, bundled parts, a
conversion re-check, UMS, pod annotations, ILS log), also as a downloadable script. **Export PDF / JSON**
on the page makes a PDF report (diagrams, bars, charts, checks, native API answers as appendix; the browser's print
dialog, "Save as PDF"), the native License Service / UMS answers as pretty JSON, or a support bundle;
`monitor --serve` serves the same page on `http://127.0.0.1:8793/` with a Refresh button and a Connection
form (API URL, user, password or token; loopback only, Host/Origin checked; only the resulting token is kept in
`.state/ru-monitor.kubeconfig`, mode 0600, removed on Disconnect or exit). A saved file cannot log in:
use `--api URL --user U --password-stdin` (secret from stdin, never argv) to read another cluster than `.env`'s.
The headline is the three principal programs (watsonx.data Premium, intelligence, integration); everything
else the meter sees is classified from the data (add-on, platform, or history = reported earlier, no running
pod carries its id), so any other installed product shows up without a code change. The License Service route has a self-signed certificate, so the API is queried inside
its pod over loopback (`oc exec`, token on stdin): no TLS check is disabled. Read-only (own log, no run
lock). The RU total is the sum of each product's own peak day, an upper bound. Exit 0 = every check ok,
1 = something missing. Source: `scripts/ops/ru_metrics.py`.

### `features`

`bin/demo features [status|enable|disable] [--only semantic,otel,lineage] [--dry-run] [--yes] [--json] [--resend]`
switches the semantic layer integration, OpenTelemetry and IBM Manta Data lineage tiles of the watsonx.data **Configurations** page with the
REST calls the page makes; everything it needs (host, instance, engine, key, cluster login) comes from `.env`.
Semantic layer = `POST` / `DELETE /sal_integration` (Zen API key and Presto engine from `.env`; a registration after a removal fails once on a hidden leftover catalog, which `enable` deletes before retrying). OpenTelemetry = our Prometheus in namespace `lakehouse-otel` + tool + metrics diagnostic; the operator restarts the
Presto engine with a collector sidecar (minutes), and `enable` only succeeds with the collector `running` and fresh
Presto series in that Prometheus. Manta = `PATCH /integrations/manta563` `active` / `inactive` (events and graph stay).
`status` (default) prints ON / OFF / PENDING (`--json` adds the detail); `disable` asks you to type `DISABLE`
(`--yes` skips, refused without a terminal otherwise). `--dry-run` and `status` take no lock. `build` / `revert` are
the old names. Exit 0 ok, 1 a switch failed or aborted, 2 unknown feature. Page with screenshots:
[watsonx.data switches](../operations/watsonx-data-features.md). Source: `scripts/ops/features.py`.

### DataStage commands

| Command | Meaning |
|---|---|
| `datastage-demo [--build] [--drop [--yes]]` | Build and run the demo flow (bronze → silver summary), verify, refresh its metadata import and push a hand-built OpenLineage event to Manta. The wrapper always passes `--create --run --verify` to the flow script, so `--build` (write the JSON) changes nothing here. Re-runs delete only its own assets by exact name. `--drop` lists them and asks for `DELETE` (`--yes` skips; refused non-interactively without it), then stops without building or running |
| `datastage-export` | Download the live flow to `flows/` (no options; the flow must exist in the project) |
| `datastage-import [--run]` | Re-deploy `flows/`; `--run` also compiles, runs and emits lineage |
| `datastage-lineage [--dry-run] [--dump]` | Re-push the OpenLineage event without re-running the flow. `--dump` prints the event JSON (implies `--dry-run`). Exit 0 sent or dry run, 1 `OPENLINEAGE_MANTA_URL` unset / no Presto namespace, 2 Manta did not take it |
| `datastage-native-scan [--dry-run] [--status] [--force-recreate]` | The native DataStage → Manta lineage import. **Fails on this CPD build** with `getDatasourceDefinitionInfo() is null`; creates the native-lineage probe DSD when missing |

The project is `WXD_DATASTAGE_PROJECT_NAME`, else `WXD_CPD_PROJECT`, else
`ibmas-dlh-medallion-project`; `datastage-demo` resolves its id by name and exports
`WXD_DATASTAGE_PROJECT_ID` (an explicit value wins, with a warning).

The OpenLineage push is the active **workaround** while the native scan fails, and it is
opt-in by command: only `datastage-demo`, `datastage-import --run` and `datastage-lineage`
send it (and only when `OPENLINEAGE_MANTA_URL` is set) — never `run-all` or `dbt`. It shows in
the graph as an "OpenLineage Job" node, not as DataStage's own flow lineage. See
[lineage options](../governance/lineage-options.md).

### Maintenance scripts outside `bin/demo`

| Script | What it does |
|---|---|
| `bash scripts/ops/drop_schema.sh [--dry-run] [--yes]` | Drops only the raw schema (`WXD_INGEST_SCHEMA`, else `${WXD_SCHEMA}_raw`, read from `.env`) table by table, then the schema, and reads it back. Asks for a typed `DELETE`; refuses non-interactive runs without `--yes`. Exit 0 only when the schema is verified gone. `bin/demo ingest --force` (DROP + reload per table) is usually what you want instead — see `scripts/ops/README.md` |
| `scripts/ops/check-wkc-lineage-config.sh [--check\|--fix]` | Checks that the WKC CR is set up for the Neo4j lineage backend (`useFDB: false`, `enableKnowledgeGraph: true`). **Read-only by default** (`--check`: exit 1 when wrong); only `--fix` patches the CR or nudges a reconcile. A field it cannot read exits 2 with nothing changed. Inside the checkout it uses the `.env` oc login; a guard cron job must pass `--fix` explicitly |

### Commands without options

These reject any argument (see *how options are checked* above).

| Command | What it does |
|---|---|
| `excel` | Convert `data/input/excel/*.xlsx\|xls` into CSVs under `data/input/csv/` (no Excel file is not an error: exit 0) |
| `metabase-repair` | Replace the Metabase password sentinel with the real key |
| `om-ingest` | Run all 4 OpenMetadata ingestion passes. Run `bin/demo dbt docs generate` first: a missing `target/catalog.json` or `manifest.json` stops it before any container work, a `catalog.json` older than `manifest.json` warns. Uses bin/demo's container runtime (docker or podman) and the compose plugin; rendered configs with secrets live in a private temp dir removed on exit |
| `help [command\|topic]` | Overview, per-command help, or a topic; an unknown name exits 1 |

---

## What each command runs

| Command | Script |
|---|---|
| `setup` | `scripts/setup/prepare_env.py` (+ `scripts/data/csv_to_seeds.py`, `scripts/data/excel_to_csv.py`) |
| `env` | `scripts/setup/prepare_env.py` |
| `token`, `rotate` | `scripts/setup/get_token.py` |
| `excel` | `scripts/data/excel_to_csv.py` |
| `upload` | `scripts/data/upload_assets.py` |
| `data status` | `upload --check` + `ingest --check` + the recorded state |
| `ingest` | `scripts/ingest/cpdctl_ingest.py` |
| `dbt` | `scripts/setup/dbt_env.sh` |
| `governance` | `scripts/governance/provision_ikc.py` (`check`: `scripts/governance/check_ikc_sources.py`) |
| `catalog` | `scripts/governance/provision_cpd_catalog.py` + `document_catalog.py` |
| `reporting-db` | `scripts/governance/provision_reporting_pg.py` + `deploy_reporting_postgres.sh` |
| `mcp-check` | `scripts/setup/check_mcp_cluster.py` |
| `datastage-*` | `scripts/datastage/create_complaints_status_summary_flow.py`, `emit_datastage_lineage.py`, `manta_data_lineage_scan.py` |
| `spark` | `scripts/spark/submit_job.py`, `scripts/spark/check_status.py` |
| `docker` | `<docker\|podman> compose -f docker/docker-compose.yml` |
| `run-all` | the stage commands above, in order |
| `preflight` | `scripts/setup/preflight.py` |
| `status` | `scripts/setup/status_dashboard.py` (shared probes in `scripts/lib/health.py`) |
| `om-ingest` | `docker/openmetadata/ingestion/run-ingestion.sh` |
| `reset` | `01-dbt/macros/drop_demo_schemas.sql`, `provision_ikc.py --drop-only`, `provision_reporting_pg.py --drop`, `provision_cpd_catalog.py --drop` + inline cleanup |

Each script directory has its own README with full option documentation.

---

## Command Chaining

### Re-run without redoing the slow parts

```bash
bin/demo run-all --plan                   # what is stale, failed or fresh, and what each stage cost
bin/demo run-all --resume                 # only what is stale, failed or never ran
bin/demo run-all --keep-data              # skip upload + ingest, redo the rest
bin/demo data status                      # would upload or ingest do anything?
bin/demo reset --soft                     # wipe remote + docker, keep .env, seeds, certs
bin/demo run-all --from setup --skip upload   # rebuild after a reset that kept the upload
bin/demo reset --keep-data                # keep the uploaded inputs AND the raw tables
bin/demo run-all --from setup --skip upload --skip ingest
```

### Full run from scratch, including a wipe

| # | Command | Why |
|---|---|---|
| 0 | `cp .env ~/env-backup-$(date +%F-%H%M)` | **Reset rewrites `.env` minimal.** Take your own copy first |
| 1 | `bin/demo reset --yes` | Wipes 8 schemas, IKC, CPD chain, reporting PostgreSQL, 7 volumes, `certs`, seeds; `.venv` kept |
| 2 | `cp .env.backup.* .env` | Restore the full file — needed only while `WXD_OC_PASSWORD` is a placeholder |
| 3 | `bin/demo setup --no-oc --no-fetch-tokens` | Rebuild venv, packages, seeds, CA cert |
| 4 | `bin/demo dbt debug` | **Gate** — do not continue until this passes |
| 5 | `bin/demo docker up` | Start Marquez, Metabase, OpenMetadata |
| 6 | `bin/demo upload` | Seeds + Spark app → MinIO |
| 7 | `bin/demo ingest --wait` | Raw Iceberg tables (10–30 min) |
| 8 | `bin/demo dbt run` | Build the 12 models |
| 9 | `bin/demo dbt test` | Verify — expect `PASS=86 WARN=1 ERROR=0` |
| 10 | `bin/demo governance` | Publish the IKC model |
| 11 | `bin/demo spark submit --submit` | Spark medallion (optional) |
| 12 | `bin/demo dbt docs generate` | Writes `catalog.json` |
| 13 | `bin/demo om-ingest` | 4 OpenMetadata passes |

```bash
cp .env ~/env-backup-$(date +%F-%H%M)
bin/demo reset --yes
cp .env.backup.* .env
bin/demo setup --no-oc --no-fetch-tokens
bin/demo dbt debug
bin/demo docker up
bin/demo upload
bin/demo ingest --wait
bin/demo dbt run
bin/demo dbt test
bin/demo governance
bin/demo spark submit --submit
bin/demo dbt docs generate
bin/demo om-ingest
```

With a real `WXD_OC_PASSWORD` in the rewritten `.env`, steps 2–13 are simply
`bin/demo run-all --from setup` (add `--with docker`).

!!! warning "Do not chain a reset unattended"
    Steps 1–2 are the only ones that destroy anything, and step 2 depends on the
    backup filename from step 1. Run those two by hand, check `.env` looks right,
    then chain from step 3 onward.

### Reload the data, keep the environment

| # | Command | Why |
|---|---|---|
| 1 | `bin/demo upload` | Push changed seeds to MinIO |
| 2 | `bin/demo ingest --wait` | Reload raw — each job drops its table first |
| 3 | `bin/demo dbt run` | Rebuild every layer |
| 4 | `bin/demo dbt test` | Verify |

```bash
bin/demo upload
bin/demo ingest --wait
bin/demo dbt run
bin/demo dbt test
```

### Daily refresh

| # | Command | Why |
|---|---|---|
| 1 | `bin/demo token` | Bearer tokens expire — refresh before a long run |
| 2 | `bin/demo dbt run` | Rebuild from the existing raw layer |
| 3 | `bin/demo dbt test` | Verify |

```bash
bin/demo token
bin/demo dbt run
bin/demo dbt test
```

### Rebuild governance only

| # | Command | Why |
|---|---|---|
| 1 | `bin/demo governance --drop-only` | Remove the `Manufacturing Lakehouse` subtree, scoped by category ID |
| 2 | `bin/demo governance` | Import and publish fresh |
| 3 | `bin/demo governance --verify-only` | Confirm `draft=0` |

```bash
bin/demo governance --drop
bin/demo governance --verify-only
```

`--drop` does steps 1 and 2 in one call.

### Local services only

```bash
bin/demo docker down
bin/demo docker up
bin/demo metabase-repair
```

Use after a credential rotation, when Metabase shows a password error but the
lakehouse is untouched.

---

## The three checks that matter

| Check | How | Pass condition |
|---|---|---|
| Ingest really loaded | `SELECT count(*) FROM iceberg_data.dbt_lh_01_raw.raw_sap_operations` | `66496` |
| dbt ↔ Spark parity | two-way `EXCEPT` on `gold_production_quality_kpi` | `0` and `0` |
| Governance published | `bin/demo governance --verify-only` | `draft=0` on every row |

```sql
-- dbt vs Spark Gold parity. Row counts alone prove nothing:
-- every layer once had identical counts while 473 of 1000 rows differed.
WITH d AS (SELECT plant_id, reporting_month, order_type, total_orders
           FROM iceberg_data.dbt_lh_04_gold.gold_production_quality_kpi),
     s AS (SELECT plant_id, reporting_month, order_type, total_orders
           FROM iceberg_data.spark_lh_04_gold.spark_gold_production_quality_kpi)
SELECT (SELECT count(*) FROM (SELECT * FROM d EXCEPT SELECT * FROM s)) AS only_in_dbt,
       (SELECT count(*) FROM (SELECT * FROM s EXCEPT SELECT * FROM d)) AS only_in_spark;
```

---

## When something fails

| Symptom | Cause | Action |
|---|---|---|
| `503` / `502` from Presto | engine restarting | Wait ~60s and retry |
| `authenticator was not loaded` | coordinator still booting | Wait, then retry |
| `401` on a cluster call | token expired, or the key was rotated elsewhere | `bin/demo token`; if it says the key is rejected, copy the current key from the other checkout or `bin/demo rotate` |
| exit 75, "another bin/demo … is running" | the run lock is held | wait (`bin/demo status` shows the RUNNING command), or remove `.state/demo.lock` if that pid is gone |
| An ingest job dies in seconds | cluster instability | Re-run step 8; it is idempotent |
| `Multiple entries with same key: AccessControlInfo` | query resolves **two Presto views** | Rewrite off a CTE — a view plus base tables is fine |
| dbt `ERROR` after a type change | Iceberg has no such promotion | Drop that table, re-run |
| Metabase password error | key rotated | `bin/demo rotate` |

!!! tip "Check Presto before debugging anything"
    Most one-off failures are the engine, not your command.

    ```bash
    curl -sk -o /dev/null -w '%{http_code}\n' "https://$WXD_HOST/v1/info"
    ```

    **`401` means healthy** — reachable and asking for authentication. `503`
    means the engine is down.

---

## Environment variables that change behaviour

| Variable | Default | Effect |
|---|---|---|
| `WXD_SCHEMA` | `dbt_lh` | dbt schema prefix — renames every dbt layer |
| `WXD_SPARK_SCHEMA` | `spark_lh` | Spark schema prefix |
| `WXD_SPARK_DRY_RUN` | `true` | `false` **on the command line** submits (same as `spark submit --submit`); a `.env` value alone does not |
| `LINEAGE_STRICT` | `0` | `1`: `dbt run\|build` exits 1 when lineage was not delivered |
| `WXD_OPENSHIFT_CA` | pinned on first contact | CA bundle for the OpenShift API + OAuth route |
| `WXD_REPORTING_PG_PASSWORD` | generated into `.env` | reporting PostgreSQL password |
| `DEMO_NAME` | `ibmas-lakehouse-demo` | owner marker `[owner:<DEMO_NAME>]`, the DataStage probe DSD name, and — on a fresh `.env` — every `WXD_CPD_*` name |
| `MB_SETUP_PASSWORD` | generated by the first `docker up` of a new stack | Metabase admin password (a stack created earlier keeps its own) |
| `WXD_GOLD_MATERIALIZED` | `view` | Folder default for a gold model that sets no `materialized` itself. A model's own config wins: `gold_production_quality_kpi` is a table, the other two gold models are views |
| `OPENLINEAGE_URL` | `http://localhost:5020` | dbt lineage target |
| `OPENLINEAGE_SPARK_URL` | in-cluster service | Spark lineage target |
| `OPENLINEAGE_MANTA_URL` | unset | Manta lineage target (dbt emits to it **and** Marquez when both are up) |
| `OM_AUTO_INGEST` | `0` | `1` runs OpenMetadata Pass 2 after every dbt run |
| `DEMO_CONTAINER_CLI` | auto | `docker` or `podman` — otherwise the first whose daemon answers |
| `DEMO_DEBUG` / `DEMO_COLOR` / `DEMO_ASCII` / `DEMO_TIMESTAMPS` | — | output controls (`--debug`, `--no-color`, `--ascii`, `--no-timestamps`) |
| `DEMO_NO_LOG` / `DEMO_LOG` | — | disable / choose the run log |
| `DEMO_SKIP_PREFLIGHT` | — | `1` = `--skip-preflight` (also skips setup's input check) |
| `DEMO_ASSUME_YES` | — | `1`: rotate and `token --refresh-key` do not ask (`run-all --yes` sets it); `reset` and `docker down -v` ignore it |
| `DEMO_UI` | `plain` | `none`: never prompt — the menu and `run-all -i` refuse |
| `WXD_RA_FRESH_HOURS` | `24` | `run-all --resume` freshness window |

See [Environment Variables](env-vars.md) for the complete list, including the CPD object names
(`WXD_CPD_*`) and the other `DEMO_*` switches.

Product documentation: [Kafka UI](https://github.com/kafbat/kafka-ui).
