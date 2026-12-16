# watsonx_data/

The watsonx.data connection JSONs. `bin/demo setup` **builds** both from the cluster on
every run (`scripts/setup/build_presto_json.py --all`, also on a blank system) and
`scripts/setup/prepare_env.py` reads them to populate `.env` and write the CA certificate.

```
watsonx_data/
├── instance_details.json   ← Presto engine  ("Presto (Java)")  — built by setup
└── spark_details.json      ← Spark engine   ("Spark v4.0")     — built by setup
```

## Fallback without `oc`: export them from the UI

```
watsonx.data UI → Configurations → Engine and service connection details
```

Select an engine with its radio button, expand it, then **Export JSON**.
Match on the engine **type** shown on the right, not on the instance-specific
engine name.

Use *Export JSON* rather than selecting the certificate text by hand — the
`ssl_certificate` box is scrollable, and copying only the visible lines
produces a truncated, unusable PEM chain.

## What is read from them

| File | Keys consumed | Result |
|------|---------------|--------|
| `instance_details.json` | `instance_id`, `engine_host`/`host`, `engine_port`/`port`, `engine_id`, `ssl_certificate` | `WXD_INSTANCE_ID`, `WXD_HOST`, `WXD_CPD_HOST`, `WXD_PORT`, `WXD_PRESTO_ENGINE_ID`, `certs/watsonxdata-ca.pem` |
| `spark_details.json` | `spark_engine_id` (older exports: `engine_id`) | `WXD_SPARK_ENGINE_ID`, from which every other `WXD_SPARK_*` value is derived |

Setup stops when it can neither build nor read `instance_details.json` (none of API key, CPD password or `.env` oc
login to build it from, and no export). Engine values come only from these files; with several
engines the one the file already names stays selected while it runs, then `WXD_*_ENGINE_ID` from `.env`. Without `spark_details.json` the Spark medallion path is skipped and everything
else still runs.

## Naming matters

`prepare_env.py` auto-detects exactly `spark_details.json`. A file named
anything else — `instance_details.spark.json`, for example — is silently
ignored. Either rename it or pass `--spark-json <path>` explicitly.

## Not committed

Both files are git-ignored (`.gitignore`: `watsonx_data/instance_details.json`, `watsonx_data/spark_details.json`). They embed the CA
certificate chain and identify the instance.

The sibling `ibmas-watsonxdata-dbt` project uses the same cluster and Presto engine, but do not copy
the file across: engine ids drift, and `bin/demo setup` rebuilds it from the cluster in seconds.

## Building them by hand

`python scripts/setup/build_presto_json.py` writes `instance_details.json` from the cluster
(instance id from zen-data, engine from `/lakehouse/api/v3/presto_engines`, certificate chain from the
routes). `--check` compares with the live cluster, `--stdout` only prints. `--spark` builds `spark_details.json` (from `/spark_engines`), `--all` both. `bin/demo setup` runs `--all`
on every run. Without an API key (a blank system) it authenticates with a bearer token from
`WXD_CPD_PASSWORD` (or the platform secret), and checks TLS against the ingress CA read
through the `.env` oc login; with `--all`, one file failing does not stop the other.
