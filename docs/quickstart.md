# Quick start

In about 13 minutes of run time you go from an empty folder to three finished Gold tables on your own cluster. You clone the code, tell it where your cluster is, and start one command; the rest is automatic. Check [What you need](requirements.md) first, and read [Check that it works](verify.md) afterwards.

This runs the **[dbt](https://docs.getdbt.com/) path**: it loads the raw tables and builds Bronze, Silver and Gold. Governance, the Docker services, [Spark](https://spark.apache.org/docs/latest/) and [Kafka](https://kafka.apache.org/documentation/) are switched off; you turn them on in [Configure](configure.md). Check [What you need](requirements.md) first.

## 1. Get the code

Clone the repository and change into it.

```bash
git clone https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc.git
cd ibmas-manufacturing-lakehouse-ikc
```

## 2. Edit .env: set the required values

Copy the example file, then fill in the few values only you can know.

```bash
cp .env.example .env
```

**Three values are required**, because nothing else can find your cluster: the [OpenShift](https://docs.redhat.com/en/documentation/openshift_container_platform) API URL (`WXD_OPENSHIFT_API`, for example `https://api.cluster.example.com:6443`), a cluster-admin user (`WXD_OC_USER`) and its password (`WXD_OC_PASSWORD`, or a token in `WXD_OC_TOKEN` instead). Open `.env` and set them. They are listed here from the settings file:

<!-- options-required:start (written by scripts/options-doc.py, do not edit by hand) -->
Open `.env` and set the values below. **Every other setting has a default** and can stay as it is.

| Setting | Required? | Example | What to put there |
|---|---|---|---|
| `WXD_OPENSHIFT_API` | **required** | `https://api.cluster.example.com:6443` | The full address of the OpenShift API server, with `https://` and the port. It is the server address, not the name of a kubeconfig context. Setup logs in to it and keeps the login in `.state/kubeconfig`, so your own `~/.kube/config` is never used or changed. |
| `WXD_OC_USER` | **required** | `kubeadmin` | An OpenShift user with the cluster-admin role. `kubeadmin` is the built-in one; any cluster-admin account works. If you set `WXD_OC_TOKEN`, the token is used instead of user and password. |
| `WXD_OC_PASSWORD` | **required** | `<your-password>` | The password of `WXD_OC_USER`. Setup cannot find it for you, because OpenShift stores it only as a hash. It is masked in logs and never put on a command line. |
| `WXD_CPD_PASSWORD` | recommended | `<cpd-admin-password>` | The password of the Cloud Pak for Data (CPD) admin user. Unset, setup reads it from the secret `platform-auth-idp-credentials` through your `oc` login. You need it yourself only with `setup --no-oc`, or to log in to governance and catalog with `--auth password`. |
| `DEMO_NAME` | recommended | `ibmas-lakehouse-demo-b` | The identity of this demo. It is the owner marker on every CPD object, the prefix of the object names on a fresh `.env`, and the same string as the local Docker Compose project name. Pick a unique value when several demos share one cluster. |

The complete file with every setting, its default and what it changes: [Full `.env` example](configure.md#full-env-example).
<!-- options-required:end -->

Everything else has a default or is written by the setup itself: roughly 40 values such as the CPD host, the [watsonx.data](https://www.ibm.com/docs/en/watsonx/watsonxdata) instance, the [Presto](https://www.ibm.com/docs/en/watsonx/watsonxdata) and Spark engines, the API key, the [MinIO](https://min.io/docs/minio/linux/index.html) keys and the schema names. A value you set yourself always wins. `bin/demo` also sets `.env` to mode 0600. If you start without a `.env` on a terminal, a first-run wizard asks for the three values. The complete file is in the [full .env example](configure.md#full-env-example); every setting is explained in [Configure](configure.md#every-option-by-topic).

## 3. Start

Optional first: see what will happen without changing anything.

```bash
bin/demo preflight
bin/demo run-all --plan
```

Then run it:

```bash
bin/demo run-all
```

This runs four stages one after the other. The times are the repository's own seed estimates (the repository keeps them in `scripts/lib/runlog.py`), not a measurement of one run:

| Stage | What it does | About |
|---|---|---|
| setup | Checks the input files, builds `.venv`, installs `cpdctl`, converts the sources to seed CSVs, logs in to OpenShift, writes `.env` and the connection files | 110 s |
| upload | Copies the CSVs and the Spark app to MinIO | 25 s |
| ingest | Loads four raw tables through `cpdctl` Spark jobs | 590 s |
| dbt | `dbt run`: Bronze, Silver and Gold | 70 s |

Plan on **about 13 minutes**. After a failure, `bin/demo run-all --resume` continues where it stopped. A stage table is printed before the run starts; if a stage fails, the command exits with code 1.

## What now?

These are the usual next steps.

* Check the results in the terminal and the web pages: [Check that it works](verify.md).
* Add governance, local dashboards, or the Spark and Kafka paths: [Configure](configure.md).
* Something failed: [Troubleshooting](troubleshooting.md).

Official documentation: [cpdctl](https://github.com/IBM/cpdctl).

Next: [Check that it works](verify.md).
