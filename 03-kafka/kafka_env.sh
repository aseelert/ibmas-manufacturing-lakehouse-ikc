# shellcheck shell=bash
# =============================================================================
#  03-kafka/kafka_env.sh - shared helpers of the Kafka add-on shell scripts
# -----------------------------------------------------------------------------
#  SOURCED, never executed (deploy_connectors.sh, build_truststore.sh,
#  expose_minio_route.sh, create_topics.sh, kafka-compose).  One place for:
#
#    - logging helpers                      info / success / warn / error / step
#    - .env loading + the derived settings  kafka_load_env
#    - the python interpreter               kafka_python
#    - TLS-verified MDS REST calls    kafka_pyhelper  (modes: secrets, namespace, render)
#
#  Settings it derives (an explicit value in .env always wins):
#    WXD_SCHEMA            dbt_lh
#    WXD_KAFKA_SCHEMA      kafka_lh_02_bronze        Iceberg namespace the sinks write to (BRONZE: the
#                                                    Kafka path has no raw layer; tables bronze_<source>)
#    WXD_ICEBERG_WAREHOUSE ${WXD_CATALOG:-iceberg_data} catalog name in watsonx.data
#    WXD_MDS_REST_URI      https://ibm-lh-lakehouse-mds-rest-<ns>.<apps domain>/mds/iceberg
#                          (<apps domain> = WXD_CPD_HOST minus its first label,
#                           <ns> = WXD_OPENSHIFT_NAMESPACE, default cpd-instance)
#    KAFKA_CONNECT_URL     http://localhost:38083
#    KAFKA_TRUSTSTORE_PASSWORD  changeit  (a truststore holds only public CA certs)
#
#  Auth: `Authorization: Basic base64(WXD_USER:WXD_API_KEY)` (live probe, .state/kafka-probe.md:
#  200, no expiry; Bearer JWT expires after 12 h, ZenApiKey -> 400, /v1/oauth/tokens -> 500).
#  A rotated API key breaks the sink: re-run deploy_connectors.sh.
#  Nothing here prints a secret.  The Basic auth value and the MinIO keys go to ONE
#  file, .state/kafka-secrets/mds.properties (0600, .state/ is gitignored), which
#  Kafka Connect reads through its FileConfigProvider - they never appear in
#  argv, in a connector config, or in the Connect config topic.
# =============================================================================

KAFKA_LIB_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "${KAFKA_LIB_DIR}/.." && pwd)"

# ---------------------------------------------------------------------------
#  Logging (scripts/lib has no log.sh; keep the old [OK]/[WARN]/[ERROR] look)
# ---------------------------------------------------------------------------
info()    { echo "  [INFO]  $*"; }
success() { echo "  [OK]    $*"; }
warn()    { echo "  [WARN]  $*" >&2; }
error()   { echo "  [ERROR] $*" >&2; }
step()    { echo ""; echo ">> $*"; }

# ---------------------------------------------------------------------------
#  kafka_load_env - source .env, then fill in the derived settings
# ---------------------------------------------------------------------------
kafka_load_env() {
  if [[ -f "${REPO}/.env" ]]; then
    # shellcheck disable=SC1091
    set -a; source "${REPO}/.env"; set +a
  fi

  export WXD_SCHEMA="${WXD_SCHEMA:-dbt_lh}"
  export WXD_KAFKA_SCHEMA="${WXD_KAFKA_SCHEMA:-kafka_lh_02_bronze}"
  export WXD_ICEBERG_WAREHOUSE="${WXD_ICEBERG_WAREHOUSE:-${WXD_CATALOG:-iceberg_data}}"
  export KAFKA_CONNECT_URL="${KAFKA_CONNECT_URL:-http://localhost:38083}"
  export KAFKA_TRUSTSTORE_PASSWORD="${KAFKA_TRUSTSTORE_PASSWORD:-changeit}"
  export KAFKA_SECRETS_DIR="${KAFKA_SECRETS_DIR:-${REPO}/.state/kafka-secrets}"
  # Inside the compose network (the connector runs there, not on the host)
  export KAFKA_BOOTSTRAP_INTERNAL="${KAFKA_BOOTSTRAP_INTERNAL:-kafka:9092}"
  export SCHEMA_REGISTRY_INTERNAL_URL="${SCHEMA_REGISTRY_INTERNAL_URL:-http://schema-registry:8081}"
  export KAFKA_ICEBERG_CONTROL_TOPIC="${KAFKA_ICEBERG_CONTROL_TOPIC:-mfg-iceberg-control}"

  # <apps domain> and <namespace> come from the CPD host, as everywhere else in this repo
  local cpd_host="${WXD_CPD_HOST:-}"
  cpd_host="${cpd_host#http://}"; cpd_host="${cpd_host#https://}"; cpd_host="${cpd_host%%/*}"
  export KAFKA_APPS_DOMAIN="${KAFKA_APPS_DOMAIN:-${cpd_host#*.}}"
  export KAFKA_OCP_NAMESPACE="${WXD_OPENSHIFT_NAMESPACE:-cpd-instance}"
  if [[ -z "${WXD_MDS_REST_URI:-}" && -n "${KAFKA_APPS_DOMAIN}" ]]; then
    WXD_MDS_REST_URI="https://ibm-lh-lakehouse-mds-rest-${KAFKA_OCP_NAMESPACE}.${KAFKA_APPS_DOMAIN}/mds/iceberg"
  fi
  export WXD_MDS_REST_URI="${WXD_MDS_REST_URI:-}"
  export KAFKA_MDS_HOST="${WXD_MDS_REST_URI#*://}"; KAFKA_MDS_HOST="${KAFKA_MDS_HOST%%/*}"; KAFKA_MDS_HOST="${KAFKA_MDS_HOST%%:*}"
  local minio="${WXD_OBJECT_STORE_ENDPOINT:-}"
  minio="${minio#*://}"; minio="${minio%%/*}"; minio="${minio%%:*}"
  export KAFKA_MINIO_HOST="${minio}"
}

# ---------------------------------------------------------------------------
#  kafka_python - the repo venv when there is one, else python3
# ---------------------------------------------------------------------------
kafka_python() {
  if [[ -x "${REPO}/.venv/bin/python" ]]; then echo "${REPO}/.venv/bin/python"; else command -v python3; fi
}

# ---------------------------------------------------------------------------
#  kafka_pyhelper MODE [args...]
#    secrets              Basic auth value (WXD_USER:WXD_API_KEY) + MinIO keys
#                         -> .state/kafka-secrets/mds.properties (0600); prints no secret.
#                         Never calls GET /usermgmt/v1/user/apiKey (that rotates the key)
#    namespace            verify MDS with that header (GET /v1/config), create the namespace
#                         WXD_KAFKA_SCHEMA if it does not exist
#    render NAME TOPIC TABLE [--mask]   print one connector config as JSON
#  TLS: scripts/lib/tls.py (certs/watsonxdata-ca.pem, else the OS store).
# ---------------------------------------------------------------------------
kafka_pyhelper() {
  local py; py="$(kafka_python)" || return 1
  "${py}" - "$@" <<'PYEOF'
import base64, json, os, sys, time
from pathlib import Path

REPO = Path(os.environ["REPO_DIR"])
sys.path.insert(0, str(REPO / "scripts"))
sys.path.insert(0, str(REPO / "scripts" / "setup"))

mode = sys.argv[1]
env = os.environ.get


def secrets_file() -> Path:
    return Path(env("KAFKA_SECRETS_DIR")) / "mds.properties"


def prop_escape(v: str) -> str:
    return v.replace("\\", "\\\\").replace("\n", "").replace("\r", "")


def read_props(p: Path) -> dict:
    out = {}
    for line in p.read_text().splitlines():
        if "=" in line and not line.startswith("#"):
            k, v = line.split("=", 1)
            out[k.strip()] = v.replace("\\\\", "\\")
    return out


def die(msg: str) -> None:
    print(f"  [ERROR] {msg}", file=sys.stderr)
    sys.exit(1)


if mode == "render":
    name, topic, table = sys.argv[2], sys.argv[3], sys.argv[4]
    mask = "--mask" in sys.argv
    schema = env("WXD_KAFKA_SCHEMA")
    # Secrets are file-config-provider references: resolved inside the Connect worker at
    # (re)start time from /secrets/mds.properties; the config topic only stores the reference.
    ref = lambda key: "${file:/secrets/mds.properties:%s}" % key
    cfg = {
        "connector.class": "org.apache.iceberg.connect.IcebergSinkConnector",
        "tasks.max": "1",
        "topics": topic,
        # values are Avro in Schema Registry, keys plain strings
        "key.converter": "org.apache.kafka.connect.storage.StringConverter",
        "value.converter": "io.confluent.connect.avro.AvroConverter",
        "value.converter.schema.registry.url": env("SCHEMA_REGISTRY_INTERNAL_URL"),
        # watsonx.data MDS Iceberg REST catalog
        "iceberg.catalog.type": "rest",
        "iceberg.catalog.uri": env("WXD_MDS_REST_URI"),
        "iceberg.catalog.warehouse": env("WXD_ICEBERG_WAREHOUSE"),
        "iceberg.catalog.header.Authorization": ref("authorization"),
        # data files: MinIO behind the HTTPS route, path-style addressing
        "iceberg.catalog.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        "iceberg.catalog.s3.endpoint": env("WXD_OBJECT_STORE_ENDPOINT"),
        "iceberg.catalog.s3.path-style-access": "true",
        "iceberg.catalog.s3.access-key-id": ref("s3_access_key"),
        "iceberg.catalog.s3.secret-access-key": ref("s3_secret_key"),
        "iceberg.catalog.client.region": env("WXD_OBJECT_STORE_REGION") or "us-east-1",
        # topic -> table (append-only)
        "iceberg.tables": f"{schema}.{table}",
        "iceberg.tables.auto-create-enabled": "true",
        "iceberg.tables.evolve-schema-enabled": "true",
        "iceberg.tables.auto-create-props.format-version": "2",
        "iceberg.tables.auto-create-props.write.format.default": "parquet",
        "iceberg.tables.auto-create-props.write.parquet.compression-codec": "zstd",
        # lineage of every row: struct column _kafka_metadata {topic, partition, offset, timestamp}
        # (KafkaMetadataTransform, keys field_name / nested verified in iceberg-kafka-connect-transforms-1.9.2).
        # The merge job dedupes on _kafka_metadata.offset.
        "transforms": "kafkaMetadata",
        "transforms.kafkaMetadata.type": "org.apache.iceberg.connect.transforms.KafkaMetadataTransform",
        "transforms.kafkaMetadata.field_name": "_kafka_metadata",
        "transforms.kafkaMetadata.nested": "true",
        # control channel (the topic is created by create_topics.sh: broker auto-create is off)
        "iceberg.control.topic": env("KAFKA_ICEBERG_CONTROL_TOPIC"),
        "iceberg.kafka.bootstrap.servers": env("KAFKA_BOOTSTRAP_INTERNAL"),
        "iceberg.control.commit.interval-ms": env("KAFKA_ICEBERG_COMMIT_INTERVAL_MS") or "30000",
        "iceberg.control.commit.timeout-ms": env("KAFKA_ICEBERG_COMMIT_TIMEOUT_MS") or "60000",
        # a poison message fails the task visibly instead of being skipped
        "errors.tolerance": "none",
        "errors.log.enable": "true",
    }
    if mask:
        for k, v in list(cfg.items()):
            if not v.startswith("${") and any(w in k.lower() for w in ("secret", "password", "token", "credential", "authorization", "access-key")):
                cfg[k] = "****"
    print(json.dumps(cfg, indent=2, sort_keys=True))
    sys.exit(0)

# --- network mode: MDS REST over verified TLS -------------------
from lib import tls          # noqa: E402
tls.init()                   # before requests is imported
import requests              # noqa: E402

verify = tls.verify(label="kafka")

if mode == "secrets":
    # Authorization: Basic base64(WXD_USER:WXD_API_KEY) - proven live against the MDS REST (HTTP 200,
    # does not expire; same identity Presto uses). Bearer JWTs expire after ~12 h; ZenApiKey -> 400.
    api_key = env("WXD_API_KEY", "")
    if not api_key:
        die("WXD_API_KEY is not set in .env - run: bin/demo setup")
    user = env("WXD_USER") or "ibmlhapikey_" + (env("WXD_CPD_USERNAME") or "cpadmin")
    for k in ("WXD_OBJECT_STORE_ACCESS_KEY", "WXD_OBJECT_STORE_SECRET_KEY"):
        if not env(k):
            die(f"{k} is not set in .env")
    basic = base64.b64encode(f"{user}:{api_key}".encode()).decode()
    p = secrets_file()
    p.parent.mkdir(parents=True, exist_ok=True)
    os.chmod(p.parent, 0o700)
    tmp = p.with_name(p.name + ".tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as fh:
        fh.write("# generated by 03-kafka/deploy_connectors.sh - secrets, never commit\n")
        fh.write("authorization=Basic " + prop_escape(basic) + "\n")
        fh.write("s3_access_key=" + prop_escape(env("WXD_OBJECT_STORE_ACCESS_KEY")) + "\n")
        fh.write("s3_secret_key=" + prop_escape(env("WXD_OBJECT_STORE_SECRET_KEY")) + "\n")
    os.chmod(tmp, int(env("KAFKA_SECRETS_FILE_MODE") or "600", 8))
    os.replace(tmp, p)
    print(f"  [OK]    credentials written to {p.relative_to(REPO)} (user {user}; Basic auth, no expiry)")
    sys.exit(0)

if mode == "namespace":
    sec = secrets_file()
    if not sec.is_file():
        die(f"{sec} missing - run the 'secrets' step first")
    base = env("WXD_MDS_REST_URI").rstrip("/")
    wh = env("WXD_ICEBERG_WAREHOUSE")
    ns = env("WXD_KAFKA_SCHEMA")
    H = {"Authorization": read_props(sec)["authorization"], "Content-Type": "application/json"}

    def call(method, url, **kw):
        try:
            return requests.request(method, url, headers=H, verify=verify, timeout=30, **kw)
        except requests.RequestException as exc:
            die(tls.explain(exc))

    r = call("GET", f"{base}/v1/config", params={"warehouse": wh})
    if r.status_code != 200:
        die(f"MDS GET /v1/config?warehouse={wh} -> HTTP {r.status_code}: {r.text[:300]}")
    prefix = (r.json().get("overrides") or {}).get("prefix") or wh
    print(f"  [OK]    MDS reachable, warehouse={wh}, prefix={prefix}")
    nsurl = f"{base}/v1/{prefix}/namespaces"
    r = call("GET", f"{nsurl}/{ns}")
    if r.status_code == 200:
        print(f"  [OK]    namespace {ns} exists")
    elif r.status_code == 404:
        r = call("POST", nsurl, json={"namespace": [ns], "properties": {}})
        if r.status_code in (200, 201):
            print(f"  [OK]    namespace {ns} created")
        elif r.status_code == 409:
            print(f"  [OK]    namespace {ns} exists (409)")
        else:
            die(f"create namespace {ns} -> HTTP {r.status_code}: {r.text[:400]}")
    else:
        die(f"GET namespace {ns} -> HTTP {r.status_code}: {r.text[:300]}")
    sys.exit(0)

die(f"unknown mode {mode}")
PYEOF
}
export REPO_DIR="${REPO}"
