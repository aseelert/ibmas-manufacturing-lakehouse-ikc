#!/usr/bin/env bash
# =============================================================================
#  03-kafka/build_truststore.sh - JKS truststore for the Kafka Connect JVM
# -----------------------------------------------------------------------------
#  Location  : 03-kafka/build_truststore.sh
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#
#  WHY
#    The Iceberg sink in the kafka-connect container talks HTTPS to two cluster
#    routes: the watsonx.data MDS Iceberg REST catalog (WXD_MDS_REST_URI) and the
#    MinIO route (WXD_OBJECT_STORE_ENDPOINT, S3 data files).  Both are served with
#    the OpenShift ingress CA, which no JVM trusts by default ("PKIX path building
#    failed").  Verification stays ON; this script gives the JVM the CA instead.
#
#  WHAT GOES IN  (every certificate becomes its own alias; keytool would import only
#  the FIRST certificate of a multi-cert PEM, so the files are split first)
#    - every certificate the MDS route and the MinIO route serve (full chain)
#    - every certificate of certs/watsonxdata-ca.pem (the CA bundle bin/demo setup
#      wrote from the chains the routes serve)
#  Afterwards both routes are verified against exactly that set (openssl); the
#  script fails if either does not validate.
#
#  OUTPUT   certs/cacerts.jks   password KAFKA_TRUSTSTORE_PASSWORD (default changeit -
#           the file holds public CA certificates only).  *.jks must be gitignored
#           (certs/*.pem and certs/*.crt already are).
#  IDEMPOTENT  built next to the target and moved into place; same input, same set.
#
#  PREREQUISITES  keytool (any JDK/JRE), openssl, the routes reachable (VPN)
#  USAGE          bash 03-kafka/build_truststore.sh
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=03-kafka/kafka_env.sh
source "${SCRIPT_DIR}/kafka_env.sh"
kafka_load_env

JKS="${REPO}/certs/cacerts.jks"
PASS="${KAFKA_TRUSTSTORE_PASSWORD}"
CA_BUNDLE="${REPO}/certs/watsonxdata-ca.pem"

for t in keytool openssl awk; do
  command -v "$t" >/dev/null 2>&1 || { error "$t not found (keytool: brew install openjdk)"; exit 1; }
done

HOSTS=()
[[ -n "${KAFKA_MDS_HOST}"   ]] && HOSTS+=("${KAFKA_MDS_HOST}:443")
[[ -n "${KAFKA_MINIO_HOST}" ]] && HOSTS+=("${KAFKA_MINIO_HOST}:443")
if [[ ${#HOSTS[@]} -eq 0 ]]; then
  error "neither WXD_MDS_REST_URI nor WXD_OBJECT_STORE_ENDPOINT is derivable - set WXD_CPD_HOST in .env"
  exit 1
fi

WORK="$(mktemp -d)"
trap 'rm -rf "${WORK}"' EXIT
mkdir -p "${WORK}/certs"

# split_pem FILE PREFIX : write PREFIX-N.pem per certificate
split_pem() {
  awk -v prefix="$2" '
    /-----BEGIN CERTIFICATE-----/ { n++; f = sprintf("%s-%02d.pem", prefix, n); on = 1 }
    on { print > f }
    /-----END CERTIFICATE-----/ { on = 0; close(f) }
  ' "$1"
}

# 1. the chains the routes serve
i=0
for hp in "${HOSTS[@]}"; do
  i=$((i + 1)); host="${hp%%:*}"
  info "Fetching chain from ${hp} ..."
  if ! echo | openssl s_client -connect "${hp}" -servername "${host}" -showcerts 2>/dev/null > "${WORK}/chain-${i}.txt" \
     || ! grep -q 'BEGIN CERTIFICATE' "${WORK}/chain-${i}.txt"; then
    error "no TLS answer from ${hp} - VPN / DNS? (the MinIO route exists after 03-kafka/expose_minio_route.sh)"
    exit 1
  fi
  split_pem "${WORK}/chain-${i}.txt" "${WORK}/certs/route${i}"
done

# 2. the repo's cluster CA bundle
if [[ -f "${CA_BUNDLE}" ]]; then
  split_pem "${CA_BUNDLE}" "${WORK}/certs/bundle"
else
  warn "${CA_BUNDLE} not found - using only the served chains (run bin/demo setup to write it)"
fi

# 3. build a fresh keystore, one alias per distinct certificate (fingerprint = alias)
NEW="${WORK}/cacerts.jks"
seen=" "   # bash 3.2 (macOS) has no associative arrays
count=0
for pem in "${WORK}"/certs/*.pem; do
  [[ -f "${pem}" ]] || continue
  fp="$(openssl x509 -in "${pem}" -noout -fingerprint -sha256 | sed 's/.*=//; s/://g' | tr 'A-F' 'a-f')"
  [[ "${seen}" == *" ${fp} "* ]] && continue
  seen="${seen}${fp} "
  subj="$(openssl x509 -in "${pem}" -noout -subject | sed 's/^subject= *//')"
  keytool -importcert -noprompt -trustcacerts -file "${pem}" -alias "wxd-${fp:0:16}" \
          -keystore "${NEW}" -storepass "${PASS}" >/dev/null 2>&1
  info "  + ${subj}  (sha256 ${fp:0:16}...)"
  count=$((count + 1))
done
[[ ${count} -gt 0 ]] || { error "no certificate collected"; exit 1; }

# 4. prove both routes validate against exactly this set
cat "${WORK}"/certs/*.pem > "${WORK}/trusted.pem"
for hp in "${HOSTS[@]}"; do
  host="${hp%%:*}"
  out="$(echo | openssl s_client -connect "${hp}" -servername "${host}" -CAfile "${WORK}/trusted.pem" -verify_return_error 2>&1 || true)"
  if grep -q 'Verify return code: 0 (ok)' <<<"${out}"; then
    success "${host}: chain validates against the truststore set"
  else
    error "${host}: does NOT validate: $(grep -m1 'Verify return code' <<<"${out}" || echo 'handshake failed')"
    error "The served chain lacks a trusted root. Put the ingress CA into ${CA_BUNDLE} (bin/demo setup) and re-run."
    exit 1
  fi
done

mkdir -p "$(dirname "${JKS}")"
mv -f "${NEW}" "${JKS}"
chmod 644 "${JKS}"      # the container user must read it; public certs only
success "${JKS#"${REPO}/"}: ${count} certificate(s), password from KAFKA_TRUSTSTORE_PASSWORD (default changeit)"
echo "  Mounted read-only into kafka-connect; the JVM uses it via JAVA_TOOL_OPTIONS (03-kafka/kafka-compose.yml)."
