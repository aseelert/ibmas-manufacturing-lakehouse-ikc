#!/bin/sh
# -----------------------------------------------------------------------------
#  entrypoint.sh — Metabase entrypoint that trusts the watsonx.data CA before boot.
#
#  Location  : docker/metabase/entrypoint.sh
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : Medallion Lakehouse — dbt + IKC demo
#  Author    : Alexander Seelert
#
#  WHAT / WHY
#    Metabase's PrestoDB JDBC driver verifies TLS against a Java truststore —
#    there is no "skip verification" option. watsonx.data Presto is signed by
#    the cluster CA (certs/watsonxdata-ca.pem). This wrapper clones the JVM
#    default cacerts, imports every cert from the chain, then hands off to
#    Metabase's normal launcher so TLS to Presto works out of the box.
#    The CA PEM is never copied into the image — it is read from the repo's
#    certs/ directory, bind-mounted read-only at /project/certs (only certs/:
#    the repo root also holds .env and .state/kubeconfig).
#
#  ENV VARS
#    WXD_SSL_VERIFY   Path to the watsonx.data CA PEM
#                     (default certs/watsonxdata-ca.pem, relative to /project).
#
#  If the CA is missing, keytool is absent, or any cert import fails this
#  script logs a WARNING and continues — Metabase boots regardless (Presto
#  TLS may then fail, but the app is not blocked).
# -----------------------------------------------------------------------------
set -eu

JAVA_HOME="${JAVA_HOME:-/opt/java/openjdk}"
KEYTOOL="$JAVA_HOME/bin/keytool"
SRC_CACERTS="$JAVA_HOME/lib/security/cacerts"

# Resolve the same CA path that dbt/scripts use (WXD_SSL_VERIFY).
# Three cases to handle:
#   1. Relative path (e.g. "certs/watsonxdata-ca.pem") — prepend /project/
#   2. Absolute host path (e.g. "/Users/.../certs/watsonxdata-ca.pem") — the file
#      exists on the host but NOT at that path inside the container. Strip
#      everything up to "certs/" and re-root it under /project/certs/.
#   3. Not set — default to /project/certs/watsonxdata-ca.pem
CA_PEM="${WXD_SSL_VERIFY:-certs/watsonxdata-ca.pem}"
case "$CA_PEM" in
  /*)
    # Absolute path: try stripping the host prefix and re-rooting under /project.
    # Works for any absolute path that contains /certs/ as the last directory segment.
    RELATIVE="${CA_PEM##*/certs/}"
    CANDIDATE="/project/certs/${RELATIVE}"
    if [ -f "$CANDIDATE" ]; then
      CA_PEM="$CANDIDATE"
    elif [ -f "$CA_PEM" ]; then
      : # already reachable at the absolute path (e.g. explicit container mount)
    else
      CA_PEM="/project/certs/watsonxdata-ca.pem"  # last-resort default
    fi
    ;;
  *) CA_PEM="/project/${CA_PEM}" ;;
esac

TRUSTSTORE="/tmp/wxd-truststore.jks"
STOREPASS="changeit"

if [ -f "$CA_PEM" ] && [ -x "$KEYTOOL" ] && [ -f "$SRC_CACERTS" ]; then
  echo "[metabase-init] Trusting watsonx.data CA chain from $CA_PEM"
  cp "$SRC_CACERTS" "$TRUSTSTORE"
  # The PEM may be a chain — keytool only stores the first cert per file.
  # Split and import each cert separately so the root CA is actually trusted.
  rm -f /tmp/wxd-ca-*.pem
  awk '/-----BEGIN CERTIFICATE-----/{n++} n>0{print > ("/tmp/wxd-ca-" n ".pem")}' "$CA_PEM"
  i=0
  for cert in /tmp/wxd-ca-*.pem; do
    [ -f "$cert" ] || continue
    i=$((i + 1))
    "$KEYTOOL" -importcert -noprompt -trustcacerts \
      -alias "watsonxdata-ca-$i" -file "$cert" \
      -keystore "$TRUSTSTORE" -storepass "$STOREPASS" >/dev/null 2>&1 \
      && echo "[metabase-init]   trusted cert $i" \
      || echo "[metabase-init]   WARNING: could not import cert $i"
  done
  export JAVA_TOOL_OPTIONS="${JAVA_TOOL_OPTIONS:-} -Djavax.net.ssl.trustStore=$TRUSTSTORE -Djavax.net.ssl.trustStorePassword=$STOREPASS"
else
  echo "[metabase-init] WARNING: CA cert not found at $CA_PEM (or keytool missing) — TLS to Presto may fail."
fi

exec /app/run_metabase.sh
