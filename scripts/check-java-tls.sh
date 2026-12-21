#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
require_gate_tools java keytool mktemp mkdir sha256sum rg sort xargs

if [[ $# != 1 || ! -f "$1/io/cogniviumdb/TlsTransportContractTest.class" ]]; then
  echo 'usage: bash scripts/check-java-tls.sh <compiled-Java-classes-directory>' >&2
  exit 2
fi
readonly java_classes="$1"
mkdir -p target/client-sdk
readonly tls_evidence="$(mktemp -d "$PWD/target/client-sdk/tls.XXXXXXXX")"
echo "Java TLS evidence: ${tls_evidence}"
phase=inputs
finish() {
  local terminal=$?
  printf 'TERMINAL exit=%s\n' "${terminal}" > "${tls_evidence}/terminal.txt"
  if (( terminal != 0 )); then
    # Keep certificate material, commands and exception messages in local evidence.
    printf 'JAVA TLS FAIL: phase=%s exit=%s\n' "${phase}" "${terminal}" >&2
  fi
}
trap finish EXIT
sha256sum "$(command -v java)" "$(command -v keytool)" "$0" \
  "${java_classes}/io/cogniviumdb/TlsTransportContractTest.class" > "${tls_evidence}/inputs.sha256"
rg --files "${java_classes}" -g '*.class' | sort | xargs sha256sum > "${tls_evidence}/classes.sha256"
for identity in good badhostname untrusted; do
  address=127.0.0.1
  if [[ "${identity}" = badhostname ]]; then address=127.0.0.2; fi
  phase="${identity}-generate"
  keytool -genkeypair -alias server -keyalg RSA -keysize 2048 -sigalg SHA256withRSA \
    -validity 2 -dname 'CN=CogniviumDB local test' -ext "SAN=IP:${address}" \
    -keystore "${tls_evidence}/${identity}.p12" -storetype PKCS12 \
    -storepass local-test-only -keypass local-test-only -noprompt \
    > "${tls_evidence}/${identity}-generate.stdout" 2> "${tls_evidence}/${identity}-generate.stderr"
  phase="${identity}-export"
  keytool -exportcert -alias server -keystore "${tls_evidence}/${identity}.p12" \
    -storepass local-test-only -file "${tls_evidence}/${identity}.cer" \
    > "${tls_evidence}/${identity}-export.stdout" 2> "${tls_evidence}/${identity}-export.stderr"
done
phase=good-pem-export
keytool -exportcert -rfc -alias server -keystore "${tls_evidence}/good.p12" \
  -storepass local-test-only -file "${tls_evidence}/good.pem" \
  > "${tls_evidence}/good-pem-export.stdout" 2> "${tls_evidence}/good-pem-export.stderr"
chmod 0600 "${tls_evidence}/good.pem"
phase=client-tls-config
java -cp "${java_classes}" io.cogniviumdb.ClientTlsConfigContractTest \
  "${tls_evidence}/good.pem" > "${tls_evidence}/client-tls-config.stdout" \
  2> "${tls_evidence}/client-tls-config.stderr"
for identity in good badhostname; do
  phase="${identity}-trust"
  keytool -importcert -alias "${identity}" -file "${tls_evidence}/${identity}.cer" \
    -keystore "${tls_evidence}/trust.p12" -storetype PKCS12 -storepass local-test-only -noprompt \
    > "${tls_evidence}/${identity}-trust.stdout" 2> "${tls_evidence}/${identity}-trust.stderr"
done
phase=artifacts
sha256sum "${tls_evidence}/good.p12" "${tls_evidence}/good.pem" "${tls_evidence}/badhostname.p12" \
  "${tls_evidence}/untrusted.p12" "${tls_evidence}/trust.p12" > "${tls_evidence}/artifacts.sha256"
for mode in trusted wrong-hostname untrusted; do
  phase="${mode}"
  java_options=()
  identity=untrusted
  if [[ "${mode}" != untrusted ]]; then
    java_options=("-Djavax.net.ssl.trustStore=${tls_evidence}/trust.p12"
      -Djavax.net.ssl.trustStoreType=PKCS12 -Djavax.net.ssl.trustStorePassword=local-test-only)
    identity=good
    if [[ "${mode}" = wrong-hostname ]]; then identity=badhostname; fi
  fi
  printf '%q ' java "${java_options[@]}" -cp "${java_classes}" \
    io.cogniviumdb.TlsTransportContractTest "${tls_evidence}/${identity}.p12" "${mode}" \
    > "${tls_evidence}/${mode}.command"
  java "${java_options[@]}" -cp "${java_classes}" io.cogniviumdb.TlsTransportContractTest \
    "${tls_evidence}/${identity}.p12" "${mode}" \
    > "${tls_evidence}/${mode}.stdout" 2> "${tls_evidence}/${mode}.stderr"
done
phase=blocked-write
printf '%q ' java "-Djavax.net.ssl.trustStore=${tls_evidence}/trust.p12" \
  -Djavax.net.ssl.trustStoreType=PKCS12 -Djavax.net.ssl.trustStorePassword=local-test-only \
  -cp "${java_classes}" io.cogniviumdb.TlsBlockedWriteContractTest "${tls_evidence}/good.p12" \
  > "${tls_evidence}/blocked-write.command"
java "-Djavax.net.ssl.trustStore=${tls_evidence}/trust.p12" \
  -Djavax.net.ssl.trustStoreType=PKCS12 -Djavax.net.ssl.trustStorePassword=local-test-only \
  -cp "${java_classes}" io.cogniviumdb.TlsBlockedWriteContractTest "${tls_evidence}/good.p12" \
  > "${tls_evidence}/blocked-write.stdout" 2> "${tls_evidence}/blocked-write.stderr"
phase=integrity
sha256sum --check --quiet "${tls_evidence}/inputs.sha256" "${tls_evidence}/artifacts.sha256" "${tls_evidence}/classes.sha256"
echo 'JAVA TLS PASS: trusted HTTPS, hostname mismatch, untrusted certificate and blocked-write cancellation'
