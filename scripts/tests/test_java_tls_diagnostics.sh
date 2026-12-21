#!/usr/bin/env bash
set -euo pipefail

# Exercise the actual failure trap without generating or disclosing any keys.
root="$(pwd -P)"
mkdir -p target/gate-tools
fixture="$(mktemp -d "$root/target/gate-tools/java-tls-diagnostic.XXXXXXXX")"
trap 'rm -rf -- "$fixture"' EXIT
mkdir -p "$fixture"/{classes/io/cogniviumdb,scripts/lib,bin}
cp scripts/lib/gates.sh "$fixture/scripts/lib/"
cp scripts/check-java-tls.sh "$fixture/scripts/"
cd "$fixture"
touch classes/io/cogniviumdb/TlsTransportContractTest.class
printf '%s\n' '#!/usr/bin/env bash' 'echo fixture-private-marker >&2' 'exit 37' > bin/keytool
chmod +x bin/keytool

status=0
PATH="$fixture/bin:$PATH" bash scripts/check-java-tls.sh classes > gate.log 2>&1 || status=$?
test "$status" = 37
grep -Fxq 'TERMINAL exit=37' target/client-sdk/tls.*/terminal.txt
grep -Fxq 'fixture-private-marker' target/client-sdk/tls.*/good-generate.stderr
grep -Fxq 'JAVA TLS FAIL: phase=good-generate exit=37' gate.log
if grep -Fq 'fixture-private-marker' gate.log; then
  echo 'Java TLS diagnostic exposed the private failure output' >&2
  exit 1
fi
echo 'JAVA TLS DIAGNOSTIC PASS'
