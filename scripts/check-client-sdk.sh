#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
require_gate_tools cargo find go gofmt javac java javap mkdir rg rm sort xargs

cargo test --locked --offline -p cognivium-client --tests
cargo clippy --locked --offline -p cognivium-client --all-targets -- -D warnings

pushd sdk/go >/dev/null
unformatted="$(gofmt -l cogniviumdb)"
if [[ -n "${unformatted}" ]]; then
  echo "Go SDK formatting violations:" >&2
  echo "${unformatted}" >&2
  exit 1
fi
go test ./...
go vet ./...
go test -race ./...
popd >/dev/null

java_classes=target/client-sdk/java
rm -rf "${java_classes}"
mkdir -p "${java_classes}"
find sdk/java/src/main/java sdk/java/src/test/java -name '*.java' -print0 \
  | sort -z \
  | xargs -0 javac --release 8 -Xlint:all -Werror -d "${java_classes}"
javap -verbose -classpath "${java_classes}" io.cogniviumdb.CogniviumClient \
  | rg --quiet 'major version: 52'
java -cp "${java_classes}" io.cogniviumdb.ClientContractTest sdk/contract/v1-golden.json
java -cp "${java_classes}" io.cogniviumdb.RetentionContractTest sdk/contract/v1-retention-read.json
./scripts/check-python-sdk.sh
./scripts/check-typescript-sdk.sh

echo 'CLIENT SDK PASS: Rust, Go, Java 8, Python and TypeScript contracts, bounds and packaging gates'
