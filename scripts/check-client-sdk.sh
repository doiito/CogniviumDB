#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
require_gate_tools cargo find go gofmt javac java javap mkdir rg rm sed sort xargs wc
export CC=/usr/local/gcc-14.2.0/bin/gcc CXX=/usr/local/gcc-14.2.0/bin/g++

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
rg --files "${java_classes}" -g '*.class' | sed "s|${java_classes}/||;s|/|.|g;s|[.]class$||" \
  | sort | xargs javap -verbose -classpath "${java_classes}" > "${java_classes}/class-versions.txt"
test "$(rg -c 'major version: 52' "${java_classes}/class-versions.txt")" \
  = "$(rg --files "${java_classes}" -g '*.class' | wc -l)"
java -cp "${java_classes}" io.cogniviumdb.ClientContractTest sdk/contract/v1-golden.json
java -cp "${java_classes}" io.cogniviumdb.RetentionContractTest sdk/contract/v1-retention-read.json
java -cp "${java_classes}" io.cogniviumdb.RetentionWriteContractTest sdk/contract/v1-retention-write.json
java -cp "${java_classes}" io.cogniviumdb.RetentionSwitchContractTest sdk/contract/v1-retention-switch.json
java -cp "${java_classes}" io.cogniviumdb.RetentionScrubContractTest sdk/contract/v1-retention-scrub.json
java -cp "${java_classes}" io.cogniviumdb.RetentionReclamationContractTest sdk/contract/v1-retention-reclamation.json
java -cp "${java_classes}" io.cogniviumdb.RetentionCatchUpContractTest sdk/contract/v1-retention-catch-up.json
java -cp "${java_classes}" io.cogniviumdb.TransportReplayContractTest
java -cp "${java_classes}" io.cogniviumdb.TransportSpiContractTest
java -cp "${java_classes}" io.cogniviumdb.Http1CodecContractTest
java -cp "${java_classes}" io.cogniviumdb.SocketTransportContractTest
java -cp "${java_classes}" io.cogniviumdb.DeadlineOwnershipContractTest
bash scripts/check-java-tls.sh "${java_classes}"
./scripts/check-python-sdk.sh
./scripts/check-typescript-sdk.sh

echo 'CLIENT SDK PASS: Rust, Go, Java 8, Python and TypeScript contracts, bounds and packaging gates'
