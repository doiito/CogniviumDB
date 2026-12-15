#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
require_gate_tools cargo cmp find go gofmt javac java javap mkdir mktemp python3 rg rm sed sha256sum sort xargs wc
configure_native_gcc_14_2
repo_root="$(pwd -P)"
mkdir -p target/client-sdk/go-cache target/client-sdk/ccache/tmp
export GOCACHE="${repo_root}/target/client-sdk/go-cache"
export CCACHE_DIR="${repo_root}/target/client-sdk/ccache"
export CCACHE_TEMPDIR="${repo_root}/target/client-sdk/ccache/tmp"
export GOTOOLCHAIN=local
export GOWORK=off
export GOFLAGS=-mod=readonly

python3 scripts/check-rust-grpc-schema.py
cargo test --locked --offline -p cognivium-client --tests
cargo clippy --locked --offline -p cognivium-client --all-targets -- -D warnings
python3 scripts/check-go-grpc-schema.py

pushd sdk/go >/dev/null
test "$(go list -m all | wc -l)" = 1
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
java_deps=target/client-sdk/java-deps
java_classpath="${java_classes}:${java_deps}/*"
rm -rf "${java_classes}"
python3 scripts/check-java-grpc-schema.py
./scripts/compile-java-sdk.sh "${java_classes}"
python3 scripts/check-java-sdk-dependencies.py "${java_deps}"
rg --files "${java_classes}" -g '*.class' | sed "s|${java_classes}/||;s|/|.|g;s|[.]class$||" \
  | sort | xargs javap -verbose -classpath "${java_classes}" > "${java_classes}/class-versions.txt"
test "$(rg -c 'major version: 52' "${java_classes}/class-versions.txt")" \
  = "$(rg --files "${java_classes}" -g '*.class' | wc -l)"
java -cp "${java_classpath}" io.cogniviumdb.ClientContractTest sdk/contract/v1-golden.json
java -cp "${java_classpath}" io.cogniviumdb.RetentionContractTest sdk/contract/v1-retention-read.json
java -cp "${java_classpath}" io.cogniviumdb.QueryAuditContractTest
java -cp "${java_classpath}" io.cogniviumdb.SchemaPageContractTest sdk/contract/v1-schema-pages.json
java -cp "${java_classpath}" io.cogniviumdb.SemanticPageContractTest sdk/contract/v1-semantic-pages.json
java -cp "${java_classpath}" io.cogniviumdb.RetentionWriteContractTest sdk/contract/v1-retention-write.json
java -cp "${java_classpath}" io.cogniviumdb.RetentionSwitchContractTest sdk/contract/v1-retention-switch.json
java -cp "${java_classpath}" io.cogniviumdb.RetentionScrubContractTest sdk/contract/v1-retention-scrub.json
java -cp "${java_classpath}" io.cogniviumdb.RetentionReclamationContractTest sdk/contract/v1-retention-reclamation.json
java -cp "${java_classpath}" io.cogniviumdb.RetentionCatchUpContractTest sdk/contract/v1-retention-catch-up.json
java -cp "${java_classpath}" io.cogniviumdb.TransportReplayContractTest
java -cp "${java_classpath}" io.cogniviumdb.TransportSpiContractTest
java -cp "${java_classpath}" io.cogniviumdb.Http1CodecContractTest
java -cp "${java_classpath}" io.cogniviumdb.SocketTransportContractTest
java -cp "${java_classpath}" io.cogniviumdb.DeadlineOwnershipContractTest
java -cp "${java_classpath}" io.cogniviumdb.GrpcCodecContractTest
java -cp "${java_classpath}" io.cogniviumdb.GrpcQueryContractTest
java -cp "${java_classpath}" io.cogniviumdb.GrpcHttp2ConsumerContractTest
java -cp "${java_classpath}" io.cogniviumdb.GrpcQueryClientTransportContractTest
bash scripts/check-java-tls.sh "${java_classes}"

java_package_a="$(mktemp -d target/client-sdk/java-package-a.XXXXXX)"
java_package_b="$(mktemp -d target/client-sdk/java-package-b.XXXXXX)"
java_package_smoke="$(mktemp -d target/client-sdk/java-package-smoke.XXXXXX)"
cleanup_java_packages() {
  rm -rf "${java_package_a}" "${java_package_b}" "${java_package_smoke}"
}
trap cleanup_java_packages EXIT
SOURCE_DATE_EPOCH=1700000000 ./scripts/build-java-sdk-package.sh "${java_package_a}"
SOURCE_DATE_EPOCH=1700000000 ./scripts/build-java-sdk-package.sh "${java_package_b}"
for artifact in cogniviumdb-java-0.1.0.jar cogniviumdb-java-0.1.0.pom; do
  cmp "${java_package_a}/${artifact}" "${java_package_b}/${artifact}"
done
sha256sum "${java_package_a}"/*
mkdir -p "${java_package_smoke}/classes"
javac --release 8 -encoding UTF-8 -Xlint:all -Werror \
  -cp "${java_package_a}/cogniviumdb-java-0.1.0.jar:${java_deps}/*" \
  -d "${java_package_smoke}/classes" sdk/java/consumer-smoke/ConsumerSmoke.java
java -cp "${java_package_smoke}/classes:${java_package_a}/cogniviumdb-java-0.1.0.jar:${java_deps}/*" \
  ConsumerSmoke
cleanup_java_packages
trap - EXIT
./scripts/check-python-sdk.sh
./scripts/check-typescript-sdk.sh

echo 'CLIENT SDK PASS: Rust, Go, Java 8, Python and TypeScript contracts, bounds and packaging gates'
