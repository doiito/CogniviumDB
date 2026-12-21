#!/usr/bin/env bash
set -euo pipefail

source ./scripts/lib/gates.sh

require_gate_tools cargo mkdir mktemp python3 rm sha256sum
configure_native_gcc_14_2
./scripts/check-rust-toolchain.sh

mkdir -p -- "${PWD}/.tmp" "${PWD}/target/encrypted-multi-database-tls"
export TMPDIR="${PWD}/.tmp"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}"

build_stream="$(mktemp --tmpdir="${PWD}/target/encrypted-multi-database-tls" \
  'build.XXXXXXXX.jsonl')"
cleanup_build_stream() {
  rm -f -- "${build_stream}"
}
trap cleanup_build_stream EXIT

if ! cargo test --no-run --locked --offline -p cogniviumdb --profile production \
    --test encrypted_multi_database_tls \
    --message-format=json-render-diagnostics >"${build_stream}"; then
  echo "encrypted multi-database TLS production build failed; Cargo stream retained at ${build_stream}" >&2
  trap - EXIT
  exit 1
fi

daemon_binary="$(python3 ./scripts/lib/cargo_artifact.py \
  cogniviumd binary <"${build_stream}")"
test_binary="$(python3 ./scripts/lib/cargo_artifact.py \
  encrypted_multi_database_tls integration-test <"${build_stream}")"
for artifact in "${daemon_binary}" "${test_binary}"; do
  if [[ ! -f "${artifact}" || ! -x "${artifact}" ]]; then
    echo 'encrypted multi-database TLS build selected a missing executable artifact' >&2
    exit 1
  fi
done
sha256sum -- "${daemon_binary}" "${test_binary}"
cleanup_build_stream
trap - EXIT

env COGNIVIUMD_BIN="${daemon_binary}" "${test_binary}" \
  --exact production_encrypted_multi_database_transport_isolation_rotation_and_restart \
  --test-threads=1 --nocapture

echo 'ENCRYPTED MULTI-DATABASE TLS PASS: trust roots, data, reload, rotation and restart are entry-local'
