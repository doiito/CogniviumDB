#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
configure_native_gcc_14_2
source ./scripts/lib/musl-artifact-verification.sh
require_gate_tools cargo dirname file flock git python3 readelf realpath rg sha256sum tee

if (( $# != 4 )); then
  echo 'usage: build-grpc-performance-musl-mimalloc.sh CARGO_JSON DAEMON_BUNDLE TOOL_BUNDLE SOURCE_TREE' >&2
  exit 2
fi
readonly cargo_json="$1"
readonly daemon_bundle="$2"
readonly tool_bundle="$3"
readonly source_tree="$4"

if [[ ! "${source_tree}" =~ ^[0-9a-f]{40}$ ]]; then
  echo 'gRPC performance source tree must be a 40-character lowercase Git tree id' >&2
  exit 2
fi
readonly actual_tree="$(git rev-parse 'HEAD^{tree}')"
if [[ "${source_tree}" != "${actual_tree}" ]]; then
  echo "gRPC performance source tree mismatch: expected=${source_tree} actual=${actual_tree}" >&2
  exit 2
fi
validate_new_output() {
  local label="$1" output="$2" parent
  if [[ "${output}" != /* || "${output}" == *$'\n'* || "${output}" == *$'\r'* \
      || "${output}" == *$'\t'* || -L "${output}" || -e "${output}" ]]; then
    echo "${label} must be a new absolute non-link path" >&2
    return 2
  fi
  parent="$(dirname -- "${output}")"
  if [[ ! -d "${parent}" || -L "${parent}" \
      || "$(realpath -e -- "${parent}")" != "${parent}" ]]; then
    echo "${label} parent must be an existing canonical non-link directory" >&2
    return 2
  fi
}
validate_new_output 'gRPC performance Cargo JSON' "${cargo_json}"
validate_new_output 'gRPC performance daemon bundle' "${daemon_bundle}"
validate_new_output 'gRPC performance tool bundle' "${tool_bundle}"
if [[ "${cargo_json}" == "${daemon_bundle}" || "${cargo_json}" == "${tool_bundle}" \
    || "${daemon_bundle}" == "${tool_bundle}" ]]; then
  echo 'gRPC performance production outputs must be distinct' >&2
  exit 2
fi
if [[ -n "$(git status --porcelain --untracked-files=normal)" ]]; then
  echo 'gRPC performance production build requires a clean worktree' >&2
  exit 2
fi

readonly jobs="${COGNIVIUM_BUILD_JOBS:-2}"
if [[ ! "${jobs}" =~ ^[1-8]$ ]]; then
  echo 'COGNIVIUM_BUILD_JOBS must be an integer from 1 through 8' >&2
  exit 2
fi

readonly expected_arch='x86-64'
readonly target='x86_64-unknown-linux-musl'
readonly tool_prefix='x86_64-linux-musl'
readonly cargo_env_prefix='X86_64_UNKNOWN_LINUX_MUSL'
umask 077
if ! cargo_owner="$(python3 scripts/lib/cargo_target_owner.py prepare "${cargo_json}" --)"; then
  echo 'gRPC performance musl build: source ownership rejected; no fallback' >&2
  exit 1
fi
readonly cargo_owner
cognivium_lock_musl_build "${cargo_owner}"

COGNIVIUM_EXPECTED_NATIVE_ARCH="${expected_arch}" \
  ./scripts/check-native-architecture.sh >/dev/null

readonly builder_root="${COGNIVIUM_RUST_BUILDER_ROOT:?set the GCC 14.2.0 musl toolchain root}"
readonly tool_bin="${builder_root}/${tool_prefix}/bin"
readonly target_cc="${tool_bin}/${tool_prefix}-gcc"
readonly target_cxx="${tool_bin}/${tool_prefix}-g++"
readonly target_ar="${tool_bin}/${tool_prefix}-ar"
for tool in "${target_cc}" "${target_cxx}" "${target_ar}"; do
  if [[ ! -x "${tool}" ]]; then
    echo "musl toolchain executable is missing: ${tool}" >&2
    exit 2
  fi
done
if [[ "$("${target_cc}" -dumpmachine)" != "${tool_prefix}" \
    || "$("${target_cc}" -dumpfullversion)" != '14.2.0' ]]; then
  echo "musl toolchain identity mismatch for ${target}" >&2
  exit 2
fi

env \
  SOURCE_DATE_EPOCH=0 \
  "CC_${target//-/_}=${target_cc}" \
  "CXX_${target//-/_}=${target_cxx}" \
  "AR_${target//-/_}=${target_ar}" \
  "CARGO_TARGET_${cargo_env_prefix}_LINKER=${target_cc}" \
  cargo build --locked --offline \
    -p cogniviumdb --bin cogniviumd \
    --example grpc_performance_fixture \
    --example grpc_performance_live \
    --no-default-features --features musl-mimalloc \
    --profile production \
    --target "${target}" \
    --message-format=json-render-diagnostics \
    -j "${jobs}" | tee "${cargo_json}" >/dev/null

python3 scripts/lib/cargo_target_owner.py verify "${cargo_owner}" "${cargo_json}"

daemon="$(python3 scripts/lib/cargo_artifact.py cogniviumd binary production mimalloc <"${cargo_json}")"
fixture="$(python3 scripts/lib/cargo_artifact.py grpc_performance_fixture example production mimalloc <"${cargo_json}")"
live="$(python3 scripts/lib/cargo_artifact.py grpc_performance_live example production mimalloc <"${cargo_json}")"
cognivium_verify_musl_allocator_member mimalloc "${expected_arch}" cogniviumd "${daemon}"
cognivium_verify_musl_allocator_member mimalloc "${expected_arch}" grpc_performance_fixture "${fixture}"
cognivium_verify_musl_allocator_member mimalloc "${expected_arch}" grpc_performance_live "${live}"

python3 scripts/lib/sealed_artifacts.py seal \
  --output "${daemon_bundle}" \
  --source-tree "${source_tree}" \
  --require-allocator-build-identity \
  --artifact "cogniviumd=${daemon}" >/dev/null
python3 scripts/lib/sealed_artifacts.py seal \
  --output "${tool_bundle}" \
  --source-tree "${source_tree}" \
  --require-allocator-build-identity \
  --artifact "grpc_performance_fixture=${fixture}" \
  --artifact "grpc_performance_live=${live}" >/dev/null
python3 scripts/lib/sealed_artifacts.py verify \
  --root "${daemon_bundle}" --expected-source-tree "${source_tree}" >/dev/null
python3 scripts/lib/sealed_artifacts.py verify \
  --root "${tool_bundle}" --expected-source-tree "${source_tree}" >/dev/null
echo "GRPC PERFORMANCE MUSL MIMALLOC BUILD PASS: target=${target} source_tree=${source_tree} cargo_json=${cargo_json} daemon_bundle=${daemon_bundle} tool_bundle=${tool_bundle}"
