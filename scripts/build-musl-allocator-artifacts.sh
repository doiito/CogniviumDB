#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
configure_native_gcc_14_2
source ./scripts/lib/musl-artifact-verification.sh
require_gate_tools cargo dirname flock git python3 realpath tee

if (( $# != 3 )); then
  echo 'usage: build-musl-allocator-artifacts.sh FAMILY ARCH /ABSOLUTE/CARGO.jsonl' >&2
  exit 2
fi
readonly family="$1"
readonly expected_arch="$2"
readonly cargo_json="$3"
case "${family}" in
  system) readonly cargo_features=(--no-default-features) ;;
  mimalloc) readonly cargo_features=(--no-default-features --features musl-mimalloc) ;;
  *) echo "unsupported musl allocator family: ${family}" >&2; exit 2 ;;
esac
if [[ "${cargo_json}" != /* || -L "${cargo_json}" || -e "${cargo_json}" ]]; then
  echo 'musl allocator Cargo JSON must be a new absolute non-link path' >&2
  exit 2
fi
readonly output_parent="$(dirname "${cargo_json}")"
if [[ ! -d "${output_parent}" || -L "${output_parent}" \
    || "$(realpath -e -- "${output_parent}")" != "${output_parent}" ]]; then
  echo 'musl allocator Cargo JSON parent must be an existing canonical non-link directory' >&2
  exit 2
fi

# libmimalloc-sys v0.1.49 embeds C __DATE__/__TIME__ in options.c. Keep both
# allocator arms symmetric and independent from the build host wall clock.
readonly source_date_epoch='0'

case "${expected_arch}" in
  x86-64)
    readonly target='x86_64-unknown-linux-musl'
    readonly tool_prefix='x86_64-linux-musl'
    readonly cargo_env_prefix='X86_64_UNKNOWN_LINUX_MUSL'
    ;;
  arm64)
    readonly target='aarch64-unknown-linux-musl'
    readonly tool_prefix='aarch64-linux-musl'
    readonly cargo_env_prefix='AARCH64_UNKNOWN_LINUX_MUSL'
    ;;
  *) echo "unsupported musl artifact architecture: ${expected_arch}" >&2; exit 2 ;;
esac

umask 077
source_tree="$(git rev-parse 'HEAD^{tree}')"
if [[ -n "$(git status --porcelain --untracked-files=normal)" ]]; then
  echo 'musl product build requires a clean worktree' >&2
  exit 1
fi

if ! cargo_owner="$(python3 scripts/lib/cargo_target_owner.py prepare "${cargo_json}" --)"; then
  echo 'musl allocator build: source ownership rejected; no fallback' >&2
  exit 1
fi
readonly cargo_owner
cognivium_lock_musl_build "${cargo_owner}"

COGNIVIUM_EXPECTED_NATIVE_ARCH="${expected_arch}" ./scripts/check-native-architecture.sh >/dev/null

readonly builder_root="${COGNIVIUM_RUST_BUILDER_ROOT:-/base-devp/rust-builder-linux-musl-14.2.0}"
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
  SOURCE_DATE_EPOCH="${source_date_epoch}" \
  "CC_${target//-/_}=${target_cc}" \
  "CXX_${target//-/_}=${target_cxx}" \
  "AR_${target//-/_}=${target_ar}" \
  "CARGO_TARGET_${cargo_env_prefix}_LINKER=${target_cc}" \
  cargo build --locked --offline \
    -p cogniviumdb --bin cogniviumd \
    -p cognivium-mcp --bin cognivium-mcp \
    "${cargo_features[@]}" \
    --profile production \
    --target "${target}" \
    --message-format=json-render-diagnostics \
    -j "${COGNIVIUM_BUILD_JOBS:-2}" | tee "${cargo_json}" >/dev/null

python3 scripts/lib/cargo_target_owner.py verify "${cargo_owner}" "${cargo_json}"

python3 -B scripts/lib/product_build_receipt.py record "${cargo_json}" "${source_tree}" "${family}" "${expected_arch}"
echo "MUSL ALLOCATOR BUILD PASS: family=${family} target=${target} cargo_json=${cargo_json}"
