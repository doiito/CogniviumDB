#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
configure_native_gcc_14_2

# Keep local compiler selection explicit. The native GCC root is not an
# AArch64 compiler and must never be passed to target C build scripts.
readonly native_gcc_root="${COGNIVIUM_NATIVE_GCC_ROOT:-/usr/local/gcc-14.2.0}"
readonly rust_builder_root="${COGNIVIUM_RUST_BUILDER_ROOT:?set the GCC 14.2.0 musl toolchain root}"
readonly cross_bin="${rust_builder_root}/aarch64-linux-musl/bin"
readonly native_cc="${native_gcc_root}/bin/gcc"
readonly target_cc="${cross_bin}/aarch64-linux-musl-gcc"
readonly target_cxx="${cross_bin}/aarch64-linux-musl-g++"
readonly target_ar="${cross_bin}/aarch64-linux-musl-ar"

for tool in "${native_cc}" "${target_cc}" "${target_cxx}" "${target_ar}"; do
    if [[ ! -x "${tool}" ]]; then
        echo "ARM64 TOOLCHAIN FAIL: missing executable ${tool}" >&2
        exit 2
    fi
done

native_machine="$(${native_cc} -dumpmachine)"
target_machine="$(${target_cc} -dumpmachine)"
target_version="$(${target_cc} -dumpfullversion)"

if [[ "${native_machine}" != x86_64-* ]]; then
    echo "ARM64 TOOLCHAIN FAIL: native GCC has unexpected target ${native_machine}" >&2
    exit 2
fi
if [[ "${target_machine}" != "aarch64-linux-musl" ]]; then
    echo "ARM64 TOOLCHAIN FAIL: cross GCC has unexpected target ${target_machine}" >&2
    exit 2
fi
if [[ "${target_version}" != "14.2.0" ]]; then
    echo "ARM64 TOOLCHAIN FAIL: cross GCC must be 14.2.0, got ${target_version}" >&2
    exit 2
fi

echo "ARM64 TOOLCHAIN PASS: ${target_machine} GCC ${target_version}"

exec env \
    CC_aarch64_unknown_linux_musl="${target_cc}" \
    CXX_aarch64_unknown_linux_musl="${target_cxx}" \
    AR_aarch64_unknown_linux_musl="${target_ar}" \
    CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER="${target_cc}" \
    cargo check --locked --offline --workspace --all-targets --all-features \
        --target aarch64-unknown-linux-musl "$@"
