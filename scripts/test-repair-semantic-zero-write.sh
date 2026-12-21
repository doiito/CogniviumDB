#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
configure_native_gcc_14_2

: "${COGNIVIUM_EXPECTED_NATIVE_ARCH:?set x86-64 or arm64 for the native certification host}"
command -v strace >/dev/null
./scripts/check-native-architecture.sh >/dev/null

mkdir -p target-test-data
test_root="$(realpath target-test-data)"
filesystem_type="$(stat -f -c %T "${test_root}")"
case "${filesystem_type}" in
  tmpfs | ramfs)
    echo "repair semantic zero-write certification refuses memory filesystem ${filesystem_type}" >&2
    exit 1
    ;;
esac
export COGNIVIUM_ZERO_WRITE_ROOT="${test_root}"

cargo test --locked --offline --profile production --all-features \
  --test replica_zero_write_process \
  managed_replica_verify_and_repair_semantics_make_no_write_syscalls \
  -- --ignored --exact --nocapture
