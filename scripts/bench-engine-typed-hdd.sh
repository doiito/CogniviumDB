#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
configure_native_gcc_14_2

: "${COGNIVIUM_AUTHORITY_BENCH_ROOT:?set an existing persistent benchmark root}"
: "${COGNIVIUM_AUTHORITY_BENCH_REPORT:?set a new report path on the same persistent mount}"

case "${COGNIVIUM_AUTHORITY_BENCH_ROOT}" in
  /tmp|/tmp/*|/dev/shm|/dev/shm/*)
    echo "benchmark root must not use tmpfs-oriented paths" >&2
    exit 2
    ;;
esac

exec cargo test --profile production --all-features \
  engine::authority::bench::persistent_engine_typed_authority_scan -- \
  --ignored --exact --nocapture
