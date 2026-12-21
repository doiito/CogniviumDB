#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
configure_native_gcc_14_2

: "${COGNIVIUM_CONTRADICTION_HDD_ROOT:?set an existing benchmark root on persistent storage}"
: "${COGNIVIUM_CONTRADICTION_HDD_REPORT:?set a new report path on persistent storage}"

case "${COGNIVIUM_CONTRADICTION_HDD_ROOT}:${COGNIVIUM_CONTRADICTION_HDD_REPORT}" in
  *:/tmp/*|/tmp/*:*|*/tmp/*:*|*:/dev/shm/*|/dev/shm/*:*|*/dev/shm/*:*)
    echo "benchmark root and report must not use tmpfs-oriented paths" >&2
    exit 1
    ;;
esac

cargo test --locked --profile production --all-features --lib \
  engine::contradiction::performance::endpoint_directory_vs_full_relation_scan_on_persistent_media \
  -- --ignored --exact --nocapture
