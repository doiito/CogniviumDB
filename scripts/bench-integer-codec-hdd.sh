#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
configure_native_gcc_14_2

: "${COGNIVIUM_INTEGER_CODEC_ROOT:?set an existing benchmark root on persistent storage}"
: "${COGNIVIUM_INTEGER_CODEC_REPORT:?set a new report path on persistent storage}"

case "${COGNIVIUM_INTEGER_CODEC_ROOT}:${COGNIVIUM_INTEGER_CODEC_REPORT}" in
  *:/tmp/*|/tmp/*:*|*/tmp/*:*|*:/dev/shm/*|/dev/shm/*:*|*/dev/shm/*:*)
    echo "benchmark root and report must not use tmpfs-oriented paths" >&2
    exit 1
    ;;
esac

cargo test --locked --profile production -p cognivium-integer-codec \
  bench::persistent_raw64_for_bitpack_ab -- --ignored --exact --nocapture
