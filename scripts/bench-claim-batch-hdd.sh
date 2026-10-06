#!/usr/bin/env bash
set -euo pipefail

: "${COGNIVIUM_CLAIM_BATCH_BENCH_ROOT:?set a new benchmark root on persistent storage}"
: "${COGNIVIUM_CLAIM_BATCH_BENCH_REPORT:?set a new report path on persistent storage}"

case "${COGNIVIUM_CLAIM_BATCH_BENCH_ROOT}:${COGNIVIUM_CLAIM_BATCH_BENCH_REPORT}" in
  *:/tmp/*|/tmp/*:*|*/tmp/*:*)
    echo "benchmark root and report must not use tmpfs-oriented paths" >&2
    exit 1
    ;;
esac

source ./scripts/lib/cargo-artifacts.sh
bench_binary="$(cognivium_cargo_artifact production cogniviumdb cognivium-claim-batch-bench binary)"
"${bench_binary}" \
  --root "${COGNIVIUM_CLAIM_BATCH_BENCH_ROOT}" \
  --output "${COGNIVIUM_CLAIM_BATCH_BENCH_REPORT}" \
  --samples "${COGNIVIUM_CLAIM_BATCH_BENCH_SAMPLES:-30}" \
  --claims "${COGNIVIUM_CLAIM_BATCH_BENCH_CLAIMS:-16}"
