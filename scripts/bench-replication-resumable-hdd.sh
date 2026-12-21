#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
configure_native_gcc_14_2

: "${COGNIVIUM_REPLICATION_HDD_ROOT:?set an existing benchmark root on persistent storage}"
: "${COGNIVIUM_REPLICATION_HDD_REPORT:?set a new report path on the same persistent storage}"

case "${COGNIVIUM_REPLICATION_HDD_ROOT}:${COGNIVIUM_REPLICATION_HDD_REPORT}" in
  *:/tmp/*|/tmp/*:*|*/tmp/*:*|*:/dev/shm/*|/dev/shm/*:*|*/dev/shm/*:*)
    echo "benchmark root and report must not use tmpfs-oriented paths" >&2
    exit 1
    ;;
esac

if [[ -e "${COGNIVIUM_REPLICATION_HDD_REPORT}" ]]; then
  echo "benchmark report already exists" >&2
  exit 1
fi

benchmark_root="$(realpath "${COGNIVIUM_REPLICATION_HDD_ROOT}")"
report_parent="$(realpath "$(dirname "${COGNIVIUM_REPLICATION_HDD_REPORT}")")"
report_name="$(basename "${COGNIVIUM_REPLICATION_HDD_REPORT}")"
export COGNIVIUM_REPLICATION_HDD_ROOT="${benchmark_root}"
export COGNIVIUM_REPLICATION_HDD_REPORT="${report_parent}/${report_name}"

cargo test --locked --profile production -p cognivium-replication-local \
  --all-features --test resumable_hdd_performance \
  persistent_resumable_hdd_paired_matrix -- --ignored --exact --nocapture
