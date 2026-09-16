#!/usr/bin/env bash
set -euo pipefail

: "${COGNIVIUM_REPLICATION_HDD_X86_64_REPORT:?set the native x86-64 component report}"
: "${COGNIVIUM_REPLICATION_HDD_ARM64_REPORT:?set the native ARM64 component report}"
: "${COGNIVIUM_REPLICATION_HDD_AGGREGATE_REPORT:?set a new aggregate report path}"

if [[ -e "${COGNIVIUM_REPLICATION_HDD_AGGREGATE_REPORT}" ]]; then
  echo "aggregate report already exists" >&2
  exit 1
fi

x86_report="$(realpath "${COGNIVIUM_REPLICATION_HDD_X86_64_REPORT}")"
arm64_report="$(realpath "${COGNIVIUM_REPLICATION_HDD_ARM64_REPORT}")"
output_parent="$(realpath "$(dirname "${COGNIVIUM_REPLICATION_HDD_AGGREGATE_REPORT}")")"
output_name="$(basename "${COGNIVIUM_REPLICATION_HDD_AGGREGATE_REPORT}")"
export COGNIVIUM_REPLICATION_HDD_X86_64_REPORT="${x86_report}"
export COGNIVIUM_REPLICATION_HDD_ARM64_REPORT="${arm64_report}"
export COGNIVIUM_REPLICATION_HDD_AGGREGATE_REPORT="${output_parent}/${output_name}"

cargo test --locked --profile production -p cognivium-replication-local \
  --all-features --test resumable_hdd_certification \
  aggregate_native_replication_hdd_components -- --ignored --exact --nocapture
