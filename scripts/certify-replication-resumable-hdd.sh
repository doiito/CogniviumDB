#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
configure_native_gcc_14_2

: "${COGNIVIUM_REPLICATION_HDD_X86_64_REPORT:?set the native x86-64 component report}"
: "${COGNIVIUM_REPLICATION_HDD_ARM64_REPORT:?set the native ARM64 component report}"
: "${COGNIVIUM_REPLICATION_HDD_X86_TO_ARM64_RECEIPT:?set the x86-64 to ARM64 consumption receipt}"
: "${COGNIVIUM_REPLICATION_HDD_ARM64_TO_X86_RECEIPT:?set the ARM64 to x86-64 consumption receipt}"
: "${COGNIVIUM_REPLICATION_HDD_AGGREGATE_REPORT:?set a new aggregate report path}"

if [[ -e "${COGNIVIUM_REPLICATION_HDD_AGGREGATE_REPORT}" ]]; then
  echo "aggregate report already exists" >&2
  exit 1
fi

for input in \
  "${COGNIVIUM_REPLICATION_HDD_X86_64_REPORT}" \
  "${COGNIVIUM_REPLICATION_HDD_ARM64_REPORT}" \
  "${COGNIVIUM_REPLICATION_HDD_X86_TO_ARM64_RECEIPT}" \
  "${COGNIVIUM_REPLICATION_HDD_ARM64_TO_X86_RECEIPT}"; do
  if [[ ! -f "${input}" || -L "${input}" ]]; then
    echo "all component reports and interchange receipts must be regular non-symlink files" >&2
    exit 1
  fi
done

x86_report="$(realpath "${COGNIVIUM_REPLICATION_HDD_X86_64_REPORT}")"
arm64_report="$(realpath "${COGNIVIUM_REPLICATION_HDD_ARM64_REPORT}")"
x86_to_arm64="$(realpath "${COGNIVIUM_REPLICATION_HDD_X86_TO_ARM64_RECEIPT}")"
arm64_to_x86="$(realpath "${COGNIVIUM_REPLICATION_HDD_ARM64_TO_X86_RECEIPT}")"
output_parent="$(realpath "$(dirname "${COGNIVIUM_REPLICATION_HDD_AGGREGATE_REPORT}")")"
output_name="$(basename "${COGNIVIUM_REPLICATION_HDD_AGGREGATE_REPORT}")"
export COGNIVIUM_REPLICATION_HDD_X86_64_REPORT="${x86_report}"
export COGNIVIUM_REPLICATION_HDD_ARM64_REPORT="${arm64_report}"
export COGNIVIUM_REPLICATION_HDD_X86_TO_ARM64_RECEIPT="${x86_to_arm64}"
export COGNIVIUM_REPLICATION_HDD_ARM64_TO_X86_RECEIPT="${arm64_to_x86}"
export COGNIVIUM_REPLICATION_HDD_AGGREGATE_REPORT="${output_parent}/${output_name}"

cargo test --locked --profile production -p cognivium-replication-local \
  --all-features --test resumable_hdd_certification \
  aggregate_native_replication_hdd_components -- --ignored --exact --nocapture
