#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
configure_native_gcc_14_2

required=(
  COGNIVIUM_REPLICATION_HDD_X86_64_REPORT
  COGNIVIUM_REPLICATION_HDD_ARM64_REPORT
  COGNIVIUM_REPLICATION_HDD_X86_TO_ARM64_RECEIPT
  COGNIVIUM_REPLICATION_HDD_ARM64_TO_X86_RECEIPT
  COGNIVIUM_REPLICATION_HDD_SELECTION
  COGNIVIUM_REPLICATION_HDD_OPERATIONAL_REPORT_DIR
  COGNIVIUM_REPLICATION_HDD_SLO_POLICY
  COGNIVIUM_REPLICATION_HDD_PRODUCTION_REPORT
)
for variable in "${required[@]}"; do
  if [[ -z "${!variable:-}" ]]; then
    echo "set ${variable}" >&2
    exit 1
  fi
done

if [[ -e "${COGNIVIUM_REPLICATION_HDD_PRODUCTION_REPORT}" ]]; then
  echo "production report already exists" >&2
  exit 1
fi

for variable in \
  COGNIVIUM_REPLICATION_HDD_X86_64_REPORT \
  COGNIVIUM_REPLICATION_HDD_ARM64_REPORT \
  COGNIVIUM_REPLICATION_HDD_X86_TO_ARM64_RECEIPT \
  COGNIVIUM_REPLICATION_HDD_ARM64_TO_X86_RECEIPT \
  COGNIVIUM_REPLICATION_HDD_SELECTION \
  COGNIVIUM_REPLICATION_HDD_SLO_POLICY; do
  path="${!variable}"
  if [[ ! -f "${path}" || -L "${path}" ]]; then
    echo "${variable} must name a regular non-symlink file" >&2
    exit 1
  fi
  export "${variable}=$(realpath "${path}")"
done

if [[ ! -d "${COGNIVIUM_REPLICATION_HDD_OPERATIONAL_REPORT_DIR}" || -L "${COGNIVIUM_REPLICATION_HDD_OPERATIONAL_REPORT_DIR}" ]]; then
  echo "operational report path must be a regular non-symlink directory" >&2
  exit 1
fi
export COGNIVIUM_REPLICATION_HDD_OPERATIONAL_REPORT_DIR="$(realpath "${COGNIVIUM_REPLICATION_HDD_OPERATIONAL_REPORT_DIR}")"
output_parent="$(realpath "$(dirname "${COGNIVIUM_REPLICATION_HDD_PRODUCTION_REPORT}")")"
output_name="$(basename "${COGNIVIUM_REPLICATION_HDD_PRODUCTION_REPORT}")"
export COGNIVIUM_REPLICATION_HDD_PRODUCTION_REPORT="${output_parent}/${output_name}"

cargo test --locked --profile production -p cognivium-replication-local \
  --all-features --test production_hdd_certification \
  aggregate_production_replication_hdd_certification -- --ignored --exact --nocapture
