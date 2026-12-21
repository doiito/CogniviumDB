#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
configure_native_gcc_14_2

mode="${1:-}"
case "${mode}" in
  produce | consume) ;;
  *)
    echo "usage: $0 produce|consume" >&2
    exit 1
    ;;
esac

: "${COGNIVIUM_REPLICATION_INTERCHANGE_ROOT:?set an absolute fixture root}"
: "${COGNIVIUM_REPLICATION_INTERCHANGE_CONTROL:?set an absolute control path}"

case "${COGNIVIUM_REPLICATION_INTERCHANGE_ROOT}:${COGNIVIUM_REPLICATION_INTERCHANGE_CONTROL}" in
  *:/tmp/*|/tmp/*:*|*/tmp/*:*|*:/dev/shm/*|/dev/shm/*:*|*/dev/shm/*:*)
    echo "interchange evidence must use persistent storage" >&2
    exit 1
    ;;
esac

if [[ "${mode}" == "produce" ]]; then
  [[ ! -e "${COGNIVIUM_REPLICATION_INTERCHANGE_ROOT}" ]]
  [[ ! -e "${COGNIVIUM_REPLICATION_INTERCHANGE_CONTROL}" ]]
  root_parent="$(realpath "$(dirname "${COGNIVIUM_REPLICATION_INTERCHANGE_ROOT}")")"
  control_parent="$(realpath "$(dirname "${COGNIVIUM_REPLICATION_INTERCHANGE_CONTROL}")")"
  export COGNIVIUM_REPLICATION_INTERCHANGE_ROOT="${root_parent}/$(basename "${COGNIVIUM_REPLICATION_INTERCHANGE_ROOT}")"
  export COGNIVIUM_REPLICATION_INTERCHANGE_CONTROL="${control_parent}/$(basename "${COGNIVIUM_REPLICATION_INTERCHANGE_CONTROL}")"
  test_name='produce_portable_replication_fixture'
else
  : "${COGNIVIUM_REPLICATION_INTERCHANGE_RECEIPT:?set a new absolute receipt path}"
  : "${COGNIVIUM_REPLICATION_INTERCHANGE_SOURCE_ARCH:?set x86-64 or arm64 producer identity}"
  [[ ! -e "${COGNIVIUM_REPLICATION_INTERCHANGE_RECEIPT}" ]]
  export COGNIVIUM_REPLICATION_INTERCHANGE_ROOT="$(realpath "${COGNIVIUM_REPLICATION_INTERCHANGE_ROOT}")"
  export COGNIVIUM_REPLICATION_INTERCHANGE_CONTROL="$(realpath "${COGNIVIUM_REPLICATION_INTERCHANGE_CONTROL}")"
  receipt_parent="$(realpath "$(dirname "${COGNIVIUM_REPLICATION_INTERCHANGE_RECEIPT}")")"
  export COGNIVIUM_REPLICATION_INTERCHANGE_RECEIPT="${receipt_parent}/$(basename "${COGNIVIUM_REPLICATION_INTERCHANGE_RECEIPT}")"
  test_name='consume_portable_replication_fixture'
fi

cargo test --locked --profile production -p cognivium-replication-local \
  --all-features --test portable_interchange "${test_name}" -- --ignored --exact --nocapture
