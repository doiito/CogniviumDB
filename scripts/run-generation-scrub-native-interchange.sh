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

: "${COGNIVIUM_GENERATION_SCRUB_INTERCHANGE_BUNDLE:?set an absolute bundle path}"
command -v findmnt >/dev/null 2>&1 || {
  echo 'generation scrub interchange requires findmnt' >&2
  exit 1
}

reject_temporary_path() {
  local candidate="$1"
  case "${candidate}" in
    /tmp|/tmp/*|/dev/shm|/dev/shm/*)
      echo "generation scrub interchange must use persistent storage: ${candidate}" >&2
      exit 1
      ;;
  esac
}

require_persistent_parent() {
  local candidate="$1"
  local parent
  parent="$(realpath "$(dirname "${candidate}")")"
  reject_temporary_path "${parent}"
  local filesystem
  filesystem="$(findmnt --noheadings --output FSTYPE --target "${parent}" | tr -d '[:space:]')"
  case "${filesystem}" in
    tmpfs|ramfs)
      echo "generation scrub interchange rejects ${filesystem}: ${parent}" >&2
      exit 1
      ;;
    '')
      echo "cannot identify filesystem for ${parent}" >&2
      exit 1
      ;;
  esac
  printf '%s/%s\n' "${parent}" "$(basename "${candidate}")"
}

reject_temporary_path "${COGNIVIUM_GENERATION_SCRUB_INTERCHANGE_BUNDLE}"

if [[ "${mode}" == "produce" ]]; then
  [[ ! -e "${COGNIVIUM_GENERATION_SCRUB_INTERCHANGE_BUNDLE}" ]]
  export COGNIVIUM_GENERATION_SCRUB_INTERCHANGE_BUNDLE="$(
    require_persistent_parent "${COGNIVIUM_GENERATION_SCRUB_INTERCHANGE_BUNDLE}"
  )"
  test_name='produce_native_generation_scrub_fixture'
else
  : "${COGNIVIUM_GENERATION_SCRUB_INTERCHANGE_RECEIPT:?set a new absolute receipt path}"
  : "${COGNIVIUM_GENERATION_SCRUB_INTERCHANGE_SOURCE_ARCH:?set x86-64 or arm64 producer identity}"
  [[ -d "${COGNIVIUM_GENERATION_SCRUB_INTERCHANGE_BUNDLE}" ]]
  [[ ! -L "${COGNIVIUM_GENERATION_SCRUB_INTERCHANGE_BUNDLE}" ]]
  [[ ! -e "${COGNIVIUM_GENERATION_SCRUB_INTERCHANGE_RECEIPT}" ]]
  reject_temporary_path "${COGNIVIUM_GENERATION_SCRUB_INTERCHANGE_RECEIPT}"
  export COGNIVIUM_GENERATION_SCRUB_INTERCHANGE_BUNDLE="$(
    realpath "${COGNIVIUM_GENERATION_SCRUB_INTERCHANGE_BUNDLE}"
  )"
  export COGNIVIUM_GENERATION_SCRUB_INTERCHANGE_RECEIPT="$(
    require_persistent_parent "${COGNIVIUM_GENERATION_SCRUB_INTERCHANGE_RECEIPT}"
  )"
  test_name='consume_native_generation_scrub_fixture'
fi

cargo test --locked --profile production -p cognivium-replication-local \
  --all-features --test generation_scrub_interchange "${test_name}" -- --ignored --exact --nocapture
