#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
require_gate_tools python3 realpath

if (( $# != 7 )); then
  echo 'usage: run-musl-allocator-performance.sh SYSTEM_ROOT MIMALLOC_ROOT SOURCE_TREE OUTPUT SCRATCH_PARENT PAIRS BASE_PORT' >&2
  exit 2
fi

system_root="$1"
mimalloc_root="$2"
source_tree="$3"
output="$4"
scratch_parent="$5"
pairs="$6"
base_port="$7"

for path in "${system_root}" "${mimalloc_root}" "${scratch_parent}"; do
  if [[ "${path}" != /* || ! -d "${path}" || -L "${path}" || "$(realpath -e -- "${path}")" != "${path}" ]]; then
    echo "allocator performance input directory must be canonical, absolute and non-link: ${path}" >&2
    exit 2
  fi
done
if [[ "${output}" != /* || -e "${output}" || -L "${output}" ]]; then
  echo 'allocator performance output must be a new absolute path' >&2
  exit 2
fi
if [[ ! "${source_tree}" =~ ^[0-9a-f]{40}$ || ! "${pairs}" =~ ^[0-9]+$ || ! "${base_port}" =~ ^[0-9]+$ ]]; then
  echo 'allocator performance tree, pair count or base port is invalid' >&2
  exit 2
fi

exec python3 scripts/lib/allocator_performance.py run \
  --system-root "${system_root}" \
  --mimalloc-root "${mimalloc_root}" \
  --source-tree "${source_tree}" \
  --output "${output}" \
  --scratch-parent "${scratch_parent}" \
  --pairs "${pairs}" \
  --base-port "${base_port}" \
  --mode local-characterization
