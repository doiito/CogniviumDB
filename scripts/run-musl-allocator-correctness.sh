#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
require_gate_tools basename dirname findmnt mktemp python3 realpath rm

if (( $# < 5 || $# > 6 )); then
  echo 'usage: run-musl-allocator-correctness.sh SYSTEM_ROOT MIMALLOC_ROOT SOURCE_TREE OUTPUT SCRATCH_PARENT [BASE_PORT]' >&2
  exit 2
fi

system_root="$1"
mimalloc_root="$2"
source_tree="$3"
output="$4"
scratch_parent="$5"
base_port="${6:-18200}"

if [[ "${output}" != /* || "${output}" == "/" || -e "${output}" || -L "${output}" ]]; then
  echo 'allocator correctness output must be a new absolute non-root path' >&2
  exit 2
fi
if [[ "${scratch_parent}" != /* || "${scratch_parent}" == "/" || -L "${scratch_parent}" || ! -d "${scratch_parent}" ]]; then
  echo 'allocator correctness scratch parent must be an absolute non-link directory' >&2
  exit 2
fi
scratch_parent="$(realpath -e -- "${scratch_parent}")"
if [[ "${scratch_parent}" != "$5" ]]; then
  echo 'allocator correctness scratch parent must already be canonical' >&2
  exit 2
fi
output_parent="$(dirname -- "${output}")"
output_name="$(basename -- "${output}")"
if [[ ! -d "${output_parent}" || -L "${output_parent}" ]]; then
  echo 'allocator correctness output parent must be an existing non-link directory' >&2
  exit 2
fi
canonical_output_parent="$(realpath -e -- "${output_parent}")"
if [[ "${canonical_output_parent}/${output_name}" != "${output}" || "${output_name}" == '.' || "${output_name}" == '..' ]]; then
  echo 'allocator correctness output must already be canonical' >&2
  exit 2
fi
for persistent_path in "${canonical_output_parent}" "${scratch_parent}"; do
  filesystem="$(findmnt -n -T "${persistent_path}" -o FSTYPE)"
  if [[ -z "${filesystem}" || "${filesystem}" == tmpfs || "${filesystem}" == ramfs ]]; then
    echo "allocator correctness requires persistent storage: ${persistent_path}" >&2
    exit 2
  fi
done
if [[ ! "${base_port}" =~ ^[0-9]+$ ]] || (( base_port < 1024 || base_port > 65490 )); then
  echo 'allocator correctness base port must be an integer from 1024 through 65490' >&2
  exit 2
fi

python3 scripts/lib/allocator_correctness.py inspect \
  --system-root "${system_root}" \
  --mimalloc-root "${mimalloc_root}" \
  --expected-source-tree "${source_tree}" >/dev/null

staging="$(mktemp -d "${canonical_output_parent}/.${output_name}.staging.XXXXXXXX")"
scratch="$(mktemp -d "${scratch_parent}/.allocator-correctness-scratch.XXXXXXXX")"
published=0
cleanup() {
  local status=$?
  if (( published == 1 )); then
    if [[ -d "${scratch}" && ! -L "${scratch}" \
        && "$(dirname -- "${scratch}")" == "${scratch_parent}" \
        && "$(basename -- "${scratch}")" == .allocator-correctness-scratch.* ]]; then
      rm -rf -- "${scratch}"
    fi
  elif (( status != 0 )); then
    if [[ -d "${staging}" ]]; then
      echo "allocator correctness failed evidence preserved: ${staging}" >&2
    elif [[ -d "${output}" ]]; then
      echo "allocator correctness failed published evidence preserved: ${output}" >&2
    fi
    echo "allocator correctness failed scratch preserved: ${scratch}" >&2
  fi
}
trap cleanup EXIT

for arm in system mimalloc; do
  for stage in daemon-e2e portable-backup crash-recovery mcp-e2e client-sdk-e2e; do
    echo "ALLOCATOR CORRECTNESS START: arm=${arm} stage=${stage}"
    python3 scripts/lib/allocator_correctness.py run-stage \
      --system-root "${system_root}" \
      --mimalloc-root "${mimalloc_root}" \
      --expected-source-tree "${source_tree}" \
      --arm "${arm}" \
      --stage "${stage}" \
      --evidence "${staging}" \
      --scratch "${scratch}" \
      --base-port "${base_port}" >/dev/null
    echo "ALLOCATOR CORRECTNESS END: arm=${arm} stage=${stage} exit=0"
  done
done

python3 scripts/lib/allocator_correctness.py finalize \
  --system-root "${system_root}" \
  --mimalloc-root "${mimalloc_root}" \
  --expected-source-tree "${source_tree}" \
  --staging "${staging}" \
  --output "${output}" >/dev/null
python3 scripts/lib/allocator_correctness.py verify \
  --root "${output}" --live-candidates >/dev/null
published=1
echo "MUSL ALLOCATOR CORRECTNESS PASS: evidence=${output} source_tree=${source_tree}"
