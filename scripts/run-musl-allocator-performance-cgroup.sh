#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
require_gate_tools dirname findmnt python3 realpath

if (( $# < 10 || $# > 11 )); then
  echo 'usage: run-musl-allocator-performance-cgroup.sh SYSTEM_ROOT MIMALLOC_ROOT SOURCE_TREE OUTPUT SCRATCH_PARENT CGROUP_MOUNT DELEGATED_PARENT CPUSET MEMS PAIRS [BASE_PORT]' >&2
  exit 2
fi

system_root="$1"
mimalloc_root="$2"
source_tree="$3"
output="$4"
scratch_parent="$5"
cgroup_mount="$6"
delegated_parent="$7"
cpuset="$8"
mems="$9"
pairs="${10}"
base_port="${11:-18700}"

for path in "${system_root}" "${mimalloc_root}" "${scratch_parent}" "${cgroup_mount}" "${delegated_parent}"; do
  if [[ "${path}" != /* || ! -d "${path}" || -L "${path}" || "$(realpath -e -- "${path}")" != "${path}" ]]; then
    echo "allocator performance cgroup input directory must be canonical, absolute and non-link: ${path}" >&2
    exit 2
  fi
done
if [[ "${output}" != /* || "${output}" == "/" || -e "${output}" || -L "${output}" ]]; then
  echo 'allocator performance cgroup output must be a new absolute non-root path' >&2
  exit 2
fi
if [[ ! "${source_tree}" =~ ^[0-9a-f]{40}$ || ! "${pairs}" =~ ^[0-9]+$ || ! "${base_port}" =~ ^[0-9]+$ ]]; then
  echo 'allocator performance cgroup tree, pair count or base port is invalid' >&2
  exit 2
fi
for persistent_path in "$(dirname -- "${output}")" "${scratch_parent}"; do
  filesystem="$(findmnt -n -T "${persistent_path}" -o FSTYPE)"
  if [[ -z "${filesystem}" || "${filesystem}" == tmpfs || "${filesystem}" == ramfs ]]; then
    echo "allocator performance cgroup requires persistent storage: ${persistent_path}" >&2
    exit 2
  fi
done

exec python3 scripts/lib/allocator_performance_cgroup_runner.py \
  --system-root "${system_root}" \
  --mimalloc-root "${mimalloc_root}" \
  --source-tree "${source_tree}" \
  --output "${output}" \
  --scratch-parent "${scratch_parent}" \
  --cgroup-mount "${cgroup_mount}" \
  --delegated-parent "${delegated_parent}" \
  --cpus "${cpuset}" \
  --mems "${mems}" \
  --pairs "${pairs}" \
  --base-port "${base_port}"
