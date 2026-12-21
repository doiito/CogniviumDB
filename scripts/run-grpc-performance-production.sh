#!/usr/bin/env bash
set -euo pipefail

if (( $# < 10 || $# > 11 )); then
  echo 'usage: run-grpc-performance-production.sh DAEMON_ROOT TOOL_ROOT SOURCE_TREE OUTPUT SCRATCH_PARENT CGROUP_MOUNT DELEGATED_PARENT SERVER_CPUS LOAD_CPUS MEMS [BASE_PORT]' >&2
  exit 2
fi

daemon_root="$1"
tool_root="$2"
source_tree="$3"
output="$4"
scratch_parent="$5"
cgroup_mount="$6"
delegated_parent="$7"
server_cpus="$8"
load_cpus="$9"
mems="${10}"
base_port="${11:-19400}"

exec python3 scripts/lib/grpc_performance_runner.py production-certification \
  --daemon-root "${daemon_root}" \
  --tool-root "${tool_root}" \
  --source-tree "${source_tree}" \
  --output "${output}" \
  --scratch-parent "${scratch_parent}" \
  --cgroup-mount "${cgroup_mount}" \
  --delegated-parent "${delegated_parent}" \
  --server-cpus "${server_cpus}" \
  --load-cpus "${load_cpus}" \
  --mems "${mems}" \
  --base-port "${base_port}"
