#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
require_gate_tools python3 realpath

if (( $# != 3 )); then
  echo 'usage: verify-sealed-production-consumption.sh SEALED_ROOT SOURCE_TREE EVIDENCE_DIRECTORY' >&2
  exit 2
fi
sealed_root="$1"
source_tree="$2"
evidence="$3"
if [[ "${evidence}" != /* || -L "${evidence}" || ! -d "${evidence}" ]]; then
  echo 'sealed consumption evidence must be an absolute non-link directory' >&2
  exit 2
fi
canonical_evidence="$(realpath -e -- "${evidence}")"
if [[ "${canonical_evidence}" != "${evidence}" ]]; then
  echo 'sealed consumption evidence path must already be canonical' >&2
  exit 2
fi

arguments=(
  verify-consumption
  --root "${sealed_root}"
  --expected-source-tree "${source_tree}"
  --receipt "mcp-contract:cognivium-mcp=${evidence}/mcp-contract.stderr"
  --receipt "client-sdk-e2e:cogniviumd=${evidence}/client-sdk-e2e.stderr"
  --receipt "retention-control:cogniviumd=${evidence}/retention-control.stderr"
  --receipt "retention-control:cognivium-mcp=${evidence}/retention-control.stderr"
)
for stage in \
  daemon-e2e-normal daemon-e2e-zstd daemon-e2e-lz4 daemon-e2e-portable \
  daemon-e2e-portable-zstd daemon-e2e-portable-lz4 daemon-e2e-filtered \
  daemon-e2e-filtered-portable; do
  arguments+=(--receipt "${stage}:cogniviumd=${evidence}/${stage}.stderr")
done
arguments+=(
  --receipt "mcp-e2e:cogniviumd=${evidence}/mcp-e2e.stderr"
  --receipt "mcp-e2e:cognivium-mcp=${evidence}/mcp-e2e.stderr"
)
python3 scripts/lib/sealed_artifacts.py "${arguments[@]}"
