#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
require_gate_tools python3 realpath

if (( $# != 3 )); then
  echo 'usage: seal-production-artifacts.sh CARGO_JSON OUTPUT_DIRECTORY SOURCE_TREE' >&2
  exit 2
fi
cargo_json="$1"
output_directory="$2"
source_tree="$3"
if [[ "${cargo_json}" != /* || -L "${cargo_json}" || ! -f "${cargo_json}" ]]; then
  echo 'production artifact Cargo JSON must be an absolute non-link regular file' >&2
  exit 2
fi
canonical_json="$(realpath -e -- "${cargo_json}")"
if [[ "${canonical_json}" != "${cargo_json}" ]]; then
  echo 'production artifact Cargo JSON path must already be canonical' >&2
  exit 2
fi

daemon="$(python3 scripts/lib/cargo_artifact.py cogniviumd binary <"${cargo_json}")"
mcp="$(python3 scripts/lib/cargo_artifact.py cognivium-mcp binary <"${cargo_json}")"
exec python3 scripts/lib/sealed_artifacts.py seal \
  --output "${output_directory}" \
  --source-tree "${source_tree}" \
  --artifact "cogniviumd=${daemon}" \
  --artifact "cognivium-mcp=${mcp}"
