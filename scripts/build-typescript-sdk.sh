#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
require_gate_tools mkdir npm python3 rm

repo_root="$(pwd -P)"
mkdir -p target/client-sdk/npm-cache
export npm_config_cache="${repo_root}/target/client-sdk/npm-cache"

if [[ "$#" -ne 1 ]]; then
  echo "usage: $0 OUTPUT_DIRECTORY" >&2
  exit 2
fi

output="$1"
mkdir -p "${output}"
output="$(cd "${output}" && pwd -P)"
artifact="${output}/cogniviumdb-0.1.0.tgz"
if [[ -e "${artifact}" ]]; then
  echo "TypeScript SDK output artifact already exists: ${artifact}" >&2
  exit 2
fi

pushd sdk/typescript >/dev/null
rm -rf dist
npm run build
npm pack --ignore-scripts --pack-destination "${output}" >/dev/null
popd >/dev/null
python3 sdk/typescript/tests/validate_distribution.py "${artifact}"
