#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
require_gate_tools python3 realpath

if (( $# != 5 )); then
  echo 'usage: generate-production-supply-chain.sh FAMILY ARCH CARGO_JSON SEALED_ROOT OUTPUT' >&2
  exit 2
fi

readonly family="$1"
readonly arch="$2"
readonly cargo_json="$3"
readonly sealed_root="$4"
readonly output="$5"
readonly project_root="$(realpath -e -- .)"
readonly policy="${project_root}/deploy/supply-chain-license-policy.json"

exec python3 scripts/lib/production_supply_chain.py create \
  --family "${family}" \
  --arch "${arch}" \
  --cargo-json "${cargo_json}" \
  --sealed-root "${sealed_root}" \
  --output "${output}" \
  --project-root "${project_root}" \
  --policy "${policy}"
