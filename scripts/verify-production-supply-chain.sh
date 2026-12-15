#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
require_gate_tools python3

if (( $# != 1 )); then
  echo 'usage: verify-production-supply-chain.sh /ABSOLUTE/SUPPLY_CHAIN_ROOT' >&2
  exit 2
fi

exec python3 scripts/lib/production_supply_chain.py verify --root "$1"
