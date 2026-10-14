#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
require_gate_tools rg

forbidden_reference='ku''zu'
gate_reject_matches 'formal documentation/source reference gate failed' \
  -n -i "${forbidden_reference}" README.md docs src crates

forbidden_identity_reference='rau''thy'
gate_reject_matches 'formal identity reference gate failed' \
  -n -i "${forbidden_identity_reference}" README.md docs src crates

echo 'FORMAL REFERENCE PASS: public documentation and source are implementation-neutral'
