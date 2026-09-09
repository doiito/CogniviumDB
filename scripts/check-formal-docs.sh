#!/usr/bin/env bash
set -euo pipefail

forbidden_reference='ku''zu'
if rg -n -i "${forbidden_reference}" README.md docs src crates; then
  echo 'formal documentation/source reference gate failed' >&2
  exit 1
fi

echo 'FORMAL REFERENCE PASS: public documentation and source are implementation-neutral'
