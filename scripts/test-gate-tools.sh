#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
require_gate_tools cargo find sort wc

if require_gate_tools cognivium_intentionally_missing_gate_tool_0051 2>/dev/null; then
  echo 'missing prerequisite was accepted' >&2
  exit 1
fi

# Child scripts inherit only this scanner stub, not a production bypass flag.
rg() { return "${gate_test_status}"; }
export -f rg
for gate_test_status in 0 1 2 127; do
  export gate_test_status
  for gate_test_script in ./scripts/check-architecture.sh ./scripts/check-formal-docs.sh; do
    gate_test_result=0
    gate_test_output="$("${gate_test_script}" 2>&1)" || gate_test_result=$?
    if (( gate_test_status == 1 )); then
      test "${gate_test_result}" = 0
      [[ "${gate_test_output}" == *'PASS:'* ]]
    else
      test "${gate_test_result}" != 0
      [[ "${gate_test_output}" != *'PASS:'* ]]
    fi
  done
done
unset -f rg
echo 'GATE TOOL TEST PASS: only no-match passes; matches, missing tools and scanner failures block'
