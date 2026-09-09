#!/usr/bin/env bash
# Shared fail-closed prerequisites and forbidden-match checks.
require_gate_tools() {
  local gate_tool
  for gate_tool in "$@"; do
    if ! command -v "${gate_tool}" >/dev/null 2>&1; then
      echo "gate prerequisite missing: ${gate_tool}" >&2
      return 127
    fi
  done
}

gate_reject_matches() {
  local gate_label="$1"
  local gate_status
  shift
  if rg "$@"; then
    echo "${gate_label}" >&2
    return 1
  else
    gate_status=$?
  fi
  if (( gate_status != 1 )); then
    echo "gate scan failed (exit ${gate_status}): ${gate_label}" >&2
    return "${gate_status}"
  fi
}
